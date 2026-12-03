#![forbid(unsafe_code)]
#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::cast_precision_loss,
    clippy::suboptimal_flops,
    missing_docs
)]

//! End-to-end and unit verification for v0.8.0 live viewport seen tracking, ranking hardening,
//! and compaction concurrency safety:
//!
//! 1. Unseen-ceiling quality floor under consensus pool exhaustion.
//! 2. Round-robin interleaving of deferred single-curator (`k == 1`) picks across taste twins.
//! 3. `POST /xrpc/app.bsky.feed.sendInteractions` authentication (`Enforce` + `Legacy`, `lxm`),
//!    viewport seen deduplication, `requestLess` suppression, `DoS` protection, and telemetry.
//! 4. Hybrid `getFeedSkeleton` impression recording (active viewport lease vs fallback Page-1
//!    above-the-fold cap and 60s Home-click cooldown).
//! 5. `app.bsky.feed.generator` `"acceptsInteractions": true` record construction.
//! 6. Dead-string threshold compaction and `compaction_gate` serialization with Jetstream worker.

use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use axum::body::Body;
use axum::http::header::{AUTHORIZATION, CONTENT_TYPE};
use axum::http::{Method, Request, StatusCode};
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use base64::Engine;
use compact_str::CompactString;
use for_your_consideration::prelude::*;
use http_body_util::BodyExt;
use k256::ecdsa::signature::Signer;
use k256::ecdsa::{Signature, SigningKey};
use parking_lot::RwLock;
use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;
use tower::ServiceExt;

const TEST_EPOCH: u64 = 1_750_000_000;

fn now_unix_secs() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs()
}

fn sign_es256k_jwt(
    signing_key: &SigningKey,
    iss: &str,
    aud: &str,
    lxm: Option<&str>,
    exp: u64,
) -> String {
    let header_b64 = URL_SAFE_NO_PAD.encode(br#"{"alg":"ES256K","typ":"JWT"}"#);
    let mut payload = serde_json::json!({
        "iss": iss,
        "aud": aud,
        "exp": exp,
        "iat": exp.saturating_sub(60),
    });
    if let Some(method) = lxm {
        payload["lxm"] = serde_json::json!(method);
    }
    let payload_b64 = URL_SAFE_NO_PAD.encode(payload.to_string().as_bytes());
    let signing_input = format!("{header_b64}.{payload_b64}");
    let sig: Signature = signing_key.sign(signing_input.as_bytes());
    let sig_b64 = URL_SAFE_NO_PAD.encode(sig.to_bytes());
    format!("{signing_input}.{sig_b64}")
}

fn make_unsigned_jwt(iss: &str, aud: &str, lxm: Option<&str>, exp: u64) -> String {
    let header_b64 = URL_SAFE_NO_PAD.encode(br#"{"alg":"none","typ":"JWT"}"#);
    let mut payload = serde_json::json!({
        "iss": iss,
        "aud": aud,
        "exp": exp,
    });
    if let Some(method) = lxm {
        payload["lxm"] = serde_json::json!(method);
    }
    let payload_b64 = URL_SAFE_NO_PAD.encode(payload.to_string().as_bytes());
    format!("{header_b64}.{payload_b64}.sig")
}

// ---------------------------------------------------------------------------
// 1. Unseen-Ceiling Quality Floor Under Exhausted Consensus Pool
// ---------------------------------------------------------------------------

#[test]
fn test_exhausted_consensus_pool_does_not_let_weak_tail_crush_recovering_consensus() {
    let interner = Arc::new(StringInterner::new());
    let graph = Arc::new(GraphStore::new());

    let viewer_did = "did:plc:exhausted_viewer";
    let viewer = interner.intern(viewer_did);

    // 12 seed posts so viewer activates Tier 1
    let mut seeds = Vec::new();
    for s in 0..12 {
        let auth = interner.intern(&format!("did:plc:ex_seed_auth_{s}"));
        let pid = interner.intern(&format!(
            "at://did:plc:ex_seed_auth_{s}/app.bsky.feed.post/{s}"
        ));
        graph.record_post_meta(pid, auth, None, None, TEST_EPOCH - 5_000);
        graph.record_interaction(viewer, pid, SignalType::Like, TEST_EPOCH - 4_500);
        seeds.push(pid);
    }

    // 10 strong twins sharing all 12 seeds
    let mut strong_twins = Vec::new();
    for t in 0..10 {
        let twin = interner.intern(&format!("did:plc:ex_strong_twin_{t}"));
        for &sp in &seeds {
            graph.record_interaction(twin, sp, SignalType::Like, TEST_EPOCH - 4_000);
        }
        strong_twins.push(twin);
    }

    // 1 weak twin sharing only 2 seeds + 250 unrelated likes (low similarity)
    let weak_twin = interner.intern("did:plc:ex_weak_twin");
    graph.record_interaction(weak_twin, seeds[0], SignalType::Like, TEST_EPOCH - 4_000);
    graph.record_interaction(weak_twin, seeds[1], SignalType::Like, TEST_EPOCH - 4_000);
    let noise_auth = interner.intern("did:plc:ex_noise_auth");
    for n in 0..250 {
        let npid = interner.intern(&format!(
            "at://did:plc:ex_noise_auth/app.bsky.feed.post/noise_{n}"
        ));
        graph.record_post_meta(npid, noise_auth, None, None, TEST_EPOCH - 60_000);
        graph.record_interaction(weak_twin, npid, SignalType::Like, TEST_EPOCH - 50_000);
    }

    // 3 strong consensus posts endorsed by all 10 strong twins, served 45m ago (recovering: mult > 0.30)
    let mut consensus_posts = Vec::new();
    for i in 0..3 {
        let auth = interner.intern(&format!("did:plc:ex_cons_auth_{i}"));
        let uri = format!("at://did:plc:ex_cons_auth_{i}/app.bsky.feed.post/cons_{i}");
        let pid = interner.intern(&uri);
        graph.record_post_meta(pid, auth, None, None, TEST_EPOCH - 3_000);
        for &twin in &strong_twins {
            graph.record_interaction(twin, pid, SignalType::Like, TEST_EPOCH - 2_800);
        }
        consensus_posts.push((pid, uri));
    }

    // 5 weak unseen tail posts endorsed ONLY by the weak twin (ZERO strong unseen posts remain!)
    for i in 0..5 {
        let auth = interner.intern(&format!("did:plc:ex_tail_auth_{i}"));
        let uri = format!("at://did:plc:ex_tail_auth_{i}/app.bsky.feed.post/tail_{i}");
        let pid = interner.intern(&uri);
        graph.record_post_meta(pid, auth, None, None, TEST_EPOCH - 200);
        graph.record_interaction(weak_twin, pid, SignalType::Like, TEST_EPOCH - 150);
    }

    let rec = Recommender::new(interner, graph);
    let cons_ids: Vec<u32> = consensus_posts.iter().map(|(id, _)| *id).collect();
    // All strong consensus posts were served 45 minutes ago (2,700s -> mult ≈ 0.417 >= 0.30).
    rec.record_impressions_by_did(Some(viewer_did), &cons_ids, TEST_EPOCH - 2_700);

    let dials = RecommendationDials {
        limit: 10,
        min_likes: 1,
        explore_ratio: 0.0,
        explain: true,
        ..Default::default()
    };

    let feed = rec.recommend(Some(viewer_did), &dials, TEST_EPOCH).unwrap();
    assert!(feed.posts.len() >= 8);
    // Top 3 slots MUST still be the 3 strong recovering consensus posts, NOT the weak tail!
    for (rank, post) in feed.posts.iter().take(3).enumerate() {
        assert!(
            cons_ids.contains(&post.post_id),
            "Rank {rank} should be a strong recovering consensus post, got {}",
            post.uri
        );
    }

    // Verify recommend_preview_at matches and keeps ScoreBreakdown identity intact.
    let preview = rec
        .recommend_preview_at(Some(viewer_did), &dials, TEST_EPOCH)
        .unwrap();
    let cons_uris: Vec<&str> = consensus_posts.iter().map(|(_, u)| u.as_str()).collect();
    for (rank, item) in preview.items.iter().take(3).enumerate() {
        assert!(
            cons_uris.contains(&item.uri.as_str()),
            "Preview rank {rank} should be a strong recovering consensus post, got {}",
            item.uri
        );
    }
    for item in &preview.items {
        let b = &item.score_breakdown;
        let expected = b.taste_similarity * b.time_decay * b.topic_boost * b.fatigue_penalty;
        assert!((b.final_score - expected).abs() < 1e-4);
    }
}

// ---------------------------------------------------------------------------
// 2. Round-Robin Interleaving of Deferred Solo Picks Across Twins
// ---------------------------------------------------------------------------

#[test]
fn test_deferred_single_curator_picks_interleave_round_robin_across_twins() {
    let interner = Arc::new(StringInterner::new());
    let graph = Arc::new(GraphStore::new());

    let viewer_did = "did:plc:rr_viewer";
    let viewer = interner.intern(viewer_did);

    // 12 seed posts to activate Tier 1
    let mut seeds = Vec::new();
    for s in 0..12 {
        let auth = interner.intern(&format!("did:plc:rr_seed_auth_{s}"));
        let pid = interner.intern(&format!(
            "at://did:plc:rr_seed_auth_{s}/app.bsky.feed.post/{s}"
        ));
        graph.record_post_meta(pid, auth, None, None, TEST_EPOCH - 5_000);
        graph.record_interaction(viewer, pid, SignalType::Like, TEST_EPOCH - 4_500);
        seeds.push(pid);
    }

    // 3 taste twins with strictly descending similarity (12, 10, 8 shared seeds) so without
    // round-robin interleaving, twin_0's 4 deferred posts would clump together consecutively.
    let twin_specs = [("twin_a", 12usize), ("twin_b", 10usize), ("twin_c", 8usize)];
    let mut post_to_twin: ahash::AHashMap<u32, &'static str> = ahash::AHashMap::new();

    for (name, shared_count) in twin_specs {
        let twin = interner.intern(&format!("did:plc:rr_{name}"));
        for &sp in seeds.iter().take(shared_count) {
            graph.record_interaction(twin, sp, SignalType::Like, TEST_EPOCH - 4_000);
        }
        // Each twin endorses 6 solo posts by distinct authors
        for i in 0..6 {
            let auth = interner.intern(&format!("did:plc:rr_{name}_auth_{i}"));
            let uri = format!("at://did:plc:rr_{name}_auth_{i}/app.bsky.feed.post/p_{i}");
            let pid = interner.intern(&uri);
            graph.record_post_meta(pid, auth, None, None, TEST_EPOCH - 300 - (i as u64 * 10));
            graph.record_interaction(
                twin,
                pid,
                SignalType::Repost,
                TEST_EPOCH - 200 - (i as u64 * 10),
            );
            post_to_twin.insert(pid, name);
        }
    }

    // Also add 4 posts by the SAME author from twin_a to verify max-2-per-author still holds
    let spam_author = interner.intern("did:plc:rr_spam_author");
    let twin_a = interner.lookup_id("did:plc:rr_twin_a").unwrap();
    for i in 0..4 {
        let uri = format!("at://did:plc:rr_spam_author/app.bsky.feed.post/spam_{i}");
        let pid = interner.intern(&uri);
        graph.record_post_meta(pid, spam_author, None, None, TEST_EPOCH - 500 - i as u64);
        graph.record_interaction(twin_a, pid, SignalType::Like, TEST_EPOCH - 450 - i as u64);
        post_to_twin.insert(pid, "twin_a");
    }

    let rec = Recommender::new(interner, graph);
    let dials = RecommendationDials {
        limit: 30,
        min_likes: 1,
        explore_ratio: 0.0,
        ..Default::default()
    };

    let feed = rec.recommend(Some(viewer_did), &dials, TEST_EPOCH).unwrap();
    assert_eq!(feed.posts.len(), 20); // 18 distinct-author posts + max 2 from spam_author

    // Max 2 posts from spam_author strictly enforced
    let spam_count = feed
        .posts
        .iter()
        .filter(|p| p.author_id == spam_author)
        .count();
    assert_eq!(spam_count, 2);

    // Primary pass takes 2 posts per twin (first 6 slots: 2 twin_a, 2 twin_b, 2 twin_c).
    // Deferred tail starts at index 6 and MUST interleave round-robin across twin_a, twin_b, twin_c
    // for the 4 full rounds (indices 6..18) so no two adjacent slots share a twin!
    let deferred_twins: Vec<&str> = feed.posts[6..18]
        .iter()
        .map(|p| *post_to_twin.get(&p.post_id).unwrap())
        .collect();
    for round in 0..4 {
        let slice = &deferred_twins[round * 3..(round + 1) * 3];
        assert_eq!(
            slice,
            &["twin_a", "twin_b", "twin_c"],
            "Deferred round {round} must interleave round-robin across twins, got {deferred_twins:?}"
        );
    }
}

// ---------------------------------------------------------------------------
// 3. POST /xrpc/app.bsky.feed.sendInteractions — Auth, Dedup, requestLess, DoS
// ---------------------------------------------------------------------------

#[tokio::test]
async fn test_send_interactions_auth_enforcement_and_lxm_scoping() {
    let interner = Arc::new(StringInterner::new());
    let graph = Arc::new(GraphStore::new());
    let recommender = Arc::new(Recommender::new(Arc::clone(&interner), Arc::clone(&graph)));

    let viewer_did = "did:plc:send_int_auth_viewer";
    let signing_key = SigningKey::from_bytes(&[0x42u8; 32].into()).unwrap();
    let verifying_key = *signing_key.verifying_key();

    let state = AppState::new(recommender, "did:web:fyc.example.com", "fyc.example.com")
        .with_service_auth_mode(ServiceAuthMode::Enforce);
    state
        .service_auth
        .register_test_key(viewer_did, verifying_key);

    let app = create_xrpc_router(state);
    let now = now_unix_secs();

    let payload = serde_json::json!({ "interactions": [] }).to_string();

    // 1. Missing Authorization header -> 401
    let resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/xrpc/app.bsky.feed.sendInteractions")
                .header(CONTENT_TYPE, "application/json")
                .body(Body::from(payload.clone()))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::UNAUTHORIZED);

    // 2. Unsigned / forged JWT in Enforce mode -> 401
    let unsigned = make_unsigned_jwt(
        viewer_did,
        "did:web:fyc.example.com",
        Some("app.bsky.feed.sendInteractions"),
        now + 300,
    );
    let resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/xrpc/app.bsky.feed.sendInteractions")
                .header(AUTHORIZATION, format!("Bearer {unsigned}"))
                .header(CONTENT_TYPE, "application/json")
                .body(Body::from(payload.clone()))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::UNAUTHORIZED);

    // 3. Valid ES256K signature, WRONG lxm (getFeedSkeleton token replayed on sendInteractions) -> 401
    let wrong_lxm = sign_es256k_jwt(
        &signing_key,
        viewer_did,
        "did:web:fyc.example.com",
        Some("app.bsky.feed.getFeedSkeleton"),
        now + 300,
    );
    let resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/xrpc/app.bsky.feed.sendInteractions")
                .header(AUTHORIZATION, format!("Bearer {wrong_lxm}"))
                .header(CONTENT_TYPE, "application/json")
                .body(Body::from(payload.clone()))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::UNAUTHORIZED);

    // 4. Valid ES256K signature + matching lxm -> 200 OK `{}`
    let valid_jwt = sign_es256k_jwt(
        &signing_key,
        viewer_did,
        "did:web:fyc.example.com",
        Some("app.bsky.feed.sendInteractions"),
        now + 300,
    );
    let resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/xrpc/app.bsky.feed.sendInteractions")
                .header(AUTHORIZATION, format!("Bearer {valid_jwt}"))
                .header(CONTENT_TYPE, "application/json")
                .body(Body::from(payload))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let bytes = resp.into_body().collect().await.unwrap().to_bytes();
    assert_eq!(
        serde_json::from_slice::<serde_json::Value>(&bytes).unwrap(),
        serde_json::json!({})
    );

    // 5. Also verify Legacy mode rejects wrong lxm on sendInteractions and getFeedSkeleton
    let legacy_err = validate_service_jwt_for_lxm(
        &format!("Bearer {wrong_lxm}"),
        Some("did:web:fyc.example.com"),
        Some("app.bsky.feed.sendInteractions"),
        now,
    );
    assert!(legacy_err.is_err());
    let legacy_ok = validate_service_jwt_for_lxm(
        &format!("Bearer {valid_jwt}"),
        Some("did:web:fyc.example.com"),
        Some("app.bsky.feed.sendInteractions"),
        now,
    );
    assert_eq!(legacy_ok.unwrap().as_str(), viewer_did);
}

#[tokio::test]
async fn test_send_interactions_viewport_seen_dedup_request_less_dos_and_telemetry() {
    let interner = Arc::new(StringInterner::new());
    let graph = Arc::new(GraphStore::new());

    let viewer_did = "did:plc:viewport_viewer";
    let viewer_id = interner.intern(viewer_did);
    let author = interner.intern("did:plc:vp_author");

    let p1_uri = "at://did:plc:vp_author/app.bsky.feed.post/p1";
    let p2_uri = "at://did:plc:vp_author/app.bsky.feed.post/p2";
    let p3_uri = "at://did:plc:vp_author/app.bsky.feed.post/p3";
    let p1 = interner.intern(p1_uri);
    let p2 = interner.intern(p2_uri);
    let p3 = interner.intern(p3_uri);

    let now = now_unix_secs();
    for pid in [p1, p2, p3] {
        graph.record_post_meta(pid, author, None, None, now - 300);
    }

    let interner_len_before = interner.len();
    let recommender = Arc::new(Recommender::new(Arc::clone(&interner), Arc::clone(&graph)));

    // 1. Unknown attacker URIs must NEVER be interned (DoS protection)
    let dos_batch = vec![
        FeedInteractionItem {
            item: Some(CompactString::new(
                "at://did:plc:attacker/app.bsky.feed.post/garbage_1",
            )),
            event: Some(CompactString::new("app.bsky.feed.defs#interactionSeen")),
            ..Default::default()
        },
        FeedInteractionItem {
            item: Some(CompactString::new(
                "at://did:plc:attacker/app.bsky.feed.post/garbage_2",
            )),
            event: Some(CompactString::new("app.bsky.feed.defs#requestLess")),
            ..Default::default()
        },
    ];
    let sum_dos = recommender.apply_client_interactions(viewer_did, &dos_batch, now);
    assert_eq!(sum_dos.received, 2);
    assert_eq!(sum_dos.unknown_items, 2);
    assert_eq!(sum_dos.seen_recorded, 0);
    assert_eq!(sum_dos.request_less_recorded, 0);
    assert_eq!(
        interner.len(),
        interner_len_before,
        "Unknown post URIs in sendInteractions must never be interned"
    );
    // Viewport lease IS active because an `interactionSeen` event arrived
    assert!(recommender
        .impression_store
        .has_active_client_interactions(viewer_id, now));

    // 2. `requestLess` alone for another viewer must NOT activate the viewport lease
    let other_did = "did:plc:request_less_only_viewer";
    let other_id = interner.intern(other_did);
    let rl_only = vec![FeedInteractionItem {
        item: Some(CompactString::new(p3_uri)),
        event: Some(CompactString::new("app.bsky.feed.defs#requestLess")),
        ..Default::default()
    }];
    let sum_rl_only = recommender.apply_client_interactions(other_did, &rl_only, now);
    assert_eq!(sum_rl_only.request_less_recorded, 1);
    assert!(
        !recommender
            .impression_store
            .has_active_client_interactions(other_id, now),
        "requestLess-only clients must keep fallback seen tracking active"
    );

    // 3. Batch containing `interactionSeen` for p1, BOTH `interactionSeen` and `requestLess` for p2,
    //    plus `requestMore` for p3 (should not fatigue p3!)
    let batch = vec![
        FeedInteractionItem {
            item: Some(CompactString::new(p1_uri)),
            event: Some(CompactString::new("app.bsky.feed.defs#interactionSeen")),
            ..Default::default()
        },
        FeedInteractionItem {
            item: Some(CompactString::new(p2_uri)),
            event: Some(CompactString::new("app.bsky.feed.defs#interactionSeen")),
            ..Default::default()
        },
        FeedInteractionItem {
            item: Some(CompactString::new(p2_uri)),
            event: Some(CompactString::new("app.bsky.feed.defs#requestLess")),
            ..Default::default()
        },
        FeedInteractionItem {
            item: Some(CompactString::new(p3_uri)),
            event: Some(CompactString::new("app.bsky.feed.defs#requestMore")),
            ..Default::default()
        },
    ];
    let sum1 = recommender.apply_client_interactions(viewer_did, &batch, now);
    assert_eq!(sum1.received, 4);
    assert_eq!(sum1.seen_recorded, 2);
    assert_eq!(sum1.request_less_recorded, 1);

    // p1 has single-impression floor 0.15
    let p1_mult = recommender
        .impression_store
        .evaluate_compounded_fatigue_penalty(viewer_id, p1, now)
        .unwrap();
    assert!((p1_mult - FATIGUE_MIN_FLOOR).abs() < 1e-6);

    // p2 has requestLess max suppression 0.15^8 (requestLess wins over same-batch interactionSeen)
    let p2_mult = recommender
        .impression_store
        .evaluate_compounded_fatigue_penalty(viewer_id, p2, now)
        .unwrap();
    assert!(
        (p2_mult - FATIGUE_MIN_FLOOR.powi(REQUEST_LESS_IMPRESSION_COUNT.cast_signed())).abs()
            < 1e-9,
        "Expected 0.15^8 for requestLess, got {p2_mult}"
    );

    // p3 received only requestMore -> remains completely unseen (1.0)
    assert!(!recommender
        .impression_store
        .contains_impression(viewer_id, p3));

    // 4. Duplicate `interactionSeen` for p1 within 15s deduplication window does NOT compound!
    let dup_batch = vec![FeedInteractionItem {
        item: Some(CompactString::new(p1_uri)),
        event: Some(CompactString::new("app.bsky.feed.defs#interactionSeen")),
        ..Default::default()
    }];
    let sum_dup = recommender.apply_client_interactions(viewer_did, &dup_batch, now + 10);
    assert_eq!(sum_dup.seen_recorded, 0);
    let p1_mult_after_dup = recommender
        .impression_store
        .evaluate_compounded_fatigue_penalty(viewer_id, p1, now + 10)
        .unwrap();
    // Still count == 1 (base_mult^1), NOT base_mult^2!
    let expected_single = recommender
        .impression_store
        .evaluate_fatigue_penalty(viewer_id, p1, now + 10)
        .unwrap();
    assert!((p1_mult_after_dup - expected_single).abs() < 1e-6);

    // After >15s, a genuine second view increments count -> compounded 0.15^2
    let sum_second = recommender.apply_client_interactions(
        viewer_did,
        &dup_batch,
        now + CLIENT_SEEN_DEDUP_WINDOW_SECS + 5,
    );
    assert_eq!(sum_second.seen_recorded, 1);
    let p1_mult_second = recommender
        .impression_store
        .evaluate_compounded_fatigue_penalty(viewer_id, p1, now + CLIENT_SEEN_DEDUP_WINDOW_SECS + 5)
        .unwrap();
    assert!((p1_mult_second - FATIGUE_MIN_FLOOR.powi(2)).abs() < 1e-6);

    // 5. Oversized batch (> MAX_SEND_INTERACTIONS_BATCH = 200) is capped at 200
    let huge_batch: Vec<FeedInteractionItem> = (0..350)
        .map(|_| FeedInteractionItem {
            item: Some(CompactString::new(p3_uri)),
            event: Some(CompactString::new("app.bsky.feed.defs#requestMore")),
            ..Default::default()
        })
        .collect();
    let sum_huge = recommender.apply_client_interactions(viewer_did, &huge_batch, now + 30);
    assert_eq!(sum_huge.received, MAX_SEND_INTERACTIONS_BATCH);

    // 6. Verify /api/telemetry surfaces client interaction counters cleanly
    let state = AppState::new(recommender, "did:web:fyc.example.com", "fyc.example.com");
    let app = create_xrpc_router(state);
    let tele_resp = app
        .oneshot(
            Request::builder()
                .uri("/api/telemetry")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(tele_resp.status(), StatusCode::OK);
    let tele_bytes = tele_resp.into_body().collect().await.unwrap().to_bytes();
    let tele: TelemetryResponse = serde_json::from_slice(&tele_bytes).unwrap();
    assert_eq!(tele.impression_store.client_interaction_active_viewers, 1);
    assert!(tele.impression_store.client_interactions_received >= 208);
    assert_eq!(tele.impression_store.client_seen_recorded, 3);
    assert_eq!(tele.impression_store.client_request_less_recorded, 2);
}

// ---------------------------------------------------------------------------
// 4. Hybrid getFeedSkeleton Mode (Live Lease vs Fallback Home-Click Protection)
// ---------------------------------------------------------------------------

#[tokio::test]
async fn test_hybrid_get_feed_skeleton_live_lease_and_fallback_home_click_protection() {
    let interner = Arc::new(StringInterner::new());
    let graph = Arc::new(GraphStore::new());
    let now = now_unix_secs();

    let live_did = "did:plc:live_lease_viewer";
    let fallback_did = "did:plc:fallback_viewer";
    let live_uid = interner.intern(live_did);
    let fallback_uid = interner.intern(fallback_did);
    let followed = interner.intern("did:plc:prolific_curator");

    graph.record_follow(live_uid, followed);
    graph.record_follow(fallback_uid, followed);

    // Create 45 distinct posts by distinct authors so we have 2 full pages (30 + 15)
    let mut post_uris = Vec::new();
    for i in 0..45u64 {
        let auth = interner.intern(&format!("did:plc:hybrid_auth_{i}"));
        let uri = format!("at://did:plc:hybrid_auth_{i}/app.bsky.feed.post/p_{i}");
        let pid = interner.intern(&uri);
        graph.record_post_meta(pid, auth, None, None, now - 120 - i);
        graph.record_interaction(followed, pid, SignalType::Like, now - 100 - i);
        post_uris.push((pid, uri));
    }

    let recommender = Arc::new(Recommender::new(Arc::clone(&interner), Arc::clone(&graph)));
    let state = AppState::new(
        Arc::clone(&recommender),
        "did:web:fyc.example.com",
        "fyc.example.com",
    );
    let app = create_xrpc_router(state);

    // --- PART A: Fallback client (NO sendInteractions lease) ---
    let fb_jwt = make_unsigned_jwt(
        fallback_did,
        "did:web:fyc.example.com",
        Some("app.bsky.feed.getFeedSkeleton"),
        now + 300,
    );

    // Page 1 (limit=30): records ONLY top FALLBACK_PAGE1_IMPRESSION_CAP (12) posts!
    let resp1 = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/xrpc/app.bsky.feed.getFeedSkeleton?feed=at://did:web:fyc.example.com/app.bsky.feed.generator/fyc&limit=30&min_likes=1")
                .header(AUTHORIZATION, format!("Bearer {fb_jwt}"))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp1.status(), StatusCode::OK);
    let skel1: FeedSkeletonResponse =
        serde_json::from_slice(&resp1.into_body().collect().await.unwrap().to_bytes()).unwrap();
    assert_eq!(skel1.feed.len(), 30);
    assert!(skel1.cursor.is_some());
    assert_eq!(
        recommender.impression_store.get_viewer_impression_count(fallback_uid),
        FALLBACK_PAGE1_IMPRESSION_CAP,
        "Fallback Page 1 must cap recorded impressions at top {FALLBACK_PAGE1_IMPRESSION_CAP} above-the-fold items"
    );

    // Page 2 (cursor present) immediately after Page 1 records the full Page-2 slice (12 + 15 = 27)!
    let cursor1 = skel1.cursor.as_deref().unwrap();
    let resp2 = app
        .clone()
        .oneshot(
            Request::builder()
                .uri(format!("/xrpc/app.bsky.feed.getFeedSkeleton?feed=at://did:web:fyc.example.com/app.bsky.feed.generator/fyc&limit=30&min_likes=1&cursor={cursor1}"))
                .header(AUTHORIZATION, format!("Bearer {fb_jwt}"))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp2.status(), StatusCode::OK);
    let skel2: FeedSkeletonResponse =
        serde_json::from_slice(&resp2.into_body().collect().await.unwrap().to_bytes()).unwrap();
    assert_eq!(skel2.feed.len(), 15);
    assert_eq!(
        recommender
            .impression_store
            .get_viewer_impression_count(fallback_uid),
        FALLBACK_PAGE1_IMPRESSION_CAP + 15,
        "Page 2+ must record the full served page normally"
    );

    // Rapid Home clicks (5 refreshes immediately within 60s cooldown) must NOT burn more posts!
    for _ in 0..5 {
        let r = app
            .clone()
            .oneshot(
                Request::builder()
                    .uri("/xrpc/app.bsky.feed.getFeedSkeleton?feed=at://did:web:fyc.example.com/app.bsky.feed.generator/fyc&limit=30&min_likes=1")
                    .header(AUTHORIZATION, format!("Bearer {fb_jwt}"))
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(r.status(), StatusCode::OK);
    }
    assert_eq!(
        recommender
            .impression_store
            .get_viewer_impression_count(fallback_uid),
        FALLBACK_PAGE1_IMPRESSION_CAP + 15,
        "Rapid Home clicks within 60s cooldown must not record additional Page-1 impressions"
    );

    // --- PART B: Live viewport client (ACTIVE sendInteractions lease) ---
    recommender
        .impression_store
        .record_client_interaction_heartbeat(live_uid, now);
    let live_jwt = make_unsigned_jwt(
        live_did,
        "did:web:fyc.example.com",
        Some("app.bsky.feed.getFeedSkeleton"),
        now + 300,
    );

    // Page 1 fetch records ZERO eager impressions, yet keeps pagination session active for Page 2!
    let lresp1 = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/xrpc/app.bsky.feed.getFeedSkeleton?feed=at://did:web:fyc.example.com/app.bsky.feed.generator/fyc&limit=30&min_likes=1")
                .header(AUTHORIZATION, format!("Bearer {live_jwt}"))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(lresp1.status(), StatusCode::OK);
    let lskel1: FeedSkeletonResponse =
        serde_json::from_slice(&lresp1.into_body().collect().await.unwrap().to_bytes()).unwrap();
    assert_eq!(lskel1.feed.len(), 30);
    assert_eq!(
        recommender
            .impression_store
            .get_viewer_impression_count(live_uid),
        0,
        "Active sendInteractions lease must skip eager getFeedSkeleton recording"
    );

    // Scrolling to Page 2 returns the disjoint remaining 15 posts cleanly!
    let lcursor = lskel1.cursor.as_deref().unwrap();
    let lresp2 = app
        .clone()
        .oneshot(
            Request::builder()
                .uri(format!("/xrpc/app.bsky.feed.getFeedSkeleton?feed=at://did:web:fyc.example.com/app.bsky.feed.generator/fyc&limit=30&min_likes=1&cursor={lcursor}"))
                .header(AUTHORIZATION, format!("Bearer {live_jwt}"))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(lresp2.status(), StatusCode::OK);
    let lskel2: FeedSkeletonResponse =
        serde_json::from_slice(&lresp2.into_body().collect().await.unwrap().to_bytes()).unwrap();
    assert_eq!(lskel2.feed.len(), 15);
    let page1_uris: ahash::AHashSet<&str> = lskel1.feed.iter().map(|i| i.post.as_str()).collect();
    for item in &lskel2.feed {
        assert!(
            !page1_uris.contains(item.post.as_str()),
            "Page 2 must be strictly disjoint from Page 1 under active sendInteractions lease"
        );
    }

    // Now client sends `interactionSeen` for ONLY the first 3 posts actually viewed in viewport
    let send_jwt = make_unsigned_jwt(
        live_did,
        "did:web:fyc.example.com",
        Some("app.bsky.feed.sendInteractions"),
        now + 300,
    );
    let seen_body = serde_json::json!({
        "interactions": lskel1.feed.iter().take(3).map(|i| serde_json::json!({
            "item": i.post,
            "event": "app.bsky.feed.defs#interactionSeen",
            "viewContext": "feed"
        })).collect::<Vec<_>>()
    });
    let sresp = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/xrpc/app.bsky.feed.sendInteractions")
                .header(AUTHORIZATION, format!("Bearer {send_jwt}"))
                .header(CONTENT_TYPE, "application/json")
                .body(Body::from(seen_body.to_string()))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(sresp.status(), StatusCode::OK);
    assert_eq!(
        recommender
            .impression_store
            .get_viewer_impression_count(live_uid),
        3,
        "Only the 3 viewport-viewed posts should be recorded as seen"
    );

    // Lease expiration falls back cleanly to Page-1 fallback mode
    let expired_time = now + CLIENT_INTERACTION_LEASE_SECS + 10;
    let ids: Vec<u32> = post_uris.iter().take(20).map(|(id, _)| *id).collect();
    let recorded_after_expiry =
        recommender.record_served_impressions_by_did(Some(live_did), &ids, true, expired_time);
    assert_eq!(recorded_after_expiry, FALLBACK_PAGE1_IMPRESSION_CAP);
}

// ---------------------------------------------------------------------------
// 5. Feed Generator Record Construction (`acceptsInteractions: true`)
// ---------------------------------------------------------------------------

#[test]
fn test_build_feed_generator_record_sets_accepts_interactions_true() {
    let without_avatar = build_feed_generator_record(
        "did:web:fyc.mike10010100.com",
        "For Your Consideration",
        "Custom feed",
        "2026-12-02T00:00:00Z",
        None,
    );
    assert_eq!(without_avatar["$type"], "app.bsky.feed.generator");
    assert_eq!(without_avatar["did"], "did:web:fyc.mike10010100.com");
    assert_eq!(without_avatar["acceptsInteractions"], true);
    assert!(without_avatar.get("avatar").is_none());

    let with_avatar = build_feed_generator_record(
        "did:web:fyc.mike10010100.com",
        "For Your Consideration",
        "Custom feed",
        "2026-12-02T00:00:00Z",
        Some(serde_json::json!({ "$type": "blob", "mimeType": "image/png" })),
    );
    assert_eq!(with_avatar["acceptsInteractions"], true);
    assert_eq!(with_avatar["avatar"]["$type"], "blob");
}

// ---------------------------------------------------------------------------
// 6. Dead-String Threshold Compaction & Compaction Gate Serialization
// ---------------------------------------------------------------------------

#[test]
fn test_conditional_compaction_skips_below_threshold_and_preserves_client_leases() {
    let interner = StringInterner::new();
    let graph = GraphStore::new();
    let prefs = UserPreferencesStore::new();
    let impressions = ImpressionStore::default();

    let viewer = interner.intern("did:plc:compact_viewer");
    let author = interner.intern("did:plc:compact_author");
    let p1 = interner.intern("at://did:plc:compact_author/app.bsky.feed.post/1");
    graph.record_post_meta(p1, author, None, None, TEST_EPOCH - 200);
    graph.record_interaction(viewer, p1, SignalType::Like, TEST_EPOCH - 100);
    impressions.record_client_interaction_heartbeat(viewer, TEST_EPOCH);
    impressions.record_client_seen(viewer, &[p1], TEST_EPOCH);

    // 100% live (0 dead strings) -> must skip even with min_dead_strings=1
    assert!(
        compact_memory_stores_if_needed_with_impressions(
            &interner,
            &graph,
            &prefs,
            &impressions,
            15,
            1,
        )
        .is_none(),
        "Compaction must be skipped when dead strings are 0"
    );

    // Add 10 unreferenced dead strings (total 13, dead 10 -> 76% dead)
    for i in 0..10 {
        let _ = interner.intern(&format!("did:plc:dead_garbage_{i}"));
    }

    // Below min_dead_strings (requires 50 dead, only 10 exist) -> still skipped!
    assert!(compact_memory_stores_if_needed_with_impressions(
        &interner,
        &graph,
        &prefs,
        &impressions,
        15,
        50,
    )
    .is_none());

    // Meets both thresholds (76% >= 15% and 10 >= 5) -> compacts cleanly!
    let stats = compact_memory_stores_if_needed_with_impressions(
        &interner,
        &graph,
        &prefs,
        &impressions,
        15,
        5,
    )
    .expect("Compaction must run when both dead-string thresholds are met");
    assert_eq!(stats.strings_before, 13);
    assert_eq!(stats.strings_after, 3);

    // Remapped viewer still retains BOTH their impression AND their active viewport lease!
    let new_viewer = interner.lookup_id("did:plc:compact_viewer").unwrap();
    let new_p1 = interner
        .lookup_id("at://did:plc:compact_author/app.bsky.feed.post/1")
        .unwrap();
    assert!(impressions.has_active_client_interactions(new_viewer, TEST_EPOCH + 10));
    assert!(impressions.contains_impression(new_viewer, new_p1));
}

#[tokio::test]
async fn test_compaction_gate_serializes_jetstream_consumer_worker_cleanly() {
    let interner = Arc::new(StringInterner::new());
    let graph = Arc::new(GraphStore::new());
    let prefs = UserPreferencesStore::new();
    let impressions = ImpressionStore::default();
    let gate = Arc::new(RwLock::new(()));

    // Seed some dead strings so compaction genuinely remaps IDs
    for i in 0..20 {
        let _ = interner.intern(&format!("did:plc:pre_dead_{i}"));
    }
    let live_u = interner.intern("did:plc:live_seed_user");
    let live_p = interner.intern("at://did:plc:live_seed_author/app.bsky.feed.post/seed");
    let live_a = interner.intern("did:plc:live_seed_author");
    graph.record_post_meta(live_p, live_a, None, None, TEST_EPOCH - 500);
    graph.record_interaction(live_u, live_p, SignalType::Like, TEST_EPOCH - 400);

    let ingester = JetstreamIngester::new(
        IngesterConfig::default(),
        Arc::clone(&interner),
        Arc::clone(&graph),
    )
    .with_compaction_gate(Arc::clone(&gate));

    let (tx, rx) = mpsc::channel::<JetstreamEvent>(256);
    let cancel = CancellationToken::new();
    let worker_ingester = ingester.clone();
    let worker_cancel = cancel.clone();
    let worker_handle = tokio::spawn(async move {
        let _ = worker_ingester.run_worker(rx, worker_cancel).await;
    });

    // Acquire the write gate on a blocking thread (mirroring main.rs) so no lock is held across `.await`.
    let (locked_tx, locked_rx) = tokio::sync::oneshot::channel::<()>();
    let (release_tx, release_rx) = tokio::sync::oneshot::channel::<()>();
    let c_gate = Arc::clone(&gate);
    let c_interner = Arc::clone(&interner);
    let c_graph = Arc::clone(&graph);
    let compact_handle = tokio::task::spawn_blocking(move || {
        let _write_guard = c_gate.write();
        let _ = locked_tx.send(());
        let _ = release_rx.blocking_recv();
        let stats = compact_memory_stores_if_needed_with_impressions(
            &c_interner,
            &c_graph,
            &prefs,
            &impressions,
            15,
            5,
        )
        .expect("Compaction should reclaim dead strings");
        assert_eq!(stats.strings_after, 3);
    });

    locked_rx.await.unwrap();
    for i in 0..50u64 {
        tx.send(JetstreamEvent::Interaction {
            user_did: CompactString::new(format!("did:plc:stream_user_{i}")),
            post_uri: CompactString::new(format!(
                "at://did:plc:stream_auth_{i}/app.bsky.feed.post/p_{i}"
            )),
            signal: SignalType::Like,
            timestamp_secs: TEST_EPOCH + i,
        })
        .await
        .unwrap();
    }
    // Yield briefly to verify the consumer worker stays paused behind the write gate
    tokio::time::sleep(Duration::from_millis(25)).await;
    assert_eq!(
        ingester
            .stats()
            .events_processed
            .load(std::sync::atomic::Ordering::Relaxed),
        0,
        "Consumer worker must wait while compaction holds write gate"
    );

    // Let compaction finish and release the write gate
    let _ = release_tx.send(());
    compact_handle.await.unwrap();

    // Drop sender and await worker drain — every queued event must now be applied cleanly
    drop(tx);
    worker_handle.await.unwrap();

    assert_eq!(
        ingester
            .stats()
            .events_processed
            .load(std::sync::atomic::Ordering::Relaxed),
        50
    );
    // Verify BOTH the pre-compaction live user AND all 50 post-compaction streamed interactions are intact!
    let remapped_live_u = interner.lookup_id("did:plc:live_seed_user").unwrap();
    let remapped_live_p = interner
        .lookup_id("at://did:plc:live_seed_author/app.bsky.feed.post/seed")
        .unwrap();
    assert_eq!(graph.get_user_interactions(remapped_live_u).len(), 1);
    assert_eq!(
        graph.get_user_interactions(remapped_live_u)[0].target(),
        remapped_live_p
    );

    for i in 0..50 {
        let uid = interner
            .lookup_id(&format!("did:plc:stream_user_{i}"))
            .expect("Streamed user must be interned after gate release");
        let pid = interner
            .lookup_id(&format!(
                "at://did:plc:stream_auth_{i}/app.bsky.feed.post/p_{i}"
            ))
            .expect("Streamed post must be interned after gate release");
        assert_eq!(graph.get_user_interactions(uid).len(), 1);
        assert_eq!(graph.get_user_interactions(uid)[0].target(), pid);
    }
}
