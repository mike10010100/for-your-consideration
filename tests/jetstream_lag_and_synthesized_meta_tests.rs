#![forbid(unsafe_code)]
#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::cast_precision_loss,
    clippy::result_large_err,
    missing_docs
)]

//! End-to-end behavioral and adversarial tests for:
//! 1. Synthesized vs. authoritative `PostMeta` provenance, fail-closed reply/NSFW filtering,
//!    Snapshot v5 bit-4 round-trip, and compaction preservation.
//! 2. Accurate TID commit timestamp preservation on lagged `app.bsky.feed.post` & Quote replays.
//! 3. `CommitLagDetector` resilience against backdated imports, future-clock outliers, and
//!    normal historical backfill replays.
//! 4. Automatic Jetstream endpoint failover with cursor rewind on sustained commit-time lag
//!    and consecutive connection failures.
//! 5. Targeted `apply_post_meta_replay_cursor` and deduplicated `app.bsky.graph.block` slice URLs.

use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use compact_str::CompactString;
use for_your_consideration::prelude::*;
use futures_util::SinkExt;
use tokio::sync::{mpsc, Mutex};
use tokio::task::JoinSet;
use tokio::time::Instant;
use tokio_tungstenite::tungstenite::handshake::server::{Request, Response};
use tokio_tungstenite::tungstenite::Message;
use tokio_util::sync::CancellationToken;

fn now_secs() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs()
}

/// Encodes a valid 13-character `ATProto` TID from a unix timestamp in seconds and 10-bit clock ID.
fn encode_tid_from_secs(secs: u64, clock_id: u64) -> String {
    const S32_CHAR: &[u8; 32] = b"234567abcdefghijklmnopqrstuvwxyz";
    let micros = secs.saturating_mul(1_000_000);
    let val = (micros << 10) | (clock_id & 0x3ff);
    let mut bytes = [b'2'; 13];
    for (i, slot) in bytes.iter_mut().enumerate() {
        let shift = (12 - i) * 5;
        *slot = S32_CHAR[((val >> shift) & 0x1f) as usize];
    }
    String::from_utf8(bytes.to_vec()).unwrap()
}

// ============================================================================
// 1. Synthesized PostMeta Provenance & Fail-Closed Reply/NSFW Filtering
// ============================================================================

#[test]
fn test_post_meta_size_unchanged_and_provenance_semantics() {
    // Adding `is_synthesized: bool` fits in existing padding with zero RAM overhead.
    assert_eq!(std::mem::size_of::<PostMeta>(), 32);

    let auth_root = PostMeta::new(10, None, None, 1_750_000_000);
    assert!(auth_root.is_root());
    assert!(!auth_root.is_reply());
    assert!(auth_root.is_authoritative());
    assert!(!auth_root.is_synthesized());

    let auth_reply = PostMeta::new(10, Some(99), Some(99), 1_750_000_000);
    assert!(!auth_reply.is_root());
    assert!(auth_reply.is_reply());

    let synth = PostMeta::synthesized(10, 1_750_000_000);
    assert!(synth.is_synthesized());
    assert!(!synth.is_authoritative());
    assert!(!synth.is_reply());
    assert!(!synth.is_nsfw());
}

#[test]
fn test_synthesized_recent_post_fails_closed_for_replies_and_nsfw_until_authoritative() {
    let now = now_secs();
    let interner = Arc::new(StringInterner::new());
    let graph = Arc::new(GraphStore::new());

    let viewer = interner.intern("did:plc:viewer_failclosed");
    let twin = interner.intern("did:plc:twin_failclosed");
    let seed_author = interner.intern("did:plc:seed_author");

    // Establish Tier 1 taste twin overlap (>= 10 liked seeds).
    for i in 0..12u64 {
        let seed_uri = format!(
            "at://did:plc:seed_author/app.bsky.feed.post/{}",
            encode_tid_from_secs(now - 3600 - i, i)
        );
        let sp = interner.intern(&seed_uri);
        graph.record_post_meta(sp, seed_author, None, None, now - 3600 - i);
        graph.record_interaction(viewer, sp, SignalType::Like, now - 1800);
        graph.record_interaction(twin, sp, SignalType::Like, now - 1800);
    }

    // Candidate A: authoritative root post (recent)
    let auth_root_rkey = encode_tid_from_secs(now - 300, 1);
    let auth_root_uri = format!("at://did:plc:auth_root/app.bsky.feed.post/{auth_root_rkey}");
    apply_event_to_graph(
        &JetstreamEvent::PostMeta {
            post_uri: CompactString::new(&auth_root_uri),
            author_did: CompactString::new("did:plc:auth_root"),
            root_uri: None,
            parent_uri: None,
            created_at_secs: now - 300,
            is_nsfw: false,
        },
        &interner,
        &graph,
    );

    // Candidate B: recent post whose Like arrived before app.bsky.feed.post (synthesized!)
    let recent_synth_rkey = encode_tid_from_secs(now - 240, 2);
    let recent_synth_uri =
        format!("at://did:plc:recent_synth/app.bsky.feed.post/{recent_synth_rkey}");

    // Candidate C: ancient (>7d old) evergreen orphan post (synthesized!)
    let ancient_synth_rkey = encode_tid_from_secs(now - (10 * 86_400), 3);
    let ancient_synth_uri =
        format!("at://did:plc:ancient_synth/app.bsky.feed.post/{ancient_synth_rkey}");

    // Ingest likes from twin + 3 additional curators to satisfy engagement floor.
    let curators = [
        "did:plc:twin_failclosed",
        "did:plc:extra_c1",
        "did:plc:extra_c2",
        "did:plc:extra_c3",
    ];
    for uri in [&auth_root_uri, &recent_synth_uri, &ancient_synth_uri] {
        for curator in curators {
            apply_event_to_graph(
                &JetstreamEvent::Interaction {
                    user_did: CompactString::new(curator),
                    post_uri: CompactString::new(uri),
                    signal: SignalType::Like,
                    timestamp_secs: now - 60,
                },
                &interner,
                &graph,
            );
        }
    }

    // Verify metadata provenance: auth_root stays authoritative (interactions did not overwrite it),
    // while recent_synth and ancient_synth are marked synthesized.
    let auth_root_pid = interner.lookup_id(&auth_root_uri).unwrap();
    let recent_synth_pid = interner.lookup_id(&recent_synth_uri).unwrap();
    let ancient_synth_pid = interner.lookup_id(&ancient_synth_uri).unwrap();
    assert!(graph
        .get_post_meta(auth_root_pid)
        .unwrap()
        .is_authoritative());
    assert!(graph
        .get_post_meta(recent_synth_pid)
        .unwrap()
        .is_synthesized());
    assert!(graph
        .get_post_meta(ancient_synth_pid)
        .unwrap()
        .is_synthesized());

    let recommender = Recommender::new(Arc::clone(&interner), Arc::clone(&graph));

    // 1. Default dials (include_replies = false, no_nsfw = false):
    //    - auth_root: INCLUDED
    //    - recent_synth: EXCLUDED (fail closed within 7d window!)
    //    - ancient_synth: INCLUDED (older than 7d window, preserves evergreen orphan behavior)
    let root_only_dials = RecommendationDials {
        include_replies: false,
        no_nsfw: false,
        min_likes: 3,
        limit: 50,
        ..Default::default()
    };
    let live_rec = recommender
        .recommend_at(Some("did:plc:viewer_failclosed"), &root_only_dials, now)
        .unwrap();
    let live_uris: Vec<&str> = live_rec.posts.iter().map(|p| p.uri.as_str()).collect();
    assert!(live_uris.contains(&auth_root_uri.as_str()));
    assert!(
        !live_uris.contains(&recent_synth_uri.as_str()),
        "Recent synthesized post must fail closed when include_replies = false"
    );
    assert!(live_uris.contains(&ancient_synth_uri.as_str()));

    // Preview endpoint must enforce the exact same fail-closed invariant.
    let preview = recommender
        .recommend_preview_at(Some("did:plc:viewer_failclosed"), &root_only_dials, now)
        .unwrap();
    let preview_uris: Vec<&str> = preview.items.iter().map(|p| p.uri.as_str()).collect();
    assert!(preview_uris.contains(&auth_root_uri.as_str()));
    assert!(!preview_uris.contains(&recent_synth_uri.as_str()));

    // Tier 3 velocity pool must also exclude recent_synth when include_replies = false.
    let tier3 = recommender.traverse_tier3(&root_only_dials, now);
    let tier3_uris: Vec<&str> = tier3.iter().map(|p| p.uri.as_str()).collect();
    assert!(tier3_uris.contains(&auth_root_uri.as_str()));
    assert!(!tier3_uris.contains(&recent_synth_uri.as_str()));

    // 2. include_replies = true, no_nsfw = false -> recent_synth IS allowed.
    let all_dials = RecommendationDials {
        include_replies: true,
        no_nsfw: false,
        min_likes: 3,
        limit: 50,
        ..Default::default()
    };
    let all_preview = recommender
        .recommend_preview_at(Some("did:plc:viewer_failclosed"), &all_dials, now)
        .unwrap();
    assert!(all_preview
        .items
        .iter()
        .any(|p| p.uri.as_str() == recent_synth_uri));

    // 3. include_replies = true, no_nsfw = true -> BOTH recent_synth AND ancient_synth fail closed!
    let safe_dials = RecommendationDials {
        include_replies: true,
        no_nsfw: true,
        min_likes: 3,
        limit: 50,
        ..Default::default()
    };
    let safe_preview = recommender
        .recommend_preview_at(Some("did:plc:viewer_failclosed"), &safe_dials, now)
        .unwrap();
    let safe_uris: Vec<&str> = safe_preview.items.iter().map(|p| p.uri.as_str()).collect();
    assert!(safe_uris.contains(&auth_root_uri.as_str()));
    assert!(
        !safe_uris.contains(&recent_synth_uri.as_str()),
        "Synthesized post must fail closed under no_nsfw = true"
    );
    assert!(
        !safe_uris.contains(&ancient_synth_uri.as_str()),
        "Even ancient synthesized post must fail closed under no_nsfw = true"
    );

    // 4. Authoritative PostMeta later arrives for recent_synth proving it is a safe root post ->
    //    immediately upgraded and eligible for root-only + no_nsfw feeds!
    apply_event_to_graph(
        &JetstreamEvent::PostMeta {
            post_uri: CompactString::new(&recent_synth_uri),
            author_did: CompactString::new("did:plc:recent_synth"),
            root_uri: None,
            parent_uri: None,
            created_at_secs: now - 240,
            is_nsfw: false,
        },
        &interner,
        &graph,
    );
    assert!(graph
        .get_post_meta(recent_synth_pid)
        .unwrap()
        .is_authoritative());

    // Subsequent interactions must never downgrade authoritative PostMeta back to synthesized.
    apply_event_to_graph(
        &JetstreamEvent::Interaction {
            user_did: CompactString::new("did:plc:extra_c4"),
            post_uri: CompactString::new(&recent_synth_uri),
            signal: SignalType::Like,
            timestamp_secs: now - 10,
        },
        &interner,
        &graph,
    );
    assert!(graph
        .get_post_meta(recent_synth_pid)
        .unwrap()
        .is_authoritative());

    let upgraded_preview = recommender
        .recommend_preview_at(Some("did:plc:viewer_failclosed"), &root_only_dials, now)
        .unwrap();
    assert!(
        upgraded_preview
            .items
            .iter()
            .any(|p| p.uri.as_str() == recent_synth_uri),
        "Once authoritative root PostMeta arrives, post must appear in root-only feed"
    );
}

#[test]
fn test_snapshot_v5_and_compaction_preserve_is_synthesized_flag() {
    let now = now_secs();
    let interner = StringInterner::new();
    let graph = GraphStore::new();
    let prefs = UserPreferencesStore::new();
    let impressions = ImpressionStore::default();

    let auth_uri = format!(
        "at://did:plc:a1/app.bsky.feed.post/{}",
        encode_tid_from_secs(now - 100, 1)
    );
    let synth_uri = format!(
        "at://did:plc:a2/app.bsky.feed.post/{}",
        encode_tid_from_secs(now - 90, 2)
    );

    let auth_pid = interner.intern(&auth_uri);
    let auth_aid = interner.intern("did:plc:a1");
    graph.record_post_meta_with_nsfw(auth_pid, auth_aid, None, None, now - 100, true);
    graph.record_post_topic(auth_pid, TopicCategory::Tech);

    let synth_pid = interner.intern(&synth_uri);
    let synth_aid = interner.intern("did:plc:a2");
    graph.record_synthesized_post_meta(synth_pid, synth_aid, now - 90);

    let liker = interner.intern("did:plc:liker");
    graph.record_interaction(liker, auth_pid, SignalType::Like, now - 50);
    graph.record_interaction(liker, synth_pid, SignalType::Like, now - 40);

    // Save & reload Snapshot v5
    let path = std::env::temp_dir().join(format!(
        "fyc_synth_flag_snap_{}_{}.bin",
        std::process::id(),
        now
    ));
    save_snapshot_with_impressions(
        &path,
        &interner,
        &graph,
        &prefs,
        &impressions,
        now * 1_000_000,
    )
    .unwrap();

    let interner2 = StringInterner::new();
    let graph2 = GraphStore::new();
    let prefs2 = UserPreferencesStore::new();
    let impressions2 = ImpressionStore::default();
    load_snapshot_with_impressions(&path, &interner2, &graph2, &prefs2, &impressions2).unwrap();
    let _ = std::fs::remove_file(&path);

    let a_meta = graph2
        .get_post_meta(interner2.lookup_id(&auth_uri).unwrap())
        .unwrap();
    assert!(a_meta.is_authoritative());
    assert!(a_meta.is_nsfw());
    assert_eq!(
        graph2.get_post_topic(interner2.lookup_id(&auth_uri).unwrap()),
        Some(TopicCategory::Tech)
    );

    let s_meta = graph2
        .get_post_meta(interner2.lookup_id(&synth_uri).unwrap())
        .unwrap();
    assert!(s_meta.is_synthesized());
    assert!(!s_meta.is_nsfw());

    // Compaction must also preserve `is_synthesized` and `is_nsfw`.
    let _dead = interner2.intern("did:plc:unused_string_to_compact");
    compact_memory_stores_with_impressions(&interner2, &graph2, &prefs2, &impressions2);

    let a_after = graph2
        .get_post_meta(interner2.lookup_id(&auth_uri).unwrap())
        .unwrap();
    assert!(a_after.is_authoritative());
    assert!(a_after.is_nsfw());

    let s_after = graph2
        .get_post_meta(interner2.lookup_id(&synth_uri).unwrap())
        .unwrap();
    assert!(
        s_after.is_synthesized(),
        "is_synthesized must be preserved across memory compaction"
    );
}

// ============================================================================
// 2. Accurate TID Timestamps on Lagged Post & Quote Replays
// ============================================================================

#[test]
fn test_lagged_post_replay_uses_tid_timestamp_instead_of_wall_clock_time_us() {
    let now = now_secs();
    let actual_post_secs = now - 9 * 3600; // 9 hours ago
    let rkey = encode_tid_from_secs(actual_post_secs, 7);
    assert_eq!(decode_tid_timestamp_secs(&rkey), Some(actual_post_secs));

    let lagged_frame = serde_json::json!({
        "did": "did:plc:lagged_author",
        "time_us": now * 1_000_000, // Jetstream stamped current wall-clock time!
        "kind": "commit",
        "commit": {
            "operation": "create",
            "collection": "app.bsky.feed.post",
            "rkey": rkey,
            "record": {
                "$type": "app.bsky.feed.post",
                "text": "Lag test quote post",
                "embed": {
                    "$type": "app.bsky.embed.record",
                    "record": {
                        "uri": "at://did:plc:quoted/app.bsky.feed.post/3kquoted"
                    }
                }
            }
        }
    })
    .to_string();

    let (events, time_us, tid_secs) = parse_jetstream_frame_with_meta(&lagged_frame).unwrap();
    assert_eq!(time_us, now * 1_000_000);
    assert_eq!(tid_secs, Some(actual_post_secs));
    assert_eq!(events.len(), 2);

    match &events[0] {
        JetstreamEvent::PostMeta {
            created_at_secs, ..
        } => {
            assert_eq!(
                *created_at_secs, actual_post_secs,
                "PostMeta must record actual TID creation time, not lagged Jetstream time_us"
            );
        }
        other => panic!("Expected PostMeta, got {other:?}"),
    }

    match &events[1] {
        JetstreamEvent::Interaction {
            signal,
            timestamp_secs,
            ..
        } => {
            assert_eq!(*signal, SignalType::Quote);
            assert_eq!(
                *timestamp_secs, actual_post_secs,
                "Quote interaction must also use actual TID creation time"
            );
        }
        other => panic!("Expected Quote Interaction, got {other:?}"),
    }

    // Future bogus TID (> fallback_secs + 3600) must fall back to fallback_secs.
    let future_rkey = encode_tid_from_secs(now + 7200, 1);
    let future_frame = serde_json::json!({
        "did": "did:plc:future_author",
        "time_us": now * 1_000_000,
        "kind": "commit",
        "commit": {
            "operation": "create",
            "collection": "app.bsky.feed.post",
            "rkey": future_rkey,
            "record": { "$type": "app.bsky.feed.post", "text": "Future clock" }
        }
    })
    .to_string();
    let (f_events, _, _) = parse_jetstream_frame_with_meta(&future_frame).unwrap();
    match &f_events[0] {
        JetstreamEvent::PostMeta {
            created_at_secs, ..
        } => assert_eq!(*created_at_secs, now),
        other => panic!("Expected PostMeta, got {other:?}"),
    }
}

// ============================================================================
// 3. CommitLagDetector Unit & Adversarial Matrix
// ============================================================================

#[test]
fn test_commit_lag_detector_backfill_and_backdated_import_immunity_vs_real_lag() {
    let now = now_secs();
    let t0 = Instant::now();

    // A. Historical backfill replay on a healthy host:
    //    frame.time_us = 8h ago, commit TID = 8h ago -> skew ≈ 0 -> NEVER fails over!
    let mut backfill_det = CommitLagDetector::new(120, Duration::from_secs(10), 10);
    let replay_ts = now - 8 * 3600;
    for i in 0..20u64 {
        let eval = backfill_det
            .observe(
                (replay_ts + i) * 1_000_000,
                replay_ts + i - 1,
                now,
                t0 + Duration::from_secs(i),
            )
            .unwrap();
        assert_eq!(eval.p10_skew_secs, 1);
        assert!(
            !eval.should_failover,
            "Healthy historical replay must never trigger lag failover"
        );
    }

    // B. Backdated import burst: 80% of commits are 2 years old, 20% are live -> p10_skew ≈ 1 -> NO failover!
    let mut import_det = CommitLagDetector::new(120, Duration::from_secs(5), 10);
    for i in 0..20u64 {
        let commit_ts = if i % 5 == 0 {
            now - 1 // 20% live
        } else {
            now - 2 * 365 * 86_400 // 80% backdated imports
        };
        let eval = import_det
            .observe(now * 1_000_000, commit_ts, now, t0 + Duration::from_secs(i))
            .unwrap();
        assert!(
            !eval.should_failover,
            "Backdated import burst must not trigger false failover"
        );
    }

    // C. Real upstream Jetstream lag (like us-west): time_us = now, commits = now - 8h
    //    even with 1 rogue future-clock outlier (now - 10s), p10_skew ≈ 8h and representative ≈ now - 8h!
    let mut lag_det = CommitLagDetector::new(120, Duration::from_secs(10), 10);
    let lagged_ts = now - 8 * 3600;
    for i in 0..10u64 {
        let commit_ts = if i == 5 { now - 10 } else { lagged_ts + i };
        let eval = lag_det
            .observe(now * 1_000_000, commit_ts, now, t0)
            .unwrap();
        // Sustain duration hasn't elapsed yet at t0.
        assert!(!eval.should_failover);
    }
    // 11 seconds later, still lagging -> should_failover flips to true!
    let trigger = lag_det
        .observe(
            now * 1_000_000,
            lagged_ts + 11,
            now,
            t0 + Duration::from_secs(11),
        )
        .unwrap();
    assert!(trigger.should_failover);
    assert!(trigger.p10_skew_secs >= 8 * 3600 - 30);
    assert!(
        trigger.representative_commit_secs <= lagged_ts + 20,
        "90th-percentile commit must resist single rogue future-clock outlier"
    );

    // Rewind cursor calculation: subtracts 60s overlap and clamps to max_rewind_secs (12h).
    let rewind =
        compute_failover_rewind_cursor_us(lagged_ts, now, MAX_FAILOVER_REWIND_SECS).unwrap();
    assert_eq!(
        rewind,
        (lagged_ts - FAILOVER_REWIND_OVERLAP_SECS) * 1_000_000
    );

    let very_old = now - 30 * 3600;
    let clamped =
        compute_failover_rewind_cursor_us(very_old, now, MAX_FAILOVER_REWIND_SECS).unwrap();
    assert_eq!(clamped, (now - MAX_FAILOVER_REWIND_SECS) * 1_000_000);
    assert!(compute_failover_rewind_cursor_us(0, now, MAX_FAILOVER_REWIND_SECS).is_none());
}

// ============================================================================
// 4. Real E2E WebSocket Commit-Lag Failover + Cursor Rewind + Error Rotation
// ============================================================================

struct InspectableMockJetstream {
    addr: std::net::SocketAddr,
    observed_uris: Arc<Mutex<Vec<String>>>,
    event_tx: mpsc::Sender<String>,
    shutdown_tx: tokio::sync::watch::Sender<bool>,
}

impl InspectableMockJetstream {
    async fn start() -> Self {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let (event_tx, event_rx) = mpsc::channel::<String>(256);
        let (shutdown_tx, mut shutdown_rx) = tokio::sync::watch::channel(false);
        let shared_rx = Arc::new(Mutex::new(event_rx));
        let observed_uris = Arc::new(Mutex::new(Vec::<String>::new()));
        let uris_clone = Arc::clone(&observed_uris);

        tokio::spawn(async move {
            loop {
                tokio::select! {
                    _ = shutdown_rx.changed() => {
                        if *shutdown_rx.borrow() {
                            break;
                        }
                    }
                    accept_res = listener.accept() => {
                        if let Ok((stream, _)) = accept_res {
                            let rx = Arc::clone(&shared_rx);
                            let mut shut = shutdown_rx.clone();
                            let uris = Arc::clone(&uris_clone);
                            tokio::spawn(async move {
                                let captured = Arc::new(Mutex::new(String::new()));
                                let cap_cb = Arc::clone(&captured);
                                let cb = move |req: &Request, resp: Response| {
                                    if let Ok(mut g) = cap_cb.try_lock() {
                                        *g = req.uri().to_string();
                                    }
                                    Ok(resp)
                                };
                                if let Ok(mut ws) = tokio_tungstenite::accept_hdr_async(stream, cb).await {
                                    let uri_str = captured.lock().await.clone();
                                    uris.lock().await.push(uri_str);
                                    loop {
                                        tokio::select! {
                                            _ = shut.changed() => {
                                                if *shut.borrow() {
                                                    let _ = ws.close(None).await;
                                                    break;
                                                }
                                            }
                                            msg = async {
                                                let mut guard = rx.lock().await;
                                                guard.recv().await
                                            } => {
                                                match msg {
                                                    Some(json) => {
                                                        if ws.send(Message::Text(json.into())).await.is_err() {
                                                            break;
                                                        }
                                                    }
                                                    None => break,
                                                }
                                            }
                                        }
                                    }
                                }
                            });
                        }
                    }
                }
            }
        });

        Self {
            addr,
            observed_uris,
            event_tx,
            shutdown_tx,
        }
    }

    fn ws_url(&self) -> String {
        format!("ws://{}/subscribe", self.addr)
    }

    async fn send_post_json(&self, did: &str, rkey: &str, time_us: u64, reply_to: Option<&str>) {
        let mut record = serde_json::json!({
            "$type": "app.bsky.feed.post",
            "text": "Failover integration test post"
        });
        if let Some(parent_uri) = reply_to {
            record["reply"] = serde_json::json!({
                "root": { "uri": parent_uri },
                "parent": { "uri": parent_uri }
            });
        }
        let payload = serde_json::json!({
            "did": did,
            "time_us": time_us,
            "kind": "commit",
            "commit": {
                "collection": "app.bsky.feed.post",
                "rkey": rkey,
                "operation": "create",
                "record": record
            }
        });
        let _ = self.event_tx.send(payload.to_string()).await;
    }

    fn shutdown(&self) {
        let _ = self.shutdown_tx.send(true);
    }
}

#[tokio::test]
async fn test_e2e_commit_lag_automatic_failover_with_cursor_rewind() {
    let lagging_ep = InspectableMockJetstream::start().await;
    let healthy_ep = InspectableMockJetstream::start().await;

    let now = now_secs();
    let lagged_commit_secs = now - 4 * 3600; // 4 hours behind wall clock!

    let interner = Arc::new(StringInterner::new());
    let graph = Arc::new(GraphStore::new());

    let config = IngesterConfig::default()
        .with_endpoints(vec![
            CompactString::new(lagging_ep.ws_url()),
            CompactString::new(healthy_ep.ws_url()),
        ])
        .with_collections(vec![CompactString::new("app.bsky.feed.post")])
        .with_parallel_slicing(false)
        .with_commit_lag_failover(60, Duration::from_millis(80), 8)
        .with_backoff(Duration::from_millis(100), Duration::from_millis(200));

    let ingester = JetstreamIngester::new(config, Arc::clone(&interner), Arc::clone(&graph));
    let tracker = IngestionTracker::new(Arc::clone(ingester.stats()));
    let cancel = CancellationToken::new();
    let mut join_set = JoinSet::new();
    ingester.start_pipeline(&mut join_set, cancel.clone());

    // Wait for slice 0 to connect to lagging_ep
    for _ in 0..40 {
        if !lagging_ep.observed_uris.lock().await.is_empty() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    assert!(
        !lagging_ep.observed_uris.lock().await.is_empty(),
        "Ingester should connect to primary lagging endpoint first"
    );

    // Emit 8 skewed frames at t0, wait 100ms (> 80ms sustain), emit 2 more skewed frames to trigger failover.
    for i in 0..8u64 {
        let rkey = encode_tid_from_secs(lagged_commit_secs + i, i);
        lagging_ep
            .send_post_json("did:plc:lag_author", &rkey, now * 1_000_000, None)
            .await;
    }
    tokio::time::sleep(Duration::from_millis(120)).await;
    for i in 8..11u64 {
        let rkey = encode_tid_from_secs(lagged_commit_secs + i, i);
        lagging_ep
            .send_post_json("did:plc:lag_author", &rkey, now * 1_000_000, None)
            .await;
    }

    // Wait for automatic failover onto healthy_ep
    for _ in 0..60 {
        if !healthy_ep.observed_uris.lock().await.is_empty() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }

    let healthy_uris = healthy_ep.observed_uris.lock().await.clone();
    assert!(
        !healthy_uris.is_empty(),
        "Reader must automatically fail over to healthy peer endpoint on sustained commit lag"
    );
    assert!(
        ingester
            .stats()
            .endpoint_failover_count
            .load(Ordering::Relaxed)
            >= 1,
        "endpoint_failover_count telemetry must record the failover"
    );

    // Verify healthy_ep received a REWOUND cursor (~4 hours ago minus 60s overlap, NOT `now`)!
    let connected_uri = &healthy_uris[0];
    let cursor_str = connected_uri
        .split("cursor=")
        .nth(1)
        .and_then(|rest| rest.split('&').next())
        .expect("Failover connection must carry rewound cursor query param");
    let cursor_us: u64 = cursor_str.parse().unwrap();
    let expected_rewind_secs = lagged_commit_secs - FAILOVER_REWIND_OVERLAP_SECS;
    let cursor_secs = cursor_us / 1_000_000;
    assert!(
        cursor_secs <= expected_rewind_secs + 30 && cursor_secs + 30 >= expected_rewind_secs,
        "Expected rewound cursor near {expected_rewind_secs}s (~4h ago), got {cursor_secs}s (uri: {connected_uri})"
    );

    // Stream live authoritative reply commits from healthy_ep and verify ingestion + live telemetry recovery!
    let parent_uri = "at://did:plc:root_author/app.bsky.feed.post/3kroot0000001";
    let mut live_reply_uri = String::new();
    for i in 0..10u64 {
        let rkey = encode_tid_from_secs(now, 100 + i);
        if i == 0 {
            live_reply_uri = format!("at://did:plc:healthy_author/app.bsky.feed.post/{rkey}");
        }
        healthy_ep
            .send_post_json(
                "did:plc:healthy_author",
                &rkey,
                now * 1_000_000,
                Some(parent_uri),
            )
            .await;
    }

    for _ in 0..40 {
        if interner.lookup_id(&live_reply_uri).is_some() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }

    let reply_pid = interner
        .lookup_id(&live_reply_uri)
        .expect("Authoritative reply from healthy peer must be ingested");
    let reply_meta = graph.get_post_meta(reply_pid).unwrap();
    assert!(reply_meta.is_authoritative());
    assert!(reply_meta.is_reply());

    let vel = tracker.get_velocity_info();
    assert!(
        vel.max_commit_lag_seconds <= 10,
        "After healthy peer recovery, commit lag must drop back to live (got {}s)",
        vel.max_commit_lag_seconds
    );
    assert!(vel.endpoint_failover_count >= 1);

    cancel.cancel();
    while let Some(res) = join_set.join_next().await {
        assert!(res.unwrap().is_ok());
    }
    lagging_ep.shutdown();
    healthy_ep.shutdown();
}

#[tokio::test]
async fn test_e2e_consecutive_connect_failures_rotate_to_healthy_peer() {
    // Bind and immediately drop a TCP listener to obtain an unbound local port.
    let dead_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let dead_addr = dead_listener.local_addr().unwrap();
    drop(dead_listener);

    let healthy_ep = InspectableMockJetstream::start().await;
    let now = now_secs();

    let interner = Arc::new(StringInterner::new());
    let graph = Arc::new(GraphStore::new());

    let config = IngesterConfig::default()
        .with_endpoints(vec![
            CompactString::new(format!("ws://{dead_addr}/subscribe")),
            CompactString::new(healthy_ep.ws_url()),
        ])
        .with_collections(vec![CompactString::new("app.bsky.feed.post")])
        .with_parallel_slicing(false)
        .with_backoff(Duration::from_millis(100), Duration::from_millis(120));

    let ingester = JetstreamIngester::new(config, Arc::clone(&interner), Arc::clone(&graph));
    let cancel = CancellationToken::new();
    let mut join_set = JoinSet::new();
    ingester.start_pipeline(&mut join_set, cancel.clone());

    for _ in 0..60 {
        if !healthy_ep.observed_uris.lock().await.is_empty() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }

    assert!(
        !healthy_ep.observed_uris.lock().await.is_empty(),
        "Slice must rotate to healthy peer after consecutive connection failures"
    );
    assert!(
        ingester
            .stats()
            .endpoint_failover_count
            .load(Ordering::Relaxed)
            >= 1
    );

    let rkey = encode_tid_from_secs(now, 55);
    let expected_uri = format!("at://did:plc:recovered/app.bsky.feed.post/{rkey}");
    healthy_ep
        .send_post_json("did:plc:recovered", &rkey, now * 1_000_000, None)
        .await;

    for _ in 0..40 {
        if interner.lookup_id(&expected_uri).is_some() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    assert!(interner.lookup_id(&expected_uri).is_some());

    cancel.cancel();
    while let Some(res) = join_set.join_next().await {
        assert!(res.unwrap().is_ok());
    }
    healthy_ep.shutdown();
}

// ============================================================================
// 5. Targeted Post-Meta Replay Cursor & Deduplicated Block Slice URL
// ============================================================================

#[tokio::test]
async fn test_targeted_post_meta_replay_cursor_and_no_duplicate_block_query() {
    let ep0 = InspectableMockJetstream::start().await;
    let ep1 = InspectableMockJetstream::start().await;
    let ep2 = InspectableMockJetstream::start().await;
    let ep3 = InspectableMockJetstream::start().await;

    let now = now_secs();
    let live_cursor = now * 1_000_000;
    let post_rewind_cursor = (now - 6 * 3600) * 1_000_000;

    let interner = Arc::new(StringInterner::new());
    let graph = Arc::new(GraphStore::new());

    let config = IngesterConfig::default()
        .with_endpoints(vec![
            CompactString::new(ep0.ws_url()),
            CompactString::new(ep1.ws_url()),
            CompactString::new(ep2.ws_url()),
            CompactString::new(ep3.ws_url()),
        ])
        .with_parallel_slicing(true)
        .with_initial_cursor(Some(live_cursor));

    let ingester = JetstreamIngester::new(config, interner, graph);
    ingester.apply_post_meta_replay_cursor(post_rewind_cursor);

    // Slice 2 (app.bsky.feed.post) is rewound; slices 0, 1, 3 stay at live_cursor.
    assert_eq!(
        ingester.stats().slice_cursors[0].load(Ordering::Relaxed),
        live_cursor
    );
    assert_eq!(
        ingester.stats().slice_cursors[1].load(Ordering::Relaxed),
        live_cursor
    );
    assert_eq!(
        ingester.stats().slice_cursors[2].load(Ordering::Relaxed),
        post_rewind_cursor
    );
    assert_eq!(
        ingester.stats().slice_cursors[3].load(Ordering::Relaxed),
        live_cursor
    );

    let cancel = CancellationToken::new();
    let mut join_set = JoinSet::new();
    ingester.start_pipeline(&mut join_set, cancel.clone());

    for _ in 0..40 {
        if !ep2.observed_uris.lock().await.is_empty() && !ep3.observed_uris.lock().await.is_empty()
        {
            break;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }

    let post_uri = ep2
        .observed_uris
        .lock()
        .await
        .first()
        .cloned()
        .unwrap_or_default();
    assert!(
        post_uri.contains(&format!("cursor={post_rewind_cursor}")),
        "Post slice must connect with rewound post_meta_replay_cursor, got: {post_uri}"
    );

    let follow_block_uri = ep3
        .observed_uris
        .lock()
        .await
        .first()
        .cloned()
        .unwrap_or_default();
    let block_count = follow_block_uri
        .matches("wantedCollections=app.bsky.graph.block")
        .count();
    assert_eq!(
        block_count, 1,
        "app.bsky.graph.block must appear exactly once in slice 3 URL, got: {follow_block_uri}"
    );

    cancel.cancel();
    while let Some(res) = join_set.join_next().await {
        assert!(res.unwrap().is_ok());
    }
    ep0.shutdown();
    ep1.shutdown();
    ep2.shutdown();
    ep3.shutdown();
}
