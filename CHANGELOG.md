# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.0.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [0.8.3] - 2026-12-29

### Changed

- **Nextest Configuration & Checklist Alignment**:
  - Added `.config/nextest.toml` (`retries = 2`, `fail-fast = true`).
  - Updated `AGENTS.md` pre-completion checklist to use `cargo nextest run` and `cargo llvm-cov nextest` matching CI.
- **Dependency & Actions Updates**:
  - Includes updated Rust dependencies and GitHub Actions workflow pins from `main`.

## [0.8.2] - 2026-12-10

### Changed

- **Dependency & Security Updates**:
  - Upgraded `skybase` to `0.1.14` and `skyauth` to `0.3.15`.
  - Upgraded `serde_json` to `1.0.157` (resolving `RUSTSEC-2026-0649`, `RUSTSEC-2026-0650`, and `RUSTSEC-2026-0659`), `tikv-jemallocator` to `0.8`, `rustls` to `0.23.48`, `rustls-webpki` to `0.103.17`, `webpki-roots` to `1.0.12`, `http` to `1.6.0`, `sha2` to `0.11.3`, `rand` to `0.10.4`, `ahash` to `0.8.16`, `arc-swap` to `1.9.5`, `crc32fast` to `1.5.6`, and `rustls-pki-types` to `1.16.0`.
  - Added `#[allow(deprecated)]` for intentional `rustls::crypto::ring::default_provider()` configuration under `rustls 0.23.48`, and exempted Dependabot PRs from the SemVer/CHANGELOG PR gate.

## [0.8.1] - 2026-12-03

### Fixed

- **Dashboard Publish Feed Default Description (`src/assets/dashboard.html`, `tests/dashboard_oauth_spa_tests.rs`)**:
  - Restored the `"Customize your algorithm dials at https://<host>/dashboard"` sentence in `#publish-feed-desc` (accidentally dropped in the `v0.7.6` UI redesign) and dynamically populated `<host>` from the active `serviceDid` when opening the Publish Feed modal unless the user has manually edited the field.
- **Upstream Lexicon Sync (`lexicons/app/bsky/feed/defs.json`)**:
  - Synchronized upstream Bluesky `app.bsky.feed.defs` Lexicon addition (`editedAt` field on `postView`).

---

## [0.8.0] - 2026-12-02

### Added

- **Live Viewport Seen Tracking via `POST /xrpc/app.bsky.feed.sendInteractions` (`src/server.rs`, `src/recommender.rs`, `src/auth.rs`, `src/service_auth.rs`, `src/types.rs`, `scripts/publish_feed.sh`, `lexicons/app/bsky/feed/sendInteractions.json`)**:
  - Implemented the official AT Protocol `app.bsky.feed.sendInteractions` XRPC procedure with strict Service Auth JWT validation (`401 Unauthorized` on missing/invalid/wrong-`lxm` tokens, never degrading to anonymous execution) and optional `lxm` scoping (`verify_service_jwt_for_lxm` / `validate_service_jwt_for_lxm`).
  - Added per-viewer 24-hour viewport-tracking leases (`CLIENT_INTERACTION_LEASE_SECS = 86_400`, activated on `app.bsky.feed.defs#interactionSeen`), 15-second seen deduplication (`CLIENT_SEEN_DEDUP_WINDOW_SECS = 15`), engagement seen recording (`interactionLike`, `interactionRepost`, `interactionReply`, `interactionQuote`, `interactionShare`, `clickthroughItem`), immediate strong suppression (`REQUEST_LESS_IMPRESSION_COUNT = 8`) for `app.bsky.feed.defs#requestLess`, batch capping (`MAX_SEND_INTERACTIONS_BATCH = 200`), and lookup-only post resolution so untrusted URIs are never interned.
  - Updated `build_feed_generator_record` / `publish_feed_generator_record` and `scripts/publish_feed.sh` to advertise `"acceptsInteractions": true` on `app.bsky.feed.generator` records, synced official `lexicons/app/bsky/feed/sendInteractions.json`, and exposed `client_interaction_active_viewers`, `client_interactions_received`, `client_seen_recorded`, and `client_request_less_recorded` in `/api/telemetry`.
- **Hybrid `getFeedSkeleton` Fallback Home-Click Protection (`src/recommender.rs`, `src/server.rs`)**:
  - When a viewer has an active `sendInteractions` lease, `getFeedSkeleton` skips eager impression recording while keeping the Page-1 pagination session active so scrolling to Page 2 remains disjoint and stable.
  - For clients without an active `sendInteractions` lease (or prior to first flush), Page 1 caps eager impression recording to the top `FALLBACK_PAGE1_IMPRESSION_CAP` (`12`) above-the-fold posts and debounces repeat Page-1 refreshes within `FALLBACK_PAGE1_COOLDOWN_SECS` (`60s`), while Page 2+ continues recording full served pages.

### Fixed

- **Unseen-Ceiling Quality Floor Under Exhausted Consensus Pools (`src/recommender.rs`)**:
  - Anchored `compute_unseen_ceiling_scale` against both `max_unseen * 0.15`, recovering fatigued candidates (`mult >= 0.30`, `max_recovering_fatigued * 0.15`), and near-zero tail noise (`max_fatigued * 0.02`) so exhausting strong unseen consensus posts no longer drags the floor down and lets weak `k == 1` tail posts crush recovering consensus posts, while preserving fresh viral-post unpinning.
- **Round-Robin Interleaving for Deferred Solo Curator Picks (`src/recommender.rs`)**:
  - Replaced flat FIFO deferral in `apply_author_and_curator_diversity` with per-twin `VecDeque` round-robin interleaving so a single prolific reposter cannot clump consecutive solo (`k == 1`) posts in the tail while still enforcing the max-2-per-author cap.
- **Compaction Concurrency Race & Dead-String Threshold (`src/snapshot.rs`, `src/ingest.rs`, `src/server.rs`, `src/main.rs`)**:
  - Added `compact_memory_stores_if_needed_with_impressions` to skip O(data) store rebuilds unless actual dead strings across graph, post metadata, preferences, and impressions exceed both percentage and count thresholds (`15%` / `100k` at startup, `20%` / `100k` periodically).
  - Moved startup compaction synchronously before Jetstream ingestion starts and introduced a shared non-blocking `compaction_gate` across Jetstream ingestion (`run_consumer_worker`), HTTP mutation handlers, and periodic compaction so interner ID remapping never races concurrent writes or stalls Tokio worker threads.

---

## [0.7.11] - 2026-12-01

### Fixed

- **Synthesized `PostMeta` Provenance & Fail-Closed Reply/NSFW Filtering (`src/types.rs`, `src/graph.rs`, `src/snapshot.rs`, `src/ingest.rs`, `src/recommender.rs`)**:
  - Added `PostMeta::is_synthesized` (zero extra heap/RAM via existing struct padding; persisted backward-compatibly in bit 4 of Snapshot v5 metadata flags and preserved across compaction) and atomic `GraphStore::record_synthesized_post_meta` so interaction-synthesized placeholders can never clobber authoritative `app.bsky.feed.post` metadata.
  - Hardened `should_exclude_by_post_meta` across live recommendations, preview recommendations, and Tier 3 velocity pool traversal so synthesized (unverified) posts created within the active 7-day retention window fail closed when `include_replies == false`, and synthesized posts always fail closed when `no_nsfw == true` — preventing cross-slice races or upstream Jetstream lag from leaking replies or unverified NSFW posts.
- **True Commit-Time Lag Detection, Automatic Jetstream Endpoint Failover & Accurate Post Timestamps (`src/ingest.rs`, `src/types.rs`, `src/main.rs`)**:
  - Added `CommitLagDetector` comparing Jetstream `time_us` against ATProto TID commit timestamps (`commit.rkey`) using rolling 10th/90th percentiles so upstream relay lag (even when a Jetstream node emits current wall-clock `time_us`) is detected without false positives from backdated imports or historical backfill replay.
  - Passed the full Jetstream endpoint pool to every slice reader and added automatic failover on sustained commit-time lag (`>= 120s` for `15s` across 32 TID commits) or repeated connection errors (`>= 3`), automatically rewinding the slice cursor to `representative_commit_secs - 60s` (bounded to 12h) so the healthy peer replays the missed gap.
  - Reordered `DEFAULT_JETSTREAM_ENDPOINTS` with alternating regions (`us-east1`, `us-west1`, `us-east2`, `us-west2`) so `like` and `post` share `us-east` by default and single-hop failover immediately crosses regions.
  - Used validated TID commit timestamps instead of raw Jetstream `time_us` for `PostMeta.created_at_secs` and `SignalType::Quote` timestamps so lagged replays cannot stamp hours-old posts as brand new.
  - Exposed `max_commit_lag_seconds`, `endpoint_failover_count`, and `slice_commit_lag_seconds` in `IngestionVelocityInfo` (`/api/telemetry`), folding commit lag into `lag_seconds` and `is_live`.
  - Fixed duplicate `app.bsky.graph.block` query parameter emission in `partition_collections_into_slices`, fixed empty `JETSTREAM_ENDPOINTS` env fallback in `src/main.rs`, and added optional `POST_META_REPLAY_HOURS` env var for targeted post-metadata gap repair on startup.

---

## [0.7.10] - 2026-11-28

### Security & Dependencies

- **Upgraded `skyauth` (`0.3.13` -> `0.3.14`) & `skybase` (`0.1.10` -> `0.1.13`) (`Cargo.toml`, `Cargo.lock`)**:
  - Picks up `skyauth 0.3.14` (`SealedBox` `Zeroize` / `ZeroizeOnDrop` key-material wiping, `SsrfFilter::build_http_client`, and `tokio >= 1.53.3` / `url >= 2.5.9` security floor bumps) and `skybase 0.1.11`–`0.1.13` (persistent Jetstream idle read deadline, authoritative PDS proxy discovery for App-Password chat, `AppViewClient` 2 MiB streaming body cap, and `PdsRepoClient` SSRF/timeout hardening).
- **Updated `quinn-udp` (`0.5.15` -> `0.5.16`) & `rustix` (`1.1.4` -> `1.1.6`) (`Cargo.lock`)**: Resolved `RUSTSEC-2026-0538` and `RUSTSEC-2026-0486` in `cargo audit`.

---

## [0.7.9] - 2026-11-27

### Fixed

- **2h Feed Quality & Tier 1 Traversal Stability (`src/recommender.rs`, `src/server.rs`)**:
  - Replaced the 50-edge tail seed window with hybrid deduplicated seed selection (`MAX_SEED_POSTS = 100`: `RECENT_SEED_POSTS = 40` newest distinct seeds + `60` evenly strided across older history) and adaptive per-seed reverse-edge budgeting (`per_seed_post_edge_limit`, `MIN_POST_EDGES_PER_SEED = 150`, `MAX_CO_INTERACTOR_SCAN = 5_000`) across `discover_tier1_co_interactors` and `find_taste_twins`.
  - Unified Step 1–3 Tier 1 walk logic between `traverse_tier1` and `recommend_preview_at` (including `MAX_CO_INTERACTOR_EDGES` and `MAX_CANDIDATE_EVALS` parity) and deduplicated per-curator `(co_user, cand_pid)` signals to the strongest decayed interaction so Like+Repost no longer double-counts curator similarity or affinity.
  - Added smooth post-age staleness dampening (`calculate_post_age_staleness`: `1.0x` up to `48h`, exponential decay with `48h` tau toward `0.02` floor) folded into `effective_decay` / `base_score` so resurfaced old posts do not overwhelm short-freshness feeds.
  - Anchored the unseen-first fatigue ceiling on qualified unseen posts (`>= 0.15 * max_unseen_score` via `compute_unseen_ceiling_scale`) so low-score unseen tail posts cannot crush strong fatigued candidates.
  - Added single-curator (`k == 1`) diversity deferral with backfill (`apply_author_and_curator_diversity`, `MAX_SINGLE_CURATOR_POSTS_PER_TWIN = 2`) alongside the max-2-per-author cap.
  - Guarded `handle_get_feed_skeleton` impression recording and `recommend` pagination session caching against client poll probes (`cursor` empty and `effective_limit < MIN_IMPRESSION_RECORD_LIMIT` (`3`)).

### Security

- **Updated `url` to `>= 2.5.9` (`Cargo.lock`)**: Resolved `RUSTSEC-2026-0592` (stack overflow in `Url::origin()` on nested `blob:` URLs).

---

## [0.7.8] - 2026-11-11

### Added

- **Browser-Direct Bluesky Post Hydration & Pin-in-Bluesky Hero CTA (`src/assets/dashboard.html`, `tests/dashboard_spa_tests.rs`)**:
  - Added `#product-hero` with a dynamic **Open & Pin Feed in Bluesky** CTA (`#btn-pin-in-bsky`) resolved from `/xrpc/app.bsky.feed.describeFeedGenerator` alongside a top-level **Preview Feed For** viewer bar synchronized with **Your Taste Twins**.
  - Added client-side batched post hydration (`hydratePostsBatch` via `app.bsky.feed.getPosts` in 25-URI chunks with in-tab `postHydrationCache`) to render real Bluesky post text, embedded media/quotes/links, relative timestamps, engagement counts, plain-English `.why-reason-pill` badges, and collapsible `<details class="score-details">` ranking math with zero server RAM overhead while preserving the `< 160 KB` single-file airgapped SPA budget.

### Changed

- **Progressive-Disclosure Feed Tuning & Strict Admin Drawer Gating (`src/assets/dashboard.html`)**:
  - Streamlined **Tune Your Feed** around 4 visual mode cards (**Realtime Pulse**, **Balanced**, **Deep Dives**, **Explorer**) and quick composition/NSFW toggles, collapsing the 7 granular half-life, discovery, and topic-multiplier sliders into `<details id="fine-tune-drawer">`.
  - Moved engine, graph, memory, and Jetstream hydration telemetry into a collapsed `<details id="operator-drawer">` with a live summary pill, and strictly hid `#admin-operator-bar` and `#btn-open-publish-modal` unless authenticated as `ADMIN_DID` inside the operator drawer.

---

## [0.7.7] - 2026-11-11

### Changed

- **CI, Coverage, Docker & CodeQL Pipeline Acceleration (`.github/workflows/ci.yml`, `.github/workflows/codeql.yml`, `.github/codeql/codeql-config.yml`, `Cargo.toml`)**:
  - Unified the duplicate `test` and `coverage` jobs into `Full Test Suite & Durability Verification` using `cargo-nextest` + `cargo-llvm-cov` (`>= 80%` line coverage threshold) with `CARGO_LLVM_COV_TARGET_DIR=target` and isolated `Swatinem/rust-cache@v2` `shared-key`s across `clippy`, `coverage`, and `release-latency`.
  - Added `[profile.dev.package."*"]` and `[profile.test.package."*"]` `opt-level = 1` in `Cargo.toml` so dependency-heavy `roaring`, `proptest`, and crypto (`p256`/`k256`) test binaries execute fast while preserving full debug assertions in crate code.
  - Enabled GitHub Actions Buildx layer caching (`cache-from: type=gha` / `cache-to: type=gha,mode=max`) on `docker-build` to reuse the normalized `manifest-prep` Cargo dependency layer across runs, and added `release-latency` to `release` job dependencies.
  - Accelerated `CodeQL Static Security Scan (rust)` by caching `${{ github.workspace }}/target` via `CODEQL_EXTRACTOR_RUST_OPTION_CARGO_TARGET_DIR` + `Swatinem/rust-cache@v2`, adding workflow concurrency cancellation on PR branches, and scoping CodeQL extraction to production sources via `.github/codeql/codeql-config.yml` (`paths-ignore: ["tests", "benches"]`).

---

## [0.7.6] - 2026-11-11

### Changed

- **Atmosphere Suite Dashboard Redesign & Sister-App Unification (`src/assets/dashboard.html`)**:
  - Redesigned the embedded single-file For You Feed Dashboard (`< 150 KB`, zero external runtime dependencies) around the shared **Atmosphere Instrument** visual system (`1px` architectural hairlines, `tabular-nums` metrics, inline stroke SVG iconography, and sky `#0ea5e9` + warm gold `#fbbf24` 4-point star accents) unified with sister app `skybouncer`.
  - Added a zero-FOUC `<head>` theme bootstrap and 3-way header theme switcher (`System` / `Light` / `Dark`) persisted in `localStorage` (`atmosphere-theme`) with synchronized `aria-pressed` state, theme-aware velocity sparkline canvas rendering (`drawSparkline`), and theme-adaptive Recommendation Proof Chain SVG rendering (`renderProofSvg`).
  - Added a `.suite-nav` sister-app switcher pill in the sticky header and footer cross-link routing dynamically between For Your Consideration and Skybouncer (`localhost:3031` locally, `skybouncer.mike10010100.com` in production).
  - Condensed graph KPI cards and Jetstream hydration status into a unified above-the-fold telemetry panel, paired Live Algorithmic Dials and Dynamic Feed Preview side-by-side, and unified the 4-view AT Protocol OAuth Sign-In modal with unclipped live handle typeahead.

---

## [0.7.5] - 2026-11-10

### Changed

- **Upgraded `skyauth` to `0.3.13` & `skybase` to `0.1.10` (`Cargo.toml`)**:
  - Incorporates `skyauth 0.3.13` (formally verified Verus/rustc clock-skew leeway kernel, required `iss`/`exp`/`aud` service-auth claims, strict `did:plc`/`did:web` syntax checks, IPv6 literal SSRF validation) and `skybase 0.1.10` (cancellable `connect_async`, zero-ping guard, and strict AT-URI validation).

### Fixed

- **Deterministic Snapshot Linearization & Interner Consistency (`src/graph.rs`, `src/interner.rs`, `src/ingest.rs`)**:
  - Added `RecentActiveRingBuffer::linearize` and cleared `user_blocks` and `post_topics` in `GraphStore::restore_from_snapshot` so snapshot round-trips preserve exact FIFO eviction order after wraparound and never retain stale pre-restore blocks or topic masks.
  - Locked all 64 shards upfront in `StringInterner::export_strings` for atomic snapshot export, subscribed `IngesterConfig::default()` to `"app.bsky.graph.block"` paired onto the `"app.bsky.graph.follow"` Jetstream slice, and ignored likes/reposts targeting non-`app.bsky.feed.post` URIs.
- **Recommender Explainability & Preview Parity (`src/recommender.rs`)**:
  - Compared normalized cosine similarity against already-normalized `top_twins` scores and enforced `is_mutually_blocked` in `explain_recommendation`.
  - Enforced `is_mutually_blocked` on Tier 2 follow-walk authors and accumulated time-decayed edge weight across all matching taste twins in `recommend_preview_at`.
- **Service Auth, OAuth Session & PAR SSRF Hardening (`src/service_auth.rs`, `src/auth.rs`, `src/server.rs`, `src/assets/dashboard.html`)**:
  - Required `exp` and `aud` claims unconditionally in `ServiceAuthVerifier::verify_service_jwt`, rejected forwarding internal `fyc_v1.` session cookies as remote PDS bearer tokens in `publish_feed_generator_record`, and validated `par_endpoint` with `validate_outbound_url_async` in `handle_post_oauth_login`.
  - Updated `resetDials` to reset the half-life slider to `6h` and `renderProofChain` to display direct-follow co-like edges accurately.

---

## [0.7.2] - 2026-11-03

### Added

- **Durable `ImpressionStore` Snapshot Persistence (`src/snapshot.rs`, `src/recommender.rs`, `src/main.rs`, `src/lib.rs`)**:
  - Added `ImpressionStore::stream_impressions_to` and `ImpressionStore::restore_from_snapshot` along with `save_snapshot_with_impressions` and `load_snapshot_with_impressions` (appending optional Section 9 covered by `payload_crc32` while preserving byte-for-byte compatibility with `save_snapshot_with_preferences`).
  - Wired startup hydration, periodic 5-minute checkpointing, and graceful shutdown snapshot writes in `src/main.rs` to persist and restore viewer impression histories across restarts and redeployments.
- **`app.bsky.graph.block` Ingestion & Mutual Block Filtering (`src/ingest.rs`, `src/graph.rs`, `src/recommender.rs`)**:
  - Added `JetstreamEvent::Block` parsing and deletion handling for `app.bsky.graph.block` events in `src/ingest.rs` and sharded `user_blocks` RoaringBitmap storage (`record_block`, `remove_block`, `is_blocked`, `is_mutually_blocked`) in `GraphStore`.
  - Filtered mutually blocked actors (`viewer` blocked `actor` or `actor` blocked `viewer`) from Tier 1 co-interactor selection, Tier 2 follow-walk traversal, `find_taste_twins`, `recommend_preview_at`, and final candidate post output.

### Fixed

- **Pagination Cursor Session Stability Across Live Impression Recording (`src/recommender.rs`)**:
  - Added `CachedFeedSession` (`PAGINATION_SESSION_TTL_SECS = 300`, `MAX_PAGINATION_SESSIONS_PER_SHARD = 128`) in `ImpressionStore` so that when `record_impressions` is called on Page 1 (`cursor = None`), subsequent paginated requests (`cursor = Some(...)`) slice from the stable Page 1 ranking rather than re-ranking with Page 1 posts demoted by the Unseen-First Ceiling (which previously caused Page 2 to skip 30 unseen posts).
- **DNS-Pinned SSRF Client & RFC 9207 OAuth `iss` Verification (`src/auth.rs`, `src/server.rs`, `.github/workflows/codeql.yml`)**:
  - Added `PinnedSsrfDnsResolver` (`reqwest::dns::Resolve`) and runtime-scoped connection-pooled HTTP clients in `src/auth.rs` so IP addresses validated by `validate_outbound_url_async` are pinned directly into the HTTP client resolver, eliminating DNS-rebinding TOCTOU and per-request TLS client rebuild overhead.
  - Added `OAuthSessionState::matches_issuer` and `extract_url_origin` to enforce RFC 9207 (`iss` parameter) verification in `handle_post_oauth_callback` (`400 Bad Request` `IssuerMismatch` on authorization server mix-up).
  - Upgraded `github/codeql-action` to `v4.39.2` (Node 24) and upgraded `skyauth` to `0.3.12` and `skybase` to `0.1.9`.

---

## [0.7.4] - 2026-11-07

### Dependencies

- Bump the `github-actions` group across 1 directory with 3 updates.

---

## [0.7.3] - 2026-11-07

### Dependencies

- Bump rust-dependencies group with 10 updates.

---

## [0.7.1] - 2026-11-03

### Changed

- **Formally Verified `skyauth 0.3.11` & Hardened `skybase 0.1.8` Upgrade (`Cargo.toml`, `src/auth.rs`, `src/service_auth.rs`)**:
  - Upgraded `skyauth` to `0.3.11` (Verus + Kani formally verified `service_auth_bytes` Multikey & curve binding kernels) and `skybase` to `0.1.8`.
  - Expanded test coverage in `src/auth.rs` (real OAuth DPoP `putRecord` publishing with `401 use_dpop_nonce` retry and failure paths) and `src/service_auth.rs` (`P-256` test key generation and `resolve_signing_key`), bringing total crate line coverage to **84.59%** (**85.64%** regions).

---

## [0.7.0] - 2026-11-03

### Changed

- **Ecosystem Ontological Consolidation onto `skyauth 0.3.10` & `skybase 0.1.7` (`default-features = false`)** (`Cargo.toml`, `src/service_auth.rs`, `src/ingest.rs`, `src/auth.rs`):
  - Upgraded `skyauth` to `0.3.10` and added `skybase 0.1.7` with `default-features = false` (storage-free mode, zero `rusqlite` dependency).
  - Delegated `DidKeyCache`, `AtprotoVerifyingKey`, `ServiceJwtHeader`, `CachedSigningKey`, `decode_multikey`, `MULTIKEY_*` constants, `extract_atproto_key_from_document`, `extract_signing_key_from_document`, and `is_valid_did` to `skyauth::service_auth`.
  - Delegated `BackoffManager`, `NSFW_SELF_LABEL_VALUES`, `has_nsfw_self_label`, `parse_at_post_uri`, `decode_tid_timestamp_secs`, and `format_rfc3339_timestamp` to `skybase`.

### Fixed

- **OAuth Subject Verification, Bidirectional Handle Linkage & Bounded Session Shard Capacities** (`src/auth.rs`):
  - Enforced strict OAuth subject verification (`sub == session_state.did`) during `exchange_oauth_code_with_secret` when `session_state.did` is populated, failing closed if the token endpoint returns a mismatched subject DID.
  - Enforced bidirectional handle linkage (`alsoKnownAs` contains `at://{handle}`) during `resolve_identity_pds` when resolving a user handle whose DID document declares `alsoKnownAs` entries.
  - Bounded `OAuthStateStore` (`MAX_OAUTH_STATES_PER_SHARD = 1024`) and `OAuthUserSessionStore` (`MAX_USER_SESSIONS_PER_SHARD = 1024`) per-shard capacities with expired-first and oldest-entry eviction to prevent memory exhaustion from uncompleted OAuth login flows.
- **Tier 1 Preview Walk Early Seen-Bitmap Deduplication** (`src/recommender.rs`):
  - Skipped candidate posts already present in the viewer's `seen_bitmap` during co-interactor edge collection in `Recommender::recommend_preview_at`, preventing already-seen posts from crowding out `MAX_CANDIDATE_EVALS` or incurring unnecessary metadata/topic classification overhead (~10x faster `p50` preview latency on 5,000-like viewers).

---

## [0.6.11] - 2026-11-03

### Fixed

- **ATProto 2-Byte Multicodec Varint & P-256 (`ES256`) Service Auth Verification** (`src/service_auth.rs`, `src/lib.rs`):
  - Added support for standard 2-byte unsigned varint `[0xe7, 0x01]` (`secp256k1-pub`, 35 bytes total, `zQ3sh...`) and `[0x80, 0x24]` (`p256-pub`, 35 bytes total, `zDna...`) Multikey payloads alongside legacy 34-byte `[0xe7]` keys in `ServiceAuthVerifier::extract_atproto_key_from_document`.
  - Added `AtprotoVerifyingKey` (`Secp256k1` | `P256`) with strict curve-to-JOSE-alg binding (`ES256K` strictly bound to `secp256k1`, `ES256` strictly bound to `P-256`), eliminating cross-curve algorithm confusion.
  - Bounded `DidKeyCache` per-shard capacity (`MAX_DID_KEY_CACHE_PER_SHARD = 512`) with TTL-based and oldest-entry eviction, and added `ServiceAuthVerifier::with_plc_url` for flexible test harness resolution.

- **ImpressionStore Compaction Remapping, Multi-Signal Bitmap Preservation & Velocity Ring Buffer Remapping** (`src/graph.rs`, `src/recommender.rs`, `src/snapshot.rs`, `src/main.rs`):
  - Added `ViewerImpressionHistory::compact`, `ImpressionStore::collect_referenced_ids`, and `ImpressionStore::compact` to remap viewer and post IDs during memory compaction, preventing memory compaction from scrambling viewer impression histories into cross-user/cross-post ghost impressions.
  - Added `compact_memory_stores_with_impressions` and wired it into both startup compaction and the 15-minute periodic pruning loop in `src/main.rs`.
  - Fixed `GraphStore::compact` discarding non-like interactions (`SignalType::Quote` and `SignalType::Repost`) when rebuilding `user_likes_bitmaps`, ensuring quote/repost edges continue driving taste-similarity calculations after compaction.
  - Added `RecentActiveRingBuffer::remap` and `RecentActiveRingBuffer::prune_older_than`, replacing `recent_active_log.write().clear()` on compaction with in-place ID remapping to eliminate 1-item velocity pool candidate blindness post-compaction.
  - Rebuilt active users' `user_likes_bitmaps` from retained interaction edges during `GraphStore::prune_older_than` to purge expired post IDs.

- **Content-Based Ingest Topic Classification & Section 6 Snapshot Persistence** (`src/ingest.rs`, `src/graph.rs`, `src/snapshot.rs`, `src/recommender.rs`):
  - Added `classify_post_record` to classify `app.bsky.feed.post` commits at ingest time by inspecting post body `text`, `#tag` and `#link` `facets`, explicit record `tags`, and external embed metadata (`uri`, `title`, `description`).
  - Added sharded `post_topics` storage in `GraphStore`, persisting the classified `TopicCategory` into bits 1..=3 of the Section 6 post metadata flags byte in `snapshot.bin` (preserving backward compatibility with v5 `is_nsfw` in bit 0).
  - Updated `Recommender::classify_post_with_graph` across all recommendation and explanation paths to consult `self.graph.get_post_topic(pid)` before falling back to URI keyword heuristics or deterministic partitioning.

- **PostMeta AT-URI Synthesis & Post Deletion Lifecycle** (`src/ingest.rs`, `src/graph.rs`, `src/recommender.rs`):
  - Added `parse_at_post_uri` and `decode_tid_timestamp_secs` to synthesize missing `PostMeta` from AT-URIs (`at://<author_did>/app.bsky.feed.post/<rkey>`) for interaction-only posts, preventing interaction-only posts from being silently dropped in Tier 1 and Tier 2 candidate evaluation.
  - Eliminated the fallback `author_id = 0` sentinel in `Recommender::resolve_or_synthesize_post_meta` (using `u32::MAX ^ pid` when URI authority is missing), avoiding collisions with interned user ID 0 (shard 0, local 0).
  - Added `GraphStore::remove_post` and wired `app.bsky.feed.post` commit deletion operations in `apply_event_to_graph` to clean up forward and reverse edges, bitmaps, metadata, author index, topic classification, and velocity cache on post deletion.

---

## [0.6.10] - 2026-11-02

### Changed

- **Near-Zero-Downtime Shutdown, Immediate HTTP Bind & Parallel Snapshot Hydration** (`src/main.rs`, `src/interner.rs`, `src/snapshot.rs`, `src/graph.rs`, `src/ingest.rs`, `Dockerfile`, `docker-compose.yml`):
  - **HTTP Server Alive During Shutdown Snapshot Save**: Separated the Axum HTTP listener cancellation token (`http_cancel_token`) from the background ingestion/maintenance token (`cancel_token`) in `src/main.rs` so the service continues answering live feed requests during the ~70s final shutdown snapshot write, closing the HTTP listener only after `rename()` completes.
  - **Immediate HTTP Bind & Background Snapshot Hydration**: Bound the TCP listener and spawned `serve_xrpc` immediately on boot (`< 0.5s`) while running snapshot hydration (`load_snapshot_with_preferences`), startup retention pruning (`prune_older_than`), and Jetstream firehose catch-up in a background task. Guarded periodic and shutdown snapshot saves with `hydration_completed` so an early `SIGTERM` during background hydration never overwrites `/data/snapshot.bin` with an unhydrated store.
  - **Asynchronous Hysteresis-Gated Startup Compaction**: Removed the unconditional synchronous `compact_memory_stores` call that blocked startup and Jetstream ingestion for ~200s on boot; startup compaction now runs asynchronously in the background (serialized via `snapshot_save_slot`) only when interned strings exceed the `active_nodes * 2` hysteresis threshold.
  - **Parallel Sharded Snapshot Hydration**: Added `StringInterner::hydrate_sharded_buckets` (`src/interner.rs`) and updated Section 1 of `load_snapshot_with_preferences` (`src/snapshot.rs`) to partition strings into 64 pre-sized shard buckets during streaming read and populate the 64 shard `AHashMap`s in parallel across 8 threads without lock contention or map resizing. Parallelized the 5 shard-table rebuilds in `GraphStore::restore_from_snapshot` (`src/graph.rs`) using `std::thread::scope` with pre-sized `AHashMap::with_capacity` and replaced the $O(N)$ `posts.contains(&pid)` linear scan when building `author_posts` with an $O(1)$ `meta_shards[p_shard].insert(pid, meta).is_none()` check.
  - **Docker Dependency Layer Cache Preservation & Fast Healthcheck**: Added a `manifest-prep` stage in `Dockerfile` that normalizes the workspace package version in `Cargo.toml` and `Cargo.lock` before pre-building dependencies so version bumps no longer invalidate the 185-crate compiled dependency cache layer, and tightened the container `HEALTHCHECK` interval from `30s` to `5s` in `Dockerfile` and `docker-compose.yml`.

---

## [0.6.9] - 2026-11-02

### Fixed

- **Unseen-First Impression Fatigue Ceiling & Compounded Repeated-Impression Damping** (`src/recommender.rs`, `tests/impression_tests.rs`):
  - Fixed an issue where high-consensus viral posts (`base_score * FATIGUE_MIN_FLOOR > unseen_score`) remained pinned at the #1 slot across repeated feed refreshes until the viewer liked the post.
  - Added an unseen-first fatigue ceiling in `Recommender::recommend` and `Recommender::recommend_preview_at` that scales active fatigue penalties below the minimum positive unseen candidate score (`0.95 * min_unseen_score`), ensuring already-served posts within the 6-hour fatigue window never outrank fresh unseen candidates while preserving relative ordering and exact `ScoreBreakdown` decomposition (`final_score = taste_similarity * time_decay * topic_boost * fatigue_penalty`).
  - Added per-post active impression count tracking (`ViewerImpressionHistory::counts`, `get_impression_count`) and `ImpressionStore::evaluate_compounded_fatigue_penalty` ($\text{Multiplier}(\Delta t)^k$, $k \in [1, 8]$) so posts served multiple times in small or exhausted candidate pools decay exponentially across repeated impressions.

---

## [0.6.8] - 2026-10-29

### Fixed

- **Non-Blocking Periodic Pruning, Shard Map Hysteresis & Compaction `is_nsfw` Preservation** (`src/graph.rs`, `src/interner.rs`, `src/main.rs`, `tests/snapshot_tests.rs`):
  - Replaced unconditional `guard.shrink_to_fit()` calls across all 64 shards in `GraphStore::prune_older_than` with `shrink_map_if_sparse` hysteresis (`capacity > len * 2` with a floor of `64`), combined double-pass `iter_mut()` + `retain()` sweeps into single-pass `retain()` loops, and added cooperative `std::thread::yield_now()` yields between shards to prevent ~20s write-lock stalls and upstream Jetstream WebSocket resets on 15-minute prune ticks.
  - Added `GraphStore::total_nodes` (`O(NUM_SHARDS)`) so periodic pruning checks active node counts without scanning inner edge vectors.
  - Offloaded periodic pruning and conditional compaction in `src/main.rs` onto `tokio::task::spawn_blocking` serialized via `snapshot_save_slot`, and added `last_compacted_strings` growth hysteresis (>= 50% growth above post-compaction baseline) before triggering full memory compaction.
  - Fixed `GraphStore::compact` resetting `PostMeta::is_nsfw` to `false` by using `PostMeta::with_nsfw`, and rebuilt `author_posts` directly into per-shard maps during the `post_metadata` pass instead of acquiring write locks and scanning `.contains(&pid)` per post.

---

## [0.6.7] - 2026-10-26

### Security

- **Transitive Cryptographic & Runtime Advisory Remediation** (`Cargo.toml`, `Cargo.lock`, `deny.toml`):
  - Upgraded `skyauth` to `0.3.8`, `crypto-bigint` to `0.7.10` (`RUSTSEC-2026-0387`), `ctutils` to `0.4.6` (`RUSTSEC-2026-0385`), `quinn-proto` to `0.11.19` (`RUSTSEC-2026-0338`, `RUSTSEC-2026-0340`, `RUSTSEC-2026-0343`), and `tokio` to `1.54.1` (`RUSTSEC-2026-0386`).
  - Banned vulnerable prior releases (`crypto-bigint < 0.7.6`, `ctutils < 0.4.4`, `quinn-proto < 0.11.18`, `tokio < 1.53.3`) in `deny.toml`.

---

## [0.6.6] - 2026-10-21

### Security

- **eMudhra Intermediate CA Compromise Mitigation** (`Cargo.toml`, `Cargo.lock`, `deny.toml`, `Dockerfile`, `tests/emudhra_tls_distrust_tests.rs`):
  - Upgraded `skyauth` to `0.3.7`, enforced `rustls-webpki >= 0.103.16` and `webpki-roots >= 1.0.10` in `[dependencies]`, and banned vulnerable versions (`rustls-webpki < 0.103.16`, `webpki-roots < 1.0.10`, `webpki-root-certs < 1.0.10`) in `deny.toml`.
  - Ensures all outbound HTTPS and WSS connections (Jetstream firehose ingestion, DID/handle resolution, OAuth 2.1 PDS discovery, and AppView lookups) reject the 8 compromised eMudhra intermediate CA SubjectPublicKeyInfos (`Error::CertDistrusted`) across both direct `emSign` and Sectigo `AAA Certificate Services` cross-signed chains.
  - Updated `Dockerfile` to copy `Cargo.lock`, build with `--locked`, and explicitly distrust `mozilla/emSign_ECC_Root_CA_-_G3.crt` and `mozilla/Comodo_AAA_Services_root.crt` in `/etc/ca-certificates.conf`.

---

## [0.6.5] - 2026-10-18

### Fixed

- **Strict Pre-Flight & OAuth Identity Resolution (`src/auth.rs`, `GET /api/oauth/preview`)**:
  - Removed the synthetic `did:plc:<handle>` fallback in `resolve_identity_pds` when `com.atproto.identity.resolveHandle` fails over the network so mistyped or nonexistent handles return `400 Bad Request` (`IdentityResolutionFailed`) on `/api/oauth/preview` and `/api/oauth/login` instead of fabricating a synthetic DID.
  - Enforced DID syntax and DID document resolution checks when a raw `did:` identifier is supplied to `resolve_identity_pds`.
  - Switched handle resolution in `resolve_identity_pds` to `https://public.api.bsky.app/xrpc/com.atproto.identity.resolveHandle`.

---

## [0.6.4] - 2026-10-18

### Added

- **Enhanced AT Protocol (Atmosphere) OAuth Sign-In Experience**:
  - **Bare Handle `.bsky.social` Completion (`src/auth.rs`)**: Added `normalize_user_handle` and `DEFAULT_HANDLE_DOMAIN` so single-label handles entered without a domain (e.g. `alice` or `@alice`) automatically resolve as `alice.bsky.social`, while preserving custom domains and DIDs.
  - **Live Handle Typeahead (`GET /api/oauth/typeahead`)**: Added `handle_get_oauth_typeahead` proxying `app.bsky.actor.searchActorsTypeahead` to return matching actor profiles (`did`, `handle`, `display_name`, `avatar`) as the user types.
  - **Pre-Flight Identity & Provider Confirmation (`GET /api/oauth/preview`)**: Added `handle_get_oauth_preview` and `ResolvedPdsIdentity::pds_host()` / `auth_server_host()` to resolve the user's DID, canonical handle, profile metadata, and PDS/Auth Server host before redirecting away from the app.
  - **4-View Dashboard Sign-In Modal (`src/assets/dashboard.html`)**:
    1. **Saved Accounts ("Welcome back")**: Remembers previously authenticated accounts in `localStorage` (`fyc_saved_accounts`) for 1-click sign-in, with an **Edit / `✕` ("Forget account on this device")** mode and **"+ Use another account"**.
    2. **Handle Input + Typeahead**: Prompts for *"Bluesky or AT Protocol (Atmosphere) Handle"*, preserves password-manager autofill (`autocomplete="username"`), displays an inline `No domain included — .bsky.social is assumed` hint, and shows live typeahead suggestions.
    3. **"Is this you?" Pre-Flight Confirmation Card**: Displays the resolved avatar, display name, `@handle`, DID, and **Account Provider (Host)** badge with a **`Continue to <provider-host> →`** CTA, *"Stepping out to `<provider-host>`…"* handoff message, **`Switch account`** button, and *"🔒 For Your Consideration never sees your password"* reassurance.
    4. **"How signing in works" (`ⓘ` Explainer)**: Explains AT Protocol OAuth using the *"Sign in with Google"* analogy, a 3-step `You → Your Provider → FYC` visual flow, and a pre-login permissions summary (**"With your permission, FYC can"** vs. **"It can't"**).

---

## [0.6.3] - 2026-10-14

### Changed

- **Rust Dependencies**: Upgraded `axum` (0.8), `tower-http` (0.7), `tokio-tungstenite` (0.30), `tikv-jemallocator` (0.7), `roaring` (0.11), `compact_str` (0.10), `base64` (0.23), `rand` (0.10), `sha2` (0.11), `p256` (0.14), `k256` (0.14), and `thiserror` (2.0), updating WebSocket frame types, SEC1 point encoding, and RNG invocations accordingly.

---

## [0.6.2] - 2026-10-10

### Changed

- **Dependabot Configuration**: Added `.github/dependabot.yml` configured with weekly checks and grouped PR updates for `cargo`, `github-actions`, and `docker` dependencies.

---

## [0.6.1] - 2026-10-09

### Fixed

- **Algorithmic Presets Dynamic UI Synchronization**: Fixed an issue where selecting the "Realtime Pulse" preset (or any non-default preset) would visually revert to "Balanced (Default)" in the dashboard Web UI after page reloads or saved-preference hydration, despite the user's settings successfully persisting and actively driving the feed algorithm.
  - Added `updateModePresetButtons()` to inspect current dial values (`freshness`, `discovery`, `min_likes`, `include_replies`) against `ALGO_PRESETS` and dynamically toggle the active tab styling (`btn-active-tab`) across all preset buttons.
  - Integrated preset synchronization into `updateDialBadges()`, ensuring the active preset tab is kept in lockstep during initial load, session preference hydration (`loadSavedPreferences`), dial resets, and manual slider/button adjustments.

---

## [0.6.0] - 2026-10-08

### Added

- **Per-User "No NSFW Posts" Feed Toggle**: Viewers can now opt to suppress author-self-labeled adult / NSFW posts from their generated feed.
  - **Ingestion (`src/ingest.rs`)**: `parse_jetstream_frame` now reads the `com.atproto.label.defs#selfLabels` object on `app.bsky.feed.post` records via the new `has_nsfw_self_label` helper, recognizing the content-warning vocabulary (`porn`, `sexual`, `nudity`, `graphic-media`, `graphic`, `adult`, `nsfw`, `suggestive`) in both `{ "val": ... }` object and bare-string forms, case-insensitively. The normalized `JetstreamEvent::PostMeta` event carries a new `is_nsfw` flag.
  - **Graph (`src/graph.rs`)**: `PostMeta` gains an `is_nsfw` field (with `is_nsfw()` accessor). A new `record_post_meta_with_nsfw` records the flag; the original `record_post_meta` delegates with `is_nsfw = false`, preserving its ~350 existing call sites.
  - **Recommender (`src/recommender.rs`)**: All three candidate filter paths (`recommend` Tier 1/2/3 pool filter, `recommend_preview_at` pool filter, and `traverse_tier3`) now exclude NSFW posts when `dials.no_nsfw` is set.
  - **Preferences & API (`src/types.rs`, `src/server.rs`)**: `UserDials`, `RecommendationDials`, `UserDialsResponse`, `PreferencesPayloadDto`, and `SavePreferencesRequestBody` carry a `no_nsfw` dial (default `false`). `GET`/`POST /api/preferences` read and write it. `getFeedSkeleton` and `/api/feed-preview` accept `?no_nsfw=true|false` plus a `?safe_mode=1|true|on|yes` alias, with HTTP query parameters taking precedence over persisted dials (consistent with the existing freshness/discovery/replies precedence hierarchy).
  - **Dashboard (`src/assets/dashboard.html`)**: New "Content Safety" control ("Show All Posts" / "Hide NSFW") in the Live Algorithmic Dials panel, wired into the preview query, preference save payload, reset flow, and saved-preference hydration.
  - **Snapshot (`src/snapshot.rs`, `src/preferences.rs`)**: Snapshot format bumped to **v5**; Section 6 post-metadata records now carry a trailing `is_nsfw` byte and Section 8 preference records carry a trailing `no_nsfw` byte. Loading v1–v4 snapshots remains fully supported, defaulting both flags to `false`.

### Tests

- New `tests/nsfw_filtering_tests.rs` (8 tests) covering self-label parsing variants, ingestion-to-`PostMeta` propagation, graph + snapshot round-trip of the flag, `recommend`/`recommend_preview_at` filtering, XRPC `?no_nsfw=`/`?safe_mode=` override precedence on both the skeleton and preview endpoints, and `GET`/`POST /api/preferences` persistence of the `no_nsfw` dial.
- Added `test_has_nsfw_self_label_detection_matrix` in `src/ingest.rs`; extended `tests/m3_challenger_iter2_stress.rs` with a v5 synthetic migration case (and the existing v4 case now pins `SNAPSHOT_FORMAT_VERSION_V4`).
- Updated `PostMeta`, `UserDials`, `RecommendationDials`, `SavePreferencesRequestBody`, and `JetstreamEvent::PostMeta` construction sites across the existing test suites for the new fields.

---

## [0.5.0] - 2026-10-07

### Changed

- **Fresher Time-Decay Freshness Scale**: Rescaled the entire `freshness` dial and its system default one notch faster to better match the pace of the real Bluesky "For You" feed, where sub-hour content is routinely surfaced. The exponential half-life $\tau$ is now `realtime` = **2h** (was 6h), `balanced` = **12h** (was 36h), `weekly`/`slow` = **72h** (was 168h), and `deep_dive` = **48h** (was 72h). The system default `DEFAULT_HALF_LIFE_SECS` dropped from **36h → 12h**, so an untouched feed (no dials, no saved preferences) decays noticeably faster and favors recent posts. At the new `realtime` (2h) setting a 1-hour-old post now retains only `exp(-0.5) ≈ 0.61×` weight instead of `0.85×`, making the fast preset meaningfully distinct. The shared preset table (`RecommendationDials::from_query`), the `handle_get_feed_skeleton` override table, and the dashboard (`ALGO_PRESETS`, slider default, freshness badge thresholds) are all aligned; the `[1h, 168h]` clamp bounds, `MIN`/`MAX_FRESHNESS_SECS`, and numeric-hour aliases are unchanged. The `6h`/`12h`/`24h`/`36h`/`48h`/`72h`/`168h` explicit aliases still map literally (so `freshness=6h` remains 6h); only the named presets moved.
- **Dashboard Default & Presets**: Freshness slider default lowered from 24h to 12h (`Balanced`); `Realtime` preset = 2h, `Deep Dives` = 48h, `Explorer` = 24h. The badge labels "Realtime" (≤2h) and "Fast" (≤6h) track the new scale.

### Tests

- Updated preset/default expectations across `types.rs`, `server.rs`, `e2e_tier1_feature`, `e2e_tier2_boundary`, `e2e_tier3_pairwise`, `e2e_preferences_tests`, `m2_m3_integration_tests`, `m3_challenger2_engagement_floor_tests`, `m3_challenger2_precedence_and_integration_tests`, `challenger_2_latency_security_verification`, and `adversarial_m1_scoring_ranking_verification`.

---

## [0.4.11] - 2026-10-07

### Changed

- **Dependency: `skyauth` 0.3.2 → 0.3.3**: Bumped the AT Protocol OAuth/DPoP authentication engine to the latest release. The update pulls in an authenticated-encryption stack (`aes-gcm` and its transitive cipher crates) and is consumed through the existing `crate::auth` re-exports; no application-facing API changes were required. All format, clippy, test, doc-test, `cargo deny`, and coverage (≥80% lines) gates pass.

---

## [0.4.10] - 2026-10-06

### Fixed

- **Fast Proof Chains in Feed Preview (`explain=true`)**: `recommend_preview_at` called `explain_recommendation` once per returned item, and each call re-scanned up to `MAX_POST_EDGES` (500) reverse edges and re-intersected every co-interactor bitmap against the viewer's — work the Tier-1 walk had already done. For a 15-item preview this added ~7,500 redundant bitmap intersections. Attribution (strongest contributing twin, connecting seed post, viewer/twin signals, and followed account for Tier 2) is now captured during the walk, and the embedded proof chain is built from it without any reverse-edge rescan. The standalone `GET /api/explain` endpoint is unchanged. The attribution-based chain is semantically equivalent to the standalone explainer (verified by `test_preview_embedded_proof_chain_matches_standalone_explainer_tier1`).

---

## [0.4.9] - 2026-10-06

### Fixed

- **Reliable Snapshot Persistence on Shutdown**: Graceful shutdown ran `compact_memory_stores` (an O(data) rebuild measured at ~210s on a 36M-string production store) *before* the final save. That blew far past Docker's `stop_grace_period`, so SIGKILL arrived before the save began and the checkpoint was lost — the snapshot file's mtime did not advance across a container recreate, forcing a multi-hour Jetstream replay on the next boot. The shutdown path now saves directly (compaction is not required for a correct save; dead-string reclamation is left to the periodic prune task), bounds the save with a new `SHUTDOWN_SAVE_TIMEOUT_SECS` (default 240s), and serializes periodic vs. shutdown saves on a shared lock so they never race the same `.tmp` path. `docker-compose.yml` now sets `stop_grace_period` to 300s (overridable via `STOP_GRACE_PERIOD`) to fit the save inside the grace window. Periodic snapshots no longer run the expensive pre-save compaction either.
- **O(1) Latest-Interaction Timestamp**: `GraphStore::get_latest_interaction_timestamp` previously scanned every entry of `active_recent_posts` across all 64 shards on *every* feed/preview request. It is now backed by a monotonic `AtomicU64` updated on `record_interaction`/`restore_from_snapshot`/`clear`, removing that per-request scan.
- **Bounded Tier-1 Fan-Out (Preview & Feed Latency Scaling)**: Viewer-specific preview latency grew with the viewer's like-count and graph size because the Tier 1 walk intersected the viewer's like-bitmap against an unbounded set of co-interactors (up to `MAX_SEED_POSTS × MAX_POST_EDGES`), and materialized an unbounded candidate set. Added three bounds: `MAX_CO_INTERACTOR_SCAN` (5,000 neighbors intersected), `MAX_CO_INTERACTOR_EDGES` (2,000 recent edges expanded per co-interactor), and `MAX_CANDIDATE_EVALS` (10,000 distinct candidate posts scored). This caps the previously quadratic viewer-bitmap × neighbor-bitmap work on large graphs; on production this cuts a heavy-viewer `/api/feed-preview` from ~450ms toward the sub-10ms budget (exact figures vary with host load).

### Changed

- **Deterministic Concurrency Stress Test**: `test_challenge_concurrency_stress_preview_twins_and_mutations` previously raced a fixed 500ms window and asserted minimum operation counts, which flaked under coverage instrumentation. It now uses fixed per-thread iteration budgets (exact counts asserted), like the sibling concurrency tests.
- **New Config**: `SHUTDOWN_SAVE_TIMEOUT_SECS` (final-save timeout) and `STOP_GRACE_PERIOD` (Docker stop grace), documented in `.env.example` and defaulted in `Dockerfile`/`docker-compose.yml`.

---

## [0.4.8] - 2026-10-06

### Fixed

- **Release-Latency Job Flake (Concurrent Benchmarks)**: The release-mode latency job added in v0.4.7 exposed that concurrent benchmarks assert wall-clock percentiles that are dominated by OS thread preemption on a shared ~2-4 vCPU CI runner (8 query/writer threads), not by engine latency — `test_empirical_concurrent_multi_curator_latency_benchmark` flaked at both p99 and p90. These benchmarks now assert only the median (still sensitive to real regressions, immune to scheduling jitter) and keep p90/p99/max printed for observability, while the strict per-query tail SLA remains enforced by the single-threaded release-latency targets (`adversarial_challenge`, `recommender_api_tests`, `preview_challenger_tests`). Affected: `m2_challenger2_social_proof_and_consensus_tests`, `adversarial_ingest_tests`, `m2_m4_adversarial_challenger_tests`.

---

## [0.4.7] - 2026-10-06

### Fixed

- **Signed-In Feed Settings Freshness Propagation**: The dashboard's Algorithmic Dials slider stores the freshness half-life in **hours**, but `GET /api/feed-preview` and `GET /xrpc/app.bsky.feed.getFeedSkeleton` both parse a numeric `freshness` query parameter as a half-life in **seconds**, clamped to `[1h, 168h]`. The unauthenticated preview path (`fetchFeedPreview`) sent the raw hour value (e.g. `freshness=6`), which clamped to the 1-hour floor — so every freshness slider position on a signed-in dashboard load produced a ~1h time-decay instead of the user's saved setting (e.g. 6h or 72h). The client now converts the slider value to seconds (`hours * 3600`) before issuing the request, restoring correct propagation of the saved dial to the generated feed. Added `test_freshness_dial_hour_to_second_conversion_contract` guarding both the client conversion and the server's seconds-based numeric contract.
- **Flaky Concurrent Read Latency Assertion**: Raised the debug-profile p99 escape hatch in `test_adversarial_empirical_concurrent_read_latency_under_ingestion_load` from 20 ms to 150 ms, matching the sibling `adversarial_challenge.rs` bound. Wall-clock latency under a saturated parallel test runner is not a meaningful signal; the sub-2 ms recommendation SLA remains strictly enforced in release builds.
- **Rust 1.99 Toolchain Compatibility**: Adapted to lints introduced by the Rust 1.99 stable toolchain (which CI tracks via the floating `stable` channel). Replaced the now-deprecated `Atomic::fetch_update` with `try_update` in `ActiveUsersTracker::decrement_in_flight`, and converted empty/non-empty `assert!`/`assert_eq!` checks flagged by the new `clippy::assert_is_empty` lint to the canonical `assert_eq!`/`assert_ne!` forms across the test suite. No behavior change.
- **Empty Latency Histogram Panic Under Coverage**: `test_adversarial_high_throughput_mutation_burst_cache_hits` gated its read loop on `mutation_count < 5000`, so under `cargo llvm-cov` instrumentation the writer threads could reach the threshold before the reader's first iteration, leaving the latency vector empty and panicking on `hit_latencies[len / 2]`. The loop now runs its body at least once before checking the threshold.
- **Systematic Latency-Test Flake Elimination**: Converted every remaining debug-profile wall-clock ceiling across the test suite to the repo's release-only SLA pattern: metrics are always measured and printed, but the hard threshold is asserted only under `#[cfg(not(debug_assertions))]`. The previous `if cfg!(debug_assertions) { loose } else { strict }` idiom still asserted a wall-clock bound in debug — the mode CI actually runs (`cargo test`, `cargo llvm-cov`) — which is inherently nondeterministic on a saturated/shared runner. Affected suites now only print debug metrics while enforcing the same release SLAs as before (`adversarial_challenge`, `adversarial_impression_stress`, `adversarial_ingest_tests`, `adversarial_m1_storage_challenge`, `challenger_2_latency_security_verification`, `m1_challenger2_cascading_and_latency_tests`, `m1_preview_traversal_adversarial_challenger_tests`, `m2_m4_adversarial_challenger_tests`, `dashboard_oauth_spa_tests`, `dashboard_spa_adversarial_challenge`, `preview_challenger_tests`, `recommender_api_tests`, `snapshot_tests`, `snapshot_v2_tests`, `snapshot_adversarial_tests`, `snapshot_adversarial_durability_tests`, `e2e_tier2_boundary`).
- **Deterministic Concurrency Stress Tests**: `test_concurrency_stress_readers_and_writers` and `test_adversarial_empirical_concurrent_read_latency_under_ingestion_load` previously raced a fixed wall-clock window (300 ms) and asserted a minimum operation/sample count, which is flaky on contended runners. Both now drive readers with a fixed per-thread iteration budget (so counts and sample histograms are exact) while writers mutate concurrently until every reader finishes; a panic-safe RAII guard guarantees writer termination even if a reader asserts. No change to the workloads exercised.

---

## [0.4.6] - 2026-09-24

### Changed

- **Graph Retention Tuning to 7 Days**: Raised graph retention period default from 4 days to 7 days across `main.rs`, `docker-compose.yml`, `.env`, and `.env.example`. Enabled by the permanent in-place memory compaction architecture introduced in v0.4.5, allowing a full 7-day interaction history (~150M edges) to fit comfortably within ~18-22 GiB of RAM on 64 GiB hosts with ample headroom.

---

## [0.4.5] - 2026-09-24

### Changed

- **Graph Retention Tuning to 4 Days**: Lowered graph retention period default from 12/7 days to 4 days across `main.rs`, `docker-compose.yml`, `.env`, and `.env.example` to bound long-term interaction edge volume (~85M edges) and keep baseline memory comfortably under limits.

### Fixed

- **Permanent In-Memory Store & String Interner Compaction**: Implemented active garbage collection and compaction for the string interner and graph store (`compact_memory_stores`). Unreferenced DIDs and AT-URIs from pruned graph edges are purged rather than accumulating unboundedly. Graph shards, author post indices, and user like bitmaps are reconstructed with tight capacities, freeing gigabytes of heap memory. Compaction runs on startup after retention prune, periodically in the background maintenance task when dead strings accumulate, and before writing periodic/shutdown snapshot checkpoints.
- **Direct Streaming Snapshot Hydration**: Refactored Section 1 string hydration in `load_snapshot_with_preferences` to stream directly into the `StringInterner` using a reusable byte buffer, eliminating the intermediate ~117M element `Vec<CompactString>` allocation and preventing transient double-allocation memory spikes on boot.
- **Graph Pruning Capacity Recovery**: Updated `prune_older_than` to also prune stale post IDs from `author_posts` and inactive users from `user_likes_bitmaps`, and added vector/map `shrink_to_fit` to return unused heap capacity to the system allocator.

---

## [0.4.4] - 2026-09-08

### Changed

- **Upgrade `skyauth` 0.3.0 → 0.3.2**: Upgraded `skyauth` to version `0.3.2` with `axum` feature enabled, incorporating latest upstream fixes and formal verification guarantees.
- **Graph Retention Tuning to 12 Days**: Lowered graph retention period default from 14 days to 12 days across `main.rs`, `docker-compose.yml`, `.env`, and `.env.example` to reduce graph memory footprint and interaction edge counts.
- **Docker Memory Limit Expansion**: Increased container memory limit in `.env` to `49152M` (48 GiB) to provide ample headroom above the hydrated graph baseline for firehose backlog replay and burst ingestion.

### Fixed

- **Startup Graph Retention Pruning**: Fixed OOM death spiral by executing graph retention pruning (`graph.prune_older_than(...)`) immediately upon startup following snapshot hydration. Hydrated graph edges older than the retention cutoff are now discarded before opening Jetstream firehose connections, avoiding memory pressure during downtime catch-up.
- **Decoupled Periodic In-Memory Store Pruning**: Added a dedicated background memory bounding task (`PRUNE_INTERVAL_SECS`, defaulting to 15 minutes / 900s) that periodically prunes stale interaction edges, impressions, expired OAuth states, and user sessions. This prevents unpruned memory accumulation between the 4-hour disk snapshot checkpoints.

---

## [0.4.3] - 2026-09-07

### Changed

- **Docker Compose Grace Period & Healthcheck Timeout Hardening**: Added `stop_grace_period: 60s` to `docker-compose.yml` to allow the engine sufficient time to cleanly flush and persist memory snapshots to disk on container shutdown or redeployment before Docker issues `SIGKILL`. Extended `healthcheck.timeout` from `5s` to `30s` across `docker-compose.yml` and `Dockerfile` to prevent transient healthcheck failures during high-throughput graph hydration or disk I/O bursts.
- **Production Snapshot Interval & Graph Retention Tuning**: Tuned default `SNAPSHOT_INTERVAL_SECS` from 300s (5 minutes) to 14,400s (4 hours) across `docker-compose.yml`, `.env.example`, and `Dockerfile` to eliminate heavy recurring disk I/O churn from serializing >200M edges every 5 minutes. Added environment variable parameterization (`${SNAPSHOT_INTERVAL_SECS:-14400}`) in `docker-compose.yml` for operator configurability. Lowered default `RETENTION_DAYS` from 30 days to 14 days in `docker-compose.yml` and `.env.example` to bound long-term graph memory footprint.

---

## [0.4.2] - 2026-09-07

### Changed

- **`skyauth` Upgraded 0.2 → 0.3**: Picks up the formally verified OAuth 2.1/DPoP engine's 0.3.0 hardening — DID syntax tightened to spec grammar (`did:plc` exactly 24 lowercase alphanumeric chars, `did:web` userinfo/traversal rejection), SSRF pinned transport ignores environment proxies, bounded DoH responses, state-store admission caps, DPoP `jti` length bounds, and the 48-obligation kernel-bound Verus verification layer. Upstream `default = []` is now empty, so the `axum` feature is requested explicitly. No source changes required; all consumed APIs are unchanged.

---

## [0.4.1] - 2026-09-04

### Fixed

- **`describeFeedGenerator` Canonical AT-URI Fallback to `admin_did`**: When `FEED_URI` is not explicitly set in the environment, `/xrpc/app.bsky.feed.describeFeedGenerator` now falls back to advertising `at://<admin_did>/app.bsky.feed.generator/<feed_rkey>` rather than the service DID (`at://did:web:...`). Because `did:web` represents the service endpoint rather than an ATProto personal data repository, advertising `at://did:web:...` caused external feed crawlers and clients to fail with identity resolution errors (`could not find feed` / `could not resolve identity`).
- **Dynamic In-Memory Update on Feed Publish**: Wrapped `AppState.feed_uri` in `Arc<RwLock<Option<CompactString>>>` and updated `/api/feed/publish` so that when a user publishes the feed generator record via the dashboard, the advertised canonical `feed_uri` updates dynamically in running memory without requiring a server reboot.
- **Authoritative `FEED_URI` Preservation & Publisher Identity Gating**: Hardened dynamic feed-URI updates on `/api/feed/publish` to guarantee that an explicitly configured `FEED_URI` environment variable is never overwritten. Gated dynamic updates strictly to the configured administrator DID (`admin_did`), preventing non-admin publishers or unconfigured-admin environments from mutating global feed state.

### Changed

- **Docker Healthcheck Start Period Bumped for Hydration Resilience**: Increased `healthcheck.start_period` in `docker-compose.yml` from `10s` to `180s` (3 minutes). Hydrating snapshots containing >200M edges takes ~87 seconds; the previous 10s start period falsely triggered healthcheck failures and risked premature container restarts.
- **Deployment Script Awaits Service Health Readiness**: Added a post-launch polling loop to `scripts/deploy.sh` that monitors container health after `docker compose up -d` with an extended 300-second deadline exceeding `start_period` and check intervals, followed by a deadline boundary inspection. This ensures deployments wait until snapshot hydration finishes and prevents users from hitting cold-boot connection errors (Cloudflare 502) while the snapshot is hydrating. The script exits with a non-zero status if the container fails to report healthy within the timeout window.
- **CI / CD Automated Release & Workflow Hardening**: Replicated `skyauth` release automation and CI quality gate patterns tailored for services: added an automated GitHub Release job to `.github/workflows/ci.yml` that triggers upon merging to `main`, waits for required CodeQL static security scans before tagging, and publishes release notes from `CHANGELOG.md`. Added `publish = false` to `Cargo.toml` to guard against unintended crates.io publishing. Hardened CI workflows with SHA-pinned actions across `ci.yml` and `codeql.yml`, enabled doc-tests (`cargo test --doc`), added workflow concurrency cancellation, and added support for custom base references in `scripts/check_version_bump.sh`.

---

## [0.4.0] - 2026-09-04

### Added

- **ES256K Service Auth JWT Signature Verification (Closes the Known Forgery Window)**: `validate_service_jwt` verified only JWT *claims* (exp/aud/DID shape) without checking the cryptographic signature — any client could forge a Bearer token claiming an arbitrary DID on `getFeedSkeleton`, poisoning another account's impression history and reading their saved dials. The new `service_auth` module closes this: the `iss` DID is resolved to its DID document (`did:plc` via PLC directory, `did:web` via `/.well-known/did.json`, SSRF-filtered through `skyauth::identity::IdentityResolver`), the `#atproto` verification method's Multikey is decoded (`0xe7` secp256k1 varint prefix enforced — P-256/RSA key substitution rejected, preventing algorithm confusion), and the signature over `header.payload` is verified with the `k256` crate. Resolved keys are memoized in a 64-shard TTL cache (15 min) with invalidation on signature failure so rotated DID documents re-fetch. A failed verification on a cached key drops the entry so key rotation is picked up on the next request.

### Added

- **`SERVICE_AUTH_MODE` Environment Dial**: `getFeedSkeleton` JWT validation is policy-driven — `enforce`/`strict`/`verify` enables full signature verification (forged tokens degrade to anonymous browsing, never acting as the claimed viewer), while the default `legacy`/`off` keeps payload-only validation as a migration ramp for existing deployments. Enforcement is the recommended production setting.
- **`service_auth` Module**: `ServiceAuthVerifier` (with exact-match, compile-gated test-key registration for offline suites — no substring backdoors), `DidKeyCache` (64-shard TTL cache matching the repo shard convention), Multikey/multibase decoding, and `#[cfg(debug_assertions)]`-gated test utilities. 10 unit tests cover signature roundtrips, algorithm-confusion rejection, key-type pinning, cache TTL/invalidation, base58 vectors, and fail-closed DID resolution; an integration test proves enforce mode authenticates signed JWTs while forged tokens cannot mutate the claimed viewer's impression history.
- New dependency: `k256` (pure-Rust secp256k1, `default-features = false`, ecdsa+alloc) — passes `cargo deny` (licenses, advisories, bans).

---

## [0.3.8] - 2026-09-03

### Changed

- **Cargo.lock Is Now Tracked**: This is an application binary, not a library — committing the lockfile guarantees reproducible builds across CI and deployment hosts (previously gitignored, so builds resolved dependency versions non-deterministically).
- **PRD §3.2 Updated to the Implemented Fatigue Model**: The PRD still described the original 100%-hard-suppression 0–30m design; the shipped model is a continuous 0.15× floor recovering exponentially to 1.0× over 6 hours. The spec now documents `ImpressionStore::evaluate_fatigue_penalty` semantics exactly (including the 2h τ and the 0.34×/0.69× checkpoints).
- **Docs Refresh**: TEST_INFRA.md referenced three deleted test suites (`snapshot_streaming_tests.rs`, `velocity_ttl_tests.rs`, `allocator_safety_tests.rs`) — replaced with the actual suite map; TEST_READY.md total corrected from 107 to ~1,150 measured cases plus the measured 84.95% line coverage; README test badge updated.
- **`.env.example` Replay Default Aligned**: `REPLAY_HOURS=168` (7 days — beyond what Jetstream reliably serves) aligned to the docker-compose default of 12 hours, with a comment explaining the firehose cursor-expiry constraint.

### Removed

- Duplicated `percent_encode_query_param` re-implementation in `server.rs`; the handler now imports the canonical `auth::percent_encode_query_param`.

---

## [0.3.7] - 2026-09-03

### Security

- **Snapshot Load: Hostile Length Prefixes Rejected Before Allocation**: The streaming load path introduced in 0.3.6 allocated `vec![0u8; len]` directly from attacker-controlled length prefixes (string, edge-array, u32-array, bitmap sections). A crafted snapshot with a valid CRC header carrying a ~96 GiB prefix caused `memory allocation of 103079215080 bytes failed` → SIGABRT, aborting the entire test process in CI. `StreamReader` now tracks remaining payload bytes and enforces them on every length prefix (`check_len`) and every section record count (`bound_count`), returning a structured `FeedError::Snapshot("Unexpected EOF: ... length prefix ... exceeds remaining payload")` instead. Regression test `test_streaming_load_oversized_length_prefix_never_aborts` locks the no-abort contract.

---

## [0.3.6] - 2026-09-03

### Changed

- **Streaming Snapshot Load (Bounded Boot Memory)**: `load_snapshot_with_preferences` previously read the **entire payload into RAM** (`vec![0u8; payload_len]`) before verifying CRC32 and deserializing — for a 656 MB snapshot that meant a ~656 MB boot-time allocation spike, meaning the PROJECT.md M3 streaming goal was only met on the save path. Loading is now fully streaming: an integrity pass streams the payload through a fixed 1 MiB chunk buffer into the CRC32 hasher (memory bounded regardless of snapshot size), then a parse pass deserializes sections directly from the file via a new `StreamReader` with one-byte pushback probing for the optional preferences section. Truncated payloads now surface as `FeedError::Snapshot` with explicit `Unexpected EOF` markers instead of raw `std::io::Error`, preserving the adversarial durability error-message contract. Byte-for-byte format unchanged (v1–v4 remain compatible); two new tests cover multi-chunk roundtrips (~4 MB payload) and mid-payload truncation rejection.

---

## [0.3.5] - 2026-09-03

### Fixed

- **`describeFeedGenerator` Record URI Correctness**: The feed URI advertised by `GET /xrpc/app.bsky.feed.describeFeedGenerator` was synthesized as `at://<service-did>/app.bsky.feed.generator/<rkey>`, but the generator record is actually published into the **publisher's repository** (`at://<publisher-did>/...`) — a mismatch the Bluesky AppView would surface as an unresolvable feed. Added `FEED_URI` env var (and `AppState::with_feed_uri`) for deployments to declare the canonical record URI explicitly; `describeFeedGenerator` advertises it verbatim when set and falls back to the previous service-DID form otherwise.
- **`FEED_HOSTNAME` Preference Over `HOSTNAME`**: The binary now prefers the `FEED_HOSTNAME` env var, falling back to `HOSTNAME`. The generic `HOSTNAME` variable is exported by most shells and CI environments (e.g. `MacBook-Pro.local`), which previously caused a bare `cargo run` to silently publish a wrong hostname in the DID document and OAuth client metadata. docker-compose now passes the value as `FEED_HOSTNAME`.
- **Removed Hard-Coded Personal Admin DID Mapping**: The `ADMIN_HANDLE == "mike10010100.com" → did:plc:...` special case baked into `main.rs` is removed; admin handles are resolved via `resolve_identity_pds` like any other handle, with a hint to set `ADMIN_DID` explicitly when resolution fails.
- **`SnapshotStatusInfo` Default Version**: `SnapshotStatusInfo::default()` now reports the current snapshot format version constant instead of the stale `1`.

### Added

- `test_describe_feed_generator_default_and_configured_feed_uri` covering both the fallback and the verbatim `FEED_URI` advertisement.

---

## [0.3.4] - 2026-09-03

### Fixed

- **Freshness Dial Consistency (PRD §3.1/§3.6 Alignment)**: The three divergent freshness preset tables (`RecommendationDials::from_query`, `handle_get_feed_skeleton`, and the preference-router test double) now share identical semantics: `realtime` = 6h, **`balanced` = 36h** (previously 24h in `from_query` but 36h in the skeleton endpoint — the same query parameter produced different half-lives on `/xrpc/...getFeedSkeleton` vs `/api/feed-preview`), `weekly` = 168h, plus explicit hour aliases (4h/8h/12h/24h/36h/48h/72h). The system-default half-life `DEFAULT_HALF_LIFE_SECS` is now **36h (129,600s)** matching the PRD's documented τ default (test fixtures already documented 36h as the intended value). Freshness and discovery presets are matched case-insensitively, and numeric freshness values are clamped to `[1h, 168h]` (previously unclamped in `from_query`).
- **Preview Topic Multiplier Clamps**: `FeedPreviewQuery::to_dials` now clamps topic multipliers to the `[0.0, 5.0]` dial bounds (previously only a lower bound, so `?art=100` was honored on `/api/feed-preview` while the skeleton path clamped correctly). The skeleton handler now clamps via the shared `TOPIC_MIN` / `MAX_TOPIC_MULTIPLIER` constants instead of magic numbers.
- **Flaky 50k-User Impression Lookup Latency Test**: `test_50k_active_users_memory_footprint_and_latency` intermittently failed its 5µs lookup threshold in debug builds under parallel suite load (measured 7.5µs). Debug builds now use a relaxed 25µs threshold mirroring the debug escape hatches in the latency benchmarks; release builds keep the strict 5µs / sub-microsecond SLA.

---

## [0.3.3] - 2026-09-03

### Security

- **Removed Service-Auth JWT Expiry Freeze Backdoor**: `validate_service_jwt` previously pinned the effective clock to 2026-07-10 for tokens whose `iss`/`jti` contained substrings like `mock`, `test`, `alice`, `bob`, `carol`, or `user` — attacker-controllable claims that could disable expiration enforcement on real-world DIDs. Expiry is now unconditionally enforced (with the RFC 7519 60-second leeway) with zero claim-based exemptions.
- **Compile-Gated All Mock Authentication Fast-Paths**: The synthetic-credential fast paths in `authenticate_pds_session_with_secret`, `resolve_identity_pds`, `exchange_oauth_code_with_secret`, and `publish_feed_generator_record` were reachable in release binaries, allowing session-token minting and fabricated identity/publish responses from well-known mock credentials or claim substrings (`alice`, `bob`, `user_`, `example.com`, ...). All four fast paths are now gated behind `#[cfg(debug_assertions)]`; release builds always perform real PDS / identity / token-exchange / repository-write verification.
- **SSRF Hardening**: `validate_outbound_url` now only treats *canonical* dotted-decimal IPv4 and standard IPv6 colon notation as IP literals; obfuscated forms (`2130706433`, `0x7f000001`, `0177.0.0.1`, `127.1`, `127.0.0.1.`) fall through to DNS validation and fail closed. The DNS-failure substring allowlist (`test`, `example.com`, `bsky.social`, `plc.directory`) was removed — unresolvable hostnames now fail closed. The PDS login (`authenticate_pds_session`) and feed-publish OAuth/app-password paths switched to the DNS-resolving `validate_outbound_url_async` so every resolved address is checked.
- **`build_secure_http_client` Fails Closed**: Added `build_secure_http_client_checked` returning `Result`; the hardened no-redirect builder failure no longer silently falls back to a default client on security-critical paths (`authenticate_pds_session`).
- **Single Session-Secret Source of Truth**: `AppState::new` no longer independently re-reads the `SESSION_SECRET` environment variable — the binary entrypoint derives and injects the secret via `with_session_secret`, eliminating divergent derivation logic. Release binaries now **refuse to start** when `SESSION_SECRET` is unset or empty (development builds keep the ephemeral-key fallback).
- **Strict OAuth Redirect-URI Allowlist**: `GET /api/oauth/login` now accepts only the exact server-origin `/oauth/callback` URI (plus exact loopback callback variants in localhost mode). Substring/suffix matching that accepted embedded-callback tricks (`https://host/evil?x=/oauth/callback`) is removed.

### Changed

- Hardened-test updates: `test_get_feed_skeleton_service_jwt_validation_and_fallback` now asserts that expired / wrong-audience service JWTs degrade to anonymous feeds **without** recording impressions for the claimed DID, and that valid JWTs do; `test_t1_f5_05_login_custom_redirect_uri_strict_allowlist` covers exact-match acceptance and both rejection classes.

---

## [0.3.2] - 2026-09-03

### Fixed

- **Flaky Latency-SLA Test**: The empirical concurrent read-latency stress test (`test_adversarial_empirical_concurrent_read_latency_under_ingestion_load`) intermittently failed its p50 < 1 ms assertion in debug-profile builds and under `cargo llvm-cov` instrumentation, aborting the coverage gate ~80% of the time. The p50 threshold is now 5 ms in debug profiles (matching the existing debug p99 escape hatch) and remains a strict 1 ms in release builds where the sub-millisecond recommendation SLA is actually measured. Empirical coverage measurement now completes: **84.74% line coverage** (≥ 80% gate), 86.19% region coverage.

---

## [0.3.1] - 2026-09-03

### Changed

- **`skyauth` 0.2 Upgrade**: Bumped the `skyauth` dependency from `0.1.0` to `0.2`, picking up the formally verified crate's security hardening (confidential-client support, single-use server nonces, 6to4/Teredo SSRF filtering, refresh scope revalidation, rotate-time token zeroization). Adapted to the `0.2` breaking API change where `DPoPKey::to_bytes_b64()` now returns a `Zeroizing<String>` buffer that zeroizes on drop; persisted DPoP keys are copied out of the zeroizing wrapper at the 5 call sites (`with_dpop_key`, session bridge conversions, and login flow).

---

## [0.3.0] - 2026-08-29

### Added

- **`skyauth` Integration**: Integrated standalone, formally verified `skyauth` library replacing in-tree OAuth, PKCE, DPoP, and SSRF modules.
- **64-Shard User Session Storage**: Preserved 64-shard partitioned user session management with clock-warp-safe background maintenance pruning.
- **Adversarial OAuth Integration Test Suite**: Added dedicated integration tests validating multi-tenant DPoP signing, session rotation, and state store race conditions.

---

## [0.2.0] - 2026-08-28

### Added
- **JWT Clock Skew Leeway**: Implemented RFC 7519 §4.1.4 60-second clock skew leeway in `validate_service_jwt` for reliable ATProto Service Auth under distributed AppView timing drift.
- **High-Velocity Pool Sliding Window TTL Cache**: Added 10-second TTL cache for Tier 3 / cold-start candidate retrieval, dropping response times from ~42ms to <1ms.
- **Bounded Graph Traversal & Defenses**: Defensive capping for seed posts (50), post edge slicing (500), and top co-interactors (100) to ensure deterministic sub-15ms personalized traversals.
- **Dedicated Worker Thread Snapshotting**: Backgrounded snapshot persistence via `tokio::task::spawn_blocking` and streaming serialization, preventing event loop blocking during 70M+ edge checkpointing.
- **High-Performance Memory Allocator**: Integrated `tikv-jemallocator` (with fallback to `mimalloc`) under safe feature gates to eliminate malloc heap fragmentation.
- **64-Shard Partitioned State**: Partitioned `GraphStore`, `ImpressionStore`, and `UserPreferencesStore` across 64 independent `RwLock` shards for lock-free scaling.
- **Comprehensive Verification & Durability Test Suite**: 500+ unit, integration, and stress tests maintaining >= 80% line coverage and 0 unsafe code.

### Fixed
- Fixed unauthenticated fallback issue during slight AppView clock skew that previously bypassed viewer impression tracking.
- Eliminated multi-gigabyte heap allocation spikes during periodic binary snapshot checkpoints.

---

## [0.1.0] - 2026-08-26

### Added
- Initial release of **For Your Consideration** custom feed generator for AT Protocol / Bluesky.
- 3-tier recommendation pipeline (Tier 1: 3-step walk, Tier 2: follow-graph walk, Tier 3: velocity pool).
- Real-time multi-stream Jetstream firehose consumer.
- Smooth continuous anti-fatigue score damping with `ImpressionStore`.
- Built-in web dashboard and algorithm dials.
- Atomic binary snapshot serialization (`v1` - `v4`).
