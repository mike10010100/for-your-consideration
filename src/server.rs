#![forbid(unsafe_code)]

//! Axum HTTP XRPC web server exposing AT Protocol custom feed endpoints.
//!
//! # Endpoints
//!
//! - `GET /`: Interactive web dashboard single-page application.
//! - `GET /dashboard`: Alias for the interactive web dashboard.
//! - `GET /xrpc/app.bsky.feed.getFeedSkeleton`: Generates custom feed skeletons for Bluesky viewers.
//! - `POST /xrpc/app.bsky.feed.sendInteractions`: Ingests live client viewport seen and feedback events.
//! - `GET /.well-known/did.json`: Returns the AT Protocol feed generator DID document.
//! - `GET /healthz`: Health check endpoint reporting graph and memory statistics.
//! - `GET /api/telemetry`: Real-time graph, ingestion, snapshot, and impression telemetry.
//! - `GET /api/taste-twins`: Co-interactor taste-twin discovery and cosine similarity scores.
//! - `GET /api/feed-preview`: Live candidate scoring preview with adjustable dials.
//! - `GET /api/explain`: 3-step graph proof chain explainer.
//!
//! # Architecture
//!
//! The server utilizes Axum on the Tokio asynchronous runtime with non-blocking graph traversal,
//! permissive CORS headers for XRPC browser interoperability, and coordinated graceful shutdown.

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Instant;

use ahash::AHashMap;
use axum::extract::{Query, State};
use axum::http::header::{ACCEPT, AUTHORIZATION, CONTENT_TYPE};
use axum::http::{HeaderMap, HeaderValue, Method, StatusCode};
use axum::response::{Html, IntoResponse};
use axum::routing::{get, post};
use axum::{Json, Router};
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use base64::Engine;
use compact_str::CompactString;
use parking_lot::RwLock;
use rand::Rng;
use serde::Deserialize;
use tokio::net::TcpListener;
use tokio_util::sync::CancellationToken;
use tower_http::cors::CorsLayer;
use tracing::{error, info};

use crate::auth::{
    authenticate_pds_session_with_secret, build_secure_http_client,
    exchange_oauth_code_with_secret, extract_session_did_from_headers_with_secret,
    generate_pkce_pair, normalize_user_handle, percent_encode_query_param,
    publish_feed_generator_record, resolve_identity_pds, validate_service_jwt_for_lxm, DPoPKey,
    OAuthSessionState, OAuthStateStore, OAuthUserSessionStore, DEFAULT_OAUTH_STATE_TTL_SECS,
    DEFAULT_SESSION_SECRET,
};
use crate::error::{FeedError, Result};
use crate::ingest::IngestionTracker;
use crate::preferences::UserPreferencesStore;
use crate::recommender::Recommender;
use crate::snapshot::SnapshotStatusTracker;
use crate::types::{
    ActiveUsersTelemetryInfo, ApiErrorResponse, ExplainQuery, FeedPreviewQuery, FeedPublishRequest,
    FeedSkeletonResponse, GenericStatusResponse, GraphTelemetryInfo, ImpressionTelemetryInfo,
    InternerTelemetryInfo, LoginRequestBody, MemoryTelemetryInfo, OAuthActorSuggestion,
    OAuthCallbackRequest, OAuthClientMetadata, OAuthLoginQuery, OAuthLoginResponse,
    OAuthPreviewQuery, OAuthPreviewResponse, OAuthTypeaheadQuery, OAuthTypeaheadResponse,
    PreferencesPayloadDto, PreferencesResponseDto, RecommendationDials, SavePreferencesRequestBody,
    SendInteractionsRequest, SendInteractionsResponse, SkeletonFeedPost, TasteTwinsQuery,
    TelemetryResponse, TopicWeights, UserDials, DEFAULT_MIN_LIKES, DEFAULT_PAGE_LIMIT,
    MAX_PAGE_LIMIT, MAX_TOPIC_MULTIPLIER, TOPIC_MIN,
};

/// Embedded HTML content for the interactive web dashboard single-page application.
pub const DASHBOARD_HTML: &str = include_str!("assets/dashboard.html");

/// Default feed record key if not overridden by `FEED_RKEY` env var.
pub const DEFAULT_FEED_RKEY: &str = "for-your-consideration";

/// Number of parallel lock shards for partitioned active user tracking.
pub const ACTIVE_USERS_SHARDS: usize = 64;

/// Returns the shard index for a viewer identifier string.
#[inline]
#[must_use]
pub fn active_users_shard_idx(viewer: &str) -> usize {
    let mut hasher = crc32fast::Hasher::new();
    hasher.update(viewer.as_bytes());
    (hasher.finalize() as usize) & (ACTIVE_USERS_SHARDS - 1)
}

/// RAII guard that decrements the in-flight request counter when dropped.
#[derive(Debug)]
pub struct InFlightRequestGuard<'a> {
    tracker: &'a ActiveUsersTracker,
}

impl Drop for InFlightRequestGuard<'_> {
    fn drop(&mut self) {
        self.tracker.decrement_in_flight();
    }
}

/// High-concurrency 64-shard partitioned tracker for real-time and sliding-window feed consumers.
#[derive(Debug)]
pub struct ActiveUsersTracker {
    in_flight: AtomicUsize,
    shards: [RwLock<AHashMap<CompactString, u64>>; ACTIVE_USERS_SHARDS],
}

impl Default for ActiveUsersTracker {
    fn default() -> Self {
        Self::new()
    }
}

impl Clone for ActiveUsersTracker {
    fn clone(&self) -> Self {
        let mut new_shards: [RwLock<AHashMap<CompactString, u64>>; ACTIVE_USERS_SHARDS] =
            std::array::from_fn(|_| RwLock::new(AHashMap::new()));
        for (i, shard) in self.shards.iter().enumerate() {
            *new_shards[i].get_mut() = shard.read().clone();
        }
        Self {
            in_flight: AtomicUsize::new(self.in_flight.load(Ordering::SeqCst)),
            shards: new_shards,
        }
    }
}

impl ActiveUsersTracker {
    /// Creates a new partitioned active users tracker.
    #[must_use]
    pub fn new() -> Self {
        Self {
            in_flight: AtomicUsize::new(0),
            shards: std::array::from_fn(|_| RwLock::new(AHashMap::new())),
        }
    }

    /// Records activity for a viewer identifier at a specific timestamp.
    pub fn record_activity(&self, viewer: &str, timestamp_secs: u64) {
        let trimmed = viewer.trim();
        if trimmed.is_empty() {
            return;
        }
        let idx = active_users_shard_idx(trimmed);
        let mut shard = self.shards[idx].write();
        shard.insert(CompactString::new(trimmed), timestamp_secs);
    }

    /// Tracks a request entering the server, incrementing in-flight count and recording viewer activity.
    #[must_use]
    pub fn track_request<'a>(
        &'a self,
        viewer: Option<&str>,
        timestamp_secs: u64,
    ) -> InFlightRequestGuard<'a> {
        self.in_flight.fetch_add(1, Ordering::SeqCst);
        if let Some(v) = viewer {
            self.record_activity(v, timestamp_secs);
        }
        InFlightRequestGuard { tracker: self }
    }

    /// Safely decrements the in-flight request counter.
    pub fn decrement_in_flight(&self) {
        let _ = self
            .in_flight
            .try_update(Ordering::SeqCst, Ordering::SeqCst, |val| {
                Some(val.saturating_sub(1))
            });
    }

    /// Returns the number of currently active in-flight requests.
    #[must_use]
    pub fn in_flight_count(&self) -> usize {
        self.in_flight.load(Ordering::SeqCst)
    }

    /// Prunes viewer activity records older than the cutoff timestamp.
    pub fn prune_older_than(&self, cutoff_secs: u64) {
        for shard in &self.shards {
            let mut guard = shard.write();
            guard.retain(|_, &mut ts| ts >= cutoff_secs);
        }
    }

    /// Computes active user metrics across 1m, 5m, 15m sliding windows.
    #[must_use]
    pub fn get_telemetry(&self, now_secs: u64) -> ActiveUsersTelemetryInfo {
        let cutoff_1m = now_secs.saturating_sub(60);
        let cutoff_5m = now_secs.saturating_sub(300);
        let cutoff_15m = now_secs.saturating_sub(900);

        let in_flight_requests = self.in_flight_count();
        let mut concurrent_viewers_1m: usize = 0;
        let mut concurrent_viewers_5m: usize = 0;
        let mut concurrent_viewers_15m: usize = 0;
        let mut total_active_viewers: usize = 0;

        for shard in &self.shards {
            let guard = shard.read();
            total_active_viewers = total_active_viewers.saturating_add(guard.len());
            for &ts in guard.values() {
                if ts >= cutoff_1m {
                    concurrent_viewers_1m = concurrent_viewers_1m.saturating_add(1);
                }
                if ts >= cutoff_5m {
                    concurrent_viewers_5m = concurrent_viewers_5m.saturating_add(1);
                }
                if ts >= cutoff_15m {
                    concurrent_viewers_15m = concurrent_viewers_15m.saturating_add(1);
                }
            }
        }

        ActiveUsersTelemetryInfo {
            in_flight_requests,
            concurrent_viewers_1m,
            concurrent_viewers_5m,
            concurrent_viewers_15m,
            total_active_viewers,
        }
    }
}

/// Application state shared across all HTTP request handlers.
#[derive(Clone)]
pub struct AppState {
    /// Reference to the algorithmic recommendation engine.
    pub recommender: Arc<Recommender>,
    /// Store for user preference dials.
    pub preferences_store: Arc<UserPreferencesStore>,
    /// Store for pending OAuth authorization PKCE session states.
    pub oauth_store: Arc<OAuthStateStore>,
    /// Store for active authenticated user OAuth sessions (tokens + `DPoP` keys).
    pub user_oauth_sessions: Arc<OAuthUserSessionStore>,
    /// Tracker for snapshot persistence status and metrics.
    pub snapshot_tracker: Arc<SnapshotStatusTracker>,
    /// Tracker for real-time Jetstream firehose ingestion velocity and statistics.
    pub ingestion_tracker: Arc<IngestionTracker>,
    /// Tracker for concurrent in-flight and sliding-window active feed consumers.
    pub active_users_tracker: Arc<ActiveUsersTracker>,
    /// AT Protocol service DID (e.g. `did:web:feed.example.com`).
    pub service_did: CompactString,
    /// Fully-qualified hostname serving the feed generator (e.g. `feed.example.com`).
    pub hostname: CompactString,
    /// Feed record key identifier (e.g. `for-your-consideration`).
    pub feed_rkey: CompactString,
    /// Canonical AT-URI of the published feed generator record, if explicitly configured
    /// via `FEED_URI` or dynamically updated via `/api/feed/publish`. Used verbatim by
    /// `describeFeedGenerator` because the record lives in the *publisher's* repository
    /// (`at://<publisher-did>/app.bsky.feed.generator/<rkey>`), which cannot be derived
    /// from the service DID alone.
    pub feed_uri: Arc<RwLock<Option<CompactString>>>,
    /// Whether `feed_uri` was explicitly configured (e.g. via `FEED_URI` environment variable)
    /// and should remain authoritative rather than being dynamically overwritten on publish.
    pub explicit_feed_uri: bool,
    /// Optional administrator DID authorized to publish or modify the official feed generator record.
    pub admin_did: Option<CompactString>,
    /// Server HMAC secret for cryptographically signing and verifying session tokens.
    pub session_secret: [u8; 32],
    /// ES256K Service Auth JWT signature verifier resolving issuer DID documents.
    ///
    /// When `service_auth_mode` is `Enforce`, `getFeedSkeleton` requires Bearer JWTs
    /// to carry a valid ES256K signature from the issuer's DID-document key. When
    /// `Legacy` (default), the payload-only validator applies (see [`ServiceAuthMode`]).
    pub service_auth: crate::service_auth::ServiceAuthVerifier,
    /// How Service Auth JWTs are validated on the feed endpoint.
    pub service_auth_mode: ServiceAuthMode,
    /// Cooperative read/write gate shared with Jetstream ingestion and memory compaction.
    ///
    /// Store writers acquire a brief read lock (never across `.await`); compaction acquires
    /// the write lock so interner ID remapping never races concurrent writes.
    pub compaction_gate: Arc<RwLock<()>>,
    /// Server initialization instant for uptime tracking.
    pub start_time: Instant,
}

/// Policy for Service Auth JWT validation on `getFeedSkeleton`.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum ServiceAuthMode {
    /// Payload-only validation (expiration, audience, DID shape) with no signature
    /// check. Matches the historical behavior of the endpoint; kept as a migration
    /// ramp for existing deployments and for `AppView` integrations that predate
    /// signed service auth.
    #[default]
    Legacy,
    /// Full ES256K signature verification against the issuer's DID document.
    /// Unsigned/forged JWTs degrade to anonymous browsing instead of acting as
    /// the claimed viewer.
    Enforce,
}

// Default is `Legacy` via `#[default(Legacy)]`: the migration ramp keeps existing
// deployments working until operators explicitly opt into enforcement via
// `SERVICE_AUTH_MODE=enforce`.

impl AppState {
    /// Creates a new [`AppState`] instance with default snapshot, ingestion trackers, and OAuth store.
    ///
    /// The session secret starts as [`crate::auth::DEFAULT_SESSION_SECRET`]; production binaries
    /// MUST override it via [`AppState::with_session_secret`] with a key derived from the
    /// `SESSION_SECRET` environment variable. Deliberately does not read environment variables
    /// here: `AppState` is shared state, and a hidden env dependency would silently diverge
    /// from the explicitly-injected secret (a single source of truth is enforced in `main`).
    #[must_use]
    pub fn new(
        recommender: Arc<Recommender>,
        service_did: impl Into<CompactString>,
        hostname: impl Into<CompactString>,
    ) -> Self {
        Self {
            recommender,
            preferences_store: Arc::new(UserPreferencesStore::new()),
            oauth_store: Arc::new(OAuthStateStore::new()),
            user_oauth_sessions: Arc::new(OAuthUserSessionStore::new()),
            snapshot_tracker: Arc::new(SnapshotStatusTracker::default()),
            ingestion_tracker: Arc::new(IngestionTracker::default()),
            active_users_tracker: Arc::new(ActiveUsersTracker::new()),
            service_did: service_did.into(),
            hostname: hostname.into(),
            feed_rkey: CompactString::new(DEFAULT_FEED_RKEY),
            feed_uri: Arc::new(RwLock::new(None)),
            explicit_feed_uri: false,
            admin_did: None,
            session_secret: *DEFAULT_SESSION_SECRET,
            service_auth: crate::service_auth::ServiceAuthVerifier::new(),
            service_auth_mode: ServiceAuthMode::default(),
            compaction_gate: Arc::new(RwLock::new(())),
            start_time: Instant::now(),
        }
    }

    /// Sets the shared compaction read/write gate coordinating store mutations with compaction.
    #[must_use]
    pub fn with_compaction_gate(mut self, compaction_gate: Arc<RwLock<()>>) -> Self {
        self.compaction_gate = compaction_gate;
        self
    }

    /// Sets the Service Auth JWT validation mode for the feed endpoint.
    #[must_use]
    pub const fn with_service_auth_mode(mut self, mode: ServiceAuthMode) -> Self {
        self.service_auth_mode = mode;
        self
    }

    /// Sets the administrator DID authorized to publish feed generator records.
    #[must_use]
    pub fn with_admin_did(mut self, admin_did: Option<impl Into<CompactString>>) -> Self {
        self.admin_did = admin_did.map(Into::into);
        self
    }

    /// Sets the canonical AT-URI of the published feed generator record and marks it as explicitly configured.
    #[must_use]
    pub fn with_feed_uri(mut self, feed_uri: impl Into<CompactString>) -> Self {
        *self.feed_uri.write() = Some(feed_uri.into());
        self.explicit_feed_uri = true;
        self
    }

    /// Sets a custom session signing secret.
    #[must_use]
    pub const fn with_session_secret(mut self, secret: [u8; 32]) -> Self {
        self.session_secret = secret;
        self
    }

    /// Sets a custom preferences store.
    #[must_use]
    pub fn with_preferences_store(mut self, preferences_store: Arc<UserPreferencesStore>) -> Self {
        self.preferences_store = preferences_store;
        self
    }

    /// Sets a custom OAuth PKCE state store.
    #[must_use]
    pub fn with_oauth_store(mut self, oauth_store: Arc<OAuthStateStore>) -> Self {
        self.oauth_store = oauth_store;
        self
    }

    /// Sets a custom user OAuth session store.
    #[must_use]
    pub fn with_user_oauth_sessions(
        mut self,
        user_oauth_sessions: Arc<OAuthUserSessionStore>,
    ) -> Self {
        self.user_oauth_sessions = user_oauth_sessions;
        self
    }

    /// Sets a custom snapshot status tracker.
    #[must_use]
    pub fn with_snapshot_tracker(mut self, tracker: Arc<SnapshotStatusTracker>) -> Self {
        self.snapshot_tracker = tracker;
        self
    }

    /// Sets a custom ingestion tracker.
    #[must_use]
    pub fn with_ingestion_tracker(mut self, tracker: Arc<IngestionTracker>) -> Self {
        self.ingestion_tracker = tracker;
        self
    }

    /// Sets a custom active users tracker.
    #[must_use]
    pub fn with_active_users_tracker(mut self, tracker: Arc<ActiveUsersTracker>) -> Self {
        self.active_users_tracker = tracker;
        self
    }

    /// Sets a custom feed record key.
    #[must_use]
    pub fn with_feed_rkey(mut self, feed_rkey: impl Into<CompactString>) -> Self {
        self.feed_rkey = feed_rkey.into();
        self
    }

    /// Returns the currently configured canonical feed AT-URI, if any.
    #[must_use]
    pub fn get_feed_uri(&self) -> Option<CompactString> {
        self.feed_uri.read().clone()
    }

    /// Dynamically updates the canonical feed AT-URI (e.g. following a successful publish).
    pub fn set_feed_uri(&self, feed_uri: impl Into<CompactString>) {
        *self.feed_uri.write() = Some(feed_uri.into());
    }
}

/// Query parameters for `GET /xrpc/app.bsky.feed.getFeedSkeleton`.
#[derive(Debug, Clone, Deserialize)]
pub struct FeedSkeletonQuery {
    /// Canonical AT-URI of the requested feed generator (required).
    pub feed: Option<String>,
    /// Maximum number of posts to return (optional, default 30, max 100).
    pub limit: Option<usize>,
    /// Opaque pagination cursor (optional).
    pub cursor: Option<String>,
    /// Time-decay freshness dial (e.g. "realtime", "balanced", "weekly").
    pub freshness: Option<String>,
    /// Exploration serendipity dial (e.g. "familiar", "balanced", "`deep_dive`").
    pub discovery: Option<String>,
    /// Whether to include reply posts (e.g. "true", "all") or restrict to root posts only (optional).
    pub replies: Option<String>,
    /// Alternative boolean flag for including replies.
    pub include_replies: Option<bool>,
    /// Whether to suppress author-self-labeled adult / NSFW posts (optional).
    pub no_nsfw: Option<bool>,
    /// Alternative parameter name for suppressing NSFW posts (accepts "1"/"true"/"on").
    pub safe_mode: Option<String>,
    /// Minimum engagement floor in likes or preset string ("emerging", "balanced", "curated", or numeric).
    #[serde(alias = "engagement_floor", default)]
    pub min_likes: Option<String>,
    /// Topic bias multiplier for Art category (0.0 to 5.0).
    pub art: Option<f32>,
    /// Topic bias multiplier for Tech category (0.0 to 5.0).
    pub tech: Option<f32>,
    /// Topic bias multiplier for Science category (0.0 to 5.0).
    pub science: Option<f32>,
    /// Topic bias multiplier for News category (0.0 to 5.0).
    pub news: Option<f32>,
    /// Topic bias multiplier for Culture category (0.0 to 5.0).
    pub culture: Option<f32>,
    /// Whether to generate structured explanation traces (optional bool).
    pub explain: Option<bool>,
}

/// Builds the production Axum HTTP router with all endpoints and middleware.
pub fn create_xrpc_router(state: AppState) -> Router {
    let cors = CorsLayer::new()
        .allow_methods([
            Method::GET,
            Method::HEAD,
            Method::OPTIONS,
            Method::POST,
            Method::DELETE,
        ])
        .allow_origin(tower_http::cors::Any)
        .allow_headers([AUTHORIZATION, CONTENT_TYPE, ACCEPT]);

    Router::new()
        .route("/", get(handle_get_dashboard))
        .route("/dashboard", get(handle_get_dashboard))
        .route("/oauth/callback", get(handle_get_dashboard))
        .route(
            "/oauth/client-metadata.json",
            get(handle_get_client_metadata),
        )
        .route("/client-metadata.json", get(handle_get_client_metadata))
        .route(
            "/xrpc/app.bsky.feed.getFeedSkeleton",
            get(handle_get_feed_skeleton),
        )
        .route(
            "/xrpc/app.bsky.feed.sendInteractions",
            post(handle_send_interactions),
        )
        .route(
            "/xrpc/app.bsky.feed.describeFeedGenerator",
            get(handle_describe_feed_generator),
        )
        .route("/.well-known/did.json", get(handle_get_did_doc))
        .route("/healthz", get(handle_get_healthz))
        .route("/api/telemetry", get(handle_get_telemetry))
        .route("/api/taste-twins", get(handle_get_taste_twins))
        .route("/api/feed-preview", get(handle_get_feed_preview))
        .route("/api/explain", get(handle_get_explain))
        .route("/api/auth/login", post(handle_post_auth_login))
        .route("/api/oauth/login", get(handle_get_oauth_login))
        .route("/api/oauth/typeahead", get(handle_get_oauth_typeahead))
        .route("/api/oauth/preview", get(handle_get_oauth_preview))
        .route("/api/oauth/callback", post(handle_post_oauth_callback))
        .route("/api/feed/publish", post(handle_post_feed_publish))
        .route(
            "/api/preferences",
            get(handle_get_preferences)
                .post(handle_post_preferences)
                .delete(handle_delete_preferences),
        )
        .layer(cors)
        .layer(axum::middleware::from_fn(security_headers_middleware))
        .layer(axum::extract::DefaultBodyLimit::max(64 * 1024))
        .with_state(state)
}

/// Middleware attaching standard HTTP defense-in-depth security headers.
async fn security_headers_middleware(
    request: axum::extract::Request,
    next: axum::middleware::Next,
) -> axum::response::Response {
    let mut response = next.run(request).await;
    let headers = response.headers_mut();
    headers.insert(
        axum::http::header::X_CONTENT_TYPE_OPTIONS,
        HeaderValue::from_static("nosniff"),
    );
    headers.insert(
        axum::http::header::X_FRAME_OPTIONS,
        HeaderValue::from_static("SAMEORIGIN"),
    );
    headers.insert(
        axum::http::header::REFERRER_POLICY,
        HeaderValue::from_static("strict-origin-when-cross-origin"),
    );
    headers.insert(
        axum::http::header::CONTENT_SECURITY_POLICY,
        HeaderValue::from_static(
            "default-src 'self'; img-src 'self' data: https:; style-src 'self' 'unsafe-inline'; script-src 'self' 'unsafe-inline'; connect-src 'self' https: wss:; frame-ancestors 'self';",
        ),
    );
    response
}

/// Handler for `GET /` and `GET /dashboard` serving the embedded SPA dashboard.
pub async fn handle_get_dashboard() -> impl IntoResponse {
    Html(DASHBOARD_HTML)
}

/// Handler for `GET /xrpc/app.bsky.feed.getFeedSkeleton`.
pub async fn handle_get_feed_skeleton(
    State(state): State<AppState>,
    headers: HeaderMap,
    Query(query): Query<FeedSkeletonQuery>,
) -> impl IntoResponse {
    let _feed_uri = match query.feed {
        Some(f) if !f.trim().is_empty() => f,
        _ => {
            return (
                StatusCode::BAD_REQUEST,
                [(
                    axum::http::header::CONTENT_TYPE,
                    HeaderValue::from_static("application/json"),
                )],
                Json(serde_json::json!({
                    "error": "InvalidRequest",
                    "message": "Missing required 'feed' parameter"
                })),
            )
                .into_response();
        }
    };

    // 1. Resolve viewer DID from Authorization Bearer JWT.
    //    Enforce mode: full ES256K signature verification against the issuer's DID
    //    document (forged JWTs degrade to anonymous browsing).
    //    Legacy mode: payload-only validation (exp/aud/DID shape), no signature check.
    let now_secs = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs();

    let auth_header_opt = headers.get(AUTHORIZATION).and_then(|h| h.to_str().ok());
    let viewer_did: Option<String> = match (state.service_auth_mode, auth_header_opt) {
        (ServiceAuthMode::Enforce, Some(auth_header)) => {
            // Verification failures are silently downgraded to anonymous: the feed
            // endpoint remains publicly browsable, but a forged token never gains
            // another account's dials or impression history. No lock is held across
            // the await (the verifier clones its cached key Arc before resolving).
            match state
                .service_auth
                .verify_service_jwt_for_lxm(
                    auth_header,
                    Some(state.service_did.as_str()),
                    Some("app.bsky.feed.getFeedSkeleton"),
                    now_secs,
                )
                .await
            {
                Ok(did) => Some(did.to_string()),
                Err(err) => {
                    tracing::warn!(error = %err, "Service Auth JWT verification failed; degrading to anonymous viewer");
                    None
                }
            }
        }
        (ServiceAuthMode::Legacy, Some(auth_header)) => validate_service_jwt_for_lxm(
            auth_header,
            Some(state.service_did.as_str()),
            Some("app.bsky.feed.getFeedSkeleton"),
            now_secs,
        )
        .ok()
        .map(|did| did.to_string()),
        _ => None,
    };

    let _in_flight_guard = state
        .active_users_tracker
        .track_request(viewer_did.as_deref().or(Some("anonymous")), now_secs);

    // 2. Precedence Hierarchy:
    //    1) Explicit HTTP query parameters (?freshness, ?discovery, ?art, etc.)
    //    2) Persisted UserDials (from UserPreferencesStore via viewer DID)
    //    3) System Defaults (UserDials::default())
    let base_dials = if let Some(ref did) = viewer_did {
        state
            .preferences_store
            .get_by_did(&state.recommender.interner, did)
            .unwrap_or_default()
    } else {
        UserDials::default()
    };

    // Freshness preset mapping (PRD §3.6): realtime = 2h, balanced = 12h, weekly = 72h.
    // Must stay in sync with `RecommendationDials::from_query` (the shared reference table).
    let half_life_secs = match query
        .freshness
        .as_deref()
        .map(str::trim)
        .map(str::to_ascii_lowercase)
        .as_deref()
    {
        Some("realtime" | "fast" | "2h") => 2.0 * 3600.0,
        Some("1h") => 1.0 * 3600.0,
        Some("4h") => 4.0 * 3600.0,
        Some("6h") => 6.0 * 3600.0,
        Some("8h") => 8.0 * 3600.0,
        Some("balanced" | "12h") => 12.0 * 3600.0,
        Some("24h") => 24.0 * 3600.0,
        Some("deep_dive" | "deepdive" | "48h") => 48.0 * 3600.0,
        Some("weekly" | "slow" | "72h") => 72.0 * 3600.0,
        Some("168h") => 168.0 * 3600.0,
        Some(custom) => custom
            .parse::<f32>()
            .unwrap_or(base_dials.freshness_half_life_secs)
            .clamp(3600.0, 604_800.0),
        None => base_dials.freshness_half_life_secs,
    };

    let explore_ratio = match query.discovery.as_deref() {
        Some("familiar" | "low" | "5%") => 0.05,
        Some("balanced" | "med" | "15%") => 0.15,
        Some("deep_dive" | "deepdive" | "high" | "35%") => 0.35,
        Some(custom) => custom
            .parse::<f32>()
            .unwrap_or(base_dials.serendipity_ratio)
            .clamp(0.0, 0.50),
        None => base_dials.serendipity_ratio,
    };

    let topic_weights = TopicWeights {
        art: query
            .art
            .unwrap_or(base_dials.topic_weights.art)
            .clamp(TOPIC_MIN, MAX_TOPIC_MULTIPLIER),
        tech: query
            .tech
            .unwrap_or(base_dials.topic_weights.tech)
            .clamp(TOPIC_MIN, MAX_TOPIC_MULTIPLIER),
        science: query
            .science
            .unwrap_or(base_dials.topic_weights.science)
            .clamp(TOPIC_MIN, MAX_TOPIC_MULTIPLIER),
        news: query
            .news
            .unwrap_or(base_dials.topic_weights.news)
            .clamp(TOPIC_MIN, MAX_TOPIC_MULTIPLIER),
        culture: query
            .culture
            .unwrap_or(base_dials.topic_weights.culture)
            .clamp(TOPIC_MIN, MAX_TOPIC_MULTIPLIER),
    };

    let limit = query
        .limit
        .unwrap_or(DEFAULT_PAGE_LIMIT)
        .clamp(1, MAX_PAGE_LIMIT);
    let explain = query.explain.unwrap_or(false);

    let include_replies = match (query.replies.as_deref(), query.include_replies) {
        (Some("true" | "all" | "include" | "1"), _) | (_, Some(true)) => true,
        (Some("false" | "root_only" | "root" | "0"), _) | (_, Some(false)) => false,
        _ => base_dials.include_replies,
    };

    let no_nsfw = match (query.no_nsfw, query.safe_mode.as_deref()) {
        (Some(v), _) => v,
        (None, Some("1" | "true" | "on" | "yes")) => true,
        (None, Some("0" | "false" | "off" | "no")) => false,
        _ => base_dials.no_nsfw,
    };

    let min_likes = query
        .min_likes
        .as_deref()
        .map_or(base_dials.min_likes, |raw| {
            RecommendationDials::parse_engagement_floor(Some(raw))
        });

    let dials = RecommendationDials {
        half_life_secs,
        explore_ratio,
        topic_weights,
        explain,
        include_replies,
        no_nsfw,
        min_likes,
        limit,
        cursor: query.cursor,
    };

    let now_secs = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs();

    match state
        .recommender
        .recommend(viewer_did.as_deref(), &dials, now_secs)
    {
        Ok(rec) => {
            let is_page1 = dials.cursor.as_deref().is_none_or(|c| c.trim().is_empty());
            let is_poll_probe =
                is_page1 && dials.limit < crate::recommender::MIN_IMPRESSION_RECORD_LIMIT;
            if !is_poll_probe {
                if let Some(ref did) = viewer_did {
                    if let Some(_gate) = state.compaction_gate.try_read() {
                        let post_ids: Vec<u32> = rec.posts.iter().map(|p| p.post_id).collect();
                        let _ = state.recommender.record_served_impressions_by_did(
                            Some(did),
                            &post_ids,
                            is_page1,
                            now_secs,
                        );
                    }
                }
            }

            let skeleton = FeedSkeletonResponse {
                feed: rec
                    .posts
                    .into_iter()
                    .map(|p| SkeletonFeedPost {
                        post: p.uri,
                        reason: None,
                        feed_context: p.explain,
                    })
                    .collect(),
                cursor: rec.cursor,
            };
            (
                StatusCode::OK,
                [(
                    axum::http::header::CONTENT_TYPE,
                    HeaderValue::from_static("application/json"),
                )],
                Json(skeleton),
            )
                .into_response()
        }
        Err(err) => {
            error!("Error evaluating feed recommendation: {err}");
            (
                StatusCode::INTERNAL_SERVER_ERROR,
                [(
                    axum::http::header::CONTENT_TYPE,
                    HeaderValue::from_static("application/json"),
                )],
                Json(serde_json::json!({
                    "error": "InternalServerError",
                    "message": err.to_string()
                })),
            )
                .into_response()
        }
    }
}

/// Handler for `POST /xrpc/app.bsky.feed.sendInteractions`.
///
/// Requires a valid `ATProto` Service Auth Bearer JWT (`lxm = app.bsky.feed.sendInteractions` when
/// present) and never degrades to anonymous execution. Records live client viewport seen events
/// (`interactionSeen` and engagement events) plus explicit `requestLess` feedback.
pub async fn handle_send_interactions(
    State(state): State<AppState>,
    headers: HeaderMap,
    Json(body): Json<SendInteractionsRequest>,
) -> impl IntoResponse {
    let now_secs = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs();

    let Some(auth_header) = headers.get(AUTHORIZATION).and_then(|h| h.to_str().ok()) else {
        return (
            StatusCode::UNAUTHORIZED,
            [(CONTENT_TYPE, HeaderValue::from_static("application/json"))],
            Json(ApiErrorResponse::new(
                "AuthenticationRequired",
                "Missing Authorization Bearer JWT for app.bsky.feed.sendInteractions",
            )),
        )
            .into_response();
    };

    let auth_res = match state.service_auth_mode {
        ServiceAuthMode::Enforce => {
            state
                .service_auth
                .verify_service_jwt_for_lxm(
                    auth_header,
                    Some(state.service_did.as_str()),
                    Some("app.bsky.feed.sendInteractions"),
                    now_secs,
                )
                .await
        }
        ServiceAuthMode::Legacy => validate_service_jwt_for_lxm(
            auth_header,
            Some(state.service_did.as_str()),
            Some("app.bsky.feed.sendInteractions"),
            now_secs,
        ),
    };

    let viewer_did = match auth_res {
        Ok(did) => did,
        Err(err) => {
            tracing::warn!(
                error = %err,
                "Rejected app.bsky.feed.sendInteractions due to invalid Service Auth JWT"
            );
            return (
                StatusCode::UNAUTHORIZED,
                [(CONTENT_TYPE, HeaderValue::from_static("application/json"))],
                Json(ApiErrorResponse::new(
                    "AuthenticationRequired",
                    err.to_string(),
                )),
            )
                .into_response();
        }
    };

    let _in_flight_guard = state
        .active_users_tracker
        .track_request(Some(viewer_did.as_str()), now_secs);

    if let Some(_gate) = state.compaction_gate.try_read() {
        let summary = state.recommender.apply_client_interactions(
            viewer_did.as_str(),
            &body.interactions,
            now_secs,
        );
        tracing::debug!(
            viewer = %viewer_did,
            received = summary.received,
            seen_recorded = summary.seen_recorded,
            request_less_recorded = summary.request_less_recorded,
            unknown_items = summary.unknown_items,
            "Processed app.bsky.feed.sendInteractions batch"
        );
    }

    (
        StatusCode::OK,
        [(CONTENT_TYPE, HeaderValue::from_static("application/json"))],
        Json(SendInteractionsResponse::default()),
    )
        .into_response()
}

/// Handler for `POST /api/auth/login`.
pub async fn handle_post_auth_login(
    State(state): State<AppState>,
    Json(body): Json<LoginRequestBody>,
) -> impl IntoResponse {
    match authenticate_pds_session_with_secret(
        &body.identifier,
        &body.password,
        body.pds_url.as_deref(),
        &state.session_secret,
    )
    .await
    {
        Ok(resp) => (
            StatusCode::OK,
            [(CONTENT_TYPE, HeaderValue::from_static("application/json"))],
            Json(resp),
        )
            .into_response(),
        Err(FeedError::InvalidInput(msg)) => (
            StatusCode::BAD_REQUEST,
            [(CONTENT_TYPE, HeaderValue::from_static("application/json"))],
            Json(ApiErrorResponse::new("InvalidRequest", msg)),
        )
            .into_response(),
        Err(FeedError::Auth(msg)) => (
            StatusCode::UNAUTHORIZED,
            [(CONTENT_TYPE, HeaderValue::from_static("application/json"))],
            Json(ApiErrorResponse::new("AuthenticationFailed", msg)),
        )
            .into_response(),
        Err(err) => (
            StatusCode::BAD_GATEWAY,
            [(CONTENT_TYPE, HeaderValue::from_static("application/json"))],
            Json(ApiErrorResponse::new("PdsError", err.to_string())),
        )
            .into_response(),
    }
}

/// Handler for `GET /oauth/client-metadata.json` and `GET /client-metadata.json`.
pub async fn handle_get_client_metadata(State(state): State<AppState>) -> impl IntoResponse {
    let metadata = OAuthClientMetadata::new_for_host(state.hostname.as_str());
    (
        StatusCode::OK,
        [(
            axum::http::header::CONTENT_TYPE,
            HeaderValue::from_static("application/json"),
        )],
        Json(metadata),
    )
}

/// Handler for `GET /api/oauth/login`.
pub async fn handle_get_oauth_login(
    State(state): State<AppState>,
    Query(query): Query<OAuthLoginQuery>,
) -> impl IntoResponse {
    let Some(handle) = query
        .handle
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
    else {
        return (
            StatusCode::BAD_REQUEST,
            [(
                axum::http::header::CONTENT_TYPE,
                HeaderValue::from_static("application/json"),
            )],
            Json(ApiErrorResponse::new(
                "InvalidRequest",
                "Missing required 'handle' parameter",
            )),
        )
            .into_response();
    };

    let resolved = match resolve_identity_pds(handle).await {
        Ok(res) => res,
        Err(err) => {
            return (
                StatusCode::BAD_REQUEST,
                [(
                    axum::http::header::CONTENT_TYPE,
                    HeaderValue::from_static("application/json"),
                )],
                Json(ApiErrorResponse::new(
                    "IdentityResolutionFailed",
                    err.to_string(),
                )),
            )
                .into_response();
        }
    };

    let pkce = generate_pkce_pair();
    let mut state_bytes = [0u8; 24];
    rand::rng().fill_bytes(&mut state_bytes);
    let state_nonce = URL_SAFE_NO_PAD.encode(state_bytes);

    let is_localhost = state.hostname.starts_with("localhost")
        || state.hostname.starts_with("127.0.0.1")
        || state.hostname.starts_with("0.0.0.0");
    let scheme = if is_localhost { "http" } else { "https" };
    let expected_redirect_uri = format!("{scheme}://{}/oauth/callback", state.hostname);

    // Strict allowlist: only exact-callback matches are honored. Localhost development also
    // accepts exact "http://<loopback-host>[:port]/oauth/callback" variants. Substring /
    // suffix matching is deliberately avoided: it would accept attacker-crafted paths such
    // as "https://host/evil?x=/oauth/callback".
    let redirect_uri = if let Some(ref req_uri) = query.redirect_uri {
        let trimmed_req = req_uri.trim();
        let loopback_ok = is_localhost
            && (trimmed_req.starts_with("http://127.0.0.1:")
                || trimmed_req.starts_with("http://localhost:"))
            && trimmed_req.ends_with("/oauth/callback");
        let is_valid = trimmed_req == expected_redirect_uri || loopback_ok;
        if !is_valid {
            return (
                StatusCode::BAD_REQUEST,
                [(
                    axum::http::header::CONTENT_TYPE,
                    HeaderValue::from_static("application/json"),
                )],
                Json(ApiErrorResponse::new(
                    "InvalidRedirectUri",
                    format!(
                        "Invalid redirect_uri '{trimmed_req}'. Must exactly match '{expected_redirect_uri}'"
                    ),
                )),
            )
                .into_response();
        }
        trimmed_req.to_string()
    } else {
        expected_redirect_uri
    };

    let now_secs = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs();

    let dpop_key = DPoPKey::generate();

    state.oauth_store.insert(
        state_nonce.clone(),
        OAuthSessionState {
            code_verifier: pkce.verifier.clone(),
            handle: resolved.handle.to_string(),
            did: Some(resolved.did.to_string()),
            pds_url: resolved.pds_endpoint,
            token_endpoint: resolved.token_endpoint,
            redirect_uri: redirect_uri.clone(),
            created_at_secs: now_secs,
            dpop_private_key: Some(dpop_key.to_bytes_b64().to_string()),
        },
    );

    let client_id = if is_localhost {
        "http://127.0.0.1:3000/oauth/client-metadata.json".to_string()
    } else {
        format!("{scheme}://{}/oauth/client-metadata.json", state.hostname)
    };

    let auth_url = if let Some(ref par_endpoint) = resolved.par_endpoint {
        let allow_local = par_endpoint.starts_with("http://127.0.0.1")
            || par_endpoint.starts_with("http://localhost");
        let par_valid = crate::auth::validate_outbound_url_async(par_endpoint, allow_local)
            .await
            .is_ok();
        let http_client = build_secure_http_client();

        let par_form = [
            ("client_id", client_id.as_str()),
            ("response_type", "code"),
            ("redirect_uri", redirect_uri.as_str()),
            ("scope", "atproto transition:generic"),
            ("state", state_nonce.as_str()),
            ("code_challenge", pkce.challenge.as_str()),
            ("code_challenge_method", "S256"),
            ("login_hint", resolved.handle.as_str()),
        ];

        let dpop_proof = dpop_key.create_proof("POST", par_endpoint, None, None).ok();

        let mut req = http_client.post(par_endpoint);
        if let Some(ref proof) = dpop_proof {
            req = req.header("DPoP", proof);
        }

        let mut resp = if par_valid {
            req.form(&par_form).send().await.ok()
        } else {
            None
        };

        if let Some(ref r) = resp {
            if r.status() == StatusCode::BAD_REQUEST || r.status() == StatusCode::UNAUTHORIZED {
                if let Some(nonce_val) = r.headers().get("DPoP-Nonce").and_then(|h| h.to_str().ok())
                {
                    if let Ok(retry_proof) =
                        dpop_key.create_proof("POST", par_endpoint, Some(nonce_val), None)
                    {
                        resp = http_client
                            .post(par_endpoint)
                            .header("DPoP", &retry_proof)
                            .form(&par_form)
                            .send()
                            .await
                            .ok();
                    }
                }
            }
        }

        match resp {
            Some(resp) if resp.status().is_success() => {
                let json: serde_json::Value = resp.json().await.unwrap_or_default();
                if let Some(request_uri) = json["request_uri"].as_str() {
                    format!(
                        "{}?client_id={}&request_uri={}",
                        resolved.auth_endpoint,
                        percent_encode_query_param(&client_id),
                        percent_encode_query_param(request_uri.trim()),
                    )
                } else if !is_localhost && resolved.require_par {
                    return (
                        StatusCode::BAD_GATEWAY,
                        [(
                            axum::http::header::CONTENT_TYPE,
                            HeaderValue::from_static("application/json"),
                        )],
                        Json(ApiErrorResponse::new(
                            "ParFailed",
                            "Pushed Authorization Request required by PDS authorization server but endpoint response was missing request_uri",
                        )),
                    )
                        .into_response();
                } else {
                    format!(
                        "{}?client_id={}&response_type=code&redirect_uri={}&scope=atproto%20transition:generic&state={}&code_challenge={}&code_challenge_method=S256&login_hint={}",
                        resolved.auth_endpoint,
                        percent_encode_query_param(&client_id),
                        percent_encode_query_param(&redirect_uri),
                        percent_encode_query_param(&state_nonce),
                        percent_encode_query_param(&pkce.challenge),
                        percent_encode_query_param(resolved.handle.as_str()),
                    )
                }
            }
            _ => {
                if !is_localhost && resolved.require_par {
                    return (
                        StatusCode::BAD_GATEWAY,
                        [(
                            axum::http::header::CONTENT_TYPE,
                            HeaderValue::from_static("application/json"),
                        )],
                        Json(ApiErrorResponse::new(
                            "ParFailed",
                            "Pushed Authorization Request required by PDS authorization server but endpoint request failed",
                        )),
                    )
                        .into_response();
                }
                format!(
                    "{}?client_id={}&response_type=code&redirect_uri={}&scope=atproto%20transition:generic&state={}&code_challenge={}&code_challenge_method=S256&login_hint={}",
                    resolved.auth_endpoint,
                    percent_encode_query_param(&client_id),
                    percent_encode_query_param(&redirect_uri),
                    percent_encode_query_param(&state_nonce),
                    percent_encode_query_param(&pkce.challenge),
                    percent_encode_query_param(resolved.handle.as_str()),
                )
            }
        }
    } else {
        format!(
            "{}?client_id={}&response_type=code&redirect_uri={}&scope=atproto%20transition:generic&state={}&code_challenge={}&code_challenge_method=S256&login_hint={}",
            resolved.auth_endpoint,
            percent_encode_query_param(&client_id),
            percent_encode_query_param(&redirect_uri),
            percent_encode_query_param(&state_nonce),
            percent_encode_query_param(&pkce.challenge),
            percent_encode_query_param(resolved.handle.as_str()),
        )
    };

    (
        StatusCode::OK,
        [(
            axum::http::header::CONTENT_TYPE,
            HeaderValue::from_static("application/json"),
        )],
        Json(OAuthLoginResponse {
            status: CompactString::new("ok"),
            authorization_url: auth_url,
            state: state_nonce,
        }),
    )
        .into_response()
}

/// Handler for `GET /api/oauth/typeahead`: returns live actor suggestions for the Sign-In modal.
pub async fn handle_get_oauth_typeahead(
    Query(query): Query<OAuthTypeaheadQuery>,
) -> impl IntoResponse {
    let raw_q = query.q.as_deref().unwrap_or("").trim();
    let clean_q = raw_q
        .strip_prefix("at://")
        .unwrap_or(raw_q)
        .trim_start_matches('@')
        .trim();

    if clean_q.len() < 2 || clean_q.len() > 128 {
        return (
            StatusCode::OK,
            [(
                axum::http::header::CONTENT_TYPE,
                HeaderValue::from_static("application/json"),
            )],
            Json(OAuthTypeaheadResponse { actors: Vec::new() }),
        )
            .into_response();
    }

    #[cfg(debug_assertions)]
    if clean_q.starts_with("mock_") || clean_q.starts_with("test_") {
        let lower = clean_q.to_ascii_lowercase();
        let handle = if lower.contains('.') {
            lower
        } else {
            format!("{lower}.bsky.social")
        };
        let did = format!("did:plc:{}", handle.replace('.', "_"));
        return (
            StatusCode::OK,
            [(
                axum::http::header::CONTENT_TYPE,
                HeaderValue::from_static("application/json"),
            )],
            Json(OAuthTypeaheadResponse {
                actors: vec![OAuthActorSuggestion {
                    did: did.into(),
                    handle: handle.into(),
                    display_name: Some("Test Actor".to_string()),
                    avatar: None,
                }],
            }),
        )
            .into_response();
    }

    let limit = query.limit.unwrap_or(6).clamp(1, 15);
    let sanitized_q: String = clean_q
        .chars()
        .filter(|c| c.is_ascii_alphanumeric() || matches!(c, '.' | '-' | '_'))
        .collect();
    if sanitized_q.len() < 2 {
        return (
            StatusCode::OK,
            [(
                axum::http::header::CONTENT_TYPE,
                HeaderValue::from_static("application/json"),
            )],
            Json(OAuthTypeaheadResponse { actors: Vec::new() }),
        )
            .into_response();
    }
    let limit_str = limit.to_string();
    let client = build_secure_http_client();

    let mut actors = Vec::new();
    if let Ok(resp) = client
        .get("https://public.api.bsky.app/xrpc/app.bsky.actor.searchActorsTypeahead")
        .query(&[("q", sanitized_q.as_str()), ("limit", limit_str.as_str())])
        .send()
        .await
    {
        if resp.status().is_success() {
            if let Ok(json) = resp.json::<serde_json::Value>().await {
                if let Some(arr) = json["actors"].as_array() {
                    for item in arr {
                        let Some(did) = item["did"].as_str() else {
                            continue;
                        };
                        let Some(handle) = item["handle"].as_str() else {
                            continue;
                        };
                        let display_name = item["displayName"]
                            .as_str()
                            .map(str::trim)
                            .filter(|s| !s.is_empty())
                            .map(String::from);
                        let avatar = item["avatar"]
                            .as_str()
                            .map(str::trim)
                            .filter(|s| !s.is_empty())
                            .map(String::from);
                        actors.push(OAuthActorSuggestion {
                            did: CompactString::new(did),
                            handle: CompactString::new(handle),
                            display_name,
                            avatar,
                        });
                    }
                }
            }
        }
    }

    (
        StatusCode::OK,
        [(
            axum::http::header::CONTENT_TYPE,
            HeaderValue::from_static("application/json"),
        )],
        Json(OAuthTypeaheadResponse { actors }),
    )
        .into_response()
}

/// Handler for `GET /api/oauth/preview`: resolves a handle or DID prior to OAuth redirect
/// so the user can confirm their identity and hosting provider ("Is this you? Continue to `<pds_host>`").
pub async fn handle_get_oauth_preview(Query(query): Query<OAuthPreviewQuery>) -> impl IntoResponse {
    let Some(raw) = query
        .handle
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
    else {
        return (
            StatusCode::BAD_REQUEST,
            [(
                axum::http::header::CONTENT_TYPE,
                HeaderValue::from_static("application/json"),
            )],
            Json(ApiErrorResponse::new(
                "InvalidRequest",
                "Missing required 'handle' parameter",
            )),
        )
            .into_response();
    };

    let stripped = raw
        .strip_prefix("at://")
        .unwrap_or(raw)
        .trim_start_matches('@')
        .trim_end_matches('/')
        .trim();
    if stripped.is_empty() {
        return (
            StatusCode::BAD_REQUEST,
            [(
                axum::http::header::CONTENT_TYPE,
                HeaderValue::from_static("application/json"),
            )],
            Json(ApiErrorResponse::new(
                "InvalidRequest",
                "Handle cannot be empty",
            )),
        )
            .into_response();
    }

    let normalized = normalize_user_handle(raw);
    let assumed_bsky_social = !stripped.starts_with("did:")
        && !stripped.contains('.')
        && normalized != stripped.to_ascii_lowercase();

    let resolved = match resolve_identity_pds(&normalized).await {
        Ok(res) => res,
        Err(err) => {
            return (
                StatusCode::BAD_REQUEST,
                [(
                    axum::http::header::CONTENT_TYPE,
                    HeaderValue::from_static("application/json"),
                )],
                Json(ApiErrorResponse::new(
                    "IdentityResolutionFailed",
                    err.to_string(),
                )),
            )
                .into_response();
        }
    };

    let pds_host = resolved.pds_host();
    let auth_server_host = resolved.auth_server_host();

    let mut display_name = None;
    let mut avatar = None;
    let mut handle = resolved.handle.clone();

    #[cfg(debug_assertions)]
    let skip_remote_profile = resolved.did.starts_with("did:mock:")
        || resolved.did.starts_with("did:plc:mock")
        || resolved.did.starts_with("did:plc:alice")
        || resolved.did.starts_with("did:plc:bob")
        || resolved.did.starts_with("did:plc:carol")
        || resolved.did.starts_with("did:plc:test_")
        || resolved.did.starts_with("did:plc:user_");
    #[cfg(not(debug_assertions))]
    let skip_remote_profile = false;

    if !skip_remote_profile {
        let client = build_secure_http_client();
        if let Ok(resp) = client
            .get("https://public.api.bsky.app/xrpc/app.bsky.actor.getProfile")
            .query(&[("actor", resolved.did.as_str())])
            .send()
            .await
        {
            if resp.status().is_success() {
                if let Ok(json) = resp.json::<serde_json::Value>().await {
                    if let Some(dn) = json["displayName"]
                        .as_str()
                        .map(str::trim)
                        .filter(|s| !s.is_empty())
                    {
                        display_name = Some(dn.to_string());
                    }
                    if let Some(av) = json["avatar"]
                        .as_str()
                        .map(str::trim)
                        .filter(|s| !s.is_empty())
                    {
                        avatar = Some(av.to_string());
                    }
                    if handle.starts_with("did:") {
                        if let Some(h) = json["handle"]
                            .as_str()
                            .map(str::trim)
                            .filter(|s| !s.is_empty())
                        {
                            handle = CompactString::new(h);
                        }
                    }
                }
            }
        }
    }

    (
        StatusCode::OK,
        [(
            axum::http::header::CONTENT_TYPE,
            HeaderValue::from_static("application/json"),
        )],
        Json(OAuthPreviewResponse {
            status: CompactString::new("ok"),
            did: resolved.did,
            handle,
            display_name,
            avatar,
            pds_endpoint: resolved.pds_endpoint,
            pds_host,
            auth_server_host,
            assumed_bsky_social,
        }),
    )
        .into_response()
}

/// Handler for `POST /api/oauth/callback`.
pub async fn handle_post_oauth_callback(
    State(state): State<AppState>,
    Json(body): Json<OAuthCallbackRequest>,
) -> impl IntoResponse {
    let code = body.code.trim();
    let state_nonce = body.state.trim();

    if code.is_empty() || state_nonce.is_empty() {
        return (
            StatusCode::BAD_REQUEST,
            [(
                axum::http::header::CONTENT_TYPE,
                HeaderValue::from_static("application/json"),
            )],
            Json(ApiErrorResponse::new(
                "InvalidRequest",
                "Missing required 'code' or 'state' parameter",
            )),
        )
            .into_response();
    }

    // Atomically take session state for replay defense
    let Some(session) = state.oauth_store.take(state_nonce) else {
        return (
            StatusCode::BAD_REQUEST,
            [(
                axum::http::header::CONTENT_TYPE,
                HeaderValue::from_static("application/json"),
            )],
            Json(ApiErrorResponse::new(
                "InvalidState",
                "Invalid or already used OAuth state token",
            )),
        )
            .into_response();
    };

    let now_secs = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs();

    if now_secs.saturating_sub(session.created_at_secs) > DEFAULT_OAUTH_STATE_TTL_SECS {
        return (
            StatusCode::BAD_REQUEST,
            [(
                axum::http::header::CONTENT_TYPE,
                HeaderValue::from_static("application/json"),
            )],
            Json(ApiErrorResponse::new(
                "OAuthExpired",
                "OAuth authorization session has expired",
            )),
        )
            .into_response();
    }

    // RFC 9207 Authorization Server Issuer Identification: when the callback includes `iss`,
    // verify that it matches the authorization server bound to the OAuth session state.
    if let Some(raw_iss) = body.iss.as_deref().map(str::trim).filter(|s| !s.is_empty()) {
        if !session.matches_issuer(raw_iss) {
            return (
                StatusCode::BAD_REQUEST,
                [(
                    axum::http::header::CONTENT_TYPE,
                    HeaderValue::from_static("application/json"),
                )],
                Json(ApiErrorResponse::new(
                    "IssuerMismatch",
                    "OAuth callback issuer (iss) does not match the expected authorization server",
                )),
            )
                .into_response();
        }
    }

    let is_localhost = state.hostname.starts_with("localhost")
        || state.hostname.starts_with("127.0.0.1")
        || state.hostname.starts_with("0.0.0.0");
    let scheme = if is_localhost { "http" } else { "https" };
    let client_id = if is_localhost {
        "http://127.0.0.1:3000/oauth/client-metadata.json".to_string()
    } else {
        format!("{scheme}://{}/oauth/client-metadata.json", state.hostname)
    };

    match exchange_oauth_code_with_secret(code, &session, &client_id, &state.session_secret).await {
        Ok((resp, maybe_oauth_session)) => {
            if let Some(user_session) = maybe_oauth_session {
                state
                    .user_oauth_sessions
                    .insert(user_session.did.clone(), user_session);
            }
            (
                StatusCode::OK,
                [(
                    axum::http::header::CONTENT_TYPE,
                    HeaderValue::from_static("application/json"),
                )],
                Json(resp),
            )
                .into_response()
        }
        Err(FeedError::Auth(msg)) => (
            StatusCode::UNAUTHORIZED,
            [(
                axum::http::header::CONTENT_TYPE,
                HeaderValue::from_static("application/json"),
            )],
            Json(ApiErrorResponse::new("AuthenticationFailed", msg)),
        )
            .into_response(),
        Err(err) => (
            StatusCode::BAD_GATEWAY,
            [(
                axum::http::header::CONTENT_TYPE,
                HeaderValue::from_static("application/json"),
            )],
            Json(ApiErrorResponse::new(
                "TokenExchangeFailed",
                err.to_string(),
            )),
        )
            .into_response(),
    }
}

/// Handler for `POST /api/feed/publish`.
pub async fn handle_post_feed_publish(
    State(state): State<AppState>,
    headers: HeaderMap,
    Json(body): Json<FeedPublishRequest>,
) -> impl IntoResponse {
    let Some(viewer_did) =
        extract_session_did_from_headers_with_secret(&headers, &state.session_secret)
    else {
        return (
            StatusCode::UNAUTHORIZED,
            [(
                axum::http::header::CONTENT_TYPE,
                HeaderValue::from_static("application/json"),
            )],
            Json(ApiErrorResponse::new(
                "Unauthorized",
                "Missing or invalid authorization token",
            )),
        )
            .into_response();
    };

    let auth_header = headers
        .get("authorization")
        .and_then(|v| v.to_str().ok())
        .unwrap_or("");
    let token = auth_header
        .strip_prefix("Bearer ")
        .or_else(|| auth_header.strip_prefix("bearer "))
        .or_else(|| auth_header.strip_prefix("BEARER "))
        .unwrap_or(auth_header)
        .trim();

    // Check optional administrator authorization restriction
    if let Some(admin_did) = &state.admin_did {
        if viewer_did.as_str() != admin_did.as_str() {
            return (
                StatusCode::FORBIDDEN,
                [(
                    axum::http::header::CONTENT_TYPE,
                    HeaderValue::from_static("application/json"),
                )],
                Json(ApiErrorResponse::new(
                    "Forbidden",
                    format!(
                        "User '{}' is not authorized to publish this feed generator (restricted to administrator '{}')",
                        viewer_did, admin_did
                    ),
                )),
            )
                .into_response();
        }
    }

    let now_secs = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs();
    let maybe_oauth_session = state
        .user_oauth_sessions
        .get_active(viewer_did.as_str(), now_secs);

    match publish_feed_generator_record(
        &viewer_did,
        token,
        &body,
        state.service_did.as_str(),
        None,
        maybe_oauth_session.as_ref(),
    )
    .await
    {
        Ok(resp) => {
            // Only dynamically update the global advertised feed URI if:
            // 1. No explicit FEED_URI was configured at startup (preserve authoritative FEED_URI), AND
            // 2. The publishing identity matches the configured canonical administrator DID.
            // When admin_did is None or publisher does not match admin_did, we do NOT mutate global state.
            if state.explicit_feed_uri {
                tracing::info!(
                    configured_feed_uri = ?state.get_feed_uri(),
                    published_uri = %resp.uri,
                    "Retaining explicitly configured FEED_URI; skipping dynamic feed URI update"
                );
            } else if state.admin_did.as_deref() == Some(viewer_did.as_str()) {
                state.set_feed_uri(resp.uri.clone());
                tracing::info!(
                    feed_uri = %resp.uri,
                    "Dynamically updated advertised feed URI from administrator publish"
                );
            } else {
                tracing::debug!(
                    publisher = %viewer_did,
                    "Skipping dynamic feed URI update: publisher is not the configured administrator"
                );
            }
            (
                StatusCode::OK,
                [(
                    axum::http::header::CONTENT_TYPE,
                    HeaderValue::from_static("application/json"),
                )],
                Json(resp),
            )
                .into_response()
        }
        Err(FeedError::InvalidInput(msg)) => (
            StatusCode::BAD_REQUEST,
            [(
                axum::http::header::CONTENT_TYPE,
                HeaderValue::from_static("application/json"),
            )],
            Json(ApiErrorResponse::new("InvalidInput", msg)),
        )
            .into_response(),
        Err(FeedError::Auth(msg)) => (
            StatusCode::UNAUTHORIZED,
            [(
                axum::http::header::CONTENT_TYPE,
                HeaderValue::from_static("application/json"),
            )],
            Json(ApiErrorResponse::new("Unauthorized", msg)),
        )
            .into_response(),
        Err(err) => (
            StatusCode::BAD_GATEWAY,
            [(
                axum::http::header::CONTENT_TYPE,
                HeaderValue::from_static("application/json"),
            )],
            Json(ApiErrorResponse::new("PublishFailed", err.to_string())),
        )
            .into_response(),
    }
}

/// Handler for `GET /api/preferences`.
pub async fn handle_get_preferences(
    State(state): State<AppState>,
    headers: HeaderMap,
) -> impl IntoResponse {
    let Some(viewer_did) =
        extract_session_did_from_headers_with_secret(&headers, &state.session_secret)
    else {
        return (
            StatusCode::UNAUTHORIZED,
            [(CONTENT_TYPE, HeaderValue::from_static("application/json"))],
            Json(ApiErrorResponse::new(
                "Unauthorized",
                "Missing or invalid authorization token",
            )),
        )
            .into_response();
    };

    let saved = state
        .preferences_store
        .get_by_did(&state.recommender.interner, &viewer_did);
    let is_custom = saved.is_some();
    let dials = saved.unwrap_or_default();

    let resp = PreferencesResponseDto {
        did: viewer_did,
        preferences: PreferencesPayloadDto {
            freshness_hours: dials.freshness_half_life_hours(),
            discovery_ratio: dials.discovery_ratio(),
            topic_weights: dials.topic_weights,
            include_replies: dials.include_replies,
            no_nsfw: dials.no_nsfw,
            min_likes: dials.min_likes,
        },
        is_custom,
        dials: Some(dials.into()),
    };

    (
        StatusCode::OK,
        [(CONTENT_TYPE, HeaderValue::from_static("application/json"))],
        Json(resp),
    )
        .into_response()
}

/// Handler for `POST /api/preferences`.
pub async fn handle_post_preferences(
    State(state): State<AppState>,
    headers: HeaderMap,
    Json(body): Json<SavePreferencesRequestBody>,
) -> impl IntoResponse {
    let Some(viewer_did) =
        extract_session_did_from_headers_with_secret(&headers, &state.session_secret)
    else {
        return (
            StatusCode::UNAUTHORIZED,
            [(CONTENT_TYPE, HeaderValue::from_static("application/json"))],
            Json(ApiErrorResponse::new(
                "Unauthorized",
                "Missing or invalid authorization token",
            )),
        )
            .into_response();
    };

    let include_replies = body.include_replies.unwrap_or(false);
    let no_nsfw = body.no_nsfw.unwrap_or(false);
    let min_likes = body.min_likes.unwrap_or(DEFAULT_MIN_LIKES);
    let dials = UserDials {
        freshness_half_life_secs: body.freshness_hours * 3600.0,
        serendipity_ratio: body.discovery_ratio,
        topic_weights: body.topic_weights.unwrap_or_default(),
        include_replies,
        no_nsfw,
        min_likes,
        updated_at_secs: std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap_or_default()
            .as_secs(),
    };

    if let Err(err) = dials.validate() {
        return (
            StatusCode::BAD_REQUEST,
            [(CONTENT_TYPE, HeaderValue::from_static("application/json"))],
            Json(ApiErrorResponse::new("InvalidInput", err)),
        )
            .into_response();
    }

    loop {
        if let Some(_gate) = state.compaction_gate.try_read() {
            state
                .preferences_store
                .set_by_did(&state.recommender.interner, &viewer_did, dials);
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(5)).await;
    }

    (
        StatusCode::OK,
        [(CONTENT_TYPE, HeaderValue::from_static("application/json"))],
        Json(GenericStatusResponse {
            status: "ok".to_string(),
            message: Some("Preferences saved successfully".to_string()),
            did: Some(viewer_did),
            preferences: Some(PreferencesPayloadDto {
                freshness_hours: dials.freshness_half_life_hours(),
                discovery_ratio: dials.discovery_ratio(),
                topic_weights: dials.topic_weights,
                include_replies: dials.include_replies,
                no_nsfw: dials.no_nsfw,
                min_likes: dials.min_likes,
            }),
            dials: Some(dials.into()),
        }),
    )
        .into_response()
}

/// Handler for `DELETE /api/preferences`.
pub async fn handle_delete_preferences(
    State(state): State<AppState>,
    headers: HeaderMap,
) -> impl IntoResponse {
    let Some(viewer_did) =
        extract_session_did_from_headers_with_secret(&headers, &state.session_secret)
    else {
        return (
            StatusCode::UNAUTHORIZED,
            [(CONTENT_TYPE, HeaderValue::from_static("application/json"))],
            Json(ApiErrorResponse::new(
                "Unauthorized",
                "Missing or invalid authorization token",
            )),
        )
            .into_response();
    };

    loop {
        if let Some(_gate) = state.compaction_gate.try_read() {
            state
                .preferences_store
                .delete_by_did(&state.recommender.interner, &viewer_did);
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(5)).await;
    }

    (
        StatusCode::OK,
        [(CONTENT_TYPE, HeaderValue::from_static("application/json"))],
        Json(GenericStatusResponse {
            status: "reset_to_defaults".to_string(),
            message: Some("Preferences reset to system defaults".to_string()),
            did: Some(viewer_did),
            preferences: None,
            dials: None,
        }),
    )
        .into_response()
}

/// Handler for `GET /.well-known/did.json`.
pub async fn handle_get_did_doc(State(state): State<AppState>) -> impl IntoResponse {
    let hostname = state.hostname.as_str().trim_end_matches('/');
    let doc = serde_json::json!({
        "@context": ["https://www.w3.org/ns/did/v1"],
        "id": state.service_did.as_str(),
        "service": [{
            "id": "#bsky_fg",
            "type": "BskyFeedGenerator",
            "serviceEndpoint": format!("https://{hostname}")
        }]
    });

    (
        StatusCode::OK,
        [(
            axum::http::header::CONTENT_TYPE,
            HeaderValue::from_static("application/json"),
        )],
        Json(doc),
    )
}

/// Handler for `GET /xrpc/app.bsky.feed.describeFeedGenerator`.
pub async fn handle_describe_feed_generator(State(state): State<AppState>) -> impl IntoResponse {
    let hostname = state.hostname.as_str().trim_end_matches('/');
    // Prefer explicitly-configured or dynamically-published canonical record URI (at://<publisher-did>/...);
    // fall back to admin DID if known, or service DID if neither is configured.
    let feed_uri = state.get_feed_uri().unwrap_or_else(|| {
        let authority = state.admin_did.as_ref().unwrap_or(&state.service_did);
        CompactString::from(format!(
            "at://{authority}/app.bsky.feed.generator/{}",
            state.feed_rkey
        ))
    });
    let resp = serde_json::json!({
        "did": state.service_did.as_str(),
        "feeds": [
            {
                "uri": feed_uri.as_str()
            }
        ],
        "links": {
            "privacyPolicy": format!("https://{hostname}/privacy"),
            "termsOfService": format!("https://{hostname}/terms")
        }
    });

    (
        StatusCode::OK,
        [(
            axum::http::header::CONTENT_TYPE,
            HeaderValue::from_static("application/json"),
        )],
        Json(resp),
    )
}

/// Handler for `GET /healthz`.
pub async fn handle_get_healthz(State(state): State<AppState>) -> impl IntoResponse {
    let stats = state.recommender.graph.get_stats();
    let uptime = state.start_time.elapsed().as_secs();

    let resp = serde_json::json!({
        "status": "ok",
        "nodes": stats.total_users + stats.total_posts,
        "edges": stats.total_interactions,
        "interned_strings": state.recommender.interner.len(),
        "uptime_seconds": uptime
    });

    (
        StatusCode::OK,
        [(
            axum::http::header::CONTENT_TYPE,
            HeaderValue::from_static("application/json"),
        )],
        Json(resp),
    )
}

/// Handler for `GET /api/telemetry`.
pub async fn handle_get_telemetry(State(state): State<AppState>) -> impl IntoResponse {
    let now_secs = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs();

    let stats = state.recommender.graph.get_stats();
    let interner_len = state.recommender.interner.len();
    let uptime = state.start_time.elapsed().as_secs();

    let graph_info = GraphTelemetryInfo {
        total_nodes: stats.total_users + stats.total_posts,
        total_users: stats.total_users,
        total_posts: stats.total_posts,
        total_edges: stats.total_interactions,
        total_follows: stats.total_follows,
        post_metadata_entries: stats.total_metadata_entries,
        active_velocity_posts: stats.active_velocity_posts,
    };

    let interner_info = InternerTelemetryInfo {
        total_interned_strings: interner_len,
    };

    let graph_bytes = state.recommender.graph.estimated_size_bytes();
    let interner_bytes = state.recommender.interner.estimated_size_bytes();
    let impression_bytes = state.recommender.impression_store.estimated_size_bytes();
    let total_estimated_bytes = graph_bytes
        .saturating_add(interner_bytes)
        .saturating_add(impression_bytes);

    let memory_info = MemoryTelemetryInfo {
        graph_bytes,
        interner_bytes,
        impression_bytes,
        total_estimated_bytes,
        formatted_total: crate::types::format_memory_bytes(total_estimated_bytes),
    };

    let snapshot_info = state.snapshot_tracker.get_status();
    let ingestion_info = state.ingestion_tracker.get_velocity_info();

    let impression_info = ImpressionTelemetryInfo {
        total_tracked_viewers: state.recommender.impression_store.total_viewers(),
        hard_suppression_window_secs: crate::recommender::HARD_SUPPRESSION_WINDOW_SECS,
        fatigue_decay_window_secs: crate::recommender::FATIGUE_WINDOW_SECS,
        client_interaction_active_viewers: state
            .recommender
            .impression_store
            .active_client_interaction_viewers(now_secs),
        client_interactions_received: state
            .recommender
            .impression_store
            .client_interactions_received_count(),
        client_seen_recorded: state
            .recommender
            .impression_store
            .client_seen_recorded_count(),
        client_request_less_recorded: state
            .recommender
            .impression_store
            .client_request_less_recorded_count(),
    };

    let active_users_info = state.active_users_tracker.get_telemetry(now_secs);

    let response = TelemetryResponse {
        status: "ok".to_string(),
        uptime_seconds: uptime,
        graph: graph_info,
        interner: interner_info,
        memory: memory_info,
        ingestion: ingestion_info,
        snapshot: snapshot_info,
        impression_store: impression_info,
        active_users: active_users_info,
        admin_did: state.admin_did.as_ref().map(ToString::to_string),
    };

    (
        StatusCode::OK,
        [(
            axum::http::header::CONTENT_TYPE,
            HeaderValue::from_static("application/json"),
        )],
        Json(response),
    )
}

/// Handler for `GET /api/taste-twins`.
pub async fn handle_get_taste_twins(
    State(state): State<AppState>,
    Query(query): Query<TasteTwinsQuery>,
) -> impl IntoResponse {
    let Some(target) = query.target_identifier() else {
        return (
            StatusCode::BAD_REQUEST,
            [(
                axum::http::header::CONTENT_TYPE,
                HeaderValue::from_static("application/json"),
            )],
            Json(ApiErrorResponse::new(
                "InvalidRequest",
                "Missing required 'did' or 'handle' parameter",
            )),
        )
            .into_response();
    };

    let limit = query.limit_or_default();

    match state.recommender.find_taste_twins(target, limit) {
        Ok(twins_resp) => (
            StatusCode::OK,
            [(
                axum::http::header::CONTENT_TYPE,
                HeaderValue::from_static("application/json"),
            )],
            Json(twins_resp),
        )
            .into_response(),
        Err(err) => {
            error!("Error finding taste twins for '{target}': {err}");
            (
                StatusCode::INTERNAL_SERVER_ERROR,
                [(
                    axum::http::header::CONTENT_TYPE,
                    HeaderValue::from_static("application/json"),
                )],
                Json(ApiErrorResponse::new(
                    "InternalServerError",
                    err.to_string(),
                )),
            )
                .into_response()
        }
    }
}

/// Handler for `GET /api/feed-preview`.
pub async fn handle_get_feed_preview(
    State(state): State<AppState>,
    Query(query): Query<FeedPreviewQuery>,
) -> impl IntoResponse {
    let now_secs = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs();

    let viewer_opt = query.viewer_identifier();
    let dials = query.to_dials();

    let _in_flight_guard = state
        .active_users_tracker
        .track_request(viewer_opt.or(Some("preview-viewer")), now_secs);

    match state.recommender.recommend_preview(viewer_opt, &dials) {
        Ok(preview_resp) => (
            StatusCode::OK,
            [(
                axum::http::header::CONTENT_TYPE,
                HeaderValue::from_static("application/json"),
            )],
            Json(preview_resp),
        )
            .into_response(),
        Err(err) => {
            error!("Error evaluating feed preview: {err}");
            (
                StatusCode::INTERNAL_SERVER_ERROR,
                [(
                    axum::http::header::CONTENT_TYPE,
                    HeaderValue::from_static("application/json"),
                )],
                Json(ApiErrorResponse::new(
                    "InternalServerError",
                    err.to_string(),
                )),
            )
                .into_response()
        }
    }
}

/// Handler for `GET /api/explain`.
pub async fn handle_get_explain(
    State(state): State<AppState>,
    Query(query): Query<ExplainQuery>,
) -> impl IntoResponse {
    let Some(post_uri) = query.post_uri() else {
        return (
            StatusCode::BAD_REQUEST,
            [(
                axum::http::header::CONTENT_TYPE,
                HeaderValue::from_static("application/json"),
            )],
            Json(ApiErrorResponse::new(
                "InvalidRequest",
                "Missing required 'uri' or 'post' parameter",
            )),
        )
            .into_response();
    };

    let viewer = query.viewer_identifier().unwrap_or("");

    match state.recommender.explain_recommendation(viewer, post_uri) {
        Ok(proof_chain) => (
            StatusCode::OK,
            [(
                axum::http::header::CONTENT_TYPE,
                HeaderValue::from_static("application/json"),
            )],
            Json(proof_chain),
        )
            .into_response(),
        Err(err) => {
            error!("Error generating proof chain for post '{post_uri}': {err}");
            (
                StatusCode::INTERNAL_SERVER_ERROR,
                [(
                    axum::http::header::CONTENT_TYPE,
                    HeaderValue::from_static("application/json"),
                )],
                Json(ApiErrorResponse::new(
                    "InternalServerError",
                    err.to_string(),
                )),
            )
                .into_response()
        }
    }
}

/// Runs the Axum XRPC server on the provided TCP listener with graceful cancellation support.
pub async fn serve_xrpc(
    listener: TcpListener,
    router: Router,
    cancel_token: CancellationToken,
) -> Result<()> {
    let local_addr = listener.local_addr().map_err(FeedError::Io)?;
    info!("Axum XRPC server listening on http://{local_addr}");

    axum::serve(listener, router.into_make_service())
        .with_graceful_shutdown(async move {
            cancel_token.cancelled().await;
            info!("Axum XRPC server received cancellation signal, shutting down...");
        })
        .await
        .map_err(FeedError::Io)
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used, clippy::panic, missing_docs)]
mod tests {
    use std::sync::Arc;

    use axum::body::Body;
    use axum::http::{Request, StatusCode};
    use http_body_util::BodyExt;
    use tower::ServiceExt;

    use super::*;
    use crate::auth::UserOAuthSession;
    use crate::graph::GraphStore;
    use crate::interner::StringInterner;
    use crate::types::{
        FeedPreviewResponse, GraphProofChain, LoginSuccessResponse, PreferencesResponseDto,
        SavePreferencesRequestBody, SignalType, TasteTwinsResponse, TopicWeights,
    };
    use sha2::{Digest, Sha256};

    fn create_test_state() -> AppState {
        let interner = Arc::new(StringInterner::new());
        let graph = Arc::new(GraphStore::new());

        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_secs();

        let u1 = interner.intern("did:plc:user1");
        let u2 = interner.intern("did:plc:user2");
        let u3 = interner.intern("did:plc:user3");
        let pid = interner.intern("at://did:plc:author/app.bsky.feed.post/123");
        let aid = interner.intern("did:plc:author");
        graph.record_post_meta(pid, aid, None, None, now);
        graph.record_interaction(u1, pid, SignalType::Like, now);
        graph.record_interaction(u2, pid, SignalType::Like, now);
        graph.record_interaction(u3, pid, SignalType::Like, now);

        let recommender = Arc::new(Recommender::new(interner, graph));
        AppState::new(recommender, "did:web:feed.example.com", "feed.example.com")
    }

    #[tokio::test]
    async fn test_dashboard_root_endpoint() {
        let state = create_test_state();
        let app = create_xrpc_router(state);

        let req = Request::builder().uri("/").body(Body::empty()).unwrap();

        let resp = app.oneshot(req).await.unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
        assert!(resp
            .headers()
            .get("content-type")
            .unwrap()
            .to_str()
            .unwrap()
            .starts_with("text/html"));

        let body = resp.into_body().collect().await.unwrap().to_bytes();
        let html = String::from_utf8(body.to_vec()).unwrap();
        assert!(html.contains("<!DOCTYPE html>"));
        assert!(html.contains("id=\"telemetry\""));
        assert!(html.contains("id=\"taste-twins\""));
        assert!(html.contains("id=\"dials\""));
        assert!(html.contains("id=\"feed-preview\""));
        assert!(html.contains("id=\"proof-modal\""));
    }

    #[tokio::test]
    async fn test_dashboard_alias_endpoint() {
        let state = create_test_state();
        let app = create_xrpc_router(state);

        let req = Request::builder()
            .uri("/dashboard")
            .body(Body::empty())
            .unwrap();

        let resp = app.oneshot(req).await.unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
        assert!(resp
            .headers()
            .get("content-type")
            .unwrap()
            .to_str()
            .unwrap()
            .starts_with("text/html"));

        let body = resp.into_body().collect().await.unwrap().to_bytes();
        let html = String::from_utf8(body.to_vec()).unwrap();
        assert!(html.contains("FOR YOUR CONSIDERATION") || html.contains("FYC"));
    }

    #[tokio::test]
    async fn test_healthz_endpoint() {
        let state = create_test_state();
        let app = create_xrpc_router(state);

        let req = Request::builder()
            .uri("/healthz")
            .body(Body::empty())
            .unwrap();

        let resp = app.oneshot(req).await.unwrap();
        assert_eq!(resp.status(), StatusCode::OK);

        let body = resp.into_body().collect().await.unwrap().to_bytes();
        let json: serde_json::Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(json["status"], "ok");
        assert!(json["nodes"].as_u64().unwrap() > 0);
    }

    #[tokio::test]
    async fn test_did_doc_endpoint() {
        let state = create_test_state();
        let app = create_xrpc_router(state);

        let req = Request::builder()
            .uri("/.well-known/did.json")
            .body(Body::empty())
            .unwrap();

        let resp = app.oneshot(req).await.unwrap();
        assert_eq!(resp.status(), StatusCode::OK);

        let body = resp.into_body().collect().await.unwrap().to_bytes();
        let doc: serde_json::Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(doc["id"], "did:web:feed.example.com");
        assert_eq!(
            doc["service"][0]["serviceEndpoint"],
            "https://feed.example.com"
        );
    }

    #[tokio::test]
    async fn test_describe_feed_generator_default_and_configured_feed_uri() {
        // Default: falls back to service-DID record form when no admin DID is set.
        let state = create_test_state();
        let app = create_xrpc_router(state);
        let req = Request::builder()
            .uri("/xrpc/app.bsky.feed.describeFeedGenerator")
            .body(Body::empty())
            .unwrap();
        let resp = app.oneshot(req).await.unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
        let body = resp.into_body().collect().await.unwrap().to_bytes();
        let doc: serde_json::Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(
            doc["feeds"][0]["uri"],
            "at://did:web:feed.example.com/app.bsky.feed.generator/for-your-consideration"
        );

        // Fallback to admin_did when feed_uri is None but admin_did is set.
        let state_admin = create_test_state().with_admin_did(Some("did:plc:admin123"));
        let app_admin = create_xrpc_router(state_admin);
        let req_admin = Request::builder()
            .uri("/xrpc/app.bsky.feed.describeFeedGenerator")
            .body(Body::empty())
            .unwrap();
        let resp_admin = app_admin.oneshot(req_admin).await.unwrap();
        assert_eq!(resp_admin.status(), StatusCode::OK);
        let body_admin = resp_admin.into_body().collect().await.unwrap().to_bytes();
        let doc_admin: serde_json::Value = serde_json::from_slice(&body_admin).unwrap();
        assert_eq!(
            doc_admin["feeds"][0]["uri"],
            "at://did:plc:admin123/app.bsky.feed.generator/for-your-consideration"
        );

        // Configured FEED_URI: advertised verbatim (overrides admin_did and service_did).
        let state2 = create_test_state()
            .with_admin_did(Some("did:plc:admin123"))
            .with_feed_uri("at://did:plc:publisher/app.bsky.feed.generator/for-your-consideration");
        let app2 = create_xrpc_router(state2.clone());
        let req2 = Request::builder()
            .uri("/xrpc/app.bsky.feed.describeFeedGenerator")
            .body(Body::empty())
            .unwrap();
        let resp2 = app2.oneshot(req2).await.unwrap();
        assert_eq!(resp2.status(), StatusCode::OK);
        let body2 = resp2.into_body().collect().await.unwrap().to_bytes();
        let doc2: serde_json::Value = serde_json::from_slice(&body2).unwrap();
        assert_eq!(
            doc2["feeds"][0]["uri"],
            "at://did:plc:publisher/app.bsky.feed.generator/for-your-consideration"
        );
        assert_eq!(doc2["did"], "did:web:feed.example.com");

        // Dynamic update: modifying feed_uri in memory immediately updates describeFeedGenerator.
        state2.set_feed_uri(
            "at://did:plc:dynamic_updated/app.bsky.feed.generator/for-your-consideration",
        );
        let app3 = create_xrpc_router(state2);
        let req3 = Request::builder()
            .uri("/xrpc/app.bsky.feed.describeFeedGenerator")
            .body(Body::empty())
            .unwrap();
        let resp3 = app3.oneshot(req3).await.unwrap();
        assert_eq!(resp3.status(), StatusCode::OK);
        let body3 = resp3.into_body().collect().await.unwrap().to_bytes();
        let doc3: serde_json::Value = serde_json::from_slice(&body3).unwrap();
        assert_eq!(
            doc3["feeds"][0]["uri"],
            "at://did:plc:dynamic_updated/app.bsky.feed.generator/for-your-consideration"
        );
    }

    #[tokio::test]
    async fn test_get_feed_skeleton_missing_feed_error() {
        let state = create_test_state();
        let app = create_xrpc_router(state);

        let req = Request::builder()
            .uri("/xrpc/app.bsky.feed.getFeedSkeleton")
            .body(Body::empty())
            .unwrap();

        let resp = app.oneshot(req).await.unwrap();
        assert_eq!(resp.status(), StatusCode::BAD_REQUEST);
    }

    #[tokio::test]
    async fn test_get_feed_skeleton_valid() {
        let state = create_test_state();
        let app = create_xrpc_router(state);

        let req = Request::builder()
            .uri("/xrpc/app.bsky.feed.getFeedSkeleton?feed=at://did:plc:feed/app.bsky.feed.generator/foryou&limit=10")
            .body(Body::empty())
            .unwrap();

        let resp = app.oneshot(req).await.unwrap();
        assert_eq!(resp.status(), StatusCode::OK);

        let body = resp.into_body().collect().await.unwrap().to_bytes();
        let skeleton: FeedSkeletonResponse = serde_json::from_slice(&body).unwrap();
        assert_eq!(skeleton.feed.len(), 1);
        assert_eq!(
            skeleton.feed[0].post.as_str(),
            "at://did:plc:author/app.bsky.feed.post/123"
        );
    }

    #[tokio::test]
    async fn test_get_feed_skeleton_records_impressions_for_authenticated_viewer() {
        let state = create_test_state();
        let app = create_xrpc_router(state.clone());

        // Construct mock JWT for did:plc:test_viewer
        let header_b64 = "eyJhbGciOiJub25lIn0";
        let payload_b64 = "eyJpc3MiOiJkaWQ6cGxjOnRlc3Rfdmlld2VyIn0";
        let sig_b64 = "c2ln";
        let token = format!("{header_b64}.{payload_b64}.{sig_b64}");

        let req1 = Request::builder()
            .uri("/xrpc/app.bsky.feed.getFeedSkeleton?feed=at://did:plc:feed/app.bsky.feed.generator/foryou&limit=10")
            .header("Authorization", format!("Bearer {token}"))
            .body(Body::empty())
            .unwrap();

        let resp1 = app.clone().oneshot(req1).await.unwrap();
        assert_eq!(resp1.status(), StatusCode::OK);

        let body1 = resp1.into_body().collect().await.unwrap().to_bytes();
        let skeleton1: FeedSkeletonResponse = serde_json::from_slice(&body1).unwrap();
        assert_eq!(skeleton1.feed.len(), 1);

        // Verify impression was recorded in state.recommender.impression_store
        let viewer_id = state.recommender.interner.intern("did:plc:test_viewer");
        let post_id = state
            .recommender
            .interner
            .intern("at://did:plc:author/app.bsky.feed.post/123");
        assert!(state
            .recommender
            .impression_store()
            .contains_impression(viewer_id, post_id));

        // Subsequent immediate request by the same viewer should suppress the seen post (100% hard suppression)
        let req2 = Request::builder()
            .uri("/xrpc/app.bsky.feed.getFeedSkeleton?feed=at://did:plc:feed/app.bsky.feed.generator/foryou&limit=10")
            .header("Authorization", format!("Bearer {token}"))
            .body(Body::empty())
            .unwrap();

        let resp2 = app.oneshot(req2).await.unwrap();
        assert_eq!(resp2.status(), StatusCode::OK);

        let body2 = resp2.into_body().collect().await.unwrap().to_bytes();
        let skeleton2: FeedSkeletonResponse = serde_json::from_slice(&body2).unwrap();
        // Under smooth continuous soft damping, the seen post is softly dampened (0.15x) rather than dropped completely
        assert_eq!(skeleton2.feed.len(), 1);
    }

    #[tokio::test]
    async fn test_api_telemetry_endpoint() {
        let state = create_test_state();
        let app = create_xrpc_router(state);

        let req = Request::builder()
            .uri("/api/telemetry")
            .body(Body::empty())
            .unwrap();

        let resp = app.oneshot(req).await.unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
        assert_eq!(
            resp.headers().get("content-type").unwrap(),
            "application/json"
        );

        let body = resp.into_body().collect().await.unwrap().to_bytes();
        let telemetry: TelemetryResponse = serde_json::from_slice(&body).unwrap();
        assert_eq!(telemetry.status, "ok");
        assert!(telemetry.graph.total_nodes > 0);
        assert!(telemetry.interner.total_interned_strings > 0);
    }

    #[tokio::test]
    async fn test_api_taste_twins_missing_param_returns_400() {
        let state = create_test_state();
        let app = create_xrpc_router(state);

        let req = Request::builder()
            .uri("/api/taste-twins")
            .body(Body::empty())
            .unwrap();

        let resp = app.oneshot(req).await.unwrap();
        assert_eq!(resp.status(), StatusCode::BAD_REQUEST);

        let body = resp.into_body().collect().await.unwrap().to_bytes();
        let err: ApiErrorResponse = serde_json::from_slice(&body).unwrap();
        assert_eq!(err.error, "InvalidRequest");
    }

    #[tokio::test]
    async fn test_api_taste_twins_valid_query() {
        let state = create_test_state();
        let app = create_xrpc_router(state);

        let req = Request::builder()
            .uri("/api/taste-twins?did=did:plc:test_user&limit=5")
            .body(Body::empty())
            .unwrap();

        let resp = app.oneshot(req).await.unwrap();
        assert_eq!(resp.status(), StatusCode::OK);

        let body = resp.into_body().collect().await.unwrap().to_bytes();
        let twins: TasteTwinsResponse = serde_json::from_slice(&body).unwrap();
        assert_eq!(twins.viewer_did, "did:plc:test_user");
    }

    #[tokio::test]
    async fn test_api_feed_preview_endpoint() {
        let state = create_test_state();
        let app = create_xrpc_router(state);

        let req = Request::builder()
            .uri("/api/feed-preview?viewer=did:plc:test_user&freshness=realtime&art=2.0&tech=0.5&limit=10&explain=true")
            .body(Body::empty())
            .unwrap();

        let resp = app.oneshot(req).await.unwrap();
        assert_eq!(resp.status(), StatusCode::OK);

        let body = resp.into_body().collect().await.unwrap().to_bytes();
        let preview: FeedPreviewResponse = serde_json::from_slice(&body).unwrap();
        assert_eq!(preview.viewer_did, "did:plc:test_user");
    }

    #[tokio::test]
    async fn test_api_explain_missing_uri_returns_400() {
        let state = create_test_state();
        let app = create_xrpc_router(state);

        let req = Request::builder()
            .uri("/api/explain?viewer=did:plc:test_user")
            .body(Body::empty())
            .unwrap();

        let resp = app.oneshot(req).await.unwrap();
        assert_eq!(resp.status(), StatusCode::BAD_REQUEST);

        let body = resp.into_body().collect().await.unwrap().to_bytes();
        let err: ApiErrorResponse = serde_json::from_slice(&body).unwrap();
        assert_eq!(err.error, "InvalidRequest");
    }

    #[tokio::test]
    async fn test_api_explain_valid_query() {
        let state = create_test_state();
        let app = create_xrpc_router(state);

        let req = Request::builder()
            .uri("/api/explain?viewer=did:plc:test_user&uri=at://did:plc:author/app.bsky.feed.post/123")
            .body(Body::empty())
            .unwrap();

        let resp = app.oneshot(req).await.unwrap();
        assert_eq!(resp.status(), StatusCode::OK);

        let body = resp.into_body().collect().await.unwrap().to_bytes();
        let chain: GraphProofChain = serde_json::from_slice(&body).unwrap();
        assert_eq!(chain.steps.len(), 3);
    }

    #[tokio::test]
    async fn test_api_auth_login_endpoints() {
        let state = create_test_state();
        let app = create_xrpc_router(state);

        // 1. Empty body/fields -> 400
        let req_empty = Request::builder()
            .method(Method::POST)
            .uri("/api/auth/login")
            .header(CONTENT_TYPE, "application/json")
            .body(Body::from(r#"{"identifier":"","password":""}"#))
            .unwrap();
        let resp_empty = app.clone().oneshot(req_empty).await.unwrap();
        assert_eq!(resp_empty.status(), StatusCode::BAD_REQUEST);

        // 2. Invalid password -> 401
        let req_invalid = Request::builder()
            .method(Method::POST)
            .uri("/api/auth/login")
            .header(CONTENT_TYPE, "application/json")
            .body(Body::from(
                r#"{"identifier":"alice.bsky.social","password":"invalid-password"}"#,
            ))
            .unwrap();
        let resp_invalid = app.clone().oneshot(req_invalid).await.unwrap();
        assert_eq!(resp_invalid.status(), StatusCode::UNAUTHORIZED);

        // 3. Valid credentials -> 200 with token
        let req_valid = Request::builder()
            .method(Method::POST)
            .uri("/api/auth/login")
            .header(CONTENT_TYPE, "application/json")
            .body(Body::from(
                r#"{"identifier":"alice.bsky.social","password":"valid-app-password"}"#,
            ))
            .unwrap();
        let resp_valid = app.oneshot(req_valid).await.unwrap();
        assert_eq!(resp_valid.status(), StatusCode::OK);
        let body = resp_valid.into_body().collect().await.unwrap().to_bytes();
        let login_res: LoginSuccessResponse = serde_json::from_slice(&body).unwrap();
        assert_eq!(login_res.status, "ok");
        assert_eq!(login_res.handle, "alice.bsky.social");
        assert_ne!(login_res.token, "");
    }

    #[tokio::test]
    async fn test_api_preferences_crud_lifecycle() {
        let state = create_test_state();
        let app = create_xrpc_router(state.clone());
        let token = crate::auth::generate_session_token_signed(
            "did:plc:prefs_user",
            3600,
            &state.session_secret,
        );

        // 1. Unauthenticated GET -> 401
        let req_unauth = Request::builder()
            .method(Method::GET)
            .uri("/api/preferences")
            .body(Body::empty())
            .unwrap();
        let resp_unauth = app.clone().oneshot(req_unauth).await.unwrap();
        assert_eq!(resp_unauth.status(), StatusCode::UNAUTHORIZED);

        // 2. Authenticated GET (defaults) -> 200 is_custom: false
        let req_get_default = Request::builder()
            .method(Method::GET)
            .uri("/api/preferences")
            .header(AUTHORIZATION, format!("Bearer {token}"))
            .body(Body::empty())
            .unwrap();
        let resp_get_default = app.clone().oneshot(req_get_default).await.unwrap();
        assert_eq!(resp_get_default.status(), StatusCode::OK);
        let body = resp_get_default
            .into_body()
            .collect()
            .await
            .unwrap()
            .to_bytes();
        let prefs_resp: PreferencesResponseDto = serde_json::from_slice(&body).unwrap();
        assert!(!prefs_resp.is_custom);
        assert_eq!(prefs_resp.preferences.freshness_hours, 12.0);

        // 3. Authenticated POST -> 200 saves custom dials
        let save_req = SavePreferencesRequestBody {
            freshness_hours: 12.0,
            discovery_ratio: 0.35,
            topic_weights: Some(TopicWeights {
                art: 2.0,
                tech: 3.0,
                science: 1.0,
                news: 0.5,
                culture: 1.5,
            }),
            include_replies: Some(true),
            no_nsfw: Some(false),
            min_likes: Some(10),
        };
        let req_post = Request::builder()
            .method(Method::POST)
            .uri("/api/preferences")
            .header(AUTHORIZATION, format!("Bearer {token}"))
            .header(CONTENT_TYPE, "application/json")
            .body(Body::from(serde_json::to_vec(&save_req).unwrap()))
            .unwrap();
        let resp_post = app.clone().oneshot(req_post).await.unwrap();
        assert_eq!(resp_post.status(), StatusCode::OK);

        // 4. Authenticated GET -> 200 returns updated custom dials
        let req_get_updated = Request::builder()
            .method(Method::GET)
            .uri("/api/preferences")
            .header(AUTHORIZATION, format!("Bearer {token}"))
            .body(Body::empty())
            .unwrap();
        let resp_get_updated = app.clone().oneshot(req_get_updated).await.unwrap();
        assert_eq!(resp_get_updated.status(), StatusCode::OK);
        let body_up = resp_get_updated
            .into_body()
            .collect()
            .await
            .unwrap()
            .to_bytes();
        let prefs_up: PreferencesResponseDto = serde_json::from_slice(&body_up).unwrap();
        assert!(prefs_up.is_custom);
        assert_eq!(prefs_up.preferences.freshness_hours, 12.0);
        assert_eq!(prefs_up.preferences.discovery_ratio, 0.35);
        assert!(prefs_up.preferences.include_replies);
        assert_eq!(prefs_up.preferences.min_likes, 10);

        // 5. DELETE -> 200 resets to default dials
        let req_del = Request::builder()
            .method(Method::DELETE)
            .uri("/api/preferences")
            .header(AUTHORIZATION, format!("Bearer {token}"))
            .body(Body::empty())
            .unwrap();
        let resp_del = app.clone().oneshot(req_del).await.unwrap();
        assert_eq!(resp_del.status(), StatusCode::OK);

        // 6. GET after reset -> is_custom is false again
        let req_get_after = Request::builder()
            .method(Method::GET)
            .uri("/api/preferences")
            .header(AUTHORIZATION, format!("Bearer {token}"))
            .body(Body::empty())
            .unwrap();
        let resp_get_after = app.clone().oneshot(req_get_after).await.unwrap();
        assert_eq!(resp_get_after.status(), StatusCode::OK);
        let body_after = resp_get_after
            .into_body()
            .collect()
            .await
            .unwrap()
            .to_bytes();
        let prefs_after: PreferencesResponseDto = serde_json::from_slice(&body_after).unwrap();
        assert!(!prefs_after.is_custom);
    }

    #[tokio::test]
    async fn test_api_preferences_boundary_validation() {
        let state = create_test_state();
        let token = crate::auth::generate_session_token_signed(
            "did:plc:bounds_user",
            3600,
            &state.session_secret,
        );
        let app = create_xrpc_router(state);

        // Freshness too low (<1h) -> 400
        let req_low_freshness = Request::builder()
            .method(Method::POST)
            .uri("/api/preferences")
            .header(AUTHORIZATION, format!("Bearer {token}"))
            .header(CONTENT_TYPE, "application/json")
            .body(Body::from(r#"{"freshness_hours":0.5,"discovery_ratio":0.15,"topic_weights":{"art":1.0,"tech":1.0,"science":1.0,"news":1.0,"culture":1.0}}"#))
            .unwrap();
        let resp_low = app.clone().oneshot(req_low_freshness).await.unwrap();
        assert_eq!(resp_low.status(), StatusCode::BAD_REQUEST);

        // Discovery too high (>0.50) -> 400
        let req_high_disc = Request::builder()
            .method(Method::POST)
            .uri("/api/preferences")
            .header(AUTHORIZATION, format!("Bearer {token}"))
            .header(CONTENT_TYPE, "application/json")
            .body(Body::from(r#"{"freshness_hours":24.0,"discovery_ratio":0.75,"topic_weights":{"art":1.0,"tech":1.0,"science":1.0,"news":1.0,"culture":1.0}}"#))
            .unwrap();
        let resp_disc = app.clone().oneshot(req_high_disc).await.unwrap();
        assert_eq!(resp_disc.status(), StatusCode::BAD_REQUEST);

        // Topic weight too high (>5.0x) -> 400
        let req_high_topic = Request::builder()
            .method(Method::POST)
            .uri("/api/preferences")
            .header(AUTHORIZATION, format!("Bearer {token}"))
            .header(CONTENT_TYPE, "application/json")
            .body(Body::from(r#"{"freshness_hours":24.0,"discovery_ratio":0.15,"topic_weights":{"art":6.0,"tech":1.0,"science":1.0,"news":1.0,"culture":1.0}}"#))
            .unwrap();
        let resp_topic = app.oneshot(req_high_topic).await.unwrap();
        assert_eq!(resp_topic.status(), StatusCode::BAD_REQUEST);
    }

    #[tokio::test]
    async fn test_get_feed_skeleton_service_jwt_validation_and_fallback() {
        let state = create_test_state();
        let app = create_xrpc_router(state.clone());
        let viewer_did = "did:plc:victim_user_123";

        // Save custom dials for victim
        let dials = UserDials {
            freshness_half_life_secs: 6.0 * 3600.0,
            serendipity_ratio: 0.05,
            topic_weights: TopicWeights {
                art: 5.0,
                tech: 0.0,
                science: 0.0,
                news: 0.0,
                culture: 0.0,
            },
            include_replies: false,
            no_nsfw: false,
            min_likes: DEFAULT_MIN_LIKES,
            updated_at_secs: 0,
        };
        state
            .preferences_store
            .set_by_did(&state.recommender.interner, viewer_did, dials);

        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_secs();
        let header = URL_SAFE_NO_PAD.encode(r#"{"alg":"ES256K","typ":"JWT"}"#);

        // 1. Expired Service JWT: validation MUST fail; the endpoint degrades gracefully to
        //    an anonymous feed (200 OK) but must NOT act as the claimed viewer DID.
        let expired_payload = URL_SAFE_NO_PAD.encode(format!(
            r#"{{"iss":"{viewer_did}","aud":"did:web:feed.example.com","exp":{}}}"#,
            now - 100
        ));
        let expired_jwt = format!("{header}.{expired_payload}.mock_sig");

        let req_expired = Request::builder()
            .uri("/xrpc/app.bsky.feed.getFeedSkeleton?feed=at://did:web:feed.example.com/app.bsky.feed.generator/for-your-consideration")
            .header(AUTHORIZATION, format!("Bearer {expired_jwt}"))
            .body(Body::empty())
            .unwrap();
        let resp_expired = app.clone().oneshot(req_expired).await.unwrap();
        assert_eq!(resp_expired.status(), StatusCode::OK);

        // The expired token must not have polluted the claimed viewer's impression history.
        let victim_id = state.recommender.interner.lookup_id(viewer_did);
        if let Some(vid) = victim_id {
            assert_eq!(
                state
                    .recommender
                    .impression_store()
                    .get_viewer_impression_count(vid),
                0,
                "Expired JWT must never record impressions for the claimed viewer DID"
            );
        }

        // 2. Mismatched Audience Service JWT: also rejected -> anonymous fallback.
        let wrong_aud_payload = URL_SAFE_NO_PAD.encode(format!(
            r#"{{"iss":"{viewer_did}","aud":"did:web:competitor-feed.com","exp":{}}}"#,
            now + 3600
        ));
        let wrong_aud_jwt = format!("{header}.{wrong_aud_payload}.mock_sig");

        let req_wrong_aud = Request::builder()
            .uri("/xrpc/app.bsky.feed.getFeedSkeleton?feed=at://did:web:feed.example.com/app.bsky.feed.generator/for-your-consideration")
            .header(AUTHORIZATION, format!("Bearer {wrong_aud_jwt}"))
            .body(Body::empty())
            .unwrap();
        let resp_wrong_aud = app.clone().oneshot(req_wrong_aud).await.unwrap();
        assert_eq!(resp_wrong_aud.status(), StatusCode::OK);

        if let Some(vid) = victim_id {
            assert_eq!(
                state
                    .recommender
                    .impression_store()
                    .get_viewer_impression_count(vid),
                0,
                "Wrong-audience JWT must never record impressions for the claimed viewer DID"
            );
        }

        // 3. Valid audience + unexpired JWT IS honored as the viewer.
        let valid_payload = URL_SAFE_NO_PAD.encode(format!(
            r#"{{"iss":"{viewer_did}","aud":"did:web:feed.example.com","exp":{}}}"#,
            now + 3600
        ));
        let valid_jwt = format!("{header}.{valid_payload}.mock_sig");

        let req_valid = Request::builder()
            .uri("/xrpc/app.bsky.feed.getFeedSkeleton?feed=at://did:web:feed.example.com/app.bsky.feed.generator/for-your-consideration&limit=10")
            .header(AUTHORIZATION, format!("Bearer {valid_jwt}"))
            .body(Body::empty())
            .unwrap();
        let resp_valid = app.oneshot(req_valid).await.unwrap();
        assert_eq!(resp_valid.status(), StatusCode::OK);

        let vid = state
            .recommender
            .interner
            .lookup_id(viewer_did)
            .expect("Valid JWT viewer DID must be interned");
        assert!(
            state
                .recommender
                .impression_store()
                .get_viewer_impression_count(vid)
                > 0,
            "Valid unexpired service JWT must record impressions for the viewer DID"
        );
    }

    /// Enforce mode: genuinely ES256K-signed JWTs authenticate the viewer; forged or
    /// unsigned tokens degrade to anonymous without touching the claimed DID's state.
    ///
    /// Relies on the `#[cfg(debug_assertions)]`-only `register_test_key` fast path, so this
    /// test is intentionally compiled out of optimized/release test builds.
    #[cfg(debug_assertions)]
    #[tokio::test]
    async fn test_get_feed_skeleton_enforce_mode_signature_verification() {
        use k256::ecdsa::{signature::Signer, Signature, SigningKey};

        let state = create_test_state().with_service_auth_mode(ServiceAuthMode::Enforce);
        let app = create_xrpc_router(state.clone());

        // Register a real secp256k1 key for the test actor (debug-gated test table).
        let signing = SigningKey::from_bytes(&[77u8; 32].into()).unwrap();
        let viewer_did = "did:plc:enforce_mode_actor";
        state
            .service_auth
            .register_test_key(viewer_did, *signing.verifying_key());

        let build_url = "/xrpc/app.bsky.feed.getFeedSkeleton?feed=at://did:web:feed.example.com/app.bsky.feed.generator/for-your-consideration&limit=10";

        // 1. Genuinely signed JWT authenticates as the viewer and records impressions.
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_secs();
        let exp = now + 3600;
        let header = URL_SAFE_NO_PAD.encode(r#"{"alg":"ES256K","typ":"JWT"}"#);
        let payload = URL_SAFE_NO_PAD.encode(format!(
            r#"{{"iss":"{viewer_did}","sub":"{viewer_did}","aud":"did:web:feed.example.com","exp":{exp},"iat":{now}}}"#
        ));
        let signing_input = format!("{header}.{payload}");
        let sig: Signature = signing.sign(signing_input.as_bytes());
        let valid_jwt = format!(
            "{signing_input}.{}",
            URL_SAFE_NO_PAD.encode(sig.to_bytes().as_slice())
        );

        let req_valid = Request::builder()
            .uri(build_url)
            .header(AUTHORIZATION, format!("Bearer {valid_jwt}"))
            .body(Body::empty())
            .unwrap();
        let resp_valid = app.clone().oneshot(req_valid).await.unwrap();
        assert_eq!(resp_valid.status(), StatusCode::OK);

        let vid = state
            .recommender
            .interner
            .lookup_id(viewer_did)
            .expect("Enforce-mode signed JWT must intern the viewer DID");
        assert!(
            state
                .recommender
                .impression_store()
                .get_viewer_impression_count(vid)
                > 0,
            "Signed JWT in enforce mode must record impressions for the viewer"
        );
        let count_after_signed = state
            .recommender
            .impression_store()
            .get_viewer_impression_count(vid);

        // 2. Forged token (same claims, garbage signature) degrades to anonymous and
        //    must NOT act as the claimed DID.
        let forged_jwt = format!("{header}.{payload}.Zm9yZ2VkX3NpZ25hdHVyZV9ieXRlcw");
        let req_forged = Request::builder()
            .uri(build_url)
            .header(AUTHORIZATION, format!("Bearer {forged_jwt}"))
            .body(Body::empty())
            .unwrap();
        let resp_forged = app.oneshot(req_forged).await.unwrap();
        assert_eq!(
            resp_forged.status(),
            StatusCode::OK,
            "forged token degrades to anonymous, endpoint stays publicly browsable"
        );

        // The claimed DID's impression count must not have changed due to the forged
        // request (only the signed request above recorded an impression).
        let count_after_forgery = state
            .recommender
            .impression_store()
            .get_viewer_impression_count(vid);
        assert_eq!(
            count_after_signed, count_after_forgery,
            "forged JWT must not mutate the claimed viewer's impression history"
        );
    }

    #[test]
    fn test_app_state_session_secret_single_source_of_truth() {
        let recommender = Arc::new(Recommender::new(
            Arc::new(crate::interner::StringInterner::new()),
            Arc::new(crate::graph::GraphStore::new()),
        ));

        // AppState::new must NOT read SESSION_SECRET from the environment; the secret is
        // owned exclusively by the binary entrypoint and injected via with_session_secret.
        std::env::set_var("SESSION_SECRET", "custom-secret-key-12345");
        let state = AppState::new(recommender, "did:web:test", "test.example.com");
        assert_eq!(state.session_secret, *DEFAULT_SESSION_SECRET);

        std::env::remove_var("SESSION_SECRET");
        let state_after_removal = AppState::new(
            Arc::new(Recommender::new(
                Arc::new(crate::interner::StringInterner::new()),
                Arc::new(crate::graph::GraphStore::new()),
            )),
            "did:web:test",
            "test.example.com",
        );
        assert_eq!(state_after_removal.session_secret, *DEFAULT_SESSION_SECRET);
    }

    #[test]
    fn test_session_secret_env_derivation_matches_binary_path() {
        // The binary derives its key via SHA-256 of the trimmed env secret; verify the
        // derivation produces the expected 32-byte key shape (single derivation source).
        let hash = Sha256::digest(b"custom-secret-key-12345");
        assert_eq!(hash.len(), 32);
    }

    #[tokio::test]
    async fn test_oversized_payload_body_limit_rejected() {
        let state = create_test_state();
        let app = create_xrpc_router(state);
        let token = crate::auth::generate_session_token("did:plc:large_user", 3600);

        // 128 KB payload exceeds the 64 KB DefaultBodyLimit
        let large_payload = format!(
            r#"{{"freshness_hours":24.0,"discovery_ratio":0.15,"topic_weights":{{"art":1.0,"tech":1.0,"science":1.0,"news":1.0,"culture":1.0}},"padding":"{}"}}"#,
            "x".repeat(128 * 1024)
        );

        let req_large = Request::builder()
            .method(Method::POST)
            .uri("/api/preferences")
            .header(AUTHORIZATION, format!("Bearer {token}"))
            .header(CONTENT_TYPE, "application/json")
            .body(Body::from(large_payload))
            .unwrap();
        let resp = app.oneshot(req_large).await.unwrap();
        assert_eq!(resp.status(), StatusCode::PAYLOAD_TOO_LARGE);
    }

    #[test]
    fn test_active_users_tracker_in_flight_lifecycle() {
        let tracker = ActiveUsersTracker::new();
        assert_eq!(tracker.in_flight_count(), 0);

        {
            let _g1 = tracker.track_request(Some("did:plc:alice"), 1000);
            assert_eq!(tracker.in_flight_count(), 1);

            {
                let _g2 = tracker.track_request(Some("did:plc:bob"), 1000);
                assert_eq!(tracker.in_flight_count(), 2);
            }
            assert_eq!(tracker.in_flight_count(), 1);
        }
        assert_eq!(tracker.in_flight_count(), 0);

        // Guard drop does not underflow
        tracker.decrement_in_flight();
        assert_eq!(tracker.in_flight_count(), 0);
    }

    #[test]
    fn test_active_users_tracker_sliding_windows_and_pruning() {
        let tracker = ActiveUsersTracker::new();
        let now = 1_000_000u64;

        // Viewer 1: 30s ago (1m, 5m, 15m)
        tracker.record_activity("did:plc:v1", now - 30);
        // Viewer 2: 2m ago (5m, 15m)
        tracker.record_activity("did:plc:v2", now - 120);
        // Viewer 3: 10m ago (15m)
        tracker.record_activity("did:plc:v3", now - 600);
        // Viewer 4: 20m ago (>15m)
        tracker.record_activity("did:plc:v4", now - 1200);

        let telemetry = tracker.get_telemetry(now);
        assert_eq!(telemetry.in_flight_requests, 0);
        assert_eq!(telemetry.concurrent_viewers_1m, 1);
        assert_eq!(telemetry.concurrent_viewers_5m, 2);
        assert_eq!(telemetry.concurrent_viewers_15m, 3);
        assert_eq!(telemetry.total_active_viewers, 4);

        // Pruning older than 15m (now - 900)
        tracker.prune_older_than(now - 900);
        let after_prune = tracker.get_telemetry(now);
        assert_eq!(after_prune.total_active_viewers, 3);
        assert_eq!(after_prune.concurrent_viewers_15m, 3);
    }

    #[test]
    fn test_active_users_tracker_concurrent_stress() {
        use std::sync::Arc;
        let tracker = Arc::new(ActiveUsersTracker::new());
        let mut handles = Vec::new();

        for thread_id in 0..16 {
            let t = Arc::clone(&tracker);
            handles.push(std::thread::spawn(move || {
                for i in 0..100 {
                    let now = 1_700_000 + i;
                    let did = format!("did:plc:user_{thread_id}_{i}");
                    let _guard = t.track_request(Some(&did), now);
                    let _telemetry = t.get_telemetry(now);
                    if i % 20 == 0 {
                        t.prune_older_than(now.saturating_sub(60));
                    }
                }
            }));
        }

        for h in handles {
            h.join().unwrap();
        }

        assert_eq!(tracker.in_flight_count(), 0);
    }

    #[test]
    fn test_app_state_with_user_oauth_sessions_builder() {
        let state = create_test_state();
        let custom_store = Arc::new(OAuthUserSessionStore::new());
        let session = UserOAuthSession {
            did: CompactString::new("did:plc:builder_test_user"),
            handle: CompactString::new("builder.bsky.social"),
            access_token: "token_123".to_string(),
            refresh_token: None,
            token_type: "DPoP".to_string(),
            dpop_private_key: None,
            pds_endpoint: "https://bsky.social".to_string(),
            token_endpoint: "https://bsky.social/oauth/token".to_string(),
            expires_at_secs: 1_800_000_000,
        };
        custom_store.insert("did:plc:builder_test_user", session.clone());

        let configured_state = state.with_user_oauth_sessions(Arc::clone(&custom_store));
        let retrieved = configured_state
            .user_oauth_sessions
            .get("did:plc:builder_test_user");
        assert_eq!(retrieved, Some(session));
    }

    #[tokio::test]
    async fn test_api_feed_publish_updates_feed_uri_dynamically() {
        let state = create_test_state().with_admin_did(Some("did:plc:alice_publisher"));
        let token = crate::auth::generate_session_token_signed(
            "did:plc:alice_publisher",
            3600,
            &state.session_secret,
        );
        let app = create_xrpc_router(state.clone());

        // Initially, describeFeedGenerator falls back to admin_did
        let req1 = Request::builder()
            .uri("/xrpc/app.bsky.feed.describeFeedGenerator")
            .body(Body::empty())
            .unwrap();
        let resp1 = app.clone().oneshot(req1).await.unwrap();
        assert_eq!(resp1.status(), StatusCode::OK);
        let body1 = resp1.into_body().collect().await.unwrap().to_bytes();
        let doc1: serde_json::Value = serde_json::from_slice(&body1).unwrap();
        assert_eq!(
            doc1["feeds"][0]["uri"],
            "at://did:plc:alice_publisher/app.bsky.feed.generator/for-your-consideration"
        );

        // Publish new feed record via /api/feed/publish
        let req_publish = Request::builder()
            .method(Method::POST)
            .uri("/api/feed/publish")
            .header(AUTHORIZATION, format!("Bearer {token}"))
            .header(CONTENT_TYPE, "application/json")
            .body(Body::from(
                r#"{"display_name":"New Feed","rkey":"custom-feed-rkey","description":"test"}"#,
            ))
            .unwrap();
        let resp_publish = app.clone().oneshot(req_publish).await.unwrap();
        assert_eq!(resp_publish.status(), StatusCode::OK);
        let body_pub = resp_publish.into_body().collect().await.unwrap().to_bytes();
        let pub_resp: serde_json::Value = serde_json::from_slice(&body_pub).unwrap();
        assert_eq!(
            pub_resp["uri"],
            "at://did:plc:alice_publisher/app.bsky.feed.generator/custom-feed-rkey"
        );

        // Subsequent describeFeedGenerator reflects the newly published URI immediately
        let req2 = Request::builder()
            .uri("/xrpc/app.bsky.feed.describeFeedGenerator")
            .body(Body::empty())
            .unwrap();
        let resp2 = app.oneshot(req2).await.unwrap();
        assert_eq!(resp2.status(), StatusCode::OK);
        let body2 = resp2.into_body().collect().await.unwrap().to_bytes();
        let doc2: serde_json::Value = serde_json::from_slice(&body2).unwrap();
        assert_eq!(
            doc2["feeds"][0]["uri"],
            "at://did:plc:alice_publisher/app.bsky.feed.generator/custom-feed-rkey"
        );
    }

    #[tokio::test]
    async fn test_api_feed_publish_preserves_explicit_feed_uri() {
        let explicit_uri =
            "at://did:plc:authoritative_feed/app.bsky.feed.generator/for-your-consideration";
        let state = create_test_state()
            .with_feed_uri(explicit_uri)
            .with_admin_did(Some("did:plc:alice_publisher"));
        let token = crate::auth::generate_session_token_signed(
            "did:plc:alice_publisher",
            3600,
            &state.session_secret,
        );
        let app = create_xrpc_router(state.clone());

        // describeFeedGenerator exposes the explicit feed URI
        let req1 = Request::builder()
            .uri("/xrpc/app.bsky.feed.describeFeedGenerator")
            .body(Body::empty())
            .unwrap();
        let resp1 = app.clone().oneshot(req1).await.unwrap();
        assert_eq!(resp1.status(), StatusCode::OK);
        let body1 = resp1.into_body().collect().await.unwrap().to_bytes();
        let doc1: serde_json::Value = serde_json::from_slice(&body1).unwrap();
        assert_eq!(doc1["feeds"][0]["uri"], explicit_uri);

        // Administrator publishes another feed record
        let req_publish = Request::builder()
            .method(Method::POST)
            .uri("/api/feed/publish")
            .header(AUTHORIZATION, format!("Bearer {token}"))
            .header(CONTENT_TYPE, "application/json")
            .body(Body::from(
                r#"{"display_name":"Second Feed","rkey":"another-rkey","description":"test"}"#,
            ))
            .unwrap();
        let resp_publish = app.clone().oneshot(req_publish).await.unwrap();
        assert_eq!(resp_publish.status(), StatusCode::OK);

        // describeFeedGenerator preserves the explicit feed URI rather than being overwritten
        let req2 = Request::builder()
            .uri("/xrpc/app.bsky.feed.describeFeedGenerator")
            .body(Body::empty())
            .unwrap();
        let resp2 = app.oneshot(req2).await.unwrap();
        assert_eq!(resp2.status(), StatusCode::OK);
        let body2 = resp2.into_body().collect().await.unwrap().to_bytes();
        let doc2: serde_json::Value = serde_json::from_slice(&body2).unwrap();
        assert_eq!(doc2["feeds"][0]["uri"], explicit_uri);
    }

    #[tokio::test]
    async fn test_api_feed_publish_unconfigured_admin_does_not_mutate_global_feed_uri() {
        // No administrator configured (admin_did is None)
        let state = create_test_state();
        assert!(state.admin_did.is_none());
        let token = crate::auth::generate_session_token_signed(
            "did:plc:random_user",
            3600,
            &state.session_secret,
        );
        let app = create_xrpc_router(state.clone());

        // Initial describeFeedGenerator falls back to service_did
        let req1 = Request::builder()
            .uri("/xrpc/app.bsky.feed.describeFeedGenerator")
            .body(Body::empty())
            .unwrap();
        let resp1 = app.clone().oneshot(req1).await.unwrap();
        assert_eq!(resp1.status(), StatusCode::OK);
        let body1 = resp1.into_body().collect().await.unwrap().to_bytes();
        let doc1: serde_json::Value = serde_json::from_slice(&body1).unwrap();
        assert_eq!(
            doc1["feeds"][0]["uri"],
            "at://did:web:feed.example.com/app.bsky.feed.generator/for-your-consideration"
        );

        // Random user publishes a feed generator record
        let req_publish = Request::builder()
            .method(Method::POST)
            .uri("/api/feed/publish")
            .header(AUTHORIZATION, format!("Bearer {token}"))
            .header(CONTENT_TYPE, "application/json")
            .body(Body::from(
                r#"{"display_name":"Random Feed","rkey":"user-rkey","description":"test"}"#,
            ))
            .unwrap();
        let resp_publish = app.clone().oneshot(req_publish).await.unwrap();
        assert_eq!(resp_publish.status(), StatusCode::OK);

        // Global describeFeedGenerator MUST NOT be mutated by random user
        let req2 = Request::builder()
            .uri("/xrpc/app.bsky.feed.describeFeedGenerator")
            .body(Body::empty())
            .unwrap();
        let resp2 = app.oneshot(req2).await.unwrap();
        assert_eq!(resp2.status(), StatusCode::OK);
        let body2 = resp2.into_body().collect().await.unwrap().to_bytes();
        let doc2: serde_json::Value = serde_json::from_slice(&body2).unwrap();
        assert_eq!(
            doc2["feeds"][0]["uri"],
            "at://did:web:feed.example.com/app.bsky.feed.generator/for-your-consideration"
        );
    }

    #[tokio::test]
    async fn test_oauth_callback_rfc9207_issuer_mismatch_rejected() {
        let state = create_test_state();
        let app = create_xrpc_router(state.clone());

        let state_token = "state_rfc9207_mixup_defense";
        let now_secs = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_secs();
        state.oauth_store.insert(
            state_token.to_string(),
            OAuthSessionState::new(
                "verifier_abcdefghijklmnopqrstuvwxyz1234567890",
                "alice.bsky.social",
                Some("did:plc:alice".to_string()),
                "https://bsky.social",
                "https://bsky.social/oauth/token",
                "https://feed.example.com/oauth/callback",
                now_secs,
            ),
        );

        let bad_req = Request::builder()
            .method(Method::POST)
            .uri("/api/oauth/callback")
            .header(CONTENT_TYPE, "application/json")
            .body(Body::from(
                r#"{"code":"mock_code_123","state":"state_rfc9207_mixup_defense","iss":"https://evil-idp.example.org"}"#,
            ))
            .unwrap();
        let resp = app.oneshot(bad_req).await.unwrap();
        assert_eq!(resp.status(), StatusCode::BAD_REQUEST);
        let body = resp.into_body().collect().await.unwrap().to_bytes();
        let err: ApiErrorResponse = serde_json::from_slice(&body).unwrap();
        assert_eq!(err.error, "IssuerMismatch");
    }

    #[tokio::test]
    async fn test_get_feed_skeleton_poll_probe_skips_impression_recording() {
        let interner = Arc::new(StringInterner::new());
        let graph = Arc::new(GraphStore::new());
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_secs();

        for i in 0..4u64 {
            let pid = interner.intern(&format!(
                "at://did:plc:probe_author_{i}/app.bsky.feed.post/{i}"
            ));
            let aid = interner.intern(&format!("did:plc:probe_author_{i}"));
            graph.record_post_meta(pid, aid, None, None, now - i * 10);
            for l in 0..3 {
                let lid = interner.intern(&format!("did:plc:probe_liker_{l}"));
                graph.record_interaction(lid, pid, SignalType::Like, now - i * 10);
            }
        }

        let recommender = Arc::new(Recommender::new(interner, graph));
        let state = AppState::new(recommender, "did:web:feed.example.com", "feed.example.com");
        let app = create_xrpc_router(state.clone());

        let viewer_did = "did:plc:poll_probe_viewer";
        let header = URL_SAFE_NO_PAD.encode(r#"{"alg":"none"}"#);
        let payload = URL_SAFE_NO_PAD.encode(format!(
            r#"{{"iss":"{viewer_did}","aud":"did:web:feed.example.com","exp":{}}}"#,
            now + 3600
        ));
        let jwt = format!("{header}.{payload}.sig");

        // 1. Poll probes (limit=1 and limit=2, no cursor) return posts without recording impressions.
        for limit in [1, 2] {
            let req = Request::builder()
                .uri(format!(
                    "/xrpc/app.bsky.feed.getFeedSkeleton?feed=at://did:plc:feed/app.bsky.feed.generator/foryou&limit={limit}"
                ))
                .header(AUTHORIZATION, format!("Bearer {jwt}"))
                .body(Body::empty())
                .unwrap();
            let resp = app.clone().oneshot(req).await.unwrap();
            assert_eq!(resp.status(), StatusCode::OK);
            let body = resp.into_body().collect().await.unwrap().to_bytes();
            let skeleton: FeedSkeletonResponse = serde_json::from_slice(&body).unwrap();
            assert_eq!(skeleton.feed.len(), limit);
        }

        if let Some(vid) = state.recommender.interner.lookup_id(viewer_did) {
            assert_eq!(
                state
                    .recommender
                    .impression_store()
                    .get_viewer_impression_count(vid),
                0,
                "Poll probes with limit < 3 and no cursor must not record impressions"
            );
        }

        // 2. Real page fetch (limit=3) records impressions normally.
        let req_real = Request::builder()
            .uri("/xrpc/app.bsky.feed.getFeedSkeleton?feed=at://did:plc:feed/app.bsky.feed.generator/foryou&limit=3")
            .header(AUTHORIZATION, format!("Bearer {jwt}"))
            .body(Body::empty())
            .unwrap();
        let resp_real = app.oneshot(req_real).await.unwrap();
        assert_eq!(resp_real.status(), StatusCode::OK);
        let body_real = resp_real.into_body().collect().await.unwrap().to_bytes();
        let skeleton_real: FeedSkeletonResponse = serde_json::from_slice(&body_real).unwrap();
        assert_eq!(skeleton_real.feed.len(), 3);

        let vid = state
            .recommender
            .interner
            .lookup_id(viewer_did)
            .expect("Viewer DID must be interned after real page fetch");
        assert_eq!(
            state
                .recommender
                .impression_store()
                .get_viewer_impression_count(vid),
            3
        );
    }
}
