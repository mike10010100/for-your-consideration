#![forbid(unsafe_code)]

//! Real-time Jetstream WebSocket ingestion pipeline for AT Protocol / Bluesky firehose.
//!
//! # Architecture Overview
//!
//! The ingestion engine connects to Bluesky Jetstream WebSocket endpoints, filters
//! subscriptions by wanted collections, parses events into strongly typed data models,
//! and applies graph mutations to [`GraphStore`] and [`StringInterner`] via a bounded
//! backpressure channel (`tokio::sync::mpsc`).
//!
//! Key components:
//! - **Connection & Reader Task**: Manages WebSocket lifecycle, query parameter construction,
//!   keepalive pings/pongs, and inactivity watchdog.
//! - **Exponential Backoff Engine**: Retries failed connections with exponential backoff and
//!   random jitter (500ms initial, doubling to 30s max, resetting on successful frame receipt).
//! - **Monotonic Cursor Tracker**: Atomic `time_us` preservation, resuming seamlessly via `?cursor=...`.
//! - **Bounded Channel Backpressure**: Bounded `mpsc` queue (10,000–50,000 capacity) preventing OOM
//!   under firehose burst traffic.
//! - **Graph Mutation Consumer**: Worker task draining events, interning strings, and updating graph
//!   relationships in real time.
//! - **Graceful Shutdown**: Coordinated via `tokio_util::sync::CancellationToken`, sending clean WebSocket close
//!   frames and draining in-flight buffered events with zero data loss.
//!
//! # Example
//!
//! ```rust
//! use for_your_consideration::prelude::*;
//! use std::sync::Arc;
//!
//! let interner = Arc::new(StringInterner::new());
//! let graph = Arc::new(GraphStore::new());
//! let config = IngesterConfig::default();
//! let ingester = JetstreamIngester::new(config, interner, graph);
//!
//! assert_eq!(ingester.latest_cursor(), 0);
//! ```

use std::collections::VecDeque;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use compact_str::CompactString;
use futures_util::{SinkExt, StreamExt};
use serde::{Deserialize, Serialize};
use tokio::sync::mpsc;
use tokio::task::JoinSet;
use tokio::time::Instant;
use tokio_tungstenite::tungstenite::protocol::CloseFrame;
use tokio_tungstenite::tungstenite::Message;
use tokio_util::sync::CancellationToken;
use tracing::{debug, info, trace, warn};

use crate::error::{FeedError, Result};
use crate::graph::GraphStore;
use crate::interner::StringInterner;
use crate::types::{IngestionVelocityInfo, SignalType, TopicCategory, BLUESKY_EPOCH_SECS};

/// Default production Jetstream WebSocket endpoint.
pub const DEFAULT_JETSTREAM_URL: &str = "wss://jetstream1.us-east.bsky.network/subscribe";

/// Default production Jetstream WebSocket endpoints distributed for parallel multi-stream slicing.
///
/// Ordered with alternating regions (`us-east` / `us-west`) so:
/// 1. Coupled high-priority collections (`app.bsky.feed.like` on slice 0 and `app.bsky.feed.post`
///    on slice 2) land in the same region by default.
/// 2. Any single-hop failover rotation `(idx + 1) % len` immediately switches to the opposite region.
pub const DEFAULT_JETSTREAM_ENDPOINTS: &[&str] = &[
    "wss://jetstream1.us-east.bsky.network/subscribe",
    "wss://jetstream1.us-west.bsky.network/subscribe",
    "wss://jetstream2.us-east.bsky.network/subscribe",
    "wss://jetstream2.us-west.bsky.network/subscribe",
];

/// Maximum number of tracked parallel stream slices.
pub const MAX_STREAM_SLICES: usize = 16;

/// Default capacity for the bounded backpressure event channel (50,000 events).
pub const DEFAULT_CHANNEL_CAPACITY: usize = 50_000;

/// Default inactivity timeout before detecting a hung TCP connection (60 seconds).
pub const DEFAULT_INACTIVITY_TIMEOUT_SECS: u64 = 60;

/// Default initial reconnect backoff delay (500 ms).
pub const DEFAULT_INITIAL_BACKOFF_MS: u64 = 500;

/// Default maximum reconnect backoff delay cap (30 seconds).
pub const DEFAULT_MAX_BACKOFF_SECS: u64 = 30;

/// Default keepalive ping interval (30 seconds).
pub const DEFAULT_PING_INTERVAL_SECS: u64 = 30;

/// Default sustained commit-time skew threshold (seconds) between Jetstream `time_us` and
/// `ATProto` TID commit timestamps before automatically failing a slice over to a peer endpoint.
pub const DEFAULT_COMMIT_LAG_FAILOVER_SECS: u64 = 120;

/// Default duration (seconds) that commit-time skew must stay above
/// [`DEFAULT_COMMIT_LAG_FAILOVER_SECS`] before failing over to a peer endpoint.
pub const DEFAULT_COMMIT_LAG_SUSTAIN_SECS: u64 = 15;

/// Default sliding window size (number of valid TID commits) used by [`CommitLagDetector`].
pub const DEFAULT_COMMIT_LAG_WINDOW_SIZE: usize = 32;

/// Maximum cursor rewind depth (12 hours) when failing over from a lagging Jetstream endpoint
/// to a healthy peer so the peer does not reject an expired cursor.
pub const MAX_FAILOVER_REWIND_SECS: u64 = 12 * 3600;

/// Safety overlap (60 seconds) subtracted from the lagging slice's representative commit timestamp
/// when rewinding its cursor onto a healthy peer endpoint.
pub const FAILOVER_REWIND_OVERLAP_SECS: u64 = 60;

/// Consecutive WebSocket connection errors before rotating a slice to the next endpoint in its pool.
pub const CONSECUTIVE_CONNECT_FAILURES_BEFORE_ROTATE: u32 = 3;

/// Configuration parameters for the Jetstream WebSocket ingester.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct IngesterConfig {
    /// Base WebSocket endpoint URL (e.g. `wss://jetstream1.us-east.bsky.network/subscribe`).
    pub jetstream_url: CompactString,
    /// List of Jetstream endpoint URLs distributed across parallel collection slices and used as
    /// the failover pool when a slice detects sustained commit lag or repeated connection errors.
    pub jetstream_endpoints: Vec<CompactString>,
    /// Whether parallel multi-connection collection slicing is enabled (default: true).
    pub parallel_slicing: bool,
    /// List of NSID collection filters to subscribe to.
    pub wanted_collections: Vec<CompactString>,
    /// Optional starting cursor timestamp in microseconds (`time_us`).
    pub initial_cursor: Option<u64>,
    /// Bounded capacity for the internal mpsc event channel.
    pub channel_capacity: usize,
    /// Initial backoff delay for reconnection attempts (default: 500ms).
    pub initial_backoff: Duration,
    /// Maximum backoff delay cap for reconnection attempts (default: 30s).
    pub max_backoff: Duration,
    /// Inactivity timeout before treating connection as hung (default: 60s).
    pub inactivity_timeout: Duration,
    /// Optional interval for sending keepalive WebSocket pings.
    pub ping_interval: Option<Duration>,
    /// Commit-time skew threshold in seconds (`time_us - tid_commit_ts`) that triggers automatic
    /// failover to a peer endpoint when sustained (`0` disables lag-triggered failover).
    pub commit_lag_failover_secs: u64,
    /// Minimum duration that commit-time skew must remain above `commit_lag_failover_secs`
    /// before failing over to a peer endpoint.
    pub commit_lag_sustain: Duration,
    /// Number of valid TID commits in the rolling [`CommitLagDetector`] window.
    pub commit_lag_window_size: usize,
}

/// Alias for [`IngesterConfig`].
pub type JetstreamConfig = IngesterConfig;

impl Default for IngesterConfig {
    fn default() -> Self {
        Self {
            jetstream_url: CompactString::new(DEFAULT_JETSTREAM_URL),
            jetstream_endpoints: DEFAULT_JETSTREAM_ENDPOINTS
                .iter()
                .map(|&ep| CompactString::new(ep))
                .collect(),
            parallel_slicing: true,
            wanted_collections: vec![
                CompactString::new("app.bsky.feed.like"),
                CompactString::new("app.bsky.feed.repost"),
                CompactString::new("app.bsky.feed.post"),
                CompactString::new("app.bsky.graph.follow"),
                CompactString::new("app.bsky.graph.block"),
            ],
            initial_cursor: None,
            channel_capacity: DEFAULT_CHANNEL_CAPACITY,
            initial_backoff: Duration::from_millis(DEFAULT_INITIAL_BACKOFF_MS),
            max_backoff: Duration::from_secs(DEFAULT_MAX_BACKOFF_SECS),
            inactivity_timeout: Duration::from_secs(DEFAULT_INACTIVITY_TIMEOUT_SECS),
            ping_interval: Some(Duration::from_secs(DEFAULT_PING_INTERVAL_SECS)),
            commit_lag_failover_secs: DEFAULT_COMMIT_LAG_FAILOVER_SECS,
            commit_lag_sustain: Duration::from_secs(DEFAULT_COMMIT_LAG_SUSTAIN_SECS),
            commit_lag_window_size: DEFAULT_COMMIT_LAG_WINDOW_SIZE,
        }
    }
}

impl IngesterConfig {
    /// Creates a new configuration with a custom Jetstream URL and default settings.
    #[must_use]
    pub fn new(jetstream_url: impl Into<CompactString>) -> Self {
        let url = jetstream_url.into();
        Self {
            jetstream_url: url.clone(),
            jetstream_endpoints: vec![url],
            parallel_slicing: false,
            ..Self::default()
        }
    }

    /// Sets whether parallel multi-connection collection slicing is enabled.
    #[must_use]
    pub const fn with_parallel_slicing(mut self, enabled: bool) -> Self {
        self.parallel_slicing = enabled;
        self
    }

    /// Sets the list of Jetstream endpoint URLs for round-robin slice distribution and failover.
    #[must_use]
    pub fn with_endpoints(mut self, endpoints: Vec<CompactString>) -> Self {
        self.jetstream_endpoints = endpoints
            .into_iter()
            .map(|ep| CompactString::new(normalize_jetstream_endpoint(ep.as_str())))
            .collect();
        if let Some(first) = self.jetstream_endpoints.first() {
            self.jetstream_url = first.clone();
        }
        self
    }

    /// Alias for [`with_endpoints`](Self::with_endpoints).
    #[must_use]
    pub fn with_jetstream_endpoints(self, endpoints: Vec<CompactString>) -> Self {
        self.with_endpoints(endpoints)
    }

    /// Sets the list of wanted collections to subscribe to.
    #[must_use]
    pub fn with_collections(mut self, collections: Vec<CompactString>) -> Self {
        self.wanted_collections = collections;
        self
    }

    /// Sets the initial stream cursor timestamp in microseconds (`time_us`).
    #[must_use]
    pub const fn with_initial_cursor(mut self, cursor: Option<u64>) -> Self {
        self.initial_cursor = cursor;
        self
    }

    /// Sets the bounded channel capacity.
    #[must_use]
    pub fn with_channel_capacity(mut self, capacity: usize) -> Self {
        self.channel_capacity = capacity.max(1);
        self
    }

    /// Sets the exponential reconnect backoff parameters.
    #[must_use]
    pub fn with_backoff(mut self, initial: Duration, max: Duration) -> Self {
        let safe_initial = initial.max(Duration::from_millis(100));
        self.initial_backoff = safe_initial;
        self.max_backoff = max.max(safe_initial);
        self
    }

    /// Sets the inactivity timeout.
    #[must_use]
    pub fn with_inactivity_timeout(mut self, timeout: Duration) -> Self {
        self.inactivity_timeout = timeout.max(Duration::from_secs(10));
        self
    }

    /// Sets the keepalive WebSocket ping interval.
    #[must_use]
    pub const fn with_ping_interval(mut self, ping_interval: Option<Duration>) -> Self {
        self.ping_interval = ping_interval;
        self
    }

    /// Configures automatic commit-time lag detection and peer endpoint failover parameters.
    #[must_use]
    pub fn with_commit_lag_failover(
        mut self,
        threshold_secs: u64,
        sustain: Duration,
        window_size: usize,
    ) -> Self {
        self.commit_lag_failover_secs = threshold_secs;
        self.commit_lag_sustain = sustain;
        self.commit_lag_window_size = window_size.max(1);
        self
    }
}

/// Evaluation snapshot emitted by [`CommitLagDetector::observe`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CommitLagEvaluation {
    /// 10th-percentile skew (`frame_time_secs - tid_commit_secs`) across the rolling window.
    /// Immune to isolated backdated imports while catching sustained upstream Jetstream lag.
    pub p10_skew_secs: u64,
    /// 90th-percentile (freshest non-outlier) TID commit timestamp in the rolling window (unix seconds).
    pub representative_commit_secs: u64,
    /// Real wall-clock commit lag (`wall_now_secs - representative_commit_secs`) for telemetry.
    pub wall_lag_secs: u64,
    /// Whether skew has exceeded the configured threshold continuously for the sustain duration.
    pub should_failover: bool,
}

/// Sliding-window detector that identifies upstream Jetstream relay lag even when the lagging
/// Jetstream node stamps frames with current wall-clock `time_us`.
///
/// Compares each frame's `time_us` against the `ATProto` TID timestamp encoded in `commit.rkey`.
/// During normal historical backfill replay on a healthy host, both `time_us` and `rkey` are old,
/// so `skew = frame_secs - tid_secs` stays near zero and never triggers a false failover.
/// During an upstream relay lag incident, `time_us` is current wall-clock time while `rkey` is
/// hours old, causing `p10_skew_secs` across the full window to jump sharply.
#[derive(Debug, Clone)]
pub struct CommitLagDetector {
    window: VecDeque<(u64, u64)>,
    window_size: usize,
    threshold_secs: u64,
    sustain: Duration,
    skew_started_at: Option<Instant>,
    last_representative_commit_secs: u64,
}

impl CommitLagDetector {
    /// Creates a new [`CommitLagDetector`] with the given threshold, sustain window, and sample size.
    #[must_use]
    pub fn new(threshold_secs: u64, sustain: Duration, window_size: usize) -> Self {
        let cap = window_size.max(1);
        Self {
            window: VecDeque::with_capacity(cap),
            window_size: cap,
            threshold_secs,
            sustain,
            skew_started_at: None,
            last_representative_commit_secs: 0,
        }
    }

    /// Returns whether the rolling sample window has reached its configured size.
    #[must_use]
    // VecDeque::len became const in Rust 1.101; allow so Rust 1.100 builds stay clean.
    #[allow(clippy::missing_const_for_fn)]
    pub fn is_window_full(&self) -> bool {
        self.window.len() >= self.window_size
    }

    /// Clears the rolling sample window and sustain timer after a reconnect or failover.
    pub fn reset_window(&mut self) {
        self.window.clear();
        self.skew_started_at = None;
    }

    /// Returns the most recent representative (90th-percentile) commit timestamp in unix seconds.
    #[must_use]
    pub const fn last_representative_commit_secs(&self) -> u64 {
        self.last_representative_commit_secs
    }

    /// Records a valid TID commit observation and returns an updated [`CommitLagEvaluation`].
    ///
    /// Returns `None` if `frame_time_us == 0` or `commit_tid_secs` falls outside plausible `ATProto`
    /// bounds (`[BLUESKY_EPOCH_SECS, frame_secs + 3600]`).
    pub fn observe(
        &mut self,
        frame_time_us: u64,
        commit_tid_secs: u64,
        wall_now_secs: u64,
        now_instant: Instant,
    ) -> Option<CommitLagEvaluation> {
        if frame_time_us == 0 {
            return None;
        }
        let frame_secs = frame_time_us / 1_000_000;
        if commit_tid_secs < BLUESKY_EPOCH_SECS || commit_tid_secs > frame_secs.saturating_add(3600)
        {
            return None;
        }

        let skew_secs = frame_secs.saturating_sub(commit_tid_secs);
        if self.window.len() >= self.window_size {
            self.window.pop_front();
        }
        self.window.push_back((skew_secs, commit_tid_secs));

        let len = self.window.len();
        let mut skews: Vec<u64> = self.window.iter().map(|&(s, _)| s).collect();
        skews.sort_unstable();
        let p10_idx = len / 10;
        let p10_skew_secs = skews[p10_idx];

        let mut commits: Vec<u64> = self.window.iter().map(|&(_, c)| c).collect();
        commits.sort_unstable();
        let p90_idx = len.saturating_sub(1).saturating_sub(len / 10);
        let representative_commit_secs = commits[p90_idx];
        self.last_representative_commit_secs = representative_commit_secs;

        let wall_lag_secs = wall_now_secs.saturating_sub(representative_commit_secs);

        let should_failover = if self.threshold_secs > 0
            && len >= self.window_size
            && p10_skew_secs >= self.threshold_secs
        {
            let started = *self.skew_started_at.get_or_insert(now_instant);
            now_instant.saturating_duration_since(started) >= self.sustain
        } else {
            self.skew_started_at = None;
            false
        };

        Some(CommitLagEvaluation {
            p10_skew_secs,
            representative_commit_secs,
            wall_lag_secs,
            should_failover,
        })
    }
}

/// Computes a safe failover Jetstream cursor in microseconds for a healthy peer endpoint.
///
/// Rewinds to `representative_commit_secs - 60s`, clamped to `now_secs - max_rewind_secs` so the
/// peer does not reject an expired cursor.
#[must_use]
pub fn compute_failover_rewind_cursor_us(
    representative_commit_secs: u64,
    now_secs: u64,
    max_rewind_secs: u64,
) -> Option<u64> {
    if representative_commit_secs < BLUESKY_EPOCH_SECS {
        return None;
    }
    let floor_secs = now_secs
        .saturating_sub(max_rewind_secs)
        .max(BLUESKY_EPOCH_SECS);
    let target_secs = representative_commit_secs
        .saturating_sub(FAILOVER_REWIND_OVERLAP_SECS)
        .max(floor_secs)
        .min(now_secs);
    Some(target_secs.saturating_mul(1_000_000))
}

/// Strongly typed normalized domain event extracted from a Jetstream commit frame.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum JetstreamEvent {
    /// Interaction event (Like, Repost, or Quote).
    Interaction {
        /// DID of the interacting user.
        user_did: CompactString,
        /// Canonical AT-URI of the target post.
        post_uri: CompactString,
        /// Algorithmic signal type (Like = 1.0x, Quote = 2.0x, Repost = 3.0x).
        signal: SignalType,
        /// Unix timestamp in seconds.
        timestamp_secs: u64,
    },
    /// Post creation metadata with thread hierarchy references.
    PostMeta {
        /// Canonical AT-URI of the created post.
        post_uri: CompactString,
        /// DID of the author.
        author_did: CompactString,
        /// Canonical AT-URI of the root post if this is a reply.
        root_uri: Option<CompactString>,
        /// Canonical AT-URI of the parent post if this is a reply.
        parent_uri: Option<CompactString>,
        /// Unix timestamp in seconds when the post was created.
        created_at_secs: u64,
        /// Whether the author self-classified this post as adult / NSFW.
        #[serde(default)]
        is_nsfw: bool,
    },
    /// Directed follow relationship.
    Follow {
        /// DID of the follower account.
        follower_did: CompactString,
        /// DID of the followed account.
        subject_did: CompactString,
    },
    /// Directed block relationship (`app.bsky.graph.block`).
    Block {
        /// DID of the blocking account.
        blocker_did: CompactString,
        /// DID of the blocked account.
        subject_did: CompactString,
    },
    /// Deletion of a commit (e.g. un-like, un-repost, or un-follow).
    Delete {
        /// DID of the actor performing the deletion.
        did: CompactString,
        /// Collection NSID of the deleted record.
        collection: CompactString,
        /// Record key (rkey) of the deleted record.
        rkey: CompactString,
    },
}

/// Alias for [`JetstreamEvent`].
pub type IngestEvent = JetstreamEvent;

/// Lock-free atomic runtime metrics and health counters for the ingestion pipeline.
#[derive(Debug)]
pub struct IngestionStats {
    /// Total raw events / frames received over the WebSocket stream.
    pub events_received: AtomicU64,
    /// Total events successfully parsed and applied to the in-memory graph.
    pub events_processed: AtomicU64,
    /// Total raw network bytes received over the WebSocket stream.
    pub bytes_received: AtomicU64,
    /// Total number of reconnection attempts triggered.
    pub reconnect_count: AtomicU64,
    /// Monotonic Jetstream cursor watermark (`time_us`) representing the safe low watermark across all active stream slices.
    pub latest_cursor_us: AtomicU64,
    /// Timestamp (unix seconds) of the most recent event or heartbeat.
    pub last_activity_timestamp: AtomicU64,
    /// Initial cursor timestamp (`time_us`) when backfill / hydration began, if any.
    pub initial_cursor_us: AtomicU64,
    /// Real-time wall-clock target timestamp (`time_us`) when backfill was initiated.
    pub backfill_target_cursor_us: AtomicU64,
    /// Real-time wall-clock start timestamp (`time_us`) when ingestion started.
    pub backfill_start_wall_time_us: AtomicU64,
    /// Number of active parallel stream slices.
    pub active_slices: AtomicU64,
    /// Per-slice monotonic cursor timestamps in microseconds (`time_us`).
    pub slice_cursors: [AtomicU64; MAX_STREAM_SLICES],
    /// Per-slice observed commit-time lag in seconds (`now_secs - representative_tid_commit_secs`).
    pub slice_commit_lag_secs: [AtomicU64; MAX_STREAM_SLICES],
    /// Total automatic Jetstream endpoint failovers triggered by commit lag or repeated errors.
    pub endpoint_failover_count: AtomicU64,
}

impl Default for IngestionStats {
    fn default() -> Self {
        Self {
            events_received: AtomicU64::new(0),
            events_processed: AtomicU64::new(0),
            bytes_received: AtomicU64::new(0),
            reconnect_count: AtomicU64::new(0),
            latest_cursor_us: AtomicU64::new(0),
            last_activity_timestamp: AtomicU64::new(0),
            initial_cursor_us: AtomicU64::new(0),
            backfill_target_cursor_us: AtomicU64::new(0),
            backfill_start_wall_time_us: AtomicU64::new(0),
            active_slices: AtomicU64::new(1),
            slice_cursors: std::array::from_fn(|_| AtomicU64::new(0)),
            slice_commit_lag_secs: std::array::from_fn(|_| AtomicU64::new(0)),
            endpoint_failover_count: AtomicU64::new(0),
        }
    }
}

impl IngestionStats {
    /// Creates a new [`IngestionStats`] with initial cursor.
    #[must_use]
    pub fn new(initial_cursor: Option<u64>) -> Self {
        let stats = Self::default();
        stats.set_initial_cursor(initial_cursor);
        stats
    }

    /// Sets or updates the initial cursor and backfill timestamps before stream ingestion begins.
    pub fn set_initial_cursor(&self, initial_cursor: Option<u64>) {
        let now_us = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_micros() as u64;

        self.backfill_start_wall_time_us
            .store(now_us, Ordering::Relaxed);
        if let Some(cur) = initial_cursor {
            self.latest_cursor_us.store(cur, Ordering::Relaxed);
            self.initial_cursor_us.store(cur, Ordering::Relaxed);
            self.backfill_target_cursor_us
                .store(now_us, Ordering::Relaxed);
            for s in &self.slice_cursors {
                s.store(cur, Ordering::Relaxed);
            }
        }
    }

    /// Sets the number of active parallel stream slices.
    pub fn set_slice_count(&self, count: usize) {
        let bounded = count.clamp(1, MAX_STREAM_SLICES);
        self.active_slices.store(bounded as u64, Ordering::Relaxed);
    }

    /// Atomically updates a specific stream slice's cursor timestamp and refreshes the unified safe low watermark.
    pub fn update_slice_cursor(&self, slice_idx: usize, time_us: u64) {
        if time_us == 0 {
            return;
        }
        if slice_idx < MAX_STREAM_SLICES {
            self.slice_cursors[slice_idx].fetch_max(time_us, Ordering::Relaxed);
        }
        let count =
            (self.active_slices.load(Ordering::Relaxed) as usize).clamp(1, MAX_STREAM_SLICES);

        let safe_watermark = if count <= 1 {
            if slice_idx < MAX_STREAM_SLICES {
                self.slice_cursors[slice_idx]
                    .load(Ordering::Relaxed)
                    .max(time_us)
            } else {
                time_us
            }
        } else {
            let mut min_val = u64::MAX;
            let mut all_started = true;
            for cursor in self.slice_cursors.iter().take(count) {
                let val = cursor.load(Ordering::Relaxed);
                if val == 0 {
                    all_started = false;
                } else if val < min_val {
                    min_val = val;
                }
            }
            if !all_started || min_val == u64::MAX {
                0
            } else {
                min_val
            }
        };

        if safe_watermark > 0 {
            self.latest_cursor_us
                .fetch_max(safe_watermark, Ordering::Relaxed);
        }
    }

    /// Rewinds a specific slice's cursor (e.g., on failover from a skewed Jetstream host or
    /// targeted post-metadata replay) and lowers the unified safe low watermark accordingly so
    /// snapshots never leapfrog past an un-replayed gap.
    pub fn rewind_slice_cursor(&self, slice_idx: usize, cursor_us: u64) {
        if cursor_us == 0 || slice_idx >= MAX_STREAM_SLICES {
            return;
        }
        self.slice_cursors[slice_idx].store(cursor_us, Ordering::Relaxed);
        let current_latest = self.latest_cursor_us.load(Ordering::Relaxed);
        if current_latest == 0 || cursor_us < current_latest {
            self.latest_cursor_us.store(cursor_us, Ordering::Relaxed);
        }
    }

    /// Records the latest observed commit-time lag in seconds for `slice_idx`.
    pub fn update_slice_commit_lag(&self, slice_idx: usize, lag_secs: u64) {
        if slice_idx < MAX_STREAM_SLICES {
            self.slice_commit_lag_secs[slice_idx].store(lag_secs, Ordering::Relaxed);
        }
    }

    /// Returns per-slice observed commit-time lag in seconds across all active slices.
    #[must_use]
    pub fn slice_commit_lags(&self) -> Vec<u64> {
        let count =
            (self.active_slices.load(Ordering::Relaxed) as usize).clamp(1, MAX_STREAM_SLICES);
        self.slice_commit_lag_secs
            .iter()
            .take(count)
            .map(|a| a.load(Ordering::Relaxed))
            .collect()
    }

    /// Returns a frozen point-in-time snapshot of current ingestion metrics.
    #[must_use]
    pub fn snapshot(&self) -> IngestionStatsSnapshot {
        let count =
            (self.active_slices.load(Ordering::Relaxed) as usize).clamp(1, MAX_STREAM_SLICES);
        let max_commit_lag_seconds = self
            .slice_commit_lag_secs
            .iter()
            .take(count)
            .map(|a| a.load(Ordering::Relaxed))
            .max()
            .unwrap_or(0);
        IngestionStatsSnapshot {
            events_received: self.events_received.load(Ordering::Relaxed),
            events_processed: self.events_processed.load(Ordering::Relaxed),
            bytes_received: self.bytes_received.load(Ordering::Relaxed),
            reconnect_count: self.reconnect_count.load(Ordering::Relaxed),
            latest_cursor_us: self.latest_cursor_us.load(Ordering::Relaxed),
            last_activity_timestamp: self.last_activity_timestamp.load(Ordering::Relaxed),
            initial_cursor_us: self.initial_cursor_us.load(Ordering::Relaxed),
            backfill_target_cursor_us: self.backfill_target_cursor_us.load(Ordering::Relaxed),
            backfill_start_wall_time_us: self.backfill_start_wall_time_us.load(Ordering::Relaxed),
            active_slices: self.active_slices.load(Ordering::Relaxed),
            max_commit_lag_seconds,
            endpoint_failover_count: self.endpoint_failover_count.load(Ordering::Relaxed),
        }
    }
}

/// Point-in-time frozen snapshot of ingestion metrics (suitable for `/healthz` or metrics exporters).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct IngestionStatsSnapshot {
    /// Total raw events received over the WebSocket stream.
    pub events_received: u64,
    /// Total events successfully deserialized and recorded into the graph.
    pub events_processed: u64,
    /// Total raw network bytes received.
    pub bytes_received: u64,
    /// Total number of reconnection attempts triggered.
    pub reconnect_count: u64,
    /// Highest monotonic Jetstream cursor (`time_us`) processed.
    pub latest_cursor_us: u64,
    /// Timestamp (unix seconds) of the most recent event or heartbeat.
    pub last_activity_timestamp: u64,
    /// Initial cursor timestamp (`time_us`) when backfill / hydration began.
    pub initial_cursor_us: u64,
    /// Real-time wall-clock target timestamp (`time_us`) when backfill was initiated.
    pub backfill_target_cursor_us: u64,
    /// Real-time wall-clock start timestamp (`time_us`) when ingestion started.
    pub backfill_start_wall_time_us: u64,
    /// Number of active parallel stream slices.
    #[serde(default = "default_active_slices")]
    pub active_slices: u64,
    /// Maximum observed commit-time lag in seconds across all active slices.
    #[serde(default)]
    pub max_commit_lag_seconds: u64,
    /// Total automatic Jetstream endpoint failovers triggered.
    #[serde(default)]
    pub endpoint_failover_count: u64,
}

const fn default_active_slices() -> u64 {
    1
}

/// Thread-safe tracker computing real-time event ingestion velocity and statistics.
#[derive(Debug)]
pub struct IngestionTracker {
    stats: Arc<IngestionStats>,
    sample_window: parking_lot::Mutex<VelocitySample>,
}

#[derive(Debug, Clone)]
struct VelocitySample {
    last_sampled_at: Instant,
    last_processed_count: u64,
    current_velocity: f32,
}

impl Default for IngestionTracker {
    fn default() -> Self {
        Self::new(Arc::new(IngestionStats::default()))
    }
}

impl IngestionTracker {
    /// Creates a new [`IngestionTracker`] wrapping the given [`IngestionStats`].
    #[must_use]
    pub fn new(stats: Arc<IngestionStats>) -> Self {
        let now = Instant::now();
        let initial_processed = stats.events_processed.load(Ordering::Relaxed);
        Self {
            stats,
            sample_window: parking_lot::Mutex::new(VelocitySample {
                last_sampled_at: now,
                last_processed_count: initial_processed,
                current_velocity: 0.0,
            }),
        }
    }

    /// Returns a reference to the underlying [`IngestionStats`].
    #[must_use]
    pub const fn stats(&self) -> &Arc<IngestionStats> {
        &self.stats
    }

    /// Computes and returns instantaneous velocity in events/sec.
    pub fn calculate_velocity(&self) -> f32 {
        let now = Instant::now();
        let current_processed = self.stats.events_processed.load(Ordering::Relaxed);
        let mut sample = self.sample_window.lock();
        let elapsed = now.saturating_duration_since(sample.last_sampled_at);

        if elapsed.as_millis() >= 200 {
            let count_diff = current_processed.saturating_sub(sample.last_processed_count);
            let secs = elapsed.as_secs_f32();
            let velocity = if secs > 0.0 {
                count_diff as f32 / secs
            } else {
                0.0
            };
            sample.last_sampled_at = now;
            sample.last_processed_count = current_processed;
            sample.current_velocity = velocity;
            velocity
        } else {
            sample.current_velocity
        }
    }

    /// Returns a point-in-time [`IngestionVelocityInfo`] snapshot with live velocity.
    #[must_use]
    pub fn get_velocity_info(&self) -> IngestionVelocityInfo {
        let snap = self.stats.snapshot();
        let velocity = self.calculate_velocity();

        let now_secs = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_secs();
        let now_us = now_secs.saturating_mul(1_000_000);

        let latest_cursor_us = snap.latest_cursor_us;
        let cursor_secs = latest_cursor_us / 1_000_000;
        let cursor_lag_seconds = now_secs.saturating_sub(cursor_secs);
        let slice_commit_lag_seconds = self.stats.slice_commit_lags();
        let max_commit_lag_seconds = snap.max_commit_lag_seconds;
        let lag_seconds = cursor_lag_seconds.max(max_commit_lag_seconds);

        let init_cur = snap.initial_cursor_us;
        let target_cur = snap.backfill_target_cursor_us;

        let (progress_percent, eta_seconds, speedup_factor, is_live) =
            if init_cur > 0 && target_cur > init_cur {
                let total_span_us = target_cur.saturating_sub(init_cur);
                let covered_us = latest_cursor_us.saturating_sub(init_cur);
                let raw_progress = (covered_us as f64 / (total_span_us.max(1) as f64)) * 100.0;
                let progress = (raw_progress as f32).clamp(0.0, 100.0);

                let wall_elapsed_secs =
                    (now_us.saturating_sub(snap.backfill_start_wall_time_us) / 1_000_000).max(1);
                let cursor_advanced_secs = covered_us / 1_000_000;
                let speedup = cursor_advanced_secs as f32 / wall_elapsed_secs as f32;

                let live = max_commit_lag_seconds <= 60
                    && (cursor_lag_seconds <= 60 || latest_cursor_us >= target_cur);
                let eta = if live {
                    Some(0)
                } else if speedup > 0.1 {
                    let remaining_secs = target_cur.saturating_sub(latest_cursor_us) / 1_000_000;
                    Some((remaining_secs as f32 / speedup) as u64)
                } else {
                    None
                };

                (progress, eta, speedup, live)
            } else {
                (100.0, None, 1.0, max_commit_lag_seconds <= 60)
            };

        IngestionVelocityInfo {
            events_received: snap.events_received,
            events_processed: snap.events_processed,
            bytes_received: snap.bytes_received,
            reconnect_count: snap.reconnect_count,
            latest_cursor_us,
            last_activity_timestamp: snap.last_activity_timestamp,
            velocity_events_per_sec: velocity,
            initial_cursor_us: if init_cur > 0 { Some(init_cur) } else { None },
            target_cursor_us: if target_cur > 0 {
                Some(target_cur)
            } else {
                None
            },
            lag_seconds,
            backfill_progress_percent: progress_percent,
            is_live,
            eta_seconds,
            speedup_factor,
            active_streams: snap.active_slices,
            max_commit_lag_seconds,
            endpoint_failover_count: snap.endpoint_failover_count,
            slice_commit_lag_seconds,
        }
    }
}

pub use skybase::ingest::BackoffManager;

/// Alias for [`BackoffManager`].
pub type BackoffPolicy = BackoffManager;

/// Lock-free monotonic cursor tracker with support for multi-stream slice low-watermarks.
#[derive(Debug)]
pub struct CursorTracker {
    latest_time_us: AtomicU64,
    slice_cursors: [AtomicU64; MAX_STREAM_SLICES],
    slice_count: AtomicU64,
}

impl Default for CursorTracker {
    fn default() -> Self {
        Self::new(None)
    }
}

impl CursorTracker {
    /// Creates a new [`CursorTracker`] with an optional initial timestamp.
    #[must_use]
    pub fn new(initial: Option<u64>) -> Self {
        let val = initial.unwrap_or(0);
        let slice_cursors = [
            AtomicU64::new(val),
            AtomicU64::new(val),
            AtomicU64::new(val),
            AtomicU64::new(val),
            AtomicU64::new(val),
            AtomicU64::new(val),
            AtomicU64::new(val),
            AtomicU64::new(val),
            AtomicU64::new(val),
            AtomicU64::new(val),
            AtomicU64::new(val),
            AtomicU64::new(val),
            AtomicU64::new(val),
            AtomicU64::new(val),
            AtomicU64::new(val),
            AtomicU64::new(val),
        ];
        Self {
            latest_time_us: AtomicU64::new(val),
            slice_cursors,
            slice_count: AtomicU64::new(1),
        }
    }

    /// Sets the number of active stream slices being tracked.
    pub fn set_slice_count(&self, count: usize) {
        let bounded = count.clamp(1, MAX_STREAM_SLICES);
        self.slice_count.store(bounded as u64, Ordering::Relaxed);
    }

    /// Updates the single-stream cursor if `time_us` is greater than the current recorded value.
    pub fn update(&self, time_us: u64) {
        self.latest_time_us.fetch_max(time_us, Ordering::Relaxed);
        self.slice_cursors[0].fetch_max(time_us, Ordering::Relaxed);
    }

    /// Updates a specific stream slice cursor and recalculates the safe low watermark across all slices.
    pub fn update_slice(&self, slice_idx: usize, time_us: u64) {
        if time_us == 0 {
            return;
        }
        if slice_idx < MAX_STREAM_SLICES {
            self.slice_cursors[slice_idx].fetch_max(time_us, Ordering::Relaxed);
        }
        let count = (self.slice_count.load(Ordering::Relaxed) as usize).clamp(1, MAX_STREAM_SLICES);

        let safe_watermark = if count <= 1 {
            if slice_idx < MAX_STREAM_SLICES {
                self.slice_cursors[slice_idx]
                    .load(Ordering::Relaxed)
                    .max(time_us)
            } else {
                time_us
            }
        } else {
            let mut min_val = u64::MAX;
            let mut all_started = true;
            for cursor in self.slice_cursors.iter().take(count) {
                let val = cursor.load(Ordering::Relaxed);
                if val == 0 {
                    all_started = false;
                } else if val < min_val {
                    min_val = val;
                }
            }
            if !all_started || min_val == u64::MAX {
                0
            } else {
                min_val
            }
        };

        if safe_watermark > 0 {
            self.latest_time_us
                .fetch_max(safe_watermark, Ordering::Relaxed);
        }
    }

    /// Returns the current safe cursor timestamp, or `None` if zero.
    #[must_use]
    pub fn get(&self) -> Option<u64> {
        let val = self.latest_time_us.load(Ordering::Relaxed);
        if val == 0 {
            None
        } else {
            Some(val)
        }
    }

    /// Returns the raw `u64` safe cursor value.
    #[must_use]
    pub fn get_raw(&self) -> u64 {
        self.latest_time_us.load(Ordering::Relaxed)
    }

    /// Returns the recorded cursor timestamp for a specific slice index.
    #[must_use]
    pub fn get_slice(&self, slice_idx: usize) -> u64 {
        if slice_idx < MAX_STREAM_SLICES {
            self.slice_cursors[slice_idx].load(Ordering::Relaxed)
        } else {
            0
        }
    }
}

/// Normalizes an endpoint string into a full WebSocket subscription URL if a bare host is supplied.
#[must_use]
pub fn normalize_jetstream_endpoint(endpoint: &str) -> String {
    let ep = endpoint.trim();
    if !ep.starts_with("ws://")
        && !ep.starts_with("wss://")
        && !ep.starts_with("http://")
        && !ep.starts_with("https://")
    {
        format!("wss://{ep}/subscribe")
    } else {
        ep.to_string()
    }
}

/// Returns whether a [`JetstreamEvent`] matches any of the given wanted collection NSID filters.
#[must_use]
pub fn is_event_matching_collections(event: &JetstreamEvent, wanted: &[CompactString]) -> bool {
    if wanted.is_empty() {
        return true;
    }
    match event {
        JetstreamEvent::Interaction { signal, .. } => match signal {
            SignalType::Like => wanted.iter().any(|w| w == "app.bsky.feed.like"),
            SignalType::Repost => wanted.iter().any(|w| w == "app.bsky.feed.repost"),
            SignalType::Quote => wanted.iter().any(|w| w == "app.bsky.feed.post"),
        },
        JetstreamEvent::PostMeta { .. } => wanted.iter().any(|w| w == "app.bsky.feed.post"),
        JetstreamEvent::Follow { .. } => wanted.iter().any(|w| w == "app.bsky.graph.follow"),
        JetstreamEvent::Block { .. } => wanted.iter().any(|w| w == "app.bsky.graph.block"),
        JetstreamEvent::Delete { collection, .. } => wanted.iter().any(|w| w == collection),
    }
}

/// Constructs a WebSocket subscription URL with query parameter collection filters and cursor.
#[must_use]
pub fn build_subscription_url(
    base_url: &str,
    wanted_collections: &[CompactString],
    cursor: Option<u64>,
) -> String {
    let mut url = base_url.to_string();

    // Ensure valid HTTP/WS path exists before appending query parameters
    if let Some(scheme_idx) = url.find("://") {
        let after_scheme = &url[scheme_idx + 3..];
        if !after_scheme.contains('/') && !after_scheme.contains('?') {
            url.push('/');
        }
    } else if !url.contains('/') && !url.contains('?') {
        url.push('/');
    }

    let has_query = url.contains('?');
    let mut query_params: Vec<String> = Vec::new();

    // Add wanted collections if not already present
    if !url.contains("wantedCollections") {
        for col in wanted_collections {
            query_params.push(format!("wantedCollections={col}"));
        }
    }

    // Add cursor if available and non-zero
    if let Some(c) = cursor {
        if c > 0 && !url.contains("cursor=") {
            query_params.push(format!("cursor={c}"));
        }
    }

    if !query_params.is_empty() {
        let separator = if has_query { '&' } else { '?' };
        if !url.ends_with('?') && !url.ends_with('&') {
            url.push(separator);
        }
        url.push_str(&query_params.join("&"));
    }

    url
}

/// Alias for [`build_subscription_url`].
#[must_use]
pub fn build_jetstream_url(
    base_url: &str,
    wanted_collections: &[CompactString],
    cursor: Option<u64>,
) -> String {
    build_subscription_url(base_url, wanted_collections, cursor)
}

/// Raw wire envelope for Jetstream WebSocket messages.
#[derive(Debug, Deserialize)]
pub struct RawJetstreamMessage {
    /// Author DID of the Jetstream event.
    #[serde(default)]
    pub did: CompactString,
    /// Event timestamp in microseconds since unix epoch.
    #[serde(default)]
    pub time_us: u64,
    /// Event kind string (e.g. "commit").
    #[serde(default)]
    pub kind: CompactString,
    /// Commit operation payload if kind is "commit".
    #[serde(default)]
    pub commit: Option<RawJetstreamCommit>,
}

/// Raw wire payload for Jetstream commit operations.
#[derive(Debug, Deserialize)]
pub struct RawJetstreamCommit {
    /// AT Protocol NSID collection (e.g. "app.bsky.feed.like").
    #[serde(default)]
    pub collection: CompactString,
    /// Record key identifier.
    #[serde(default)]
    pub rkey: CompactString,
    /// Commit operation type (e.g. "create", "delete").
    #[serde(default)]
    pub operation: CompactString,
    /// Raw JSON record value if present.
    #[serde(default)]
    pub record: Option<serde_json::Value>,
}

pub use skybase::lexicon::{has_nsfw_self_label, NSFW_SELF_LABEL_VALUES};
pub use skybase::repo::{decode_tid_timestamp_secs, parse_at_post_uri};

const STAGED_TOPIC_SHARDS: usize = 64;
const MAX_STAGED_TOPICS_PER_SHARD: usize = 2_048;

static STAGED_POST_TOPICS: std::sync::LazyLock<
    [parking_lot::Mutex<ahash::AHashMap<CompactString, TopicCategory>>; STAGED_TOPIC_SHARDS],
> = std::sync::LazyLock::new(|| {
    std::array::from_fn(|_| parking_lot::Mutex::new(ahash::AHashMap::new()))
});

#[inline]
fn staged_topic_shard_idx(uri: &str) -> usize {
    let mut h: usize = 5381;
    for b in uri.bytes() {
        h = h.wrapping_mul(33).wrapping_add(usize::from(b));
    }
    h & (STAGED_TOPIC_SHARDS - 1)
}

fn stage_post_topic(post_uri: &str, topic: TopicCategory) {
    let idx = staged_topic_shard_idx(post_uri);
    let mut guard = STAGED_POST_TOPICS[idx].lock();
    if guard.len() >= MAX_STAGED_TOPICS_PER_SHARD && !guard.contains_key(post_uri) {
        if let Some(victim) = guard.keys().next().cloned() {
            guard.remove(&victim);
        }
    }
    guard.insert(CompactString::new(post_uri), topic);
}

fn take_staged_post_topic(post_uri: &str) -> Option<TopicCategory> {
    let idx = staged_topic_shard_idx(post_uri);
    STAGED_POST_TOPICS[idx].lock().remove(post_uri)
}

fn accumulate_topic_tokens(text: &str, weight: u32, scores: &mut [u32; 5]) {
    let lower = text.to_ascii_lowercase();
    for token in lower.split(|c: char| !c.is_alphanumeric()) {
        if token.is_empty() {
            continue;
        }
        if let Some(cat) = crate::recommender::match_uri_keywords(token) {
            scores[cat.to_index()] = scores[cat.to_index()].saturating_add(weight);
        }
    }
}

/// Classifies an `app.bsky.feed.post` JSON record into a [`TopicCategory`].
///
/// Inspects explicit hashtags (`tags`, `facets[].features[].tag`), post `text`, link facets, and
/// external embed metadata (`uri`, `title`, `description`). Returns `None` if no topic domain
/// keywords match.
#[must_use]
pub fn classify_post_record(record: &serde_json::Value) -> Option<TopicCategory> {
    let mut scores = [0u32; 5];

    // 1. Explicit record tags (weight 2)
    if let Some(tags) = record.get("tags").and_then(serde_json::Value::as_array) {
        for tag in tags.iter().filter_map(serde_json::Value::as_str) {
            accumulate_topic_tokens(tag, 2, &mut scores);
        }
    }

    // 2. Richtext facets (#tag weight 2, #link weight 1)
    if let Some(facets) = record.get("facets").and_then(serde_json::Value::as_array) {
        for facet in facets {
            if let Some(features) = facet.get("features").and_then(serde_json::Value::as_array) {
                for feat in features {
                    if let Some(tag) = feat.get("tag").and_then(serde_json::Value::as_str) {
                        accumulate_topic_tokens(tag, 2, &mut scores);
                    }
                    if let Some(uri) = feat.get("uri").and_then(serde_json::Value::as_str) {
                        accumulate_topic_tokens(uri, 1, &mut scores);
                    }
                }
            }
        }
    }

    // 3. Post body text (weight 1)
    if let Some(text) = record.get("text").and_then(serde_json::Value::as_str) {
        accumulate_topic_tokens(text, 1, &mut scores);
    }

    // 4. External embed metadata (weight 1)
    if let Some(embed) = record.get("embed") {
        let external = embed
            .get("external")
            .or_else(|| embed.get("media").and_then(|media| media.get("external")));
        if let Some(ext) = external {
            for field in ["uri", "title", "description"] {
                if let Some(s) = ext.get(field).and_then(serde_json::Value::as_str) {
                    accumulate_topic_tokens(s, 1, &mut scores);
                }
            }
        }
    }

    let mut best_cat: Option<TopicCategory> = None;
    let mut best_score = 0u32;
    for (idx, &score) in scores.iter().enumerate() {
        if score > best_score {
            best_score = score;
            best_cat = Some(crate::types::TOPIC_CATEGORIES[idx]);
        }
    }
    best_cat
}

/// Parses a raw Jetstream JSON string into normalized [`JetstreamEvent`]s, Jetstream `time_us`,
/// and the optional `ATProto` TID commit timestamp (unix seconds) decoded from `commit.rkey`.
///
/// Returns `None` if the frame is malformed JSON, not a commit event, an unwanted collection,
/// or missing required fields.
#[must_use]
#[allow(clippy::too_many_lines)]
pub fn parse_jetstream_frame_with_meta(
    text: &str,
) -> Option<(Vec<JetstreamEvent>, u64, Option<u64>)> {
    let msg: RawJetstreamMessage = match serde_json::from_str(text) {
        Ok(m) => m,
        Err(_) => return None,
    };

    if msg.kind != "commit" || msg.did.is_empty() {
        return None;
    }

    let commit = msg.commit?;
    let time_us = msg.time_us;
    let fallback_secs = if time_us > 0 {
        (time_us / 1_000_000).max(BLUESKY_EPOCH_SECS)
    } else {
        BLUESKY_EPOCH_SECS
    };
    let commit_tid_secs = decode_tid_timestamp_secs(&commit.rkey);

    let is_delete = commit.operation.eq_ignore_ascii_case("delete");

    if is_delete {
        let event = JetstreamEvent::Delete {
            did: msg.did,
            collection: commit.collection,
            rkey: commit.rkey,
        };
        return Some((vec![event], time_us, commit_tid_secs));
    }

    if !commit.operation.eq_ignore_ascii_case("create") {
        return None;
    }

    let record = commit.record?;
    let mut events = Vec::with_capacity(2);

    match commit.collection.as_str() {
        "app.bsky.feed.like" => {
            let post_uri = record
                .get("subject")
                .and_then(|s| s.get("uri").and_then(|u| u.as_str()).or_else(|| s.as_str()))
                .filter(|uri| !is_non_post_at_uri(uri))
                .map(CompactString::new)?;

            events.push(JetstreamEvent::Interaction {
                user_did: msg.did,
                post_uri,
                signal: SignalType::Like,
                timestamp_secs: fallback_secs,
            });
        }
        "app.bsky.feed.repost" => {
            let post_uri = record
                .get("subject")
                .and_then(|s| s.get("uri").and_then(|u| u.as_str()).or_else(|| s.as_str()))
                .filter(|uri| !is_non_post_at_uri(uri))
                .map(CompactString::new)?;

            events.push(JetstreamEvent::Interaction {
                user_did: msg.did,
                post_uri,
                signal: SignalType::Repost,
                timestamp_secs: fallback_secs,
            });
        }
        "app.bsky.feed.post" => {
            let post_uri = CompactString::new(format!(
                "at://{}/app.bsky.feed.post/{}",
                msg.did, commit.rkey
            ));

            let reply = record.get("reply");
            let root_uri = reply
                .and_then(|r| r.get("root"))
                .and_then(|root| root.get("uri"))
                .and_then(serde_json::Value::as_str)
                .map(CompactString::new);

            let parent_uri = reply
                .and_then(|r| r.get("parent"))
                .and_then(|parent| parent.get("uri"))
                .and_then(serde_json::Value::as_str)
                .map(CompactString::new);

            if let Some(topic) = classify_post_record(&record) {
                stage_post_topic(post_uri.as_str(), topic);
            }

            // Prefer the immutable ATProto TID commit timestamp (bounded against bogus future
            // rkeys) over Jetstream's `time_us` so lagged relay replays do not stamp hours-old
            // posts with current wall-clock time.
            let post_created_at_secs = commit_tid_secs
                .filter(|&ts| ts >= BLUESKY_EPOCH_SECS && ts <= fallback_secs.saturating_add(3600))
                .unwrap_or(fallback_secs);

            events.push(JetstreamEvent::PostMeta {
                post_uri,
                author_did: msg.did.clone(),
                root_uri,
                parent_uri,
                created_at_secs: post_created_at_secs,
                is_nsfw: has_nsfw_self_label(&record),
            });

            // Check for embedded quote posts
            if let Some(embed) = record.get("embed") {
                let embed_type = embed
                    .get("$type")
                    .and_then(serde_json::Value::as_str)
                    .unwrap_or_default();

                let quote_uri_opt = if embed_type == "app.bsky.embed.record" {
                    embed
                        .get("record")
                        .and_then(|r| r.get("uri"))
                        .and_then(serde_json::Value::as_str)
                } else if embed_type == "app.bsky.embed.recordWithMedia" {
                    embed
                        .get("record")
                        .and_then(|r| r.get("record"))
                        .and_then(|r| r.get("uri"))
                        .and_then(serde_json::Value::as_str)
                } else {
                    None
                };

                if let Some(q_uri) = quote_uri_opt {
                    events.push(JetstreamEvent::Interaction {
                        user_did: msg.did,
                        post_uri: CompactString::new(q_uri),
                        signal: SignalType::Quote,
                        timestamp_secs: post_created_at_secs,
                    });
                }
            }
        }
        "app.bsky.graph.follow" => {
            let subject_did = record
                .get("subject")
                .and_then(|s| s.as_str().or_else(|| s.get("did").and_then(|d| d.as_str())))
                .map(CompactString::new)?;

            events.push(JetstreamEvent::Follow {
                follower_did: msg.did,
                subject_did,
            });
        }
        "app.bsky.graph.block" => {
            let subject_did = record
                .get("subject")
                .and_then(|s| s.as_str().or_else(|| s.get("did").and_then(|d| d.as_str())))
                .map(CompactString::new)?;

            events.push(JetstreamEvent::Block {
                blocker_did: msg.did,
                subject_did,
            });
        }
        _ => return None,
    }

    if events.is_empty() {
        None
    } else {
        Some((events, time_us, commit_tid_secs))
    }
}

/// Parses a raw Jetstream JSON string into normalized [`JetstreamEvent`]s and timestamp in microseconds.
///
/// Returns `None` if the frame is malformed JSON, not a commit event, an unwanted collection,
/// or missing required fields.
#[must_use]
pub fn parse_jetstream_frame(text: &str) -> Option<(Vec<JetstreamEvent>, u64)> {
    parse_jetstream_frame_with_meta(text).map(|(events, time_us, _)| (events, time_us))
}

/// Parses a Jetstream JSON string into a single primary [`JetstreamEvent`].
///
/// Returns `Ok(None)` if the frame is not a relevant commit or is malformed.
pub fn parse_jetstream_json(json_str: &str) -> Result<Option<JetstreamEvent>> {
    match parse_jetstream_frame(json_str) {
        Some((mut events, _)) => Ok(events.pop()),
        None => Ok(None),
    }
}

/// Applies a single [`JetstreamEvent`] to the in-memory [`GraphStore`] and [`StringInterner`].
pub fn apply_event_to_graph(event: &JetstreamEvent, interner: &StringInterner, graph: &GraphStore) {
    match event {
        JetstreamEvent::Interaction {
            user_did,
            post_uri,
            signal,
            timestamp_secs,
        } => {
            let uid = interner.intern(user_did);
            let pid = interner.intern(post_uri);
            if graph.get_post_meta(pid).is_none() {
                if let Some((author_did, rkey)) = parse_at_post_uri(post_uri) {
                    let aid = interner.intern(author_did);
                    let created_at = decode_tid_timestamp_secs(rkey)
                        .filter(|&ts| ts <= timestamp_secs.saturating_add(3600))
                        .unwrap_or(*timestamp_secs);
                    graph.record_synthesized_post_meta(pid, aid, created_at);
                }
            }
            graph.record_interaction(uid, pid, *signal, *timestamp_secs);
        }
        JetstreamEvent::PostMeta {
            post_uri,
            author_did,
            root_uri,
            parent_uri,
            created_at_secs,
            is_nsfw,
        } => {
            let pid = interner.intern(post_uri);
            let aid = interner.intern(author_did);
            let rid = root_uri.as_ref().map(|r| interner.intern(r));
            let paid = parent_uri.as_ref().map(|p| interner.intern(p));
            graph.record_post_meta_with_nsfw(pid, aid, rid, paid, *created_at_secs, *is_nsfw);
            if let Some(topic) = take_staged_post_topic(post_uri)
                .or_else(|| crate::recommender::match_creator_seed(author_did))
                .or_else(|| crate::recommender::match_uri_keywords(post_uri))
            {
                graph.record_post_topic(pid, topic);
            }
        }
        JetstreamEvent::Follow {
            follower_did,
            subject_did,
        } => {
            let fid = interner.intern(follower_did);
            let tid = interner.intern(subject_did);
            graph.record_follow(fid, tid);
        }
        JetstreamEvent::Block {
            blocker_did,
            subject_did,
        } => {
            let bid = interner.intern(blocker_did);
            let tid = interner.intern(subject_did);
            graph.record_block(bid, tid);
        }
        JetstreamEvent::Delete {
            did,
            collection,
            rkey,
        } => {
            if collection == "app.bsky.feed.post" && !did.is_empty() && !rkey.is_empty() {
                let post_uri = format!("at://{did}/app.bsky.feed.post/{rkey}");
                if let Some(pid) = interner.lookup_id(&post_uri) {
                    graph.remove_post(pid);
                }
            }
            // For like/repost/follow deletions, record deletions carry the record rkey but omit the target subject URI.
            // Avoid deleting arbitrary first interactions to prevent graph state drift (SEC-05).
            if let Some(uid) = interner.lookup_id(did) {
                tracing::trace!(
                    user_id = uid,
                    collection = %collection,
                    rkey = %rkey,
                    "Jetstream delete event recorded"
                );
            }
        }
    }
}

/// Real-time Jetstream WebSocket ingestion pipeline client.
#[derive(Debug, Clone)]
pub struct JetstreamIngester {
    config: IngesterConfig,
    interner: Arc<StringInterner>,
    graph: Arc<GraphStore>,
    stats: Arc<IngestionStats>,
    compaction_gate: Arc<parking_lot::RwLock<()>>,
}

/// Alias for [`JetstreamIngester`].
pub type JetstreamClient = JetstreamIngester;

/// Returns true when `uri` is an `at://` URI pointing at a known non-post collection
/// (such as a feed generator, starter pack, moderation list, or labeler service).
#[inline]
#[must_use]
fn is_non_post_at_uri(uri: &str) -> bool {
    uri.contains("/app.bsky.feed.generator/")
        || uri.contains("/app.bsky.graph.starterpack/")
        || uri.contains("/app.bsky.graph.list/")
        || uri.contains("/app.bsky.labeler.service/")
}

/// Partitions wanted collections into parallel stream slice buckets.
///
/// Groups low-frequency `"app.bsky.graph.block"` onto the same slice as `"app.bsky.graph.follow"`
/// when both are present so high-frequency follow events keep the graph slice watermark advancing.
#[must_use]
fn partition_collections_into_slices(wanted: &[CompactString]) -> Vec<Vec<CompactString>> {
    let has_follow = wanted.iter().any(|c| c == "app.bsky.graph.follow");
    let mut slices: Vec<Vec<CompactString>> = Vec::with_capacity(wanted.len());
    for col in wanted {
        if col == "app.bsky.graph.block" && has_follow {
            if let Some(follow_slice) = slices
                .iter_mut()
                .find(|s| s.iter().any(|c| c == "app.bsky.graph.follow"))
            {
                if !follow_slice.iter().any(|c| c == col) {
                    follow_slice.push(col.clone());
                }
                continue;
            }
        }
        slices.push(vec![col.clone()]);
        if col == "app.bsky.graph.follow"
            && wanted.iter().any(|c| c == "app.bsky.graph.block")
            && !slices
                .iter()
                .flat_map(|s| s.iter())
                .any(|c| c == "app.bsky.graph.block")
        {
            if let Some(last) = slices.last_mut() {
                last.push(CompactString::new("app.bsky.graph.block"));
            }
        }
    }
    slices.truncate(MAX_STREAM_SLICES);
    slices
}

impl JetstreamIngester {
    /// Creates a new [`JetstreamIngester`] instance.
    #[must_use]
    pub fn new(
        config: IngesterConfig,
        interner: Arc<StringInterner>,
        graph: Arc<GraphStore>,
    ) -> Self {
        let stats = Arc::new(IngestionStats::new(config.initial_cursor));
        let slices = partition_collections_into_slices(&config.wanted_collections);
        let slice_count = if config.parallel_slicing && slices.len() > 1 {
            slices.len()
        } else {
            1
        };
        stats.set_slice_count(slice_count);

        Self {
            config,
            interner,
            graph,
            stats,
            compaction_gate: Arc::new(parking_lot::RwLock::new(())),
        }
    }

    /// Returns a cloned [`JetstreamIngester`] wired to a shared compaction read/write gate so
    /// periodic memory compaction never races concurrent graph mutations.
    #[must_use]
    pub fn with_compaction_gate(&self, compaction_gate: Arc<parking_lot::RwLock<()>>) -> Self {
        let mut cloned = self.clone();
        cloned.compaction_gate = compaction_gate;
        cloned
    }

    /// Returns a cloned [`JetstreamIngester`] configured with an updated initial cursor,
    /// sharing the same underlying [`IngestionStats`] instance.
    #[must_use]
    pub fn with_initial_cursor(&self, initial_cursor: Option<u64>) -> Self {
        let mut cloned = self.clone();
        cloned.config.initial_cursor = initial_cursor;
        cloned.stats.set_initial_cursor(initial_cursor);
        cloned
    }

    /// Rewinds the initial cursor for ONLY the `app.bsky.feed.post` slice (or slice 0 when single-stream)
    /// to `replay_cursor_us` if it is earlier than that slice's current cursor.
    ///
    /// Useful for targeted post-metadata gap repair without replaying high-volume like/repost streams.
    pub fn apply_post_meta_replay_cursor(&self, replay_cursor_us: u64) {
        if replay_cursor_us == 0 {
            return;
        }
        let slices = partition_collections_into_slices(&self.config.wanted_collections);
        if self.config.parallel_slicing && slices.len() > 1 {
            let slice_count = slices.len().min(MAX_STREAM_SLICES);
            self.stats.set_slice_count(slice_count);
            for (slice_idx, cols) in slices.iter().take(slice_count).enumerate() {
                if cols.iter().any(|c| c == "app.bsky.feed.post") {
                    let current = self.stats.slice_cursors[slice_idx].load(Ordering::Relaxed);
                    if current == 0 || replay_cursor_us < current {
                        self.stats.rewind_slice_cursor(slice_idx, replay_cursor_us);
                    }
                }
            }
        } else {
            let current = self.stats.slice_cursors[0].load(Ordering::Relaxed);
            if current == 0 || replay_cursor_us < current {
                self.stats.rewind_slice_cursor(0, replay_cursor_us);
            }
        }
    }

    /// Returns a reference to the shared ingestion metrics.
    #[must_use]
    pub const fn stats(&self) -> &Arc<IngestionStats> {
        &self.stats
    }

    /// Returns a snapshot of the current ingestion metrics.
    #[must_use]
    pub fn stats_snapshot(&self) -> IngestionStatsSnapshot {
        self.stats.snapshot()
    }

    /// Returns the latest recorded cursor in microseconds.
    #[must_use]
    pub fn latest_cursor(&self) -> u64 {
        self.stats.latest_cursor_us.load(Ordering::Relaxed)
    }

    /// Returns the current stream cursor (`time_us`).
    #[must_use]
    pub fn current_cursor(&self) -> u64 {
        self.latest_cursor()
    }

    /// Spawns the reader and consumer worker tasks onto the provided [`JoinSet`].
    pub fn start_pipeline(
        &self,
        join_set: &mut JoinSet<Result<()>>,
        cancel_token: CancellationToken,
    ) {
        let ingester = self.clone();
        join_set.spawn(async move { ingester.run(cancel_token).await });
    }

    /// Spawns the ingester lifecycle onto an external [`tokio::task::JoinSet`].
    pub fn spawn(&self, cancel_token: CancellationToken, join_set: &mut JoinSet<Result<()>>) {
        self.start_pipeline(join_set, cancel_token);
    }

    fn spawn_readers(
        &self,
        join_set: &mut JoinSet<Result<()>>,
        tx: &mpsc::Sender<JetstreamEvent>,
        cancel_token: &CancellationToken,
    ) {
        let slices = partition_collections_into_slices(&self.config.wanted_collections);
        if self.config.parallel_slicing && slices.len() > 1 {
            let slice_count = slices.len().min(MAX_STREAM_SLICES);
            self.stats.set_slice_count(slice_count);

            let pool: Vec<CompactString> = if self.config.jetstream_endpoints.is_empty() {
                vec![self.config.jetstream_url.clone()]
            } else {
                self.config.jetstream_endpoints.clone()
            };

            for (slice_idx, slice_collections) in slices.into_iter().take(slice_count).enumerate() {
                let endpoint = pool[slice_idx % pool.len()].clone();

                let slice_config = IngesterConfig {
                    jetstream_url: endpoint,
                    jetstream_endpoints: pool.clone(),
                    parallel_slicing: false,
                    wanted_collections: slice_collections,
                    initial_cursor: self.config.initial_cursor,
                    channel_capacity: self.config.channel_capacity,
                    initial_backoff: self.config.initial_backoff,
                    max_backoff: self.config.max_backoff,
                    inactivity_timeout: self.config.inactivity_timeout,
                    ping_interval: self.config.ping_interval,
                    commit_lag_failover_secs: self.config.commit_lag_failover_secs,
                    commit_lag_sustain: self.config.commit_lag_sustain,
                    commit_lag_window_size: self.config.commit_lag_window_size,
                };

                let tx_slice = tx.clone();
                let stats_slice = Arc::clone(&self.stats);
                let cancel_slice = cancel_token.child_token();

                join_set.spawn(async move {
                    run_slice_reader_reconnect_loop(
                        slice_idx,
                        slice_config,
                        tx_slice,
                        stats_slice,
                        cancel_slice,
                    )
                    .await
                });
            }
        } else {
            self.stats.set_slice_count(1);
            let tx_slice = tx.clone();
            let stats_slice = Arc::clone(&self.stats);
            let cancel_slice = cancel_token.child_token();
            let config = self.config.clone();

            join_set.spawn(async move {
                run_slice_reader_reconnect_loop(0, config, tx_slice, stats_slice, cancel_slice)
                    .await
            });
        }
    }

    /// Runs the ingester pipeline to completion, listening to `cancel_token` for graceful shutdown.
    pub async fn run(&self, cancel_token: CancellationToken) -> Result<()> {
        if cancel_token.is_cancelled() {
            return Ok(());
        }

        let (tx, rx) = mpsc::channel::<JetstreamEvent>(self.config.channel_capacity);
        let mut join_set = JoinSet::new();

        // 1. Spawn consumer worker task
        let interner = Arc::clone(&self.interner);
        let graph = Arc::clone(&self.graph);
        let stats = Arc::clone(&self.stats);
        let compaction_gate = Arc::clone(&self.compaction_gate);
        let worker_token = cancel_token.child_token();

        join_set.spawn(async move {
            run_consumer_worker(rx, interner, graph, stats, compaction_gate, worker_token).await;
            Ok(())
        });

        // 2. Spawn reader reconnect loop task(s)
        self.spawn_readers(&mut join_set, &tx, &cancel_token);
        drop(tx); // Drop master sender so consumer terminates when all readers exit

        // 3. Await tasks
        while let Some(join_res) = join_set.join_next().await {
            match join_res {
                Ok(task_res) => task_res?,
                Err(join_err) => {
                    if !join_err.is_cancelled() {
                        return Err(FeedError::Ingest(format!(
                            "Ingestion task failed: {join_err}"
                        )));
                    }
                }
            }
        }

        Ok(())
    }

    /// Runs the WebSocket reader loop with reconnect backoff and inactivity watchdog.
    pub async fn run_reader(
        &self,
        tx: mpsc::Sender<JetstreamEvent>,
        cancel: CancellationToken,
    ) -> Result<()> {
        if self.config.parallel_slicing && self.config.wanted_collections.len() > 1 {
            let mut join_set = JoinSet::new();
            self.spawn_readers(&mut join_set, &tx, &cancel);
            drop(tx);
            while let Some(join_res) = join_set.join_next().await {
                match join_res {
                    Ok(task_res) => task_res?,
                    Err(join_err) => {
                        if !join_err.is_cancelled() {
                            return Err(FeedError::Ingest(format!(
                                "Ingestion reader task failed: {join_err}"
                            )));
                        }
                    }
                }
            }
            Ok(())
        } else {
            run_slice_reader_reconnect_loop(
                0,
                self.config.clone(),
                tx,
                Arc::clone(&self.stats),
                cancel,
            )
            .await
        }
    }

    /// Runs the consumer worker loop draining [`JetstreamEvent`]s into [`GraphStore`].
    pub async fn run_worker(
        &self,
        rx: mpsc::Receiver<JetstreamEvent>,
        cancel: CancellationToken,
    ) -> Result<()> {
        run_consumer_worker(
            rx,
            Arc::clone(&self.interner),
            Arc::clone(&self.graph),
            Arc::clone(&self.stats),
            Arc::clone(&self.compaction_gate),
            cancel,
        )
        .await;
        Ok(())
    }

    /// Dispatches a single [`JetstreamEvent`] to [`StringInterner`] and [`GraphStore`].
    pub fn process_event(&self, event: &JetstreamEvent) {
        {
            let _gate = self.compaction_gate.read();
            apply_event_to_graph(event, &self.interner, &self.graph);
        }
        self.stats.events_processed.fetch_add(1, Ordering::Relaxed);
    }
}

/// Internal loop for the consumer worker task.
#[allow(clippy::iter_with_drain)]
async fn run_consumer_worker(
    mut rx: mpsc::Receiver<JetstreamEvent>,
    interner: Arc<StringInterner>,
    graph: Arc<GraphStore>,
    stats: Arc<IngestionStats>,
    compaction_gate: Arc<parking_lot::RwLock<()>>,
    _cancel: CancellationToken,
) {
    debug!("Ingestion consumer worker task started.");

    let mut batch = Vec::with_capacity(512);
    while rx.recv_many(&mut batch, 512).await > 0 {
        let count = batch.len() as u64;
        loop {
            if let Some(_gate) = compaction_gate.try_read() {
                for event in batch.drain(..) {
                    apply_event_to_graph(&event, &interner, &graph);
                }
                break;
            }
            // Compaction is actively remapping interner IDs on a blocking thread;
            // yield cleanly to the async runtime instead of stalling a Tokio worker thread.
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        stats.events_processed.fetch_add(count, Ordering::Relaxed);
    }

    debug!("Ingestion channel drained and closed successfully.");
}

#[derive(Deserialize)]
struct RawJetstreamTimeOnly {
    #[serde(default)]
    time_us: u64,
}

/// Internal loop for a single WebSocket reader with reconnect backoff and watchdog.
pub async fn run_reader_reconnect_loop(
    config: IngesterConfig,
    tx: mpsc::Sender<JetstreamEvent>,
    stats: Arc<IngestionStats>,
    cancel: CancellationToken,
) -> Result<()> {
    run_slice_reader_reconnect_loop(0, config, tx, stats, cancel).await
}

/// Internal loop for a single slice WebSocket reader with reconnect backoff, watchdog,
/// commit-time lag detection, and automatic failover across the configured Jetstream endpoint pool.
#[allow(clippy::too_many_lines)]
pub async fn run_slice_reader_reconnect_loop(
    slice_idx: usize,
    config: IngesterConfig,
    tx: mpsc::Sender<JetstreamEvent>,
    stats: Arc<IngestionStats>,
    cancel: CancellationToken,
) -> Result<()> {
    let mut backoff = BackoffManager::new(config.initial_backoff, config.max_backoff);

    // Build deduplicated failover endpoint pool, starting at the slice's assigned primary endpoint.
    let mut endpoint_pool: Vec<CompactString> = Vec::new();
    for ep in &config.jetstream_endpoints {
        let normalized = CompactString::new(normalize_jetstream_endpoint(ep.as_str()));
        if !normalized.is_empty() && !endpoint_pool.contains(&normalized) {
            endpoint_pool.push(normalized);
        }
    }
    let primary_endpoint =
        CompactString::new(normalize_jetstream_endpoint(config.jetstream_url.as_str()));
    let mut current_endpoint_idx = if endpoint_pool.is_empty() {
        endpoint_pool.push(primary_endpoint);
        0
    } else {
        endpoint_pool
            .iter()
            .position(|ep| ep == primary_endpoint)
            .unwrap_or(0)
    };

    let mut consecutive_connect_failures: u32 = 0;
    let mut consecutive_lag_failovers: usize = 0;
    let mut lag_detector = CommitLagDetector::new(
        config.commit_lag_failover_secs,
        config.commit_lag_sustain,
        config.commit_lag_window_size,
    );

    while !cancel.is_cancelled() {
        let active_endpoint = endpoint_pool[current_endpoint_idx].clone();

        let slice_cursor = if slice_idx < MAX_STREAM_SLICES {
            stats.slice_cursors[slice_idx].load(Ordering::Relaxed)
        } else {
            stats.latest_cursor_us.load(Ordering::Relaxed)
        };

        let cursor_opt = if slice_cursor > 0 {
            Some(slice_cursor)
        } else {
            let init = stats.initial_cursor_us.load(Ordering::Relaxed);
            if init > 0 {
                Some(init)
            } else {
                None
            }
        };

        let url = build_subscription_url(
            active_endpoint.as_str(),
            &config.wanted_collections,
            cursor_opt,
        );

        debug!(
            slice_idx = slice_idx,
            "Connecting to Jetstream WebSocket: {url}"
        );

        let connect_fut = tokio_tungstenite::connect_async(&url);
        let (mut ws_stream, _) = tokio::select! {
            () = cancel.cancelled() => {
                debug!(slice_idx = slice_idx, "Ingestion reader cancelled during connect.");
                break;
            }
            res = connect_fut => {
                match res {
                    Ok(conn) => conn,
                    Err(err) => {
                        stats.reconnect_count.fetch_add(1, Ordering::Relaxed);
                        consecutive_connect_failures = consecutive_connect_failures.saturating_add(1);
                        if endpoint_pool.len() > 1
                            && consecutive_connect_failures >= CONSECUTIVE_CONNECT_FAILURES_BEFORE_ROTATE
                        {
                            let next_idx = (current_endpoint_idx + 1) % endpoint_pool.len();
                            let next_ep = &endpoint_pool[next_idx];
                            stats.endpoint_failover_count.fetch_add(1, Ordering::Relaxed);
                            warn!(
                                slice_idx = slice_idx,
                                from_endpoint = %active_endpoint,
                                to_endpoint = %next_ep,
                                consecutive_failures = consecutive_connect_failures,
                                "Jetstream connection to {url} failed ({err}); rotating slice to peer endpoint"
                            );
                            current_endpoint_idx = next_idx;
                            consecutive_connect_failures = 0;
                            backoff.reset();
                            continue;
                        }
                        let delay = backoff.next_backoff();
                        warn!(slice_idx = slice_idx, "Jetstream connection to {url} failed: {err}. Retrying in {delay:?}");
                        tokio::select! {
                            () = cancel.cancelled() => break,
                            () = tokio::time::sleep(delay) => continue,
                        }
                    }
                }
            }
        };

        consecutive_connect_failures = 0;
        lag_detector.reset_window();
        info!(
            slice_idx = slice_idx,
            "Connected to Jetstream WebSocket: {url}"
        );
        let mut last_activity = Instant::now();
        let mut ping_interval = config
            .ping_interval
            .map(|d| tokio::time::interval_at(Instant::now() + d, d));
        let mut immediate_failover_reconnect = false;

        loop {
            let timeout_duration = config.inactivity_timeout;
            let sleep_watchdog = tokio::time::sleep_until(last_activity + timeout_duration);

            tokio::select! {
                () = cancel.cancelled() => {
                    info!(slice_idx = slice_idx, "Reader received cancellation signal, cleanly closing WebSocket.");
                    let _ = ws_stream.close(Some(CloseFrame {
                        code: tokio_tungstenite::tungstenite::protocol::frame::coding::CloseCode::Normal,
                        reason: "Graceful shutdown".into(),
                    })).await;
                    return Ok(());
                }
                () = sleep_watchdog => {
                    stats.reconnect_count.fetch_add(1, Ordering::Relaxed);
                    warn!(slice_idx = slice_idx, "Jetstream inactivity timeout ({timeout_duration:?}) elapsed without frames. Reconnecting.");
                    let _ = ws_stream.close(None).await;
                    break;
                }
                _ = async {
                    if let Some(ref mut interval) = ping_interval {
                        interval.tick().await
                    } else {
                        futures_util::future::pending().await
                    }
                } => {
                    trace!(slice_idx = slice_idx, "Sending keepalive WebSocket ping.");
                    if ws_stream.send(Message::Ping(Vec::new().into())).await.is_err() {
                        warn!(slice_idx = slice_idx, "Failed to send keepalive ping, reconnecting.");
                        break;
                    }
                }
                msg_opt = ws_stream.next() => {
                    match msg_opt {
                        Some(Ok(msg)) => {
                            last_activity = Instant::now();
                            let now_secs = std::time::SystemTime::now()
                                .duration_since(std::time::UNIX_EPOCH)
                                .map_or(0, |d| d.as_secs());
                            stats.last_activity_timestamp.store(now_secs, Ordering::Relaxed);

                            match msg {
                                Message::Text(text) => {
                                    stats.events_received.fetch_add(1, Ordering::Relaxed);
                                    stats.bytes_received.fetch_add(text.len() as u64, Ordering::Relaxed);

                                    if let Some((events, time_us, commit_tid_secs)) =
                                        parse_jetstream_frame_with_meta(&text)
                                    {
                                        let mut triggered_failover = false;
                                        if let Some(tid_secs) = commit_tid_secs {
                                            if let Some(eval) = lag_detector.observe(
                                                time_us,
                                                tid_secs,
                                                now_secs,
                                                last_activity,
                                            ) {
                                                stats.update_slice_commit_lag(
                                                    slice_idx,
                                                    eval.wall_lag_secs,
                                                );

                                                if eval.should_failover && endpoint_pool.len() > 1 {
                                                    let next_idx = (current_endpoint_idx + 1)
                                                        % endpoint_pool.len();
                                                    let next_ep = &endpoint_pool[next_idx];
                                                    let rewind_cursor_us =
                                                        compute_failover_rewind_cursor_us(
                                                            eval.representative_commit_secs,
                                                            now_secs,
                                                            MAX_FAILOVER_REWIND_SECS,
                                                        );
                                                    if let Some(rewind_us) = rewind_cursor_us {
                                                        stats.rewind_slice_cursor(
                                                            slice_idx,
                                                            rewind_us,
                                                        );
                                                    }
                                                    stats
                                                        .endpoint_failover_count
                                                        .fetch_add(1, Ordering::Relaxed);
                                                    stats
                                                        .reconnect_count
                                                        .fetch_add(1, Ordering::Relaxed);
                                                    warn!(
                                                        slice_idx = slice_idx,
                                                        from_endpoint = %active_endpoint,
                                                        to_endpoint = %next_ep,
                                                        p10_skew_secs = eval.p10_skew_secs,
                                                        wall_lag_secs = eval.wall_lag_secs,
                                                        rewind_cursor_us = ?rewind_cursor_us,
                                                        "Detected sustained Jetstream commit-time lag; failing over slice to peer endpoint"
                                                    );
                                                    current_endpoint_idx = next_idx;
                                                    consecutive_lag_failovers =
                                                        consecutive_lag_failovers.saturating_add(1);
                                                    immediate_failover_reconnect =
                                                        consecutive_lag_failovers
                                                            < endpoint_pool.len();
                                                    triggered_failover = true;
                                                } else if lag_detector.is_window_full()
                                                    && eval.p10_skew_secs
                                                        < config.commit_lag_failover_secs
                                                {
                                                    consecutive_lag_failovers = 0;
                                                }
                                            }
                                        }

                                        if triggered_failover {
                                            let _ = ws_stream.close(None).await;
                                            break;
                                        }

                                        if time_us > 0 {
                                            stats.update_slice_cursor(slice_idx, time_us);
                                        }

                                        for event in events {
                                            if !config.wanted_collections.is_empty() && !is_event_matching_collections(&event, &config.wanted_collections) {
                                                continue;
                                            }

                                            if tx.send(event).await.is_err() {
                                                info!(slice_idx = slice_idx, "Consumer channel closed, terminating reader.");
                                                return Ok(());
                                            }
                                        }

                                        // Valid frame received: reset exponential backoff
                                        backoff.reset();
                                    } else if let Ok(raw) = serde_json::from_str::<RawJetstreamTimeOnly>(&text) {
                                        if raw.time_us > 0 {
                                            stats.update_slice_cursor(slice_idx, raw.time_us);
                                            backoff.reset();
                                        }
                                    }
                                }
                                Message::Ping(data) => {
                                    trace!(slice_idx = slice_idx, "Received WebSocket Ping, replying with Pong.");
                                    let _ = ws_stream.send(Message::Pong(data)).await;
                                }
                                Message::Pong(_) => {
                                    trace!(slice_idx = slice_idx, "Received WebSocket Pong.");
                                }
                                Message::Close(close_frame) => {
                                    stats.reconnect_count.fetch_add(1, Ordering::Relaxed);
                                    warn!(slice_idx = slice_idx, "Jetstream server sent Close frame: {close_frame:?}. Reconnecting.");
                                    break;
                                }
                                Message::Binary(bin) => {
                                    stats.bytes_received.fetch_add(bin.len() as u64, Ordering::Relaxed);
                                }
                                Message::Frame(_) => {}
                            }
                        }
                        Some(Err(err)) => {
                            stats.reconnect_count.fetch_add(1, Ordering::Relaxed);
                            warn!(slice_idx = slice_idx, "WebSocket stream error: {err}. Reconnecting.");
                            break;
                        }
                        None => {
                            stats.reconnect_count.fetch_add(1, Ordering::Relaxed);
                            warn!(slice_idx = slice_idx, "WebSocket stream closed by remote host. Reconnecting.");
                            break;
                        }
                    }
                }
            }
        }

        if immediate_failover_reconnect {
            backoff.reset();
            continue;
        }

        // Connection dropped or closed, sleep backoff duration before retrying
        let delay = backoff.next_backoff();
        tokio::select! {
            () = cancel.cancelled() => break,
            () = tokio::time::sleep(delay) => {}
        }
    }

    Ok(())
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used, clippy::panic, missing_docs)]
mod tests {
    use super::*;
    use crate::types::BLUESKY_EPOCH_SECS;

    #[test]
    fn test_has_nsfw_self_label_detection_matrix() {
        // No labels object -> safe.
        let clean = serde_json::json!({ "text": "hello world" });
        assert!(!has_nsfw_self_label(&clean));

        // Empty values -> safe.
        let empty = serde_json::json!({ "labels": { "values": [] } });
        assert!(!has_nsfw_self_label(&empty));

        // Object-form NSFW self-label.
        let porn_obj = serde_json::json!({
            "labels": { "values": [ { "val": "porn" } ] }
        });
        assert!(has_nsfw_self_label(&porn_obj));

        // Bare-string form NSFW self-label, mixed case + whitespace.
        let nudity_str = serde_json::json!({
            "labels": { "values": [ "  Nudity  " ] }
        });
        assert!(has_nsfw_self_label(&nudity_str));

        // Non-NSFW label only -> safe.
        let spoiler = serde_json::json!({
            "labels": { "values": [ { "val": "spoiler" } ] }
        });
        assert!(!has_nsfw_self_label(&spoiler));

        // One NSFW label among benign labels -> NSFW.
        let mixed = serde_json::json!({
            "labels": { "values": [ { "val": "spoiler" }, { "val": "sexual" } ] }
        });
        assert!(has_nsfw_self_label(&mixed));
    }

    #[test]
    fn test_ingester_config_builder() {
        let config = IngesterConfig::new("ws://127.0.0.1:8080/sub")
            .with_collections(vec![CompactString::new("app.bsky.feed.like")])
            .with_initial_cursor(Some(1_700_000_000_000_000))
            .with_channel_capacity(10_000)
            .with_backoff(Duration::from_millis(200), Duration::from_secs(10))
            .with_inactivity_timeout(Duration::from_secs(45))
            .with_ping_interval(Some(Duration::from_secs(15)));

        assert_eq!(config.jetstream_url, "ws://127.0.0.1:8080/sub");
        assert_eq!(config.wanted_collections.len(), 1);
        assert_eq!(config.initial_cursor, Some(1_700_000_000_000_000));
        assert_eq!(config.channel_capacity, 10_000);
        assert_eq!(config.initial_backoff, Duration::from_millis(200));
        assert_eq!(config.max_backoff, Duration::from_secs(10));
        assert_eq!(config.inactivity_timeout, Duration::from_secs(45));
        assert_eq!(config.ping_interval, Some(Duration::from_secs(15)));
    }

    #[test]
    fn test_url_construction_variations() {
        let cols = vec![
            CompactString::new("app.bsky.feed.like"),
            CompactString::new("app.bsky.feed.post"),
        ];

        // 1. Plain base URL
        let url1 = build_subscription_url("wss://jetstream.example.com/subscribe", &cols, None);
        assert_eq!(
            url1,
            "wss://jetstream.example.com/subscribe?wantedCollections=app.bsky.feed.like&wantedCollections=app.bsky.feed.post"
        );

        // 2. Base URL with cursor
        let url2 = build_subscription_url(
            "wss://jetstream.example.com/subscribe",
            &cols,
            Some(1_700_000_000_123_456),
        );
        assert_eq!(
            url2,
            "wss://jetstream.example.com/subscribe?wantedCollections=app.bsky.feed.like&wantedCollections=app.bsky.feed.post&cursor=1700000000123456"
        );

        // 3. Base URL with existing query param
        let url3 = build_subscription_url(
            "wss://jetstream.example.com/subscribe?compress=true",
            &cols,
            Some(1_700_000_000_123_456),
        );
        assert!(url3.starts_with("wss://jetstream.example.com/subscribe?compress=true&"));
        assert!(url3.contains("wantedCollections=app.bsky.feed.like"));
        assert!(url3.contains("cursor=1700000000123456"));

        // 4. Cursor = 0 should be omitted
        let url4 = build_subscription_url("wss://jetstream.example.com/subscribe", &cols, Some(0));
        assert!(!url4.contains("cursor="));
    }

    #[test]
    fn test_parse_like_frame() {
        let json = r#"{
            "did": "did:plc:alice",
            "time_us": 1700000000123456,
            "kind": "commit",
            "commit": {
                "collection": "app.bsky.feed.like",
                "rkey": "3k123",
                "operation": "create",
                "record": {
                    "$type": "app.bsky.feed.like",
                    "subject": { "uri": "at://did:plc:bob/app.bsky.feed.post/post1" }
                }
            }
        }"#;

        let (events, time_us) = parse_jetstream_frame(json).unwrap();
        assert_eq!(time_us, 1_700_000_000_123_456);
        assert_eq!(events.len(), 1);
        match &events[0] {
            JetstreamEvent::Interaction {
                user_did,
                post_uri,
                signal,
                timestamp_secs,
            } => {
                assert_eq!(user_did, "did:plc:alice");
                assert_eq!(post_uri, "at://did:plc:bob/app.bsky.feed.post/post1");
                assert_eq!(*signal, SignalType::Like);
                assert_eq!(*timestamp_secs, 1_700_000_000);
            }
            _ => panic!("Expected Interaction variant"),
        }
    }

    #[test]
    fn test_parse_repost_frame() {
        let json = r#"{
            "did": "did:plc:carol",
            "time_us": 1700000000500000,
            "kind": "commit",
            "commit": {
                "collection": "app.bsky.feed.repost",
                "rkey": "3k456",
                "operation": "create",
                "record": {
                    "$type": "app.bsky.feed.repost",
                    "subject": { "uri": "at://did:plc:dan/app.bsky.feed.post/post2" }
                }
            }
        }"#;

        let (events, time_us) = parse_jetstream_frame(json).unwrap();
        assert_eq!(time_us, 1_700_000_000_500_000);
        assert_eq!(events.len(), 1);
        match &events[0] {
            JetstreamEvent::Interaction {
                user_did,
                post_uri,
                signal,
                timestamp_secs,
            } => {
                assert_eq!(user_did, "did:plc:carol");
                assert_eq!(post_uri, "at://did:plc:dan/app.bsky.feed.post/post2");
                assert_eq!(*signal, SignalType::Repost);
                assert_eq!(*timestamp_secs, 1_700_000_000);
            }
            _ => panic!("Expected Repost variant"),
        }
    }

    #[test]
    fn test_parse_post_frame_with_reply_and_quote() {
        let json = r#"{
            "did": "did:plc:author",
            "time_us": 1700000000000000,
            "kind": "commit",
            "commit": {
                "collection": "app.bsky.feed.post",
                "rkey": "3kpost789",
                "operation": "create",
                "record": {
                    "$type": "app.bsky.feed.post",
                    "text": "Check this out!",
                    "reply": {
                        "root": { "uri": "at://did:plc:root/app.bsky.feed.post/root1" },
                        "parent": { "uri": "at://did:plc:parent/app.bsky.feed.post/parent1" }
                    },
                    "embed": {
                        "$type": "app.bsky.embed.record",
                        "record": { "uri": "at://did:plc:quoted/app.bsky.feed.post/quote1" }
                    }
                }
            }
        }"#;

        let (events, _) = parse_jetstream_frame(json).unwrap();
        assert_eq!(events.len(), 2);

        // 1. PostMeta
        match &events[0] {
            JetstreamEvent::PostMeta {
                post_uri,
                author_did,
                root_uri,
                parent_uri,
                created_at_secs,
                is_nsfw,
            } => {
                assert_eq!(post_uri, "at://did:plc:author/app.bsky.feed.post/3kpost789");
                assert_eq!(author_did, "did:plc:author");
                assert_eq!(
                    root_uri.as_deref(),
                    Some("at://did:plc:root/app.bsky.feed.post/root1")
                );
                assert_eq!(
                    parent_uri.as_deref(),
                    Some("at://did:plc:parent/app.bsky.feed.post/parent1")
                );
                assert_eq!(*created_at_secs, 1_700_000_000);
                assert!(!is_nsfw);
            }
            _ => panic!("Expected PostMeta variant"),
        }

        // 2. Quote Interaction
        match &events[1] {
            JetstreamEvent::Interaction {
                user_did,
                post_uri,
                signal,
                timestamp_secs,
            } => {
                assert_eq!(user_did, "did:plc:author");
                assert_eq!(post_uri, "at://did:plc:quoted/app.bsky.feed.post/quote1");
                assert_eq!(*signal, SignalType::Quote);
                assert_eq!(*timestamp_secs, 1_700_000_000);
            }
            _ => panic!("Expected Quote Interaction"),
        }
    }

    #[test]
    fn test_parse_follow_frame() {
        let json = r#"{
            "did": "did:plc:follower",
            "time_us": 1700000000000000,
            "kind": "commit",
            "commit": {
                "collection": "app.bsky.graph.follow",
                "rkey": "3kfollow123",
                "operation": "create",
                "record": {
                    "$type": "app.bsky.graph.follow",
                    "subject": "did:plc:followed"
                }
            }
        }"#;

        let (events, _) = parse_jetstream_frame(json).unwrap();
        assert_eq!(events.len(), 1);
        match &events[0] {
            JetstreamEvent::Follow {
                follower_did,
                subject_did,
            } => {
                assert_eq!(follower_did, "did:plc:follower");
                assert_eq!(subject_did, "did:plc:followed");
            }
            _ => panic!("Expected Follow variant"),
        }
    }

    #[test]
    fn test_parse_delete_frame() {
        let json = r#"{
            "did": "did:plc:user",
            "time_us": 1700000000000000,
            "kind": "commit",
            "commit": {
                "collection": "app.bsky.feed.like",
                "rkey": "3kdelete",
                "operation": "delete"
            }
        }"#;

        let (events, _) = parse_jetstream_frame(json).unwrap();
        assert_eq!(events.len(), 1);
        match &events[0] {
            JetstreamEvent::Delete {
                did,
                collection,
                rkey,
            } => {
                assert_eq!(did, "did:plc:user");
                assert_eq!(collection, "app.bsky.feed.like");
                assert_eq!(rkey, "3kdelete");
            }
            _ => panic!("Expected Delete variant"),
        }
    }

    #[test]
    fn test_parse_malformed_or_irrelevant_frames() {
        assert!(parse_jetstream_frame("invalid json").is_none());
        assert!(parse_jetstream_frame("{}").is_none());
        assert!(parse_jetstream_frame(r#"{"kind":"identity","did":"did:plc:foo"}"#).is_none());
        assert!(parse_jetstream_frame(
            r#"{"kind":"commit","did":"did:plc:foo","commit":{"collection":"app.bsky.custom.unknown","operation":"create"}}"#
        ).is_none());
    }

    #[test]
    fn test_backoff_manager_exponential_growth_and_reset() {
        let mut backoff = BackoffManager::new(Duration::from_millis(500), Duration::from_secs(30));

        let b1 = backoff.next_backoff();
        assert!((400..=600).contains(&b1.as_millis()));
        assert_eq!(backoff.consecutive_failures(), 1);

        let b2 = backoff.next_backoff();
        assert!((800..=1200).contains(&b2.as_millis()));
        assert_eq!(backoff.consecutive_failures(), 2);

        // Advance several times to hit 30s cap
        for _ in 0..10 {
            backoff.next_backoff();
        }
        let b_cap = backoff.next_backoff();
        assert!((24_000..=36_000).contains(&b_cap.as_millis()));

        backoff.reset();
        assert_eq!(backoff.consecutive_failures(), 0);
        let b_reset = backoff.next_backoff();
        assert!((400..=600).contains(&b_reset.as_millis()));
    }

    #[test]
    fn test_cursor_tracker_monotonicity() {
        let tracker = CursorTracker::new(Some(100));
        assert_eq!(tracker.get(), Some(100));

        tracker.update(200);
        assert_eq!(tracker.get(), Some(200));

        tracker.update(150); // Out of order should not regress
        assert_eq!(tracker.get(), Some(200));

        tracker.update(300);
        assert_eq!(tracker.get(), Some(300));
    }

    #[test]
    fn test_apply_events_to_graph() {
        let interner = StringInterner::new();
        let graph = GraphStore::new();
        let now = BLUESKY_EPOCH_SECS + 5000;

        // 1. Like
        let like_event = JetstreamEvent::Interaction {
            user_did: CompactString::new("did:plc:alice"),
            post_uri: CompactString::new("at://did:plc:bob/app.bsky.feed.post/1"),
            signal: SignalType::Like,
            timestamp_secs: now,
        };
        apply_event_to_graph(&like_event, &interner, &graph);

        let uid = interner.lookup_id("did:plc:alice").unwrap();
        let pid = interner
            .lookup_id("at://did:plc:bob/app.bsky.feed.post/1")
            .unwrap();

        assert_eq!(graph.get_user_interactions(uid).len(), 1);
        assert_eq!(graph.get_post_interactions(pid).len(), 1);

        // 2. Follow
        let follow_event = JetstreamEvent::Follow {
            follower_did: CompactString::new("did:plc:alice"),
            subject_did: CompactString::new("did:plc:bob"),
        };
        apply_event_to_graph(&follow_event, &interner, &graph);
        let bob_id = interner.lookup_id("did:plc:bob").unwrap();
        assert_eq!(graph.get_user_follows(uid), vec![bob_id]);

        // 3. PostMeta
        let post_event = JetstreamEvent::PostMeta {
            post_uri: CompactString::new("at://did:plc:alice/app.bsky.feed.post/2"),
            author_did: CompactString::new("did:plc:alice"),
            root_uri: None,
            parent_uri: None,
            created_at_secs: now,
            is_nsfw: false,
        };
        apply_event_to_graph(&post_event, &interner, &graph);
        let p2_id = interner
            .lookup_id("at://did:plc:alice/app.bsky.feed.post/2")
            .unwrap();
        assert!(graph.get_post_meta(p2_id).unwrap().is_root());

        // 4. Delete like (blind delete with record rkey preserves graph integrity)
        let delete_like = JetstreamEvent::Delete {
            did: CompactString::new("did:plc:alice"),
            collection: CompactString::new("app.bsky.feed.like"),
            rkey: CompactString::new("3k123"),
        };
        apply_event_to_graph(&delete_like, &interner, &graph);
        // User interaction is safely retained rather than corrupted by arbitrary edge deletion
        assert_eq!(graph.get_user_interactions(uid).len(), 1);
    }

    struct TestMockJetstreamServer {
        addr: std::net::SocketAddr,
        event_tx: mpsc::Sender<String>,
        shutdown_tx: tokio::sync::watch::Sender<bool>,
    }

    impl TestMockJetstreamServer {
        async fn start() -> Self {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let addr = listener.local_addr().unwrap();
            let (event_tx, event_rx) = mpsc::channel::<String>(100);
            let (shutdown_tx, mut shutdown_rx) = tokio::sync::watch::channel(false);
            let shared_rx = Arc::new(tokio::sync::Mutex::new(event_rx));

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
                                tokio::spawn(async move {
                                    if let Ok(mut ws) = tokio_tungstenite::accept_async(stream).await {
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
                event_tx,
                shutdown_tx,
            }
        }

        fn ws_url(&self) -> String {
            format!("ws://{}", self.addr)
        }

        async fn send_like(&self, user_did: &str, post_uri: &str, time_us: u64) {
            let payload = serde_json::json!({
                "did": user_did,
                "time_us": time_us,
                "kind": "commit",
                "commit": {
                    "collection": "app.bsky.feed.like",
                    "rkey": "3k12345",
                    "operation": "create",
                    "record": {
                        "$type": "app.bsky.feed.like",
                        "subject": {
                            "uri": post_uri,
                            "cid": "bafyreih3..."
                        },
                        "createdAt": "2026-08-21T18:00:00Z"
                    }
                }
            });
            let _ = self.event_tx.send(payload.to_string()).await;
        }

        async fn send_repost(&self, user_did: &str, post_uri: &str, time_us: u64) {
            let payload = serde_json::json!({
                "did": user_did,
                "time_us": time_us,
                "kind": "commit",
                "commit": {
                    "collection": "app.bsky.feed.repost",
                    "rkey": "3krepost123",
                    "operation": "create",
                    "record": {
                        "$type": "app.bsky.feed.repost",
                        "subject": {
                            "uri": post_uri,
                            "cid": "bafyreirepost..."
                        },
                        "createdAt": "2026-08-21T18:00:00Z"
                    }
                }
            });
            let _ = self.event_tx.send(payload.to_string()).await;
        }

        async fn send_post(&self, author_did: &str, rkey: &str, time_us: u64) {
            let payload = serde_json::json!({
                "did": author_did,
                "time_us": time_us,
                "kind": "commit",
                "commit": {
                    "collection": "app.bsky.feed.post",
                    "rkey": rkey,
                    "operation": "create",
                    "record": {
                        "$type": "app.bsky.feed.post",
                        "text": "Hello bluesky firehose parallel slicing!",
                        "createdAt": "2026-08-21T18:00:00Z"
                    }
                }
            });
            let _ = self.event_tx.send(payload.to_string()).await;
        }

        async fn send_follow(&self, follower_did: &str, subject_did: &str, time_us: u64) {
            let payload = serde_json::json!({
                "did": follower_did,
                "time_us": time_us,
                "kind": "commit",
                "commit": {
                    "collection": "app.bsky.graph.follow",
                    "rkey": "3kfollow123",
                    "operation": "create",
                    "record": {
                        "$type": "app.bsky.graph.follow",
                        "subject": subject_did,
                        "createdAt": "2026-08-21T18:00:00Z"
                    }
                }
            });
            let _ = self.event_tx.send(payload.to_string()).await;
        }

        fn shutdown(&self) {
            let _ = self.shutdown_tx.send(true);
        }
    }

    #[tokio::test]
    async fn test_ingester_pipeline_mock_server_flow() {
        let server = TestMockJetstreamServer::start().await;
        let interner = Arc::new(StringInterner::new());
        let graph = Arc::new(GraphStore::new());

        let config = IngesterConfig::new(server.ws_url())
            .with_channel_capacity(100)
            .with_inactivity_timeout(Duration::from_secs(10));

        let ingester = JetstreamIngester::new(config, Arc::clone(&interner), Arc::clone(&graph));
        let cancel = CancellationToken::new();

        let mut join_set = JoinSet::new();
        ingester.start_pipeline(&mut join_set, cancel.clone());

        // Send a like event
        tokio::time::sleep(Duration::from_millis(50)).await;
        server
            .send_like(
                "did:plc:stream_user",
                "at://did:plc:author/app.bsky.feed.post/stream_post",
                1_700_000_000_000_000,
            )
            .await;

        tokio::time::sleep(Duration::from_millis(100)).await;
        cancel.cancel();

        while let Some(res) = join_set.join_next().await {
            assert!(res.unwrap().is_ok());
        }

        let uid = interner.lookup_id("did:plc:stream_user");
        assert!(uid.is_some());
        let interactions = graph.get_user_interactions(uid.unwrap());
        assert_eq!(interactions.len(), 1);

        let stats = ingester.stats_snapshot();
        assert!(stats.events_received >= 1);
        assert!(stats.events_processed >= 1);
        assert_eq!(stats.latest_cursor_us, 1_700_000_000_000_000);

        server.shutdown();
    }

    #[tokio::test]
    async fn test_parallel_multi_stream_slicing_with_mock_endpoints() {
        let server0 = TestMockJetstreamServer::start().await; // like
        let server1 = TestMockJetstreamServer::start().await; // repost
        let server2 = TestMockJetstreamServer::start().await; // post
        let server3 = TestMockJetstreamServer::start().await; // follow

        let interner = Arc::new(StringInterner::new());
        let graph = Arc::new(GraphStore::new());

        let endpoints = vec![
            CompactString::new(server0.ws_url()),
            CompactString::new(server1.ws_url()),
            CompactString::new(server2.ws_url()),
            CompactString::new(server3.ws_url()),
        ];

        let config = IngesterConfig::default()
            .with_endpoints(endpoints)
            .with_parallel_slicing(true)
            .with_initial_cursor(Some(1_700_000_000_000_000))
            .with_channel_capacity(100)
            .with_inactivity_timeout(Duration::from_secs(10));

        let ingester = JetstreamIngester::new(config, Arc::clone(&interner), Arc::clone(&graph));
        let cancel = CancellationToken::new();

        let mut join_set = JoinSet::new();
        ingester.start_pipeline(&mut join_set, cancel.clone());

        tokio::time::sleep(Duration::from_millis(50)).await;

        // Send an event from each dedicated collection endpoint
        server0
            .send_like(
                "did:plc:alice",
                "at://did:plc:target/app.bsky.feed.post/p1",
                1_700_000_000_100_000,
            )
            .await;
        server1
            .send_repost(
                "did:plc:bob",
                "at://did:plc:target/app.bsky.feed.post/p2",
                1_700_000_000_150_000,
            )
            .await;
        server2
            .send_post("did:plc:charlie", "p3", 1_700_000_000_120_000)
            .await;
        server3
            .send_follow("did:plc:dan", "did:plc:elena", 1_700_000_000_110_000)
            .await;

        tokio::time::sleep(Duration::from_millis(150)).await;
        cancel.cancel();

        while let Some(res) = join_set.join_next().await {
            assert!(res.unwrap().is_ok());
        }

        // Verify all 4 types of events were processed into graph
        let alice_id = interner.lookup_id("did:plc:alice").unwrap();
        let bob_id = interner.lookup_id("did:plc:bob").unwrap();
        let charlie_id = interner.lookup_id("did:plc:charlie").unwrap();
        let dan_id = interner.lookup_id("did:plc:dan").unwrap();
        let elena_id = interner.lookup_id("did:plc:elena").unwrap();

        assert_eq!(graph.get_user_interactions(alice_id).len(), 1);
        assert_eq!(graph.get_user_interactions(bob_id).len(), 1);
        let p3_id = interner
            .lookup_id("at://did:plc:charlie/app.bsky.feed.post/p3")
            .unwrap();
        assert_eq!(graph.get_post_meta(p3_id).unwrap().author_id, charlie_id);
        assert_eq!(graph.get_user_follows(dan_id), vec![elena_id]);

        let stats = ingester.stats_snapshot();
        assert_eq!(stats.active_slices, 4);
        assert!(stats.events_received >= 4);
        assert!(stats.events_processed >= 4);
        // Unified low watermark should be min across all 4 slices (1_700_000_000_100_000)
        assert_eq!(stats.latest_cursor_us, 1_700_000_000_100_000);

        server0.shutdown();
        server1.shutdown();
        server2.shutdown();
        server3.shutdown();
    }

    #[test]
    fn test_multi_stream_cursor_tracker_watermarking() {
        let tracker = CursorTracker::new(Some(1000));
        tracker.set_slice_count(4);

        assert_eq!(tracker.get(), Some(1000));

        // Advance slice 0 to 1100 -> min across all 4 is still 1000
        tracker.update_slice(0, 1100);
        assert_eq!(tracker.get(), Some(1000));
        assert_eq!(tracker.get_slice(0), 1100);

        // Advance slice 1 to 1080 -> min is still 1000
        tracker.update_slice(1, 1080);
        assert_eq!(tracker.get(), Some(1000));

        // Advance slice 2 to 1050 -> min is still 1000
        tracker.update_slice(2, 1050);
        assert_eq!(tracker.get(), Some(1000));

        // Advance slice 3 to 1040 -> min across 0..4 is now 1040!
        tracker.update_slice(3, 1040);
        assert_eq!(tracker.get(), Some(1040));

        // Out of order update on slice 3 (1020) should not regress
        tracker.update_slice(3, 1020);
        assert_eq!(tracker.get(), Some(1040));

        // Advance slice 3 to 1090 -> min is now 1050 (slice 2)
        tracker.update_slice(3, 1090);
        assert_eq!(tracker.get(), Some(1050));
    }

    #[test]
    fn test_multi_stream_stats_low_watermark() {
        let stats = IngestionStats::new(Some(5000));
        stats.set_slice_count(3);

        assert_eq!(stats.latest_cursor_us.load(Ordering::Relaxed), 5000);

        stats.update_slice_cursor(0, 6000);
        assert_eq!(stats.latest_cursor_us.load(Ordering::Relaxed), 5000);

        stats.update_slice_cursor(1, 5500);
        assert_eq!(stats.latest_cursor_us.load(Ordering::Relaxed), 5000);

        stats.update_slice_cursor(2, 5200);
        assert_eq!(stats.latest_cursor_us.load(Ordering::Relaxed), 5200);

        stats.update_slice_cursor(2, 5800);
        assert_eq!(stats.latest_cursor_us.load(Ordering::Relaxed), 5500);
    }

    #[test]
    fn test_normalize_endpoint_variations() {
        assert_eq!(
            normalize_jetstream_endpoint("jetstream1.us-east.bsky.network"),
            "wss://jetstream1.us-east.bsky.network/subscribe"
        );
        assert_eq!(
            normalize_jetstream_endpoint("wss://custom.jetstream.io/subscribe"),
            "wss://custom.jetstream.io/subscribe"
        );
        assert_eq!(
            normalize_jetstream_endpoint("ws://127.0.0.1:8080/events"),
            "ws://127.0.0.1:8080/events"
        );
    }

    #[test]
    fn test_is_event_matching_collections_filter() {
        let like_event = JetstreamEvent::Interaction {
            user_did: CompactString::new("did:plc:a"),
            post_uri: CompactString::new("at://did:plc:b/app.bsky.feed.post/1"),
            signal: SignalType::Like,
            timestamp_secs: 1000,
        };
        let repost_event = JetstreamEvent::Interaction {
            user_did: CompactString::new("did:plc:a"),
            post_uri: CompactString::new("at://did:plc:b/app.bsky.feed.post/1"),
            signal: SignalType::Repost,
            timestamp_secs: 1000,
        };
        let follow_event = JetstreamEvent::Follow {
            follower_did: CompactString::new("did:plc:a"),
            subject_did: CompactString::new("did:plc:b"),
        };

        let like_only = vec![CompactString::new("app.bsky.feed.like")];
        let follow_only = vec![CompactString::new("app.bsky.graph.follow")];

        assert!(is_event_matching_collections(&like_event, &like_only));
        assert!(!is_event_matching_collections(&repost_event, &like_only));
        assert!(is_event_matching_collections(&follow_event, &follow_only));
        assert!(!is_event_matching_collections(&like_event, &follow_only));
    }

    #[test]
    fn test_ingestion_tracker_backfill_progress_and_eta() {
        let start_us = 1_700_000_000_000_000;
        let stats = Arc::new(IngestionStats::new(Some(start_us)));
        let tracker = IngestionTracker::new(Arc::clone(&stats));

        // Overwrite target cursor to start_us + 10_000_000_000 (10,000s in future of start)
        let target_us = start_us + 10_000_000_000;
        stats
            .backfill_target_cursor_us
            .store(target_us, Ordering::Relaxed);

        // At start (latest == start) -> progress 0%
        let info = tracker.get_velocity_info();
        assert_eq!(info.initial_cursor_us, Some(start_us));
        assert_eq!(info.target_cursor_us, Some(target_us));
        assert!(info.backfill_progress_percent < 0.1);

        // Advance cursor halfway (5,000s)
        stats
            .latest_cursor_us
            .store(start_us + 5_000_000_000, Ordering::Relaxed);
        let info2 = tracker.get_velocity_info();
        assert!((info2.backfill_progress_percent - 50.0).abs() < 1.0);

        // Advance cursor to target (10,000s)
        stats.latest_cursor_us.store(target_us, Ordering::Relaxed);
        let info3 = tracker.get_velocity_info();
        assert!((info3.backfill_progress_percent - 100.0).abs() < 0.1);
        assert!(info3.is_live);
    }

    #[test]
    fn test_classify_post_record_and_delete_post_lifecycle() {
        let interner = StringInterner::new();
        let graph = GraphStore::new();

        // 1. Parse a post commit frame with non-keyword TID rkey and Rust/Linux text + hashtag
        let frame = serde_json::json!({
            "did": "did:plc:z72i7hdynmk6r22z27h6tvur",
            "time_us": 1_710_000_000_000_000u64,
            "kind": "commit",
            "commit": {
                "operation": "create",
                "collection": "app.bsky.feed.post",
                "rkey": "3k2yihcrp6f2c",
                "record": {
                    "$type": "app.bsky.feed.post",
                    "text": "Writing a zero-copy async Rust kernel driver on Linux today",
                    "tags": ["rustlang", "systems"],
                    "createdAt": "2024-03-09T16:00:00Z"
                }
            }
        })
        .to_string();

        let (events, _) = parse_jetstream_frame(&frame).unwrap();
        assert_eq!(events.len(), 1);
        for ev in &events {
            apply_event_to_graph(ev, &interner, &graph);
        }

        let post_uri = "at://did:plc:z72i7hdynmk6r22z27h6tvur/app.bsky.feed.post/3k2yihcrp6f2c";
        let pid = interner.lookup_id(post_uri).unwrap();
        assert_eq!(graph.get_post_topic(pid), Some(TopicCategory::Tech));

        // 2. Interaction on an older post without a prior PostMeta event synthesizes PostMeta
        //    from the AT-URI author DID and base32-sortable TID timestamp.
        let orphan_uri = "at://did:plc:orphan_author/app.bsky.feed.post/3k2yihcrp6f2c";
        let like_ev = JetstreamEvent::Interaction {
            user_did: CompactString::new("did:plc:liker"),
            post_uri: CompactString::new(orphan_uri),
            signal: SignalType::Like,
            timestamp_secs: 1_710_000_500,
        };
        apply_event_to_graph(&like_ev, &interner, &graph);

        let orphan_pid = interner.lookup_id(orphan_uri).unwrap();
        let orphan_aid = interner.lookup_id("did:plc:orphan_author").unwrap();
        let synth_meta = graph.get_post_meta(orphan_pid).unwrap();
        assert_eq!(synth_meta.author_id, orphan_aid);
        assert!(synth_meta.created_at >= BLUESKY_EPOCH_SECS);

        // 3. Delete the first post via Jetstream delete commit
        let del_frame = serde_json::json!({
            "did": "did:plc:z72i7hdynmk6r22z27h6tvur",
            "time_us": 1_710_000_600_000_000u64,
            "kind": "commit",
            "commit": {
                "operation": "delete",
                "collection": "app.bsky.feed.post",
                "rkey": "3k2yihcrp6f2c"
            }
        })
        .to_string();
        let (del_events, _) = parse_jetstream_frame(&del_frame).unwrap();
        for ev in &del_events {
            apply_event_to_graph(ev, &interner, &graph);
        }
        assert!(graph.get_post_meta(pid).is_none());
        assert!(graph.get_post_topic(pid).is_none());
    }

    #[test]
    fn test_ignore_likes_on_non_post_collections_and_default_wants_blocks() {
        let cfg = IngesterConfig::default();
        assert!(cfg
            .wanted_collections
            .contains(&CompactString::new("app.bsky.graph.block")));

        let feedgen_like = serde_json::json!({
            "did": "did:plc:liker",
            "time_us": 1_710_000_000_000_000u64,
            "kind": "commit",
            "commit": {
                "operation": "create",
                "collection": "app.bsky.feed.like",
                "rkey": "3k2yihcrp6f2c",
                "record": {
                    "$type": "app.bsky.feed.like",
                    "subject": {
                        "uri": "at://did:plc:creator/app.bsky.feed.generator/my-feed",
                        "cid": "bafyreig..."
                    }
                }
            }
        })
        .to_string();
        assert!(
            parse_jetstream_frame(&feedgen_like).is_none(),
            "likes on feed generators must not be ingested as post interactions"
        );
    }
}
