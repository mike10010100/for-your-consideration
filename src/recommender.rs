#![forbid(unsafe_code)]

//! Algorithmic recommendation engine for AT Protocol / Bluesky custom feeds.
//!
//! Implements:
//! - 3-tier cold-start hierarchy:
//!   - **Tier 1**: 3-step random walk graph traversal for active users ($\ge 10$ interactions).
//!   - **Tier 2**: 2-step follow-graph traversal for new users ($< 10$ interactions + follows).
//!   - **Tier 3**: Curated 6-hour high-velocity sliding pool for cold start / unauthenticated users.
//! - Cascading fallback between tiers when higher tiers yield empty candidate pools.
//! - Multi-factor candidate scoring:
//!   - Exponential half-life time decay ($W(e) = W_{\text{signal}} \cdot e^{-\Delta t / \tau}$).
//!   - RoaringBitmap-accelerated Cosine taste similarity.
//!   - Continuous social proof quality curve ($S(N)$) and multi-curator consensus boost ($\text{ConsensusBoost}(k)$).
//! - Anti-fatigue filtering:
//!   - Seen / liked / interacted deduplication via user's `RoaringBitmap`.
//!   - Self-authored post exclusion.
//!   - Conversation thread / reply tree dampening (maximum 1 post per conversation root).
//!   - Author diversity constraint (maximum 2 posts per author per page).
//! - Serendipity exploration: 85/15 $\epsilon$-greedy blending with user-controllable dials.
//! - Deterministic, resilient cursor pagination and optional structured explainability traces.

use std::collections::VecDeque;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

use ahash::{AHashMap, AHashSet};
use compact_str::CompactString;
use parking_lot::RwLock;
use roaring::RoaringBitmap;

use crate::error::Result;
use crate::graph::{
    calculate_bayesian_confidence, calculate_consensus_boost, calculate_social_proof_factor,
    calculate_time_decay, GraphStore, DEFAULT_BAYESIAN_BETA, MIN_SHARED_OVERLAP,
};
use crate::interner::StringInterner;
use crate::types::{
    ClientInteractionSummary, CompactEdge, FeedInteractionItem, FeedPreviewItem,
    FeedPreviewResponse, FeedRecommendation, GraphProofChain, PostMeta, ProofChainStep,
    RecommendationDials, RecommendationSource, ScoreBreakdown, ScoredPost, SharedPostInfo,
    SignalType, TasteTwinItem, TasteTwinsResponse, TopicCategory, BLUESKY_EPOCH_SECS,
    DEFAULT_PAGE_LIMIT, NUM_TOPIC_CATEGORIES, TOPIC_CATEGORIES,
};

/// Number of parallel lock shards for impression memory.
pub const IMPRESSION_SHARDS: usize = 64;

/// Default maximum number of served post impressions tracked per user.
pub const DEFAULT_MAX_IMPRESSIONS_PER_USER: usize = 1_000;

/// Minimum score multiplier floor for immediately viewed posts (15% of original score).
pub const FATIGUE_MIN_FLOOR: f32 = 0.15;

/// Backward-compatibility alias for previous 30m window constant.
pub const HARD_SUPPRESSION_WINDOW_SECS: u64 = 30 * 60;

/// Soft fatigue window: posts served within the last 6 hours (21,600s) receive smooth exponential damping.
pub const FATIGUE_WINDOW_SECS: u64 = 6 * 3600;

/// Age window (7 days, matching default retention) within which synthesized (unverified)
/// [`PostMeta`] entries fail closed when `include_replies == false`.
///
/// Posts created within the active ingestion window are expected to have authoritative
/// `app.bsky.feed.post` metadata; if only a synthesized placeholder exists (for example,
/// because `app.bsky.feed.post` lagged behind `app.bsky.feed.like`), root-only feeds
/// exclude the post until authoritative metadata arrives.
pub const SYNTHESIZED_REPLY_FAIL_CLOSED_WINDOW_SECS: u64 = 7 * 86_400;

/// Returns `true` if a candidate post with `meta` must be excluded under the viewer's
/// reply and NSFW filter dials at `now_secs`.
///
/// - When `!dials.include_replies`: excludes confirmed replies and synthesized (unverified)
///   posts created within [`SYNTHESIZED_REPLY_FAIL_CLOSED_WINDOW_SECS`].
/// - When `dials.no_nsfw`: excludes confirmed NSFW posts and any synthesized (unverified)
///   post unconditionally so adult-content filtering always fails closed.
#[inline]
#[must_use]
pub const fn should_exclude_by_post_meta(
    meta: &PostMeta,
    dials: &RecommendationDials,
    now_secs: u64,
) -> bool {
    if !dials.include_replies {
        if meta.is_reply() {
            return true;
        }
        if meta.is_synthesized
            && now_secs.saturating_sub(meta.created_at) <= SYNTHESIZED_REPLY_FAIL_CLOSED_WINDOW_SECS
        {
            return true;
        }
    }
    dials.no_nsfw && (meta.is_nsfw() || meta.is_synthesized)
}

/// Characteristic time constant (tau) for soft fatigue exponential recovery: 2 hours (7,200s).
pub const FATIGUE_TAU_SECS: f32 = 2.0 * 3600.0;

/// Maximum number of distinct seed interaction posts explored during Tier 1 and taste-twin
/// walks to prevent combinatorial fanout.
pub const MAX_SEED_POSTS: usize = 100;

/// Number of most-recent distinct seed posts always included before evenly striding historical
/// interactions.
pub const RECENT_SEED_POSTS: usize = 40;

/// Maximum number of reverse interaction edges sliced per post during collaborative filtering walks.
pub const MAX_POST_EDGES: usize = 500;

/// Minimum per-seed reverse-edge budget when distributing [`MAX_CO_INTERACTOR_SCAN`] across seed
/// posts.
pub const MIN_POST_EDGES_PER_SEED: usize = 150;

/// Maximum number of recent interaction edges expanded per co-interactor during Tier 1 walks.
///
/// Bounds fan-out from very high-activity accounts whose full history can otherwise dominate a
/// single query.
pub const MAX_CO_INTERACTOR_EDGES: usize = 2_000;

/// Maximum number of distinct candidate posts materialized (scored) per recommendation/preview query.
///
/// Caps the post-candidate materialization stage, which otherwise grows with the combined histories
/// of up to [`MAX_CO_INTERACTORS`] neighbors.
pub const MAX_CANDIDATE_EVALS: usize = 10_000;

/// Maximum number of distinct co-interactor candidates examined in the Tier 1 taste-similarity step.
///
/// The co-interactor scan intersects the viewer's like-bitmap against each neighbor's bitmap; cost
/// grows with the number of neighbors *and* with viewer like-count (bitmap container count). Capping
/// the number of neighbors examined bounds this quadratic term. Seeds and post edges are already
/// bounded, so this is a consistent deterministic sampling bound.
pub const MAX_CO_INTERACTOR_SCAN: usize = 5_000;

/// Maximum number of top co-interactor neighbors retained by Bayesian taste similarity.
pub const MAX_CO_INTERACTORS: usize = 100;

/// Maximum number of single-curator (`k == 1`) posts surfaced per taste twin before deferring
/// additional posts from that twin behind other curators.
pub const MAX_SINGLE_CURATOR_POSTS_PER_TWIN: usize = 2;

/// Minimum fraction of the strongest unseen or recovering-fatigued candidate score required for
/// an unseen post to anchor the unseen-first ceiling against fatigued posts.
pub const UNSEEN_CEILING_QUALITY_FLOOR_RATIO: f32 = 0.15;

/// Minimum fatigue multiplier (~25 minutes of recovery) at which a fatigued post begins anchoring
/// the unseen-ceiling quality floor against low-score tail exhaustion.
pub const UNSEEN_CEILING_RECOVERING_MULT_THRESHOLD: f32 = 0.30;

/// Minimum fraction of `max_fatigued` required for an unseen candidate to trigger the unseen-first
/// ceiling against freshly-seen posts.
///
/// Prevents near-zero tail noise from crushing strong fatigued posts while still allowing normal
/// strong-twin unseen posts to unpin freshly-seen viral posts.
pub const UNSEEN_CEILING_FRESH_FATIGUED_FLOOR_RATIO: f32 = 0.02;

/// Grace period (`48h`) during which post age applies no staleness dampening (`1.0x`).
pub const POST_AGE_GRACE_SECS: u64 = 48 * 3600;

/// Exponential decay time constant (`48h`) for post-age staleness after [`POST_AGE_GRACE_SECS`].
pub const POST_AGE_DECAY_TAU_SECS: f32 = 48.0 * 3600.0;

/// Asymptotic floor factor for post-age staleness dampening so old resurfaced posts retain positive
/// finite scores.
pub const POST_AGE_MIN_FACTOR: f32 = 0.02;

/// Minimum requested feed limit required to record impressions and cache pagination sessions so
/// client poll probes (`limit=1..2`) do not burn top unseen posts or overwrite active pages.
pub const MIN_IMPRESSION_RECORD_LIMIT: usize = 3;

/// Lease window (`24h`) during which a viewer whose client sends `app.bsky.feed.sendInteractions`
/// relies on real viewport `interactionSeen` events instead of eager `getFeedSkeleton` recording.
pub const CLIENT_INTERACTION_LEASE_SECS: u64 = 24 * 3600;

/// Deduplication window (`15s`) for duplicate `interactionSeen` events on the same `(viewer, post)`
/// so repeated client batch flushes do not artificially compound fatigue count.
pub const CLIENT_SEEN_DEDUP_WINDOW_SECS: u64 = 15;

/// Maximum number of top Page-1 posts eagerly recorded for clients that do not send
/// `app.bsky.feed.sendInteractions` (protects below-the-fold unseen posts from Home-click burn).
pub const FALLBACK_PAGE1_IMPRESSION_CAP: usize = 12;

/// Cooldown window (`60s`) between fallback eager Page-1 impression recordings for clients that
/// do not send `app.bsky.feed.sendInteractions` (debounces rapid repeated Home clicks).
pub const FALLBACK_PAGE1_COOLDOWN_SECS: u64 = 60;

/// Maximum number of interaction items processed per `app.bsky.feed.sendInteractions` request.
pub const MAX_SEND_INTERACTIONS_BATCH: usize = 200;

/// Compounded impression count applied on explicit `app.bsky.feed.defs#requestLess` feedback
/// (`0.15^8 ≈ 2.56e-7` immediate damping).
pub const REQUEST_LESS_IMPRESSION_COUNT: u32 = 8;

/// Maximum client interaction lease / fallback cooldown entries retained per shard.
pub const MAX_CLIENT_LEASES_PER_SHARD: usize = 4_096;

/// Returns the last `n` elements of `slice`, or the whole slice when it is shorter than `n`.
#[inline]
#[must_use]
pub(crate) fn tail_bounded<T>(slice: &[T], n: usize) -> &[T] {
    if slice.len() > n {
        &slice[slice.len() - n..]
    } else {
        slice
    }
}

/// Selects up to `max_seeds` distinct `(post_id, signal)` seeds from a chronological `edges` slice.
///
/// Walks `edges` newest-to-oldest to deduplicate repeat signals on the same post (keeping the most
/// recent signal), retains up to `recent_count` newest distinct posts, and evenly strides any
/// remaining capacity across older history so taste-twin discovery spans both recent and long-term
/// preferences.
#[must_use]
pub(crate) fn select_seed_posts(
    edges: &[CompactEdge],
    max_seeds: usize,
    recent_count: usize,
) -> Vec<(u32, SignalType)> {
    if max_seeds == 0 || edges.is_empty() {
        return Vec::new();
    }

    let mut seen = AHashSet::new();
    let mut unique = Vec::new();
    for edge in edges.iter().rev() {
        let pid = edge.target();
        if seen.insert(pid) {
            unique.push((pid, edge.signal()));
        }
    }

    if unique.len() <= max_seeds {
        return unique;
    }

    let recent_n = recent_count.min(max_seeds);
    let stride_n = max_seeds - recent_n;
    let mut selected = Vec::with_capacity(max_seeds);
    selected.extend_from_slice(&unique[..recent_n]);

    if stride_n > 0 {
        let rest = &unique[recent_n..];
        for i in 0..stride_n {
            let idx = (i * rest.len()) / stride_n;
            selected.push(rest[idx]);
        }
    }

    selected
}

/// Computes the per-seed reverse-edge budget from `MAX_CO_INTERACTOR_SCAN / seed_count`,
/// clamped to `[MIN_POST_EDGES_PER_SEED, MAX_POST_EDGES]`.
#[inline]
#[must_use]
pub(crate) const fn per_seed_post_edge_limit(seed_count: usize) -> usize {
    let denom = if seed_count == 0 { 1 } else { seed_count };
    let budget = MAX_CO_INTERACTOR_SCAN / denom;
    if budget < MIN_POST_EDGES_PER_SEED {
        MIN_POST_EDGES_PER_SEED
    } else if budget > MAX_POST_EDGES {
        MAX_POST_EDGES
    } else {
        budget
    }
}

/// Computes a smooth post-age staleness multiplier so old resurfaced posts decay even when a twin
/// recently reposts them.
///
/// Posts within [`POST_AGE_GRACE_SECS`] (48 hours) receive `1.0`, then decay exponentially with
/// `tau =` [`POST_AGE_DECAY_TAU_SECS`] (48 hours) toward [`POST_AGE_MIN_FACTOR`] (`0.02`).
#[inline]
#[must_use]
pub fn calculate_post_age_staleness(created_at_secs: u64, now_secs: u64) -> f32 {
    let age_secs = now_secs.saturating_sub(created_at_secs);
    if age_secs <= POST_AGE_GRACE_SECS {
        1.0
    } else {
        let excess = (age_secs - POST_AGE_GRACE_SECS) as f32;
        (1.0 - POST_AGE_MIN_FACTOR).mul_add(
            (-excess / POST_AGE_DECAY_TAU_SECS).exp(),
            POST_AGE_MIN_FACTOR,
        )
    }
}

/// Computes the ceiling scale factor that keeps fatigued candidates cleanly below qualified unseen
/// candidates.
///
/// The quality floor is anchored to:
/// `max(max_unseen * 0.15, max_recovering_fatigued * 0.15, max_fatigued * 0.02)`.
///
/// This guarantees all three properties simultaneously:
/// - Normal unseen posts from strong twins unpin a freshly-seen mega-viral post (`mult = 0.15`).
/// - Low-score unseen tail posts cannot crush recovering fatigued consensus posts (`mult >= 0.30`)
///   even after all strong unseen consensus posts have been exhausted.
/// - Near-zero tail noise (`< 2%` of `max_fatigued`) never crushes strong freshly-fatigued posts.
fn compute_unseen_ceiling_scale<T>(items: &[T], inspect: impl Fn(usize, &T) -> (f32, f32)) -> f32 {
    let mut max_unseen: f32 = 0.0;
    let mut max_fatigued: f32 = 0.0;
    let mut max_recovering_fatigued: f32 = 0.0;

    for (idx, item) in items.iter().enumerate() {
        let (score, mult) = inspect(idx, item);
        if mult >= 1.0 {
            if score > max_unseen {
                max_unseen = score;
            }
        } else {
            if score > max_fatigued {
                max_fatigued = score;
            }
            if mult >= UNSEEN_CEILING_RECOVERING_MULT_THRESHOLD && score > max_recovering_fatigued {
                max_recovering_fatigued = score;
            }
        }
    }

    if max_unseen <= 0.0 || max_fatigued <= 0.0 {
        return 1.0;
    }

    let quality_floor = (max_unseen * UNSEEN_CEILING_QUALITY_FLOOR_RATIO)
        .max(max_recovering_fatigued * UNSEEN_CEILING_QUALITY_FLOOR_RATIO)
        .max(max_fatigued * UNSEEN_CEILING_FRESH_FATIGUED_FLOOR_RATIO);
    let mut min_qualified_unseen: Option<f32> = None;
    for (idx, item) in items.iter().enumerate() {
        let (score, mult) = inspect(idx, item);
        if mult >= 1.0 && score > 0.0 && score >= quality_floor {
            min_qualified_unseen = Some(min_qualified_unseen.map_or(score, |m| m.min(score)));
        }
    }

    match min_qualified_unseen {
        Some(anchor) if max_fatigued >= anchor * 0.95 => (anchor * 0.95) / max_fatigued,
        _ => 1.0,
    }
}

/// Enforces max 2 posts per author while deferring 3rd+ single-curator (`k == 1`) picks from the
/// same taste twin behind other curators' candidates and backfilling them round-robin across
/// deferred twins so no prolific reposter can clump consecutive posts in the tail.
fn apply_author_and_curator_diversity<T>(
    candidates: Vec<T>,
    author_of: impl Fn(&T) -> u32,
    single_curator_twin_of: impl Fn(&T) -> Option<u32>,
) -> Vec<T> {
    let mut author_counts: AHashMap<u32, usize> = AHashMap::new();
    let mut single_curator_counts: AHashMap<u32, usize> = AHashMap::new();
    let mut diverse = Vec::with_capacity(candidates.len());
    let mut deferred_queues: Vec<VecDeque<T>> = Vec::new();
    let mut deferred_twin_idx: AHashMap<u32, usize> = AHashMap::new();

    for cand in candidates {
        let author_id = author_of(&cand);
        if author_counts.get(&author_id).copied().unwrap_or(0) >= 2 {
            continue;
        }
        if let Some(twin_id) = single_curator_twin_of(&cand) {
            let curator_count = single_curator_counts.get(&twin_id).copied().unwrap_or(0);
            if curator_count >= MAX_SINGLE_CURATOR_POSTS_PER_TWIN {
                let q_idx = *deferred_twin_idx.entry(twin_id).or_insert_with(|| {
                    let idx = deferred_queues.len();
                    deferred_queues.push(VecDeque::new());
                    idx
                });
                deferred_queues[q_idx].push_back(cand);
                continue;
            }
            single_curator_counts.insert(twin_id, curator_count + 1);
        }
        *author_counts.entry(author_id).or_insert(0) += 1;
        diverse.push(cand);
    }

    let mut active_queues: VecDeque<VecDeque<T>> = deferred_queues.into_iter().collect();
    while let Some(mut queue) = active_queues.pop_front() {
        while let Some(cand) = queue.pop_front() {
            let author_id = author_of(&cand);
            let count = author_counts.entry(author_id).or_insert(0);
            if *count < 2 {
                *count += 1;
                diverse.push(cand);
                break;
            }
        }
        if !queue.is_empty() {
            active_queues.push_back(queue);
        }
    }

    diverse
}

/// An individual post impression record with its served timestamp.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ImpressionEntry {
    /// Interned 32-bit post ID.
    pub post_id: u32,
    /// Unix timestamp in seconds when the post was served to the viewer.
    pub served_at_secs: u64,
}

/// Bounded sliding impression history for a single viewer.
#[derive(Debug, Clone)]
pub struct ViewerImpressionHistory {
    /// `RoaringBitmap` for ultrafast $O(1)$ set containment test.
    pub post_ids: RoaringBitmap,
    /// Map from `post_id` to the most recent served timestamp.
    pub timestamps: AHashMap<u32, u64>,
    /// Map from `post_id` to the number of impressions within the active fatigue window.
    pub counts: AHashMap<u32, u32>,
    /// Sliding FIFO queue for bounded capacity eviction.
    pub queue: VecDeque<ImpressionEntry>,
    /// Maximum capacity of impressions before oldest entries are evicted.
    pub max_capacity: usize,
}

impl Default for ViewerImpressionHistory {
    fn default() -> Self {
        Self::new(DEFAULT_MAX_IMPRESSIONS_PER_USER)
    }
}

impl ViewerImpressionHistory {
    /// Creates a new impression history with the specified maximum capacity.
    #[must_use]
    pub fn new(max_capacity: usize) -> Self {
        let initial_cap = max_capacity.min(128);
        Self {
            post_ids: RoaringBitmap::new(),
            timestamps: AHashMap::with_capacity(initial_cap),
            counts: AHashMap::with_capacity(initial_cap),
            queue: VecDeque::with_capacity(initial_cap),
            max_capacity,
        }
    }

    /// Records an impression for a given post ID at the specified unix timestamp.
    pub fn record_impression(&mut self, post_id: u32, timestamp_secs: u64) {
        let next_count = if let Some(&prev_ts) = self.timestamps.get(&post_id) {
            if timestamp_secs.abs_diff(prev_ts) < FATIGUE_WINDOW_SECS {
                self.counts
                    .get(&post_id)
                    .copied()
                    .unwrap_or(1)
                    .saturating_add(1)
                    .min(8)
            } else {
                1
            }
        } else {
            1
        };
        self.post_ids.insert(post_id);
        self.timestamps.insert(post_id, timestamp_secs);
        self.counts.insert(post_id, next_count);
        self.queue.push_back(ImpressionEntry {
            post_id,
            served_at_secs: timestamp_secs,
        });

        // Bounded capacity eviction
        while self.queue.len() > self.max_capacity {
            if let Some(oldest) = self.queue.pop_front() {
                if let Some(&latest_ts) = self.timestamps.get(&oldest.post_id) {
                    if latest_ts <= oldest.served_at_secs {
                        self.timestamps.remove(&oldest.post_id);
                        self.post_ids.remove(oldest.post_id);
                        self.counts.remove(&oldest.post_id);
                    }
                }
            }
        }
    }

    /// Records a viewport impression unless an impression for the exact same `post_id` was already
    /// recorded within `dedup_window_secs` (returns `true` if recorded, `false` if deduplicated).
    pub fn record_impression_with_dedup(
        &mut self,
        post_id: u32,
        timestamp_secs: u64,
        dedup_window_secs: u64,
    ) -> bool {
        if dedup_window_secs > 0 {
            if let Some(&prev_ts) = self.timestamps.get(&post_id) {
                if timestamp_secs >= prev_ts
                    && timestamp_secs.saturating_sub(prev_ts) < dedup_window_secs
                {
                    return false;
                }
            }
        }
        self.record_impression(post_id, timestamp_secs);
        true
    }

    /// Applies maximum fatigue suppression (`REQUEST_LESS_IMPRESSION_COUNT`) for explicit
    /// `app.bsky.feed.defs#requestLess` viewer feedback.
    pub fn record_request_less(&mut self, post_id: u32, timestamp_secs: u64) {
        self.post_ids.insert(post_id);
        self.timestamps.insert(post_id, timestamp_secs);
        self.counts.insert(post_id, REQUEST_LESS_IMPRESSION_COUNT);
        self.queue.push_back(ImpressionEntry {
            post_id,
            served_at_secs: timestamp_secs,
        });

        while self.queue.len() > self.max_capacity {
            if let Some(oldest) = self.queue.pop_front() {
                if let Some(&latest_ts) = self.timestamps.get(&oldest.post_id) {
                    if latest_ts <= oldest.served_at_secs {
                        self.timestamps.remove(&oldest.post_id);
                        self.post_ids.remove(oldest.post_id);
                        self.counts.remove(&oldest.post_id);
                    }
                }
            }
        }
    }

    /// Returns the timestamp when the post was served, if present.
    #[must_use]
    pub fn get_served_timestamp(&self, post_id: u32) -> Option<u64> {
        if !self.post_ids.contains(post_id) {
            return None;
        }
        self.timestamps.get(&post_id).copied()
    }

    /// Returns the number of impressions recorded for a post within the active fatigue window.
    #[must_use]
    pub fn get_impression_count(&self, post_id: u32) -> u32 {
        if !self.post_ids.contains(post_id) {
            return 0;
        }
        self.counts.get(&post_id).copied().unwrap_or(1)
    }

    /// Checks if a post ID exists in this impression history.
    #[must_use]
    pub fn contains(&self, post_id: u32) -> bool {
        self.post_ids.contains(post_id)
    }

    /// Returns the number of distinct post IDs tracked.
    #[must_use]
    pub fn len(&self) -> usize {
        self.post_ids.len() as usize
    }

    /// Returns true if no impressions are recorded.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.post_ids.is_empty()
    }

    /// Prunes entries served before the given cutoff timestamp.
    pub fn prune_older_than(&mut self, cutoff_secs: u64) {
        while let Some(front) = self.queue.front() {
            if front.served_at_secs < cutoff_secs {
                if let Some(oldest) = self.queue.pop_front() {
                    if let Some(&latest_ts) = self.timestamps.get(&oldest.post_id) {
                        if latest_ts <= oldest.served_at_secs {
                            self.timestamps.remove(&oldest.post_id);
                            self.post_ids.remove(oldest.post_id);
                            self.counts.remove(&oldest.post_id);
                        }
                    }
                }
            } else {
                break;
            }
        }
    }

    /// Remaps all post IDs in this viewer's impression history according to `id_map`,
    /// dropping any post IDs not present in `id_map`.
    pub fn compact(&mut self, id_map: &AHashMap<u32, u32>) {
        let mut new_post_ids = RoaringBitmap::new();
        let mut new_timestamps = AHashMap::with_capacity(self.timestamps.len());
        let mut new_counts = AHashMap::with_capacity(self.counts.len());
        let mut new_queue = VecDeque::with_capacity(self.queue.len());

        for entry in self.queue.drain(..) {
            if let Some(&new_pid) = id_map.get(&entry.post_id) {
                new_queue.push_back(ImpressionEntry {
                    post_id: new_pid,
                    served_at_secs: entry.served_at_secs,
                });
                new_post_ids.insert(new_pid);
                if let Some(&ts) = self.timestamps.get(&entry.post_id) {
                    new_timestamps.insert(new_pid, ts);
                }
                if let Some(&cnt) = self.counts.get(&entry.post_id) {
                    new_counts.insert(new_pid, cnt);
                }
            }
        }

        new_timestamps.shrink_to_fit();
        new_counts.shrink_to_fit();
        new_queue.shrink_to_fit();
        self.post_ids = new_post_ids;
        self.timestamps = new_timestamps;
        self.counts = new_counts;
        self.queue = new_queue;
    }
}

/// TTL for cached per-viewer pagination sessions (5 minutes).
pub const PAGINATION_SESSION_TTL_SECS: u64 = 300;

/// Maximum number of cached pagination sessions retained per shard.
pub const MAX_PAGINATION_SESSIONS_PER_SHARD: usize = 128;

/// Computes a deterministic 64-bit fingerprint of [`RecommendationDials`] (excluding `cursor` and `limit`)
/// so subsequent cursor pages with identical algorithmic dials slice from the same ranked session.
#[must_use]
fn dials_fingerprint(dials: &RecommendationDials) -> u64 {
    use std::hash::{Hash, Hasher};
    let mut hasher = ahash::AHasher::default();
    dials.half_life_secs.to_bits().hash(&mut hasher);
    dials.explore_ratio.to_bits().hash(&mut hasher);
    dials.explain.hash(&mut hasher);
    dials.include_replies.hash(&mut hasher);
    dials.no_nsfw.hash(&mut hasher);
    dials.min_likes.hash(&mut hasher);
    dials.topic_weights.art.to_bits().hash(&mut hasher);
    dials.topic_weights.tech.to_bits().hash(&mut hasher);
    dials.topic_weights.science.to_bits().hash(&mut hasher);
    dials.topic_weights.news.to_bits().hash(&mut hasher);
    dials.topic_weights.culture.to_bits().hash(&mut hasher);
    hasher.finish()
}

/// Cached first-page recommendation ranking for a viewer so subsequent cursor pages (`cursor = Some(...)`)
/// do not skip posts after Page 1 impressions trigger the Unseen-First Ceiling.
#[derive(Debug, Clone)]
struct CachedFeedSession {
    posts: Vec<ScoredPost>,
    dials_hash: u64,
    created_at_secs: u64,
    has_page_impressions: bool,
}

/// Single lock shard storing impression histories for a subset of viewers.
#[derive(Debug, Default)]
struct ImpressionShard {
    viewers: AHashMap<u32, ViewerImpressionHistory>,
    pagination_sessions: AHashMap<u32, CachedFeedSession>,
    /// Tracks the latest unix timestamp when a viewer's client reported real interactions via
    /// `app.bsky.feed.sendInteractions` (activating viewport-driven impression mode).
    client_interaction_leases: AHashMap<u32, u64>,
    /// Tracks the latest unix timestamp when fallback Page-1 eager impressions were recorded
    /// for a viewer whose client has not sent `sendInteractions` (debounces rapid Home clicks).
    fallback_page1_last_recorded: AHashMap<u32, u64>,
}

/// Snapshot serialization tuple format for [`ImpressionStore::restore_from_snapshot`].
pub type ImpressionSnapshotRecords = Vec<(u32, Vec<(u32, u64, u32)>)>;

/// 64-shard partitioned in-memory sliding LRU impression cache.
#[derive(Debug)]
pub struct ImpressionStore {
    shards: [RwLock<ImpressionShard>; IMPRESSION_SHARDS],
    max_impressions_per_user: usize,
    client_interactions_received: AtomicU64,
    client_seen_recorded: AtomicU64,
    client_request_less_recorded: AtomicU64,
}

impl Default for ImpressionStore {
    fn default() -> Self {
        Self::new(DEFAULT_MAX_IMPRESSIONS_PER_USER)
    }
}

impl ImpressionStore {
    /// Creates a new 64-shard impression store with bounded per-user capacity.
    #[must_use]
    pub fn new(max_impressions_per_user: usize) -> Self {
        Self {
            shards: std::array::from_fn(|_| RwLock::new(ImpressionShard::default())),
            max_impressions_per_user,
            client_interactions_received: AtomicU64::new(0),
            client_seen_recorded: AtomicU64::new(0),
            client_request_less_recorded: AtomicU64::new(0),
        }
    }

    /// Inserts or updates a bounded per-shard timestamp table, evicting the oldest entry if full.
    fn upsert_bounded_timestamp(map: &mut AHashMap<u32, u64>, key: u32, ts: u64, cap: usize) {
        if !map.contains_key(&key) && map.len() >= cap {
            if let Some(victim) = map.iter().min_by_key(|&(_, &v)| v).map(|(&k, _)| k) {
                map.remove(&victim);
            }
        }
        map.insert(key, ts);
    }

    /// Shard index calculation based on viewer ID.
    #[inline]
    const fn shard_index(viewer_id: u32) -> usize {
        (viewer_id as usize) % IMPRESSION_SHARDS
    }

    /// Records served post impressions for a viewer at the given timestamp.
    pub fn record_impressions(&self, viewer_id: u32, post_ids: &[u32], timestamp_secs: u64) {
        if post_ids.is_empty() {
            return;
        }
        let shard_idx = Self::shard_index(viewer_id);
        let mut guard = self.shards[shard_idx].write();
        let max_cap = self.max_impressions_per_user;
        let history = guard
            .viewers
            .entry(viewer_id)
            .or_insert_with(|| ViewerImpressionHistory::new(max_cap));

        for &pid in post_ids {
            history.record_impression(pid, timestamp_secs);
        }
        if let Some(session) = guard.pagination_sessions.get_mut(&viewer_id) {
            session.has_page_impressions = true;
        }
    }

    /// Marks the viewer's cached Page-1 pagination session as served so subsequent cursor pages
    /// slice stably even when viewport-driven `sendInteractions` defers eager impression recording.
    pub fn mark_pagination_session_served(&self, viewer_id: u32) {
        let shard_idx = Self::shard_index(viewer_id);
        let mut guard = self.shards[shard_idx].write();
        if let Some(session) = guard.pagination_sessions.get_mut(&viewer_id) {
            session.has_page_impressions = true;
        }
    }

    /// Refreshes the viewer's active client-interaction lease timestamp (`sendInteractions` heartbeat).
    pub fn record_client_interaction_heartbeat(&self, viewer_id: u32, now_secs: u64) {
        let shard_idx = Self::shard_index(viewer_id);
        let mut guard = self.shards[shard_idx].write();
        Self::upsert_bounded_timestamp(
            &mut guard.client_interaction_leases,
            viewer_id,
            now_secs,
            MAX_CLIENT_LEASES_PER_SHARD,
        );
    }

    /// Returns `true` if the viewer's client has reported interactions via
    /// `app.bsky.feed.sendInteractions` within [`CLIENT_INTERACTION_LEASE_SECS`].
    #[must_use]
    pub fn has_active_client_interactions(&self, viewer_id: u32, now_secs: u64) -> bool {
        let shard_idx = Self::shard_index(viewer_id);
        let guard = self.shards[shard_idx].read();
        guard
            .client_interaction_leases
            .get(&viewer_id)
            .is_some_and(|&last_ts| {
                now_secs.saturating_sub(last_ts) <= CLIENT_INTERACTION_LEASE_SECS
            })
    }

    /// Records client-reported viewport/engagement seen impressions with short-window deduplication.
    ///
    /// Call [`ImpressionStore::record_client_interaction_heartbeat`] separately when an
    /// `app.bsky.feed.defs#interactionSeen` event confirms the client actively reports viewport views.
    ///
    /// Returns the number of newly recorded (non-deduplicated) impressions.
    pub fn record_client_seen(&self, viewer_id: u32, post_ids: &[u32], now_secs: u64) -> usize {
        if post_ids.is_empty() {
            return 0;
        }
        let shard_idx = Self::shard_index(viewer_id);
        let mut guard = self.shards[shard_idx].write();
        let max_cap = self.max_impressions_per_user;
        let history = guard
            .viewers
            .entry(viewer_id)
            .or_insert_with(|| ViewerImpressionHistory::new(max_cap));
        let mut recorded = 0usize;
        for &pid in post_ids {
            if history.record_impression_with_dedup(pid, now_secs, CLIENT_SEEN_DEDUP_WINDOW_SECS) {
                recorded += 1;
            }
        }
        if recorded > 0 {
            if let Some(session) = guard.pagination_sessions.get_mut(&viewer_id) {
                session.has_page_impressions = true;
            }
            self.client_seen_recorded
                .fetch_add(recorded as u64, Ordering::Relaxed);
        }
        recorded
    }

    /// Applies strong suppression (`REQUEST_LESS_IMPRESSION_COUNT`) for posts explicitly flagged
    /// with `app.bsky.feed.defs#requestLess`.
    ///
    /// Does not unilaterally activate the viewport-tracking lease so third-party clients that only
    /// support "Show less like this" retain fallback seen tracking.
    ///
    /// Returns the number of suppressed posts recorded.
    pub fn record_client_request_less(
        &self,
        viewer_id: u32,
        post_ids: &[u32],
        now_secs: u64,
    ) -> usize {
        if post_ids.is_empty() {
            return 0;
        }
        let shard_idx = Self::shard_index(viewer_id);
        let mut guard = self.shards[shard_idx].write();
        let max_cap = self.max_impressions_per_user;
        let history = guard
            .viewers
            .entry(viewer_id)
            .or_insert_with(|| ViewerImpressionHistory::new(max_cap));
        for &pid in post_ids {
            history.record_request_less(pid, now_secs);
        }
        self.client_request_less_recorded
            .fetch_add(post_ids.len() as u64, Ordering::Relaxed);
        post_ids.len()
    }

    /// Records served impressions from `getFeedSkeleton` using hybrid client-aware logic:
    ///
    /// - If the viewer has an active `sendInteractions` lease, skips eager recording (letting real
    ///   client viewport `interactionSeen` events drive impressions) while marking the Page-1
    ///   pagination session served so scrolling to Page 2 remains stable.
    /// - Otherwise (non-interaction clients or before first `sendInteractions` flush):
    ///   - On Page 1 (`is_page1 == true`): debounces repeat refreshes within
    ///     [`FALLBACK_PAGE1_COOLDOWN_SECS`] (`60s`) and caps recorded posts to the top
    ///     [`FALLBACK_PAGE1_IMPRESSION_CAP`] (`12`) above-the-fold items so rapid Home-button
    ///     clicking cannot burn deep into the candidate pool.
    ///   - On paginated pages (`is_page1 == false`): records the full served page.
    ///
    /// Returns the number of impressions actually recorded.
    pub fn record_served_impressions(
        &self,
        viewer_id: u32,
        post_ids: &[u32],
        is_page1: bool,
        now_secs: u64,
    ) -> usize {
        let shard_idx = Self::shard_index(viewer_id);
        let mut guard = self.shards[shard_idx].write();

        // Viewport-driven clients report real seen items via `app.bsky.feed.sendInteractions`.
        if guard
            .client_interaction_leases
            .get(&viewer_id)
            .is_some_and(|&last_ts| {
                now_secs.saturating_sub(last_ts) <= CLIENT_INTERACTION_LEASE_SECS
            })
        {
            if is_page1 {
                if let Some(session) = guard.pagination_sessions.get_mut(&viewer_id) {
                    session.has_page_impressions = true;
                }
            }
            return 0;
        }

        if post_ids.is_empty() {
            return 0;
        }

        let to_record: &[u32] = if is_page1 {
            if let Some(&last_ts) = guard.fallback_page1_last_recorded.get(&viewer_id) {
                if now_secs >= last_ts
                    && now_secs.saturating_sub(last_ts) < FALLBACK_PAGE1_COOLDOWN_SECS
                {
                    if let Some(session) = guard.pagination_sessions.get_mut(&viewer_id) {
                        session.has_page_impressions = true;
                    }
                    return 0;
                }
            }
            Self::upsert_bounded_timestamp(
                &mut guard.fallback_page1_last_recorded,
                viewer_id,
                now_secs,
                MAX_CLIENT_LEASES_PER_SHARD,
            );
            &post_ids[..post_ids.len().min(FALLBACK_PAGE1_IMPRESSION_CAP)]
        } else {
            post_ids
        };

        let max_cap = self.max_impressions_per_user;
        let history = guard
            .viewers
            .entry(viewer_id)
            .or_insert_with(|| ViewerImpressionHistory::new(max_cap));
        for &pid in to_record {
            history.record_impression(pid, now_secs);
        }
        if let Some(session) = guard.pagination_sessions.get_mut(&viewer_id) {
            session.has_page_impressions = true;
        }
        to_record.len()
    }

    /// Increments the total client interaction event counter received via `sendInteractions`.
    pub fn add_client_interactions_received(&self, count: u64) {
        self.client_interactions_received
            .fetch_add(count, Ordering::Relaxed);
    }

    /// Returns the number of viewers with an active `sendInteractions` lease at `now_secs`.
    #[must_use]
    pub fn active_client_interaction_viewers(&self, now_secs: u64) -> usize {
        self.shards
            .iter()
            .map(|s| {
                s.read()
                    .client_interaction_leases
                    .values()
                    .filter(|&&ts| now_secs.saturating_sub(ts) <= CLIENT_INTERACTION_LEASE_SECS)
                    .count()
            })
            .sum()
    }

    /// Returns total client interactions received via `app.bsky.feed.sendInteractions`.
    #[must_use]
    pub fn client_interactions_received_count(&self) -> u64 {
        self.client_interactions_received.load(Ordering::Relaxed)
    }

    /// Returns total viewport/engagement seen impressions recorded via `sendInteractions`.
    #[must_use]
    pub fn client_seen_recorded_count(&self) -> u64 {
        self.client_seen_recorded.load(Ordering::Relaxed)
    }

    /// Returns total `requestLess` suppressions recorded via `sendInteractions`.
    #[must_use]
    pub fn client_request_less_recorded_count(&self) -> u64 {
        self.client_request_less_recorded.load(Ordering::Relaxed)
    }

    /// Caches the full ranked post list computed on Page 1 (`cursor = None`) for a viewer.
    pub(crate) fn cache_pagination_session(
        &self,
        viewer_id: u32,
        dials_hash: u64,
        now_secs: u64,
        posts: Vec<ScoredPost>,
    ) {
        let shard_idx = Self::shard_index(viewer_id);
        let mut guard = self.shards[shard_idx].write();
        if !guard.pagination_sessions.contains_key(&viewer_id)
            && guard.pagination_sessions.len() >= MAX_PAGINATION_SESSIONS_PER_SHARD
        {
            if let Some(victim) = guard.pagination_sessions.keys().next().copied() {
                guard.pagination_sessions.remove(&victim);
            }
        }
        guard.pagination_sessions.insert(
            viewer_id,
            CachedFeedSession {
                posts,
                dials_hash,
                created_at_secs: now_secs,
                has_page_impressions: false,
            },
        );
    }

    /// Retrieves the cached ranked post list for a viewer's active pagination session if Page 1
    /// impressions were recorded, the dial fingerprint matches, and the session is within TTL.
    #[must_use]
    pub(crate) fn get_cached_pagination_session(
        &self,
        viewer_id: u32,
        dials_hash: u64,
        now_secs: u64,
    ) -> Option<Vec<ScoredPost>> {
        let shard_idx = Self::shard_index(viewer_id);
        let guard = self.shards[shard_idx].read();
        let session = guard.pagination_sessions.get(&viewer_id)?;
        if !session.has_page_impressions || session.dials_hash != dials_hash {
            return None;
        }
        if now_secs.saturating_sub(session.created_at_secs) > PAGINATION_SESSION_TTL_SECS {
            return None;
        }
        Some(session.posts.clone())
    }

    /// Evaluates the smooth continuous fatigue penalty for a candidate post for a specific viewer.
    ///
    /// Formula:
    /// $$\text{Multiplier}(\Delta t) = \text{MIN\_FLOOR} + (1.0 - \text{MIN\_FLOOR}) \times \left(1.0 - \exp\left(-\frac{\Delta t}{\tau_{\text{fatigue}}}\right)\right)$$
    ///
    /// - Immediately upon view ($\Delta t = 0$): Multiplier is `0.15` (dampens score by 85%, pushing it down rank).
    /// - At $\Delta t = 30\text{m}$: Multiplier $\approx 0.338$.
    /// - At $\Delta t = 2\text{h}$: Multiplier $\approx 0.687$.
    /// - After $\Delta t \ge 6\text{h}$ (or if never served): Multiplier is `1.0` (fully recovered).
    #[must_use]
    pub fn evaluate_fatigue_penalty(
        &self,
        viewer_id: u32,
        post_id: u32,
        now_secs: u64,
    ) -> Option<f32> {
        let shard_idx = Self::shard_index(viewer_id);
        let guard = self.shards[shard_idx].read();
        let Some(history) = guard.viewers.get(&viewer_id) else {
            return Some(1.0);
        };
        let Some(served_ts) = history.get_served_timestamp(post_id) else {
            return Some(1.0);
        };

        let dt = now_secs.saturating_sub(served_ts);
        if dt >= FATIGUE_WINDOW_SECS {
            Some(1.0)
        } else {
            let recovery = 1.0 - (-((dt as f32) / FATIGUE_TAU_SECS)).exp();
            let multiplier = (1.0 - FATIGUE_MIN_FLOOR).mul_add(recovery, FATIGUE_MIN_FLOOR);
            Some(multiplier.clamp(FATIGUE_MIN_FLOOR, 1.0))
        }
    }

    /// Evaluates the fatigue penalty for a candidate post, compounding exponentially across
    /// repeated impressions within the active fatigue window:
    ///
    /// $$\text{Multiplier}(\Delta t, k) = \text{Multiplier}(\Delta t)^k$$
    ///
    /// where $k \in [1, 8]$ is the number of times the post has been served to the viewer
    /// within [`FATIGUE_WINDOW_SECS`]. For a single impression ($k = 1$), this is identical
    /// to [`ImpressionStore::evaluate_fatigue_penalty`].
    #[must_use]
    pub fn evaluate_compounded_fatigue_penalty(
        &self,
        viewer_id: u32,
        post_id: u32,
        now_secs: u64,
    ) -> Option<f32> {
        let shard_idx = Self::shard_index(viewer_id);
        let guard = self.shards[shard_idx].read();
        let Some(history) = guard.viewers.get(&viewer_id) else {
            return Some(1.0);
        };
        let Some(served_ts) = history.get_served_timestamp(post_id) else {
            return Some(1.0);
        };

        let dt = now_secs.saturating_sub(served_ts);
        if dt >= FATIGUE_WINDOW_SECS {
            Some(1.0)
        } else {
            let recovery = 1.0 - (-((dt as f32) / FATIGUE_TAU_SECS)).exp();
            let base_mult = (1.0 - FATIGUE_MIN_FLOOR)
                .mul_add(recovery, FATIGUE_MIN_FLOOR)
                .clamp(FATIGUE_MIN_FLOOR, 1.0);
            let count = history
                .get_impression_count(post_id)
                .clamp(1, 8)
                .cast_signed();
            Some(base_mult.powi(count))
        }
    }

    /// Checks if a post ID is in the viewer's impression history.
    #[must_use]
    pub fn contains_impression(&self, viewer_id: u32, post_id: u32) -> bool {
        let shard_idx = Self::shard_index(viewer_id);
        let guard = self.shards[shard_idx].read();
        guard
            .viewers
            .get(&viewer_id)
            .is_some_and(|h| h.contains(post_id))
    }

    /// Returns the total number of distinct impressions recorded for a viewer.
    #[must_use]
    pub fn get_viewer_impression_count(&self, viewer_id: u32) -> usize {
        let shard_idx = Self::shard_index(viewer_id);
        let guard = self.shards[shard_idx].read();
        guard
            .viewers
            .get(&viewer_id)
            .map_or(0, ViewerImpressionHistory::len)
    }

    /// Returns the number of distinct viewers with recorded impression histories across all shards.
    #[must_use]
    pub fn total_viewers(&self) -> usize {
        self.shards.iter().map(|s| s.read().viewers.len()).sum()
    }

    /// Prunes expired impressions older than 6 hours across all shards and clears empty viewers.
    pub fn prune_expired(&self, now_secs: u64) {
        let cutoff = now_secs.saturating_sub(FATIGUE_WINDOW_SECS);
        let session_cutoff = now_secs.saturating_sub(PAGINATION_SESSION_TTL_SECS);
        let lease_cutoff = now_secs.saturating_sub(CLIENT_INTERACTION_LEASE_SECS);
        let fallback_cutoff = now_secs.saturating_sub(FALLBACK_PAGE1_COOLDOWN_SECS);
        for shard in &self.shards {
            let mut guard = shard.write();
            for history in guard.viewers.values_mut() {
                history.prune_older_than(cutoff);
            }
            guard.viewers.retain(|_, history| !history.is_empty());
            guard
                .pagination_sessions
                .retain(|_, s| s.created_at_secs >= session_cutoff);
            guard
                .client_interaction_leases
                .retain(|_, &mut ts| ts >= lease_cutoff);
            guard
                .fallback_page1_last_recorded
                .retain(|_, &mut ts| ts >= fallback_cutoff);
        }
    }

    /// Clears all impression histories across all shards.
    pub fn clear(&self) {
        for shard in &self.shards {
            let mut guard = shard.write();
            guard.viewers.clear();
            guard.pagination_sessions.clear();
            guard.client_interaction_leases.clear();
            guard.fallback_page1_last_recorded.clear();
        }
    }

    /// Collects all viewer IDs and post IDs currently referenced across all impression shards.
    #[must_use]
    pub fn collect_referenced_ids(&self) -> RoaringBitmap {
        let mut ids = RoaringBitmap::new();
        for shard in &self.shards {
            let guard = shard.read();
            for (&viewer_id, history) in &guard.viewers {
                if !history.is_empty() {
                    ids.insert(viewer_id);
                    ids |= &history.post_ids;
                }
            }
            for &viewer_id in guard.client_interaction_leases.keys() {
                ids.insert(viewer_id);
            }
        }
        ids
    }

    /// Compacts and remaps all viewer IDs and post IDs across all impression shards using `id_map`.
    pub fn compact(&self, id_map: &AHashMap<u32, u32>) {
        for (s, shard) in self.shards.iter().enumerate() {
            {
                let mut guard = shard.write();
                guard.pagination_sessions.clear();
                guard.fallback_page1_last_recorded.clear();
                let old_viewers = std::mem::take(&mut guard.viewers);
                let mut new_viewers = AHashMap::with_capacity(old_viewers.len());
                for (old_uid, mut history) in old_viewers {
                    if let Some(&new_uid) = id_map.get(&old_uid) {
                        debug_assert_eq!(Self::shard_index(new_uid), s);
                        history.compact(id_map);
                        if !history.is_empty() {
                            new_viewers.insert(new_uid, history);
                        }
                    }
                }
                new_viewers.shrink_to_fit();
                guard.viewers = new_viewers;

                let old_leases = std::mem::take(&mut guard.client_interaction_leases);
                let mut new_leases = AHashMap::with_capacity(old_leases.len());
                for (old_uid, ts) in old_leases {
                    if let Some(&new_uid) = id_map.get(&old_uid) {
                        debug_assert_eq!(Self::shard_index(new_uid), s);
                        new_leases.insert(new_uid, ts);
                    }
                }
                new_leases.shrink_to_fit();
                guard.client_interaction_leases = new_leases;
            }
            std::thread::yield_now();
        }
    }

    /// Streams all non-empty viewer impression histories shard-by-shard to a writer callback.
    ///
    /// Wire layout (Section 9):
    /// - `viewer_count: u32` (LE)
    /// - For each viewer:
    ///   - `viewer_id: u32` (LE)
    ///   - `entry_count: u32` (LE)
    ///   - `entry_count` entries of `(post_id: u32, served_at_secs: u64, count: u32)` (16 bytes LE each)
    pub fn stream_impressions_to<F>(&self, write_chunk: &mut F) -> Result<u32>
    where
        F: FnMut(&[u8]) -> std::io::Result<()>,
    {
        let guards: [_; IMPRESSION_SHARDS] = std::array::from_fn(|i| self.shards[i].read());
        let mut total_viewers: u32 = 0;
        for guard in &guards {
            for history in guard.viewers.values() {
                if !history.is_empty() {
                    total_viewers = total_viewers.checked_add(1).ok_or_else(|| {
                        crate::error::FeedError::Snapshot(
                            "Impression viewer count exceeds u32::MAX".to_string(),
                        )
                    })?;
                }
            }
        }

        write_chunk(&total_viewers.to_le_bytes())?;
        let mut entry_buf = Vec::with_capacity(256 * 16);

        for guard in &guards {
            for (&viewer_id, history) in &guard.viewers {
                if history.is_empty() {
                    continue;
                }
                let mut entries: Vec<(u32, u64, u32)> = Vec::with_capacity(history.len());
                for pid in &history.post_ids {
                    if let Some(&ts) = history.timestamps.get(&pid) {
                        let cnt = history.counts.get(&pid).copied().unwrap_or(1).clamp(1, 8);
                        entries.push((pid, ts, cnt));
                    }
                }
                entries.sort_by_key(|&(_, ts, _)| ts);

                let entry_count = u32::try_from(entries.len()).map_err(|e| {
                    crate::error::FeedError::Snapshot(format!(
                        "Impression entry count exceeds u32: {e}"
                    ))
                })?;

                let mut hdr = [0u8; 8];
                hdr[0..4].copy_from_slice(&viewer_id.to_le_bytes());
                hdr[4..8].copy_from_slice(&entry_count.to_le_bytes());
                write_chunk(&hdr)?;

                entry_buf.clear();
                for (pid, ts, cnt) in entries {
                    entry_buf.extend_from_slice(&pid.to_le_bytes());
                    entry_buf.extend_from_slice(&ts.to_le_bytes());
                    entry_buf.extend_from_slice(&cnt.to_le_bytes());
                }
                if !entry_buf.is_empty() {
                    write_chunk(&entry_buf)?;
                }
            }
        }

        Ok(total_viewers)
    }

    /// Restores impression histories from snapshot records `(viewer_id, Vec<(post_id, served_at_secs, count)>)`.
    pub fn restore_from_snapshot(&self, records: ImpressionSnapshotRecords) {
        self.clear();
        let max_cap = self.max_impressions_per_user;
        for (viewer_id, mut entries) in records {
            if entries.is_empty() {
                continue;
            }
            entries.sort_by_key(|&(_, ts, _)| ts);
            if entries.len() > max_cap {
                let drop_count = entries.len() - max_cap;
                entries.drain(0..drop_count);
            }
            let mut history = ViewerImpressionHistory::new(max_cap);
            for (pid, ts, cnt) in entries {
                history.post_ids.insert(pid);
                history.timestamps.insert(pid, ts);
                history.counts.insert(pid, cnt.clamp(1, 8));
                history.queue.push_back(ImpressionEntry {
                    post_id: pid,
                    served_at_secs: ts,
                });
            }
            let shard_idx = Self::shard_index(viewer_id);
            self.shards[shard_idx]
                .write()
                .viewers
                .insert(viewer_id, history);
        }
    }

    /// Returns the estimated heap memory footprint in bytes.
    #[must_use]
    pub fn estimated_size_bytes(&self) -> usize {
        let mut total = std::mem::size_of::<Self>();
        for shard in &self.shards {
            let guard = shard.read();
            total += guard.viewers.capacity() * 48;
            for viewer in guard.viewers.values() {
                total += viewer.post_ids.serialized_size();
                total += viewer.timestamps.capacity()
                    * (std::mem::size_of::<u32>() + std::mem::size_of::<u64>() + 16);
                total += viewer.queue.capacity() * std::mem::size_of::<ImpressionEntry>();
            }
        }
        total
    }
}

/// Lightweight attribution captured during a recommendation walk.
///
/// Lets the preview path construct a proof chain without re-scanning the post's reverse edges and
/// re-intersecting bitmaps that the walk already visited (which previously dominated `explain=true`
/// latency).
#[derive(Debug, Clone, Copy)]
struct CandidateAttribution {
    /// Tier 1: strongest co-interactor (taste twin) that contributed to the candidate.
    twin_id: Option<u32>,
    /// Tier 1: Bayesian confidence (taste similarity) of the selected twin.
    twin_sim: f32,
    /// Tier 1: signal the twin applied to the candidate.
    twin_signal: SignalType,
    /// Tier 1: shared seed post that connected viewer and twin (viewer interacted with it).
    seed_post_id: Option<u32>,
    /// Tier 1: viewer's signal on the shared seed post.
    seed_signal: SignalType,
    /// Tier 2: followed account that interacted with the candidate.
    followed_id: Option<u32>,
    /// Tier 2: signal the followed account applied to the candidate.
    followed_signal: SignalType,
}

impl CandidateAttribution {
    const fn tier3() -> Self {
        Self {
            twin_id: None,
            twin_sim: 0.0,
            twin_signal: SignalType::Like,
            seed_post_id: None,
            seed_signal: SignalType::Like,
            followed_id: None,
            followed_signal: SignalType::Like,
        }
    }
}

/// Internal candidate evaluation structure used during recommendation preview scoring.
#[derive(Debug, Clone)]
struct CandidateEvaluation {
    post_id: u32,
    uri: CompactString,
    author_did: CompactString,
    author_id: u32,
    topic: TopicCategory,
    tier: String,
    curator_count: usize,
    score_breakdown: ScoreBreakdown,
    attribution: CandidateAttribution,
}

/// Aggregated Tier 1 candidate statistics collected during Step 3 co-interactor expansion.
#[derive(Debug, Clone, Copy)]
struct Tier1CandidateAcc {
    curator_count: usize,
    total_sim: f32,
    total_affinity: f32,
    latest_decay: f32,
    best_twin_id: u32,
    best_twin_sim: f32,
    best_twin_signal: SignalType,
}

/// Top co-interactors and optional seed attribution maps from Steps 1 & 2 of a Tier 1 walk.
#[derive(Debug, Default)]
struct Tier1CoInteractorDiscovery {
    top_co_interactors: Vec<(u32, f32)>,
    seed_signal_by_id: AHashMap<u32, SignalType>,
    co_interactor_seed: AHashMap<u32, u32>,
}

/// High-performance graph traversal and multi-signal recommendation engine.
#[derive(Debug, Clone)]
pub struct Recommender {
    /// Bidirectional string interner.
    pub interner: Arc<StringInterner>,
    /// In-memory multi-signal graph store.
    pub graph: Arc<GraphStore>,
    /// In-memory sliding LRU impression cache.
    pub impression_store: Arc<ImpressionStore>,
}

impl Recommender {
    /// Creates a new [`Recommender`] instance wrapping the provided interner and graph store.
    #[must_use]
    pub fn new(interner: Arc<StringInterner>, graph: Arc<GraphStore>) -> Self {
        Self {
            interner,
            graph,
            impression_store: Arc::new(ImpressionStore::default()),
        }
    }

    /// Creates a new [`Recommender`] instance with a custom impression store.
    #[must_use]
    pub const fn with_impression_store(
        interner: Arc<StringInterner>,
        graph: Arc<GraphStore>,
        impression_store: Arc<ImpressionStore>,
    ) -> Self {
        Self {
            interner,
            graph,
            impression_store,
        }
    }

    /// Returns a reference to the shared string interner.
    #[must_use]
    pub const fn interner(&self) -> &Arc<StringInterner> {
        &self.interner
    }

    /// Returns a reference to the shared graph store.
    #[must_use]
    pub const fn graph(&self) -> &Arc<GraphStore> {
        &self.graph
    }

    /// Returns a reference to the shared impression store.
    #[must_use]
    pub const fn impression_store(&self) -> &Arc<ImpressionStore> {
        &self.impression_store
    }

    /// Records served post impressions for a viewer DID.
    pub fn record_impressions(
        &self,
        viewer_did: Option<&str>,
        post_ids: &[u32],
        timestamp_secs: u64,
    ) {
        if let Some(did) = viewer_did {
            let viewer_id = self.interner.intern(did);
            self.impression_store
                .record_impressions(viewer_id, post_ids, timestamp_secs);
        }
    }

    /// Records served post impressions for a viewer DID (alias for [`Recommender::record_impressions`]).
    pub fn record_impressions_by_did(
        &self,
        viewer_did: Option<&str>,
        post_ids: &[u32],
        timestamp_secs: u64,
    ) {
        self.record_impressions(viewer_did, post_ids, timestamp_secs);
    }

    /// Records served post impressions directly for a numeric viewer ID.
    pub fn record_impressions_for_user(
        &self,
        viewer_id: u32,
        post_ids: &[u32],
        timestamp_secs: u64,
    ) {
        self.impression_store
            .record_impressions(viewer_id, post_ids, timestamp_secs);
    }

    /// Records served post impressions from `getFeedSkeleton` using hybrid client-aware logic
    /// (live `sendInteractions` lease bypass, fallback Page-1 debounce + above-the-fold cap).
    ///
    /// Returns the number of impressions actually recorded.
    #[must_use]
    pub fn record_served_impressions_by_did(
        &self,
        viewer_did: Option<&str>,
        post_ids: &[u32],
        is_page1: bool,
        now_secs: u64,
    ) -> usize {
        let Some(did) = viewer_did else {
            return 0;
        };
        let viewer_id = self.interner.intern(did);
        self.impression_store
            .record_served_impressions(viewer_id, post_ids, is_page1, now_secs)
    }

    /// Processes a batch of client-reported `app.bsky.feed.sendInteractions` events for an
    /// authenticated viewer.
    ///
    /// - Caps processing at [`MAX_SEND_INTERACTIONS_BATCH`] items per request.
    /// - Resolves post URIs strictly via [`StringInterner::lookup_id`] (never interning untrusted
    ///   URIs from request payloads).
    /// - Refreshes the viewer's viewport-tracking lease when the batch contains at least one
    ///   `app.bsky.feed.defs#interactionSeen` event.
    /// - Records seen impressions for `interactionSeen` and explicit engagement events
    ///   (`interactionLike`, `interactionRepost`, `interactionReply`, `interactionQuote`,
    ///   `interactionShare`, `clickthroughItem`) with short-window deduplication.
    /// - Applies immediate strong suppression (`REQUEST_LESS_IMPRESSION_COUNT`) for `requestLess`
    ///   after seen events so `requestLess` wins when both appear in the same batch.
    pub fn apply_client_interactions(
        &self,
        viewer_did: &str,
        interactions: &[FeedInteractionItem],
        now_secs: u64,
    ) -> ClientInteractionSummary {
        let capped = &interactions[..interactions.len().min(MAX_SEND_INTERACTIONS_BATCH)];
        if capped.is_empty() {
            return ClientInteractionSummary::default();
        }

        self.impression_store
            .add_client_interactions_received(capped.len() as u64);

        let mut has_viewport_seen = false;
        let mut seen_ids: Vec<u32> = Vec::new();
        let mut request_less_ids: Vec<u32> = Vec::new();
        let mut unknown_items = 0usize;

        for entry in capped {
            let Some(event) = entry.event.as_deref().map(str::trim) else {
                continue;
            };
            let is_viewport_seen = event == "app.bsky.feed.defs#interactionSeen";
            if is_viewport_seen {
                has_viewport_seen = true;
            }
            let is_seen_event = is_viewport_seen
                || matches!(
                    event,
                    "app.bsky.feed.defs#interactionLike"
                        | "app.bsky.feed.defs#interactionRepost"
                        | "app.bsky.feed.defs#interactionReply"
                        | "app.bsky.feed.defs#interactionQuote"
                        | "app.bsky.feed.defs#interactionShare"
                        | "app.bsky.feed.defs#clickthroughItem"
                );
            let is_request_less = event == "app.bsky.feed.defs#requestLess";

            if !is_seen_event && !is_request_less {
                continue;
            }

            let Some(item_uri) = entry
                .item
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty())
            else {
                unknown_items += 1;
                continue;
            };

            let Some(post_id) = self.interner.lookup_id(item_uri) else {
                unknown_items += 1;
                continue;
            };

            if is_request_less {
                request_less_ids.push(post_id);
            } else {
                seen_ids.push(post_id);
            }
        }

        let mut seen_recorded = 0usize;
        let mut request_less_recorded = 0usize;

        if has_viewport_seen || !seen_ids.is_empty() || !request_less_ids.is_empty() {
            let viewer_id = self.interner.intern(viewer_did);
            if has_viewport_seen {
                self.impression_store
                    .record_client_interaction_heartbeat(viewer_id, now_secs);
            }
            if !seen_ids.is_empty() {
                seen_recorded = self
                    .impression_store
                    .record_client_seen(viewer_id, &seen_ids, now_secs);
            }
            if !request_less_ids.is_empty() {
                request_less_recorded = self.impression_store.record_client_request_less(
                    viewer_id,
                    &request_less_ids,
                    now_secs,
                );
            }
        }

        ClientInteractionSummary {
            received: capped.len(),
            seen_recorded,
            request_less_recorded,
            unknown_items,
        }
    }

    /// Evaluates recommendations for a viewer DID given algorithmic dials at an explicit unix timestamp in seconds.
    ///
    /// Executes the full 4-phase recommendation pipeline:
    /// 1. Cold-start tier selection and routing with cascading fallbacks.
    /// 2. Graph traversal and candidate scoring.
    /// 3. Anti-fatigue filtering (seen/self deduplication, impression fatigue suppression/decay, thread dampening, author diversity).
    /// 4. Serendipity blending, explainability traces, and cursor pagination.
    pub fn recommend(
        &self,
        viewer_did: Option<&str>,
        dials: &RecommendationDials,
        now_secs: u64,
    ) -> Result<FeedRecommendation> {
        let viewer_id = viewer_did.and_then(|did| self.interner.lookup_id(did));
        let dials_hash = dials_fingerprint(dials);

        if let (Some(uid), Some(ref cursor_str)) = (viewer_id, &dials.cursor) {
            if !cursor_str.trim().is_empty() {
                if let Some(cached_posts) = self
                    .impression_store
                    .get_cached_pagination_session(uid, dials_hash, now_secs)
                {
                    let (page_posts, next_cursor) =
                        paginate_posts(&cached_posts, dials.limit, Some(cursor_str.as_str()));
                    return Ok(FeedRecommendation {
                        posts: page_posts,
                        cursor: next_cursor,
                    });
                }
            }
        }

        let seen_bitmap = viewer_id.and_then(|uid| self.graph.get_user_likes_bitmap(uid));

        let filter_candidate_pool = |pool: &mut Vec<ScoredPost>| {
            pool.retain(|c| {
                if dials.min_likes > 0 {
                    let interaction_count = self.graph.get_post_interaction_count(c.post_id);
                    if interaction_count < dials.min_likes as usize {
                        return false;
                    }
                }
                if let Some(meta) = self.graph.get_post_meta(c.post_id) {
                    if should_exclude_by_post_meta(&meta, dials, now_secs) {
                        return false;
                    }
                }
                if let Some(ref seen) = seen_bitmap {
                    if seen.contains(c.post_id) {
                        return false;
                    }
                }
                if let Some(uid) = viewer_id {
                    if c.author_id == uid || self.graph.is_mutually_blocked(uid, c.author_id) {
                        return false;
                    }
                }
                true
            });
        };

        let (mut candidates, source, tier1_curator_meta) = viewer_id.map_or_else(
            || {
                let mut t3_candidates = self.traverse_tier3(dials, now_secs);
                filter_candidate_pool(&mut t3_candidates);
                (
                    t3_candidates,
                    RecommendationSource::Tier3VelocityPool,
                    AHashMap::new(),
                )
            },
            |uid| {
                let user_likes = self.graph.get_user_likes_bitmap(uid);
                let likes_count = user_likes.as_ref().map_or(0, roaring::RoaringBitmap::len);

                if likes_count >= 10 {
                    // Tier 1: 3-step random walk
                    let (mut t1_candidates, curator_meta) =
                        self.traverse_tier1_with_curator_meta(uid, dials, now_secs);
                    filter_candidate_pool(&mut t1_candidates);
                    if t1_candidates.is_empty() {
                        // Cascading fallback to Tier 2
                        let mut t2_candidates = self.traverse_tier2(uid, dials, now_secs);
                        filter_candidate_pool(&mut t2_candidates);
                        if t2_candidates.is_empty() {
                            // Cascading fallback to Tier 3
                            let mut t3_candidates = self.traverse_tier3(dials, now_secs);
                            filter_candidate_pool(&mut t3_candidates);
                            (
                                t3_candidates,
                                RecommendationSource::Tier3VelocityPool,
                                AHashMap::new(),
                            )
                        } else {
                            (
                                t2_candidates,
                                RecommendationSource::Tier2FollowWalk,
                                AHashMap::new(),
                            )
                        }
                    } else {
                        (
                            t1_candidates,
                            RecommendationSource::Tier1InteractionWalk,
                            curator_meta,
                        )
                    }
                } else if likes_count > 0 || !self.graph.get_user_follows(uid).is_empty() {
                    // Tier 2: Follow-graph walk
                    let mut t2_candidates = self.traverse_tier2(uid, dials, now_secs);
                    filter_candidate_pool(&mut t2_candidates);
                    if t2_candidates.is_empty() {
                        // Cascading fallback to Tier 3
                        let mut t3_candidates = self.traverse_tier3(dials, now_secs);
                        filter_candidate_pool(&mut t3_candidates);
                        (
                            t3_candidates,
                            RecommendationSource::Tier3VelocityPool,
                            AHashMap::new(),
                        )
                    } else {
                        (
                            t2_candidates,
                            RecommendationSource::Tier2FollowWalk,
                            AHashMap::new(),
                        )
                    }
                } else {
                    // Tier 3: Cold start velocity pool
                    let mut t3_candidates = self.traverse_tier3(dials, now_secs);
                    filter_candidate_pool(&mut t3_candidates);
                    (
                        t3_candidates,
                        RecommendationSource::Tier3VelocityPool,
                        AHashMap::new(),
                    )
                }
            },
        );

        // Phase 4: Anti-Fatigue & Feed Composition Filtering
        // 1. Seen / Liked deduplication & Self-post exclusion & Root-only & Engagement Floor filtering
        filter_candidate_pool(&mut candidates);

        // 2. Impression Fatigue Filtering (Smooth Continuous Score Damping & Quality-Anchored Unseen Ceiling)
        if let Some(uid) = viewer_id {
            let mut multipliers: Vec<f32> = Vec::with_capacity(candidates.len());
            for c in &candidates {
                let mult = self
                    .impression_store
                    .evaluate_compounded_fatigue_penalty(uid, c.post_id, now_secs)
                    .unwrap_or(1.0);
                multipliers.push(mult);
            }

            let ceiling_scale = compute_unseen_ceiling_scale(&candidates, |idx, c| {
                let mult = multipliers[idx];
                (c.score * mult, mult)
            });

            for (c, mult) in candidates.iter_mut().zip(multipliers) {
                if mult < 1.0 {
                    c.score *= mult * ceiling_scale;
                }
            }

            // Re-sort candidates by score descending after score dampening
            candidates.sort_by(|a, b| {
                b.score
                    .partial_cmp(&a.score)
                    .unwrap_or(std::cmp::Ordering::Equal)
                    .then_with(|| a.post_id.cmp(&b.post_id))
            });
        }

        // 3. Thread / reply tree dampening: max 1 post per conversation root (highest score wins)
        let mut root_indices: AHashMap<u32, usize> = AHashMap::new();
        let mut thread_filtered: Vec<ScoredPost> = Vec::with_capacity(candidates.len());
        for cand in candidates {
            let meta = self.graph.get_post_meta(cand.post_id);
            let root = meta.and_then(|m| m.root_id).unwrap_or(cand.post_id);
            if let Some(&idx) = root_indices.get(&root) {
                if cand.score > thread_filtered[idx].score {
                    thread_filtered[idx] = cand;
                }
            } else {
                root_indices.insert(root, thread_filtered.len());
                thread_filtered.push(cand);
            }
        }

        if dials.explain {
            for cand in &mut thread_filtered {
                let meta = self.graph.get_post_meta(cand.post_id);
                let root = meta.and_then(|m| m.root_id).unwrap_or(cand.post_id);
                let prev_explain = cand.explain.take();
                cand.explain = Some(if let Some(prev) = prev_explain {
                    format!("{prev}, root_id={root}")
                } else {
                    format!(
                        "source={}, score={:.3}, root_id={root}",
                        cand.source.as_str(),
                        cand.score
                    )
                });
            }
        }

        // 4. Author & single-curator diversity filtering: max 2 posts per author per page, defer 3rd+ solo picks
        let diverse_posts = apply_author_and_curator_diversity(
            thread_filtered,
            |cand| cand.author_id,
            |cand| {
                tier1_curator_meta
                    .get(&cand.post_id)
                    .and_then(|&(count, twin_id)| (count == 1).then_some(twin_id))
            },
        );

        // Serendipity Exploration Blending
        let final_posts = if dials.explore_ratio > 0.0 && diverse_posts.len() > 2 {
            apply_serendipity(diverse_posts, dials.explore_ratio, source)
        } else {
            diverse_posts
        };

        if let Some(uid) = viewer_id {
            let effective_limit = if dials.limit == 0 {
                DEFAULT_PAGE_LIMIT
            } else {
                dials.limit
            };
            if effective_limit >= MIN_IMPRESSION_RECORD_LIMIT
                && dials.cursor.as_deref().is_none_or(|c| c.trim().is_empty())
            {
                self.impression_store.cache_pagination_session(
                    uid,
                    dials_hash,
                    now_secs,
                    final_posts.clone(),
                );
            }
        }

        // Cursor pagination
        let (page_posts, next_cursor) =
            paginate_posts(&final_posts, dials.limit, dials.cursor.as_deref());

        Ok(FeedRecommendation {
            posts: page_posts,
            cursor: next_cursor,
        })
    }

    /// Evaluates recommendations at the specified explicit unix timestamp.
    ///
    /// Alias for [`Recommender::recommend`].
    pub fn recommend_at(
        &self,
        viewer_did: Option<&str>,
        dials: &RecommendationDials,
        now_secs: u64,
    ) -> Result<FeedRecommendation> {
        self.recommend(viewer_did, dials, now_secs)
    }

    /// Evaluates recommendations using current system clock time.
    pub fn recommend_now(
        &self,
        viewer_did: Option<&str>,
        dials: &RecommendationDials,
    ) -> Result<FeedRecommendation> {
        let now_secs = current_time_secs();
        self.recommend(viewer_did, dials, now_secs)
    }

    /// Discovers top taste twins for a given DID or handle using `RoaringBitmap` Cosine similarity over co-interactors.
    ///
    /// Returns:
    /// - `TasteTwinsResponse` with ranked twins, shared posts, top interests, and query latency in microseconds.
    /// - If the user is unknown or has 0 interactions, returns an empty twins list gracefully.
    pub fn find_taste_twins(&self, viewer_did: &str, limit: usize) -> Result<TasteTwinsResponse> {
        let start_instant = std::time::Instant::now();
        let clean_did = viewer_did.trim().trim_start_matches('@');
        let limit = limit.clamp(1, 50);

        let Some(viewer_id) = self.interner.lookup_id(clean_did) else {
            let latency = start_instant.elapsed().as_micros() as u64;
            return Ok(TasteTwinsResponse {
                viewer_did: CompactString::new(clean_did),
                total_liked_posts: 0,
                twins: Vec::new(),
                query_latency_us: latency,
            });
        };

        let Some(viewer_bm) = self.graph.get_user_likes_bitmap(viewer_id) else {
            let latency = start_instant.elapsed().as_micros() as u64;
            return Ok(TasteTwinsResponse {
                viewer_did: self
                    .interner
                    .lookup_str(viewer_id)
                    .unwrap_or_else(|| CompactString::new(clean_did)),
                total_liked_posts: 0,
                twins: Vec::new(),
                query_latency_us: latency,
            });
        };

        let v_len = viewer_bm.len();
        if v_len == 0 {
            let latency = start_instant.elapsed().as_micros() as u64;
            return Ok(TasteTwinsResponse {
                viewer_did: self
                    .interner
                    .lookup_str(viewer_id)
                    .unwrap_or_else(|| CompactString::new(clean_did)),
                total_liked_posts: 0,
                twins: Vec::new(),
                query_latency_us: latency,
            });
        }

        let sqrt_v_len = (v_len as f32).sqrt();

        // Step 1: Collect up to MAX_SEED_POSTS distinct seeds (newest + evenly strided history)
        let seed_post_ids: Vec<u32> = self.graph.with_user_interactions(viewer_id, |edges| {
            select_seed_posts(edges, MAX_SEED_POSTS, RECENT_SEED_POSTS)
                .into_iter()
                .map(|(pid, _)| pid)
                .collect()
        });

        // Fallback to RoaringBitmap iteration if with_user_interactions has no forward edges
        let seed_posts: Vec<u32> = if seed_post_ids.is_empty() {
            viewer_bm.iter().take(MAX_SEED_POSTS).collect()
        } else {
            seed_post_ids
        };

        // Step 2: Accumulate unique co-interactors with bounded per-seed reverse-edge budget and scan cap
        let edge_limit = per_seed_post_edge_limit(seed_posts.len());
        let mut co_interactors = AHashSet::new();
        let mut scan_capped = false;
        for post_id in seed_posts {
            if scan_capped {
                break;
            }
            self.graph.with_post_interactions(post_id, |p_edges| {
                let p_edges_slice = tail_bounded(p_edges, edge_limit);
                for edge in p_edges_slice {
                    let co_uid = edge.target();
                    if co_uid != viewer_id
                        && !self.graph.is_mutually_blocked(viewer_id, co_uid)
                        && !co_interactors.contains(&co_uid)
                    {
                        if co_interactors.len() >= MAX_CO_INTERACTOR_SCAN {
                            scan_capped = true;
                            break;
                        }
                        co_interactors.insert(co_uid);
                    }
                }
            });
        }

        if co_interactors.is_empty() {
            let latency = start_instant.elapsed().as_micros() as u64;
            return Ok(TasteTwinsResponse {
                viewer_did: self
                    .interner
                    .lookup_str(viewer_id)
                    .unwrap_or_else(|| CompactString::new(clean_did)),
                total_liked_posts: v_len as usize,
                twins: Vec::new(),
                query_latency_us: latency,
            });
        }

        // Compute SIMD Bayesian confidence taste similarity
        let mut candidate_twins: Vec<(u32, f32, usize)> = Vec::with_capacity(co_interactors.len());

        for co_uid in co_interactors {
            self.graph.with_user_likes_bitmap(co_uid, |co_bm_opt| {
                if let Some(co_bm) = co_bm_opt {
                    let co_len = co_bm.len() as f32;
                    if co_len > 0.0 {
                        let inter_len = viewer_bm.intersection_len(co_bm);
                        if inter_len >= MIN_SHARED_OVERLAP as u64 {
                            let raw_cosine = (inter_len as f32) / (sqrt_v_len * co_len.sqrt());
                            let confidence = calculate_bayesian_confidence(
                                raw_cosine,
                                inter_len as usize,
                                DEFAULT_BAYESIAN_BETA,
                            );
                            if confidence > 0.0 {
                                candidate_twins.push((co_uid, confidence, inter_len as usize));
                            }
                        }
                    }
                }
            });
        }

        // Rank candidate twins: Bayesian confidence DESC, shared_count DESC, user_id ASC
        candidate_twins.sort_by(|a, b| {
            b.1.partial_cmp(&a.1)
                .unwrap_or(std::cmp::Ordering::Equal)
                .then_with(|| b.2.cmp(&a.2))
                .then_with(|| a.0.cmp(&b.0))
        });
        candidate_twins.truncate(limit);

        let mut twins = Vec::with_capacity(candidate_twins.len());
        for (co_uid, sim, shared_count) in candidate_twins {
            let Some(co_did) = self.interner.lookup_str(co_uid) else {
                continue;
            };

            let mut shared_posts = Vec::new();
            let mut category_counts: AHashMap<TopicCategory, usize> = AHashMap::new();

            self.graph.with_user_likes_bitmap(co_uid, |co_bm_opt| {
                if let Some(co_bm) = co_bm_opt {
                    let shared_bm = &viewer_bm & co_bm;
                    for pid in shared_bm.iter().take(5) {
                        if let Some(uri) = self.interner.lookup_str(pid) {
                            let meta = self.graph.get_post_meta(pid);
                            let author_did = meta
                                .as_ref()
                                .and_then(|m| self.interner.lookup_str(m.author_id))
                                .unwrap_or_else(|| CompactString::new("unknown"));
                            let created_at =
                                meta.as_ref().map_or(BLUESKY_EPOCH_SECS, |m| m.created_at);
                            let category = self.classify_post_with_graph(
                                pid,
                                uri.as_str(),
                                Some(author_did.as_str()),
                            );
                            *category_counts.entry(category).or_insert(0) += 1;

                            shared_posts.push(SharedPostInfo {
                                uri,
                                author_did,
                                category,
                                created_at,
                            });
                        }
                    }

                    // Also sample co_bm to build interest profile
                    for pid in co_bm.iter().take(20) {
                        if let Some(uri) = self.interner.lookup_str(pid) {
                            let meta = self.graph.get_post_meta(pid);
                            let author_did =
                                meta.and_then(|m| self.interner.lookup_str(m.author_id));
                            let category = self.classify_post_with_graph(
                                pid,
                                uri.as_str(),
                                author_did.as_deref(),
                            );
                            *category_counts.entry(category).or_insert(0) += 1;
                        }
                    }
                }
            });

            let mut sorted_categories: Vec<(TopicCategory, usize)> =
                category_counts.into_iter().collect();
            sorted_categories.sort_by_key(|b| std::cmp::Reverse(b.1));
            let top_interests: Vec<TopicCategory> = sorted_categories
                .into_iter()
                .take(3)
                .map(|(cat, _)| cat)
                .collect();

            twins.push(TasteTwinItem {
                user_did: co_did,
                similarity_score: sim,
                shared_posts_count: shared_count,
                top_interests,
                shared_posts,
            });
        }

        let latency = start_instant.elapsed().as_micros() as u64;
        Ok(TasteTwinsResponse {
            viewer_did: self
                .interner
                .lookup_str(viewer_id)
                .unwrap_or_else(|| CompactString::new(clean_did)),
            total_liked_posts: v_len as usize,
            twins,
            query_latency_us: latency,
        })
    }

    /// Extracts the 3-step proof chain explaining why a post was recommended for a viewer:
    /// `You -> Interacted Post -> Taste Twin (@user) -> Recommended Post`.
    pub fn explain_recommendation(
        &self,
        viewer_did: &str,
        post_uri: &str,
    ) -> Result<GraphProofChain> {
        let clean_viewer = viewer_did.trim().trim_start_matches('@');
        let clean_uri = post_uri.trim();

        let post_id = self.interner.lookup_id(clean_uri);
        let Some(pid) = post_id else {
            return Ok(GraphProofChain {
                steps: vec![ProofChainStep {
                    step_type: "unindexed_post".into(),
                    node_id: CompactString::new(clean_uri),
                    description: format!("Post '{clean_uri}' is not yet indexed in the graph"),
                }],
                summary: format!("Post '{clean_uri}' not found in the current graph store."),
            });
        };

        let meta = self.resolve_or_synthesize_post_meta(pid, clean_uri, BLUESKY_EPOCH_SECS);
        let author_did = self
            .interner
            .lookup_str(meta.author_id)
            .unwrap_or_else(|| CompactString::new("unknown"));
        let topic = self.classify_post_with_graph(pid, clean_uri, Some(author_did.as_str()));

        let viewer_id = self.interner.lookup_id(clean_viewer);
        if let Some(vid) = viewer_id {
            let viewer_bm = self.graph.get_user_likes_bitmap(vid);
            let mut best_twin: Option<(u32, f32, SignalType, u64)> = None;

            self.graph.with_post_interactions(pid, |post_edges| {
                let edges_slice = tail_bounded(post_edges, MAX_POST_EDGES);
                for edge in edges_slice {
                    let co_user = edge.target();
                    if co_user != vid && !self.graph.is_mutually_blocked(vid, co_user) {
                        if let Some(ref v_bm) = viewer_bm {
                            self.graph.with_user_likes_bitmap(co_user, |c_bm_opt| {
                                if let Some(c_bm) = c_bm_opt {
                                    let inter_len = v_bm.intersection_len(c_bm);
                                    if inter_len >= MIN_SHARED_OVERLAP as u64 {
                                        let v_len = v_bm.len() as f32;
                                        let c_len = c_bm.len() as f32;
                                        if v_len > 0.0 && c_len > 0.0 {
                                            let raw_cosine =
                                                (inter_len as f32) / (v_len * c_len).sqrt();
                                            let conf = calculate_bayesian_confidence(
                                                raw_cosine,
                                                inter_len as usize,
                                                DEFAULT_BAYESIAN_BETA,
                                            );
                                            if conf > 0.0 {
                                                let score = conf * edge.weight();
                                                if best_twin.as_ref().is_none_or(
                                                    |(_, best_conf, best_sig, _)| {
                                                        score > *best_conf * best_sig.weight()
                                                    },
                                                ) {
                                                    best_twin = Some((
                                                        co_user,
                                                        conf,
                                                        edge.signal(),
                                                        edge.timestamp_secs(),
                                                    ));
                                                }
                                            }
                                        }
                                    }
                                }
                            });
                        }
                    }
                }
            });

            if let Some((twin_id, sim, twin_sig, _twin_ts)) = best_twin {
                let twin_did = self
                    .interner
                    .lookup_str(twin_id)
                    .unwrap_or_else(|| CompactString::new("did:plc:twin"));
                let twin_bm = self.graph.get_user_likes_bitmap(twin_id);

                let seed_pid = match (&viewer_bm, &twin_bm) {
                    (Some(v_bm), Some(t_bm)) => {
                        let common = v_bm & t_bm;
                        common.iter().next()
                    }
                    _ => None,
                };

                let (seed_uri, seed_sig) = seed_pid.map_or_else(
                    || (CompactString::new("shared_interest"), SignalType::Like),
                    |spid| {
                        let s_uri = self
                            .interner
                            .lookup_str(spid)
                            .unwrap_or_else(|| CompactString::new("seed_post"));
                        let v_sig = self.graph.with_user_interactions(vid, |v_edges| {
                            v_edges
                                .iter()
                                .find(|e| e.target() == spid)
                                .map_or(SignalType::Like, CompactEdge::signal)
                        });
                        (s_uri, v_sig)
                    },
                );

                let steps = vec![
                    ProofChainStep {
                        step_type: "viewer_interaction".into(),
                        node_id: seed_uri.clone(),
                        description: format!("You {} seed post '{seed_uri}'", seed_sig.past_tense_verb()),
                    },
                    ProofChainStep {
                        step_type: "taste_similarity".into(),
                        node_id: twin_did.clone(),
                        description: format!(
                            "Taste twin @{twin_did} has a {:.1}% taste match with you based on shared likes",
                            sim * 100.0
                        ),
                    },
                    ProofChainStep {
                        step_type: "recommendation_signal".into(),
                        node_id: CompactString::new(clean_uri),
                        description: format!(
                            "Taste twin @{twin_did} {} this {} post",
                            twin_sig.past_tense_verb(),
                            topic.as_str()
                        ),
                    },
                ];

                let summary = format!(
                    "Recommended because you {} an earlier post, and taste twin @{twin_did} ({:.0}% taste match) {} this {} post.",
                    seed_sig.past_tense_verb(),
                    sim * 100.0,
                    twin_sig.past_tense_verb(),
                    topic.as_str()
                );

                return Ok(GraphProofChain { steps, summary });
            }

            // Tier 2 follow proof chain check
            let follows = self.graph.get_user_follows(vid);
            if !follows.is_empty() {
                let mut follow_match: Option<(u32, SignalType)> = None;
                self.graph.with_post_interactions(pid, |post_edges| {
                    let edges_slice = tail_bounded(post_edges, MAX_POST_EDGES);
                    for edge in edges_slice {
                        let co_user = edge.target();
                        if follows.contains(&co_user)
                            && !self.graph.is_mutually_blocked(vid, co_user)
                        {
                            follow_match = Some((co_user, edge.signal()));
                            break;
                        }
                    }
                });

                if let Some((co_user, f_sig)) = follow_match {
                    let f_did = self
                        .interner
                        .lookup_str(co_user)
                        .unwrap_or_else(|| CompactString::new("did:plc:followed"));
                    let steps = vec![
                        ProofChainStep {
                            step_type: "follow_graph".into(),
                            node_id: f_did.clone(),
                            description: format!("You follow @{f_did}"),
                        },
                        ProofChainStep {
                            step_type: "followed_interaction".into(),
                            node_id: CompactString::new(clean_uri),
                            description: format!(
                                "Followed user @{f_did} {} this post",
                                f_sig.past_tense_verb()
                            ),
                        },
                        ProofChainStep {
                            step_type: "follow_affinity_boost".into(),
                            node_id: CompactString::new(clean_uri),
                            description: "Boosted by 1.5x follow graph affinity multiplier"
                                .to_string(),
                        },
                    ];
                    let summary = format!(
                        "Recommended because you follow @{f_did}, who {} this {} post.",
                        f_sig.past_tense_verb(),
                        topic.as_str()
                    );
                    return Ok(GraphProofChain { steps, summary });
                }
            }
        }

        // Tier 3 Cold-Start / Topic Velocity proof chain
        let steps = vec![
            ProofChainStep {
                step_type: "cold_start_onboarding".into(),
                node_id: CompactString::new(topic.as_str()),
                description: format!("Classified under {} topic domain", topic.as_str()),
            },
            ProofChainStep {
                step_type: "velocity_trending".into(),
                node_id: CompactString::new(clean_uri),
                description: "High interaction velocity in the last 6-hour sliding window"
                    .to_string(),
            },
            ProofChainStep {
                step_type: "topic_diversity_interleaving".into(),
                node_id: CompactString::new(clean_uri),
                description: "Selected via balanced topic diversity round-robin interleaving"
                    .to_string(),
            },
        ];
        let summary = format!(
            "Recommended as a trending high-velocity post in the {} topic domain.",
            topic.as_str()
        );
        Ok(GraphProofChain { steps, summary })
    }

    /// Constructs a proof chain from attribution already captured during the walk.
    ///
    /// Avoids the reverse-edge rescan and bitmap re-intersection that [`Self::explain_recommendation`]
    /// performs, which previously dominated `explain=true` preview latency. Output shape matches the
    /// standalone explainer's tier-appropriate 3-step chain.
    fn build_proof_chain_from_attribution(&self, cand: &CandidateEvaluation) -> GraphProofChain {
        let a = &cand.attribution;

        // Tier 1: viewer -> shared seed -> taste twin -> recommended post.
        if let Some(twin_id) = a.twin_id {
            let twin_did = self
                .interner
                .lookup_str(twin_id)
                .unwrap_or_else(|| CompactString::new("did:plc:twin"));
            let (seed_uri, seed_sig) = a.seed_post_id.map_or_else(
                || (CompactString::new("shared_interest"), a.seed_signal),
                |spid| {
                    let s_uri = self
                        .interner
                        .lookup_str(spid)
                        .unwrap_or_else(|| CompactString::new("seed_post"));
                    (s_uri, a.seed_signal)
                },
            );
            let steps = vec![
                ProofChainStep {
                    step_type: "viewer_interaction".into(),
                    node_id: seed_uri.clone(),
                    description: format!("You {} seed post '{seed_uri}'", seed_sig.past_tense_verb()),
                },
                ProofChainStep {
                    step_type: "taste_similarity".into(),
                    node_id: twin_did.clone(),
                    description: format!(
                        "Taste twin @{twin_did} has a {:.1}% taste match with you based on shared likes",
                        a.twin_sim * 100.0
                    ),
                },
                ProofChainStep {
                    step_type: "recommendation_signal".into(),
                    node_id: cand.uri.clone(),
                    description: format!(
                        "Taste twin @{twin_did} {} this {} post",
                        a.twin_signal.past_tense_verb(),
                        cand.topic.as_str()
                    ),
                },
            ];
            let summary = format!(
                "Recommended because you {} an earlier post, and taste twin @{twin_did} ({:.0}% taste match) {} this {} post.",
                seed_sig.past_tense_verb(),
                a.twin_sim * 100.0,
                a.twin_signal.past_tense_verb(),
                cand.topic.as_str()
            );
            return GraphProofChain { steps, summary };
        }

        // Tier 2: viewer -> followed account -> recommended post.
        if let Some(followed_id) = a.followed_id {
            let f_did = self
                .interner
                .lookup_str(followed_id)
                .unwrap_or_else(|| CompactString::new("did:plc:followed"));
            let steps = vec![
                ProofChainStep {
                    step_type: "follow_graph".into(),
                    node_id: f_did.clone(),
                    description: format!("You follow @{f_did}"),
                },
                ProofChainStep {
                    step_type: "followed_interaction".into(),
                    node_id: cand.uri.clone(),
                    description: format!(
                        "Followed user @{f_did} {} this {} post",
                        a.followed_signal.past_tense_verb(),
                        cand.topic.as_str()
                    ),
                },
                ProofChainStep {
                    step_type: "follow_affinity_boost".into(),
                    node_id: cand.uri.clone(),
                    description: "Boosted by 1.5x follow graph affinity multiplier".to_string(),
                },
            ];
            let summary = format!(
                "Recommended because you follow @{f_did}, who {} this {} post.",
                a.followed_signal.past_tense_verb(),
                cand.topic.as_str()
            );
            return GraphProofChain { steps, summary };
        }

        // Tier 3: cold-start / topic velocity.
        let steps = vec![
            ProofChainStep {
                step_type: "cold_start_onboarding".into(),
                node_id: CompactString::new(cand.topic.as_str()),
                description: format!("Classified under {} topic domain", cand.topic.as_str()),
            },
            ProofChainStep {
                step_type: "velocity_trending".into(),
                node_id: cand.uri.clone(),
                description: "High interaction velocity in the last 6-hour sliding window"
                    .to_string(),
            },
            ProofChainStep {
                step_type: "topic_diversity_interleaving".into(),
                node_id: cand.uri.clone(),
                description: "Selected via balanced topic diversity round-robin interleaving"
                    .to_string(),
            },
        ];
        let summary = format!(
            "Recommended as a trending high-velocity post in the {} topic domain.",
            cand.topic.as_str()
        );
        GraphProofChain { steps, summary }
    }

    /// Evaluates recommendations in preview mode with transparent mathematical score breakdowns
    /// and graph proof chains, evaluating fatigue penalties in a read-only manner (without mutating impressions).
    pub fn recommend_preview(
        &self,
        viewer_did: Option<&str>,
        dials: &RecommendationDials,
    ) -> Result<FeedPreviewResponse> {
        let latest_graph_ts = self.graph.get_latest_interaction_timestamp();
        let sys_time = current_time_secs();
        let now_secs = if latest_graph_ts > sys_time
            || (latest_graph_ts > BLUESKY_EPOCH_SECS
                && sys_time.saturating_sub(latest_graph_ts) > crate::graph::SIX_HOURS_SECS)
        {
            latest_graph_ts
        } else {
            sys_time
        };
        self.recommend_preview_at(viewer_did, dials, now_secs)
    }

    /// Evaluates preview recommendations at an explicit timestamp.
    pub fn recommend_preview_at(
        &self,
        viewer_did: Option<&str>,
        dials: &RecommendationDials,
        now_secs: u64,
    ) -> Result<FeedPreviewResponse> {
        let start_instant = std::time::Instant::now();
        let clean_viewer = viewer_did.map(|d| d.trim().trim_start_matches('@'));
        let viewer_id = clean_viewer.and_then(|d| self.interner.lookup_id(d));

        let mut candidate_evals: Vec<CandidateEvaluation> = Vec::new();
        let seen_bitmap = viewer_id.and_then(|uid| self.graph.get_user_likes_bitmap(uid));
        let filter_preview_pool = |evals: &mut Vec<CandidateEvaluation>| {
            evals.retain(|c| {
                if dials.min_likes > 0 {
                    let interaction_count = self.graph.get_post_interaction_count(c.post_id);
                    if interaction_count < dials.min_likes as usize {
                        return false;
                    }
                }
                if let Some(meta) = self.graph.get_post_meta(c.post_id) {
                    if should_exclude_by_post_meta(&meta, dials, now_secs) {
                        return false;
                    }
                }
                if let Some(ref seen) = seen_bitmap {
                    if seen.contains(c.post_id) {
                        return false;
                    }
                }
                if let Some(uid) = viewer_id {
                    if c.author_id == uid || self.graph.is_mutually_blocked(uid, c.author_id) {
                        return false;
                    }
                }
                c.score_breakdown.fatigue_penalty > 0.0
            });
        };

        if let Some(uid) = viewer_id {
            let user_likes = self.graph.get_user_likes_bitmap(uid);
            let likes_count = user_likes.as_ref().map_or(0, RoaringBitmap::len);

            if likes_count >= 10 {
                // Tier 1 Preview Walk
                if let Some(ref v_bm) = self.graph.get_user_likes_bitmap(uid) {
                    if !v_bm.is_empty() {
                        let Tier1CoInteractorDiscovery {
                            top_co_interactors,
                            seed_signal_by_id,
                            co_interactor_seed,
                        } = self.discover_tier1_co_interactors(uid, v_bm, true);

                        let cand_vec = self.collect_tier1_candidates(
                            &top_co_interactors,
                            seen_bitmap.as_ref(),
                            dials.half_life_secs,
                            now_secs,
                        );

                        for (pid, acc) in cand_vec {
                            let Some(uri) = self.interner.lookup_str(pid) else {
                                continue;
                            };
                            let meta =
                                self.resolve_or_synthesize_post_meta(pid, uri.as_str(), now_secs);
                            let author_did = self
                                .interner
                                .lookup_str(meta.author_id)
                                .unwrap_or_else(|| CompactString::new("unknown"));
                            let topic = self.classify_post_with_graph(
                                pid,
                                uri.as_str(),
                                Some(author_did.as_str()),
                            );
                            let topic_boost = dials.topic_weights.get_weight(topic);

                            let fatigue_penalty = self
                                .impression_store
                                .evaluate_compounded_fatigue_penalty(uid, pid, now_secs)
                                .unwrap_or(0.0);

                            let age_factor =
                                calculate_post_age_staleness(meta.created_at, now_secs);
                            let aged_affinity = acc.total_affinity * age_factor;
                            let consensus_boost = calculate_consensus_boost(acc.curator_count);
                            let social_proof = calculate_social_proof_factor(
                                self.graph.get_post_interaction_count(pid),
                            );
                            let taste_similarity = acc.total_sim * consensus_boost * social_proof;
                            let base_score =
                                aged_affinity * consensus_boost * social_proof * topic_boost;
                            let final_score = base_score * fatigue_penalty;
                            let effective_decay = if acc.total_sim > 0.0 {
                                aged_affinity / acc.total_sim
                            } else {
                                acc.latest_decay * age_factor
                            };

                            let breakdown = ScoreBreakdown {
                                time_decay: effective_decay,
                                taste_similarity,
                                topic_boost,
                                fatigue_penalty,
                                final_score,
                            };

                            // Build attribution from data already gathered during the walk (no rescan).
                            let seed_post_id = co_interactor_seed.get(&acc.best_twin_id).copied();
                            let seed_signal = seed_post_id
                                .and_then(|sp| seed_signal_by_id.get(&sp).copied())
                                .unwrap_or(SignalType::Like);
                            let attribution = CandidateAttribution {
                                twin_id: Some(acc.best_twin_id),
                                twin_sim: acc.best_twin_sim,
                                twin_signal: acc.best_twin_signal,
                                seed_post_id,
                                seed_signal,
                                followed_id: None,
                                followed_signal: SignalType::Like,
                            };

                            candidate_evals.push(CandidateEvaluation {
                                post_id: pid,
                                uri,
                                author_did,
                                author_id: meta.author_id,
                                topic,
                                tier: "Tier 1: 3-Step Interaction Walk".to_string(),
                                curator_count: acc.curator_count,
                                score_breakdown: breakdown,
                                attribution,
                            });
                        }
                        filter_preview_pool(&mut candidate_evals);
                    }
                }
            }

            if candidate_evals.is_empty()
                && (likes_count > 0 || !self.graph.get_user_follows(uid).is_empty())
            {
                // Tier 2 Preview Walk
                let mut cand_details: AHashMap<u32, (f32, f32)> = AHashMap::new();
                // First followed account observed interacting with each candidate (for attribution).
                let mut cand_followed: AHashMap<u32, (u32, SignalType)> = AHashMap::new();
                self.graph.with_user_follows(uid, |follows| {
                    for &followed_id in follows {
                        if self.graph.is_mutually_blocked(uid, followed_id) {
                            continue;
                        }
                        self.graph
                            .with_user_interactions(followed_id, |followed_interactions| {
                                for edge in followed_interactions {
                                    let cand_pid = edge.target();
                                    let decay = calculate_time_decay(
                                        edge.signal(),
                                        edge.timestamp_secs(),
                                        now_secs,
                                        dials.half_life_secs,
                                    );
                                    let social_proof = calculate_social_proof_factor(
                                        self.graph.get_post_interaction_count(cand_pid),
                                    );
                                    cand_details
                                        .entry(cand_pid)
                                        .and_modify(|(d, _)| *d += decay)
                                        .or_insert((decay, social_proof));
                                    cand_followed
                                        .entry(cand_pid)
                                        .or_insert_with(|| (followed_id, edge.signal()));
                                }
                            });
                    }
                });

                for (pid, (decay, social_proof)) in cand_details {
                    let Some(uri) = self.interner.lookup_str(pid) else {
                        continue;
                    };
                    let meta = self.resolve_or_synthesize_post_meta(pid, uri.as_str(), now_secs);
                    let author_did = self
                        .interner
                        .lookup_str(meta.author_id)
                        .unwrap_or_else(|| CompactString::new("unknown"));
                    let topic =
                        self.classify_post_with_graph(pid, uri.as_str(), Some(author_did.as_str()));
                    let topic_boost = dials.topic_weights.get_weight(topic);

                    let fatigue_penalty = self
                        .impression_store
                        .evaluate_compounded_fatigue_penalty(uid, pid, now_secs)
                        .unwrap_or(0.0);

                    let taste_similarity = 1.5 * social_proof;
                    let base_score = taste_similarity * decay * topic_boost;
                    let final_score = base_score * fatigue_penalty;

                    let breakdown = ScoreBreakdown {
                        time_decay: decay,
                        taste_similarity,
                        topic_boost,
                        fatigue_penalty,
                        final_score,
                    };

                    let attribution = cand_followed.get(&pid).map_or_else(
                        CandidateAttribution::tier3,
                        |&(followed_id, followed_signal)| CandidateAttribution {
                            twin_id: None,
                            twin_sim: 0.0,
                            twin_signal: SignalType::Like,
                            seed_post_id: None,
                            seed_signal: SignalType::Like,
                            followed_id: Some(followed_id),
                            followed_signal,
                        },
                    );

                    candidate_evals.push(CandidateEvaluation {
                        post_id: pid,
                        uri,
                        author_did,
                        author_id: meta.author_id,
                        topic,
                        tier: "Tier 2: 2-Step Follow Walk".to_string(),
                        curator_count: 1,
                        score_breakdown: breakdown,
                        attribution,
                    });
                }
                filter_preview_pool(&mut candidate_evals);
            }
        }

        // If no candidate evals from tier 1 or tier 2, evaluate Tier 3
        if candidate_evals.is_empty() {
            let pool_ids = self.graph.get_velocity_pool_candidates_at(now_secs, 100);
            for (idx, pid) in pool_ids.into_iter().enumerate() {
                let Some(uri) = self.interner.lookup_str(pid) else {
                    continue;
                };
                let meta = self.resolve_or_synthesize_post_meta(pid, uri.as_str(), now_secs);
                let author_did = self
                    .interner
                    .lookup_str(meta.author_id)
                    .unwrap_or_else(|| CompactString::new("unknown"));
                let topic =
                    self.classify_post_with_graph(pid, uri.as_str(), Some(author_did.as_str()));
                let topic_boost = dials.topic_weights.get_weight(topic);

                let fatigue_penalty = viewer_id.map_or(1.0, |uid| {
                    self.impression_store
                        .evaluate_compounded_fatigue_penalty(uid, pid, now_secs)
                        .unwrap_or(0.0)
                });

                let taste_similarity = 100.0 / (idx as f32 + 1.0);
                let time_decay = 1.0;
                let final_score = taste_similarity * topic_boost * fatigue_penalty;

                let breakdown = ScoreBreakdown {
                    time_decay,
                    taste_similarity,
                    topic_boost,
                    fatigue_penalty,
                    final_score,
                };

                candidate_evals.push(CandidateEvaluation {
                    post_id: pid,
                    uri,
                    author_did,
                    author_id: meta.author_id,
                    topic,
                    tier: "Tier 3: Topic Velocity Pool".to_string(),
                    curator_count: 0,
                    score_breakdown: breakdown,
                    attribution: CandidateAttribution::tier3(),
                });
            }
            filter_preview_pool(&mut candidate_evals);
        }

        let total_candidates = candidate_evals.len();

        // 1. Seen/liked deduplication & self-post exclusion & hard suppression filter & Root-only & Engagement floor filtering
        filter_preview_pool(&mut candidate_evals);

        // Apply quality-anchored unseen-first fatigue ceiling so qualified unseen posts rank ahead
        // of served posts without letting low-score unseen tail posts crush strong fatigued ones.
        let ceiling_scale = compute_unseen_ceiling_scale(&candidate_evals, |_, c| {
            (
                c.score_breakdown.final_score,
                c.score_breakdown.fatigue_penalty,
            )
        });
        if ceiling_scale < 1.0 {
            for c in &mut candidate_evals {
                if c.score_breakdown.fatigue_penalty < 1.0 {
                    c.score_breakdown.fatigue_penalty *= ceiling_scale;
                    c.score_breakdown.final_score = c.score_breakdown.taste_similarity
                        * c.score_breakdown.time_decay
                        * c.score_breakdown.topic_boost
                        * c.score_breakdown.fatigue_penalty;
                }
            }
        }

        // 2. Sort descending by final_score
        candidate_evals.sort_by(|a, b| {
            b.score_breakdown
                .final_score
                .partial_cmp(&a.score_breakdown.final_score)
                .unwrap_or(std::cmp::Ordering::Equal)
                .then_with(|| a.post_id.cmp(&b.post_id))
        });

        // 3. Conversation tree root dampening (max 1 per tree root)
        let mut root_indices: AHashMap<u32, usize> = AHashMap::new();
        let mut thread_filtered: Vec<CandidateEvaluation> =
            Vec::with_capacity(candidate_evals.len());
        for cand in candidate_evals {
            let meta = self.graph.get_post_meta(cand.post_id);
            let root = meta.and_then(|m| m.root_id).unwrap_or(cand.post_id);
            if let Some(&idx) = root_indices.get(&root) {
                if cand.score_breakdown.final_score
                    > thread_filtered[idx].score_breakdown.final_score
                {
                    thread_filtered[idx] = cand;
                }
            } else {
                root_indices.insert(root, thread_filtered.len());
                thread_filtered.push(cand);
            }
        }

        // 4. Author & single-curator diversity (max 2 per author, defer 3rd+ solo picks per twin)
        let mut diverse_evals = apply_author_and_curator_diversity(
            thread_filtered,
            |cand| cand.author_id,
            |cand| {
                (cand.curator_count == 1)
                    .then_some(cand.attribution.twin_id)
                    .flatten()
            },
        );

        let limit = if dials.limit == 0 {
            DEFAULT_PAGE_LIMIT
        } else {
            dials.limit
        };
        diverse_evals.truncate(limit);

        let mut items = Vec::with_capacity(diverse_evals.len());
        for cand in diverse_evals {
            let proof_chain = if dials.explain {
                Some(self.build_proof_chain_from_attribution(&cand))
            } else {
                None
            };

            items.push(FeedPreviewItem {
                uri: cand.uri,
                author_did: cand.author_did,
                topic: cand.topic,
                tier: cand.tier,
                score_breakdown: cand.score_breakdown,
                proof_chain,
            });
        }

        let query_latency_us = start_instant.elapsed().as_micros() as u64;
        Ok(FeedPreviewResponse {
            viewer_did: CompactString::new(clean_viewer.unwrap_or("")),
            items,
            total_candidates,
            query_latency_us,
        })
    }

    /// Executes Steps 1 & 2 of the Tier 1 co-interaction walk:
    /// `Viewer -> Seed Posts (deduplicated recent + strided history) -> Top-K Co-Interactors`.
    ///
    /// When `track_seed_attribution` is `true`, also returns `(seed_signal_by_id,
    /// co_interactor_seed)` so preview proof chains require no reverse-edge rescan.
    fn discover_tier1_co_interactors(
        &self,
        viewer_id: u32,
        viewer_bm: &RoaringBitmap,
        track_seed_attribution: bool,
    ) -> Tier1CoInteractorDiscovery {
        let v_len = viewer_bm.len() as f32;
        if v_len == 0.0 {
            return Tier1CoInteractorDiscovery::default();
        }
        let sqrt_v_len = v_len.sqrt();

        let seed_edges_info: Vec<(u32, SignalType)> =
            self.graph.with_user_interactions(viewer_id, |edges| {
                select_seed_posts(edges, MAX_SEED_POSTS, RECENT_SEED_POSTS)
            });
        let seed_post_ids: Vec<u32> = seed_edges_info.iter().map(|(pid, _)| *pid).collect();
        let seed_signal_by_id: AHashMap<u32, SignalType> = if track_seed_attribution {
            seed_edges_info.into_iter().collect()
        } else {
            AHashMap::new()
        };

        let edge_limit = per_seed_post_edge_limit(seed_post_ids.len());
        let mut seen_co_users = AHashSet::new();
        let mut co_interactor_weights: AHashMap<u32, f32> = AHashMap::new();
        let mut co_interactor_seed: AHashMap<u32, u32> = AHashMap::new();

        // Bound distinct co-interactor bitmap intersections; seeds and per-seed post edges
        // are already bounded, deterministically capping quadratic bitmap work.
        let mut scan_capped = false;
        for post_id in seed_post_ids {
            if scan_capped {
                break;
            }
            self.graph
                .with_post_interactions(post_id, |post_interactions| {
                    let p_edges_slice = tail_bounded(post_interactions, edge_limit);
                    for p_edge in p_edges_slice {
                        if scan_capped {
                            break;
                        }
                        let co_user = p_edge.target();
                        if co_user != viewer_id
                            && !self.graph.is_mutually_blocked(viewer_id, co_user)
                            && !seen_co_users.contains(&co_user)
                        {
                            if seen_co_users.len() >= MAX_CO_INTERACTOR_SCAN {
                                scan_capped = true;
                                break;
                            }
                            seen_co_users.insert(co_user);
                            if track_seed_attribution {
                                co_interactor_seed.insert(co_user, post_id);
                            }
                            self.graph.with_user_likes_bitmap(co_user, |c_bm_opt| {
                                if let Some(c_bm) = c_bm_opt {
                                    let inter_len = viewer_bm.intersection_len(c_bm);
                                    if inter_len >= MIN_SHARED_OVERLAP as u64 {
                                        let c_len = c_bm.len() as f32;
                                        if c_len > 0.0 {
                                            let raw_cosine =
                                                (inter_len as f32) / (sqrt_v_len * c_len.sqrt());
                                            let conf = calculate_bayesian_confidence(
                                                raw_cosine,
                                                inter_len as usize,
                                                DEFAULT_BAYESIAN_BETA,
                                            );
                                            if conf > 0.0 {
                                                co_interactor_weights.insert(co_user, conf);
                                            }
                                        }
                                    }
                                }
                            });
                        }
                    }
                });
        }

        let mut top_co_interactors: Vec<(u32, f32)> = co_interactor_weights.into_iter().collect();
        if top_co_interactors.len() > MAX_CO_INTERACTORS {
            top_co_interactors.select_nth_unstable_by(MAX_CO_INTERACTORS, |a, b| {
                b.1.partial_cmp(&a.1)
                    .unwrap_or(std::cmp::Ordering::Equal)
                    .then_with(|| a.0.cmp(&b.0))
            });
            top_co_interactors.truncate(MAX_CO_INTERACTORS);
        }

        Tier1CoInteractorDiscovery {
            top_co_interactors,
            seed_signal_by_id,
            co_interactor_seed,
        }
    }

    /// Executes Step 3 of the Tier 1 walk (`Co-Interactors -> Deduplicated Candidate Posts`)
    /// bounded to `MAX_CO_INTERACTOR_EDGES` per twin and `MAX_CANDIDATE_EVALS` total candidates.
    fn collect_tier1_candidates(
        &self,
        top_co_interactors: &[(u32, f32)],
        seen_bitmap: Option<&RoaringBitmap>,
        half_life_secs: f32,
        now_secs: u64,
    ) -> Vec<(u32, Tier1CandidateAcc)> {
        let mut cand_details: AHashMap<u32, Tier1CandidateAcc> = AHashMap::new();
        let mut curator_best: AHashMap<u32, (f32, SignalType)> = AHashMap::new();

        for &(co_user, co_sim) in top_co_interactors {
            curator_best.clear();
            self.graph
                .with_user_interactions(co_user, |co_interactions| {
                    for c_edge in tail_bounded(co_interactions, MAX_CO_INTERACTOR_EDGES) {
                        let cand_pid = c_edge.target();
                        if seen_bitmap.is_some_and(|seen| seen.contains(cand_pid)) {
                            continue;
                        }
                        let sig = c_edge.signal();
                        let decay = calculate_time_decay(
                            sig,
                            c_edge.timestamp_secs(),
                            now_secs,
                            half_life_secs,
                        );
                        curator_best
                            .entry(cand_pid)
                            .and_modify(|best| {
                                if decay > best.0
                                    || (decay == best.0 && sig.weight() > best.1.weight())
                                {
                                    *best = (decay, sig);
                                }
                            })
                            .or_insert((decay, sig));
                    }
                });

            let twin_weight_score = |sim: f32, sig: SignalType| sim * sig.weight();
            for (cand_pid, (best_decay, best_sig)) in curator_best.drain() {
                let affinity = co_sim * best_decay;
                let incoming_twin_score = twin_weight_score(co_sim, best_sig);
                cand_details
                    .entry(cand_pid)
                    .and_modify(|acc| {
                        acc.curator_count += 1;
                        acc.total_sim += co_sim;
                        acc.total_affinity += affinity;
                        if best_decay > acc.latest_decay {
                            acc.latest_decay = best_decay;
                        }
                        let best_score = twin_weight_score(acc.best_twin_sim, acc.best_twin_signal);
                        if incoming_twin_score > best_score
                            || (incoming_twin_score == best_score && co_user < acc.best_twin_id)
                        {
                            acc.best_twin_id = co_user;
                            acc.best_twin_sim = co_sim;
                            acc.best_twin_signal = best_sig;
                        }
                    })
                    .or_insert(Tier1CandidateAcc {
                        curator_count: 1,
                        total_sim: co_sim,
                        total_affinity: affinity,
                        latest_decay: best_decay,
                        best_twin_id: co_user,
                        best_twin_sim: co_sim,
                        best_twin_signal: best_sig,
                    });
            }
        }

        let mut cand_vec: Vec<(u32, Tier1CandidateAcc)> = cand_details.into_iter().collect();
        if cand_vec.len() > MAX_CANDIDATE_EVALS {
            cand_vec.select_nth_unstable_by(MAX_CANDIDATE_EVALS, |a, b| {
                b.1.total_affinity
                    .partial_cmp(&a.1.total_affinity)
                    .unwrap_or(std::cmp::Ordering::Equal)
                    .then_with(|| a.0.cmp(&b.0))
            });
            cand_vec.truncate(MAX_CANDIDATE_EVALS);
        }
        cand_vec
    }

    /// Performs the Tier 1 walk and returns scored posts together with per-post
    /// `(curator_count, primary_curator_id)` metadata for single-curator diversity filtering.
    fn traverse_tier1_with_curator_meta(
        &self,
        viewer_id: u32,
        dials: &RecommendationDials,
        now_secs: u64,
    ) -> (Vec<ScoredPost>, AHashMap<u32, (usize, u32)>) {
        let viewer_bm = self.graph.get_user_likes_bitmap(viewer_id);
        let Some(ref v_bm) = viewer_bm else {
            return (Vec::new(), AHashMap::new());
        };
        if v_bm.is_empty() {
            return (Vec::new(), AHashMap::new());
        }

        let discovery = self.discover_tier1_co_interactors(viewer_id, v_bm, false);
        let cand_vec = self.collect_tier1_candidates(
            &discovery.top_co_interactors,
            Some(v_bm),
            dials.half_life_secs,
            now_secs,
        );

        let mut curator_meta: AHashMap<u32, (usize, u32)> = AHashMap::with_capacity(cand_vec.len());
        let mut scored: Vec<ScoredPost> = cand_vec
            .into_iter()
            .filter_map(|(pid, acc)| {
                let uri = self.interner.lookup_str(pid)?;
                let meta = self.resolve_or_synthesize_post_meta(pid, uri.as_str(), now_secs);
                if self.graph.is_mutually_blocked(viewer_id, meta.author_id) {
                    return None;
                }
                let author_str = self.interner.lookup_str(meta.author_id);
                let category =
                    self.classify_post_with_graph(pid, uri.as_str(), author_str.as_deref());
                let topic_boost = dials.topic_weights.get_weight(category);
                let age_factor = calculate_post_age_staleness(meta.created_at, now_secs);
                let consensus_boost = calculate_consensus_boost(acc.curator_count);
                let social_proof =
                    calculate_social_proof_factor(self.graph.get_post_interaction_count(pid));
                let score =
                    acc.total_affinity * age_factor * consensus_boost * social_proof * topic_boost;
                curator_meta.insert(pid, (acc.curator_count, acc.best_twin_id));
                Some(ScoredPost {
                    post_id: pid,
                    uri,
                    author_id: meta.author_id,
                    score,
                    source: RecommendationSource::Tier1InteractionWalk,
                    explain: None,
                })
            })
            .collect();

        scored.sort_by(|a, b| {
            b.score
                .partial_cmp(&a.score)
                .unwrap_or(std::cmp::Ordering::Equal)
                .then_with(|| a.post_id.cmp(&b.post_id))
        });
        (scored, curator_meta)
    }

    /// Performs the Tier 1 3-step co-interaction random walk:
    /// `Viewer -> Interacted Posts -> Top Co-Interactors (Cosine Taste Similarity) -> Candidate Posts`.
    #[must_use]
    pub fn traverse_tier1(
        &self,
        viewer_id: u32,
        dials: &RecommendationDials,
        now_secs: u64,
    ) -> Vec<ScoredPost> {
        self.traverse_tier1_with_curator_meta(viewer_id, dials, now_secs)
            .0
    }

    /// Performs the Tier 2 2-step follow-graph traversal:
    /// `Viewer -> Followed Accounts -> Followed Interactions`.
    #[must_use]
    pub fn traverse_tier2(
        &self,
        viewer_id: u32,
        dials: &RecommendationDials,
        now_secs: u64,
    ) -> Vec<ScoredPost> {
        let mut candidate_scores: AHashMap<u32, f32> = AHashMap::new();

        self.graph.with_user_follows(viewer_id, |follows| {
            for &followed_id in follows {
                if self.graph.is_mutually_blocked(viewer_id, followed_id) {
                    continue;
                }
                self.graph
                    .with_user_interactions(followed_id, |followed_interactions| {
                        for edge in followed_interactions {
                            let cand_pid = edge.target();
                            let decay = calculate_time_decay(
                                edge.signal(),
                                edge.timestamp_secs(),
                                now_secs,
                                dials.half_life_secs,
                            );
                            let social_proof = calculate_social_proof_factor(
                                self.graph.get_post_interaction_count(cand_pid),
                            );
                            let score = decay * social_proof * 1.5; // Follow boost multiplier
                            *candidate_scores.entry(cand_pid).or_insert(0.0) += score;
                        }
                    });
            }
        });

        let mut scored: Vec<ScoredPost> = candidate_scores
            .into_iter()
            .filter_map(|(pid, raw_score)| {
                let uri = self.interner.lookup_str(pid)?;
                let meta = self.resolve_or_synthesize_post_meta(pid, uri.as_str(), now_secs);
                if self.graph.is_mutually_blocked(viewer_id, meta.author_id) {
                    return None;
                }
                let author_str = self.interner.lookup_str(meta.author_id);
                let category =
                    self.classify_post_with_graph(pid, uri.as_str(), author_str.as_deref());
                let topic_boost = dials.topic_weights.get_weight(category);
                let score = raw_score * topic_boost;
                Some(ScoredPost {
                    post_id: pid,
                    uri,
                    author_id: meta.author_id,
                    score,
                    source: RecommendationSource::Tier2FollowWalk,
                    explain: None,
                })
            })
            .collect();

        scored.sort_by(|a, b| {
            b.score
                .partial_cmp(&a.score)
                .unwrap_or(std::cmp::Ordering::Equal)
                .then_with(|| a.post_id.cmp(&b.post_id))
        });
        scored
    }

    /// Classifies a post into its [`TopicCategory`], consulting the graph's ingest-time
    /// content classification (`post_topics`) first before falling back to creator seeds,
    /// URI keywords, or deterministic hash partitioning.
    #[must_use]
    pub fn classify_post_with_graph(
        &self,
        post_id: u32,
        uri: &str,
        author_str: Option<&str>,
    ) -> TopicCategory {
        if let Some(topic) = self.graph.get_post_topic(post_id) {
            return topic;
        }
        classify_post(post_id, uri, author_str)
    }

    /// Classifies a post into its [`TopicCategory`] using ingest-time graph topic, creator seeds,
    /// URI keywords, or deterministic hash fallback.
    #[must_use]
    pub fn classify_post_by_id(&self, post_id: u32, uri: &str, author_id: u32) -> TopicCategory {
        if let Some(topic) = self.graph.get_post_topic(post_id) {
            return topic;
        }
        let author_str = self.interner.lookup_str(author_id);
        classify_post(post_id, uri, author_str.as_deref())
    }

    /// Resolves `PostMeta` from the graph, or synthesizes a valid `PostMeta` from the post AT-URI
    /// (`at://<author_did>/app.bsky.feed.post/<rkey>`) when interaction events arrived before or
    /// without the corresponding post creation event.
    ///
    /// Never uses `author_id = 0` as a fallback sentinel (which would collide with the first
    /// interned entity in shard 0); if the URI does not contain an `at://` authority, uses a
    /// unique per-post high-bit sentinel `u32::MAX ^ pid`.
    #[must_use]
    pub fn resolve_or_synthesize_post_meta(
        &self,
        pid: u32,
        uri: &str,
        fallback_now_secs: u64,
    ) -> PostMeta {
        if let Some(meta) = self.graph.get_post_meta(pid) {
            return meta;
        }
        if let Some((author_did, rkey)) = crate::ingest::parse_at_post_uri(uri) {
            let author_id = self.interner.intern(author_did);
            let created_at =
                crate::ingest::decode_tid_timestamp_secs(rkey).unwrap_or(fallback_now_secs);
            PostMeta::new(author_id, None, None, created_at)
        } else {
            // Distinct high-bit sentinel per post ID so synthetic test URIs never collide with
            // shard-0 interned ID 0 or with each other under the 2-posts-per-author cap.
            PostMeta::new(u32::MAX ^ pid, None, None, fallback_now_secs)
        }
    }

    /// Retrieves candidates from the Tier 3 global 6-hour high-velocity sliding pool
    /// with topic diversity clustering and balanced round-robin interleaving.
    #[must_use]
    pub fn traverse_tier3(&self, dials: &RecommendationDials, now_secs: u64) -> Vec<ScoredPost> {
        let pool_ids = self.graph.get_velocity_pool_candidates_at(now_secs, 100);

        let mut buckets: [Vec<ScoredPost>; NUM_TOPIC_CATEGORIES] = Default::default();

        for (idx, pid) in pool_ids.into_iter().enumerate() {
            if dials.min_likes > 0 {
                let interaction_count = self.graph.get_post_interaction_count(pid);
                if interaction_count < dials.min_likes as usize {
                    continue;
                }
            }
            let Some(uri) = self.interner.lookup_str(pid) else {
                continue;
            };
            if let Some(graph_meta) = self.graph.get_post_meta(pid) {
                if should_exclude_by_post_meta(&graph_meta, dials, now_secs) {
                    continue;
                }
            }
            let meta = self.resolve_or_synthesize_post_meta(pid, uri.as_str(), now_secs);
            if should_exclude_by_post_meta(&meta, dials, now_secs) {
                continue;
            }
            let author_str = self.interner.lookup_str(meta.author_id);
            let category = self.classify_post_with_graph(pid, uri.as_str(), author_str.as_deref());

            let topic_boost = dials.topic_weights.get_weight(category);
            let score = (100.0 / (idx as f32 + 1.0)) * topic_boost;
            let explain = if dials.explain {
                Some(format!(
                    "source={}, score={score:.3}, topic={}",
                    RecommendationSource::Tier3VelocityPool.as_str(),
                    category.as_str()
                ))
            } else {
                None
            };

            let post = ScoredPost {
                post_id: pid,
                uri,
                author_id: meta.author_id,
                score,
                source: RecommendationSource::Tier3VelocityPool,
                explain,
            };

            let bucket_idx = category.to_index();
            buckets[bucket_idx].push(post);
        }

        interleave_topic_buckets(&buckets)
    }
}

/// Seed creator mapping entry.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CreatorSeedEntry {
    /// Author DID, handle, or identifier pattern.
    pub author_pattern: &'static str,
    /// Associated topic domain category.
    pub category: TopicCategory,
}

/// Curated high-signal starter creator seeds mapped to topic domains.
pub static CURATED_CREATOR_SEEDS: &[CreatorSeedEntry] = &[
    // Art
    CreatorSeedEntry {
        author_pattern: "did:plc:art_seed",
        category: TopicCategory::Art,
    },
    CreatorSeedEntry {
        author_pattern: "did:plc:artist",
        category: TopicCategory::Art,
    },
    CreatorSeedEntry {
        author_pattern: "did:plc:painter",
        category: TopicCategory::Art,
    },
    CreatorSeedEntry {
        author_pattern: "did:plc:illustrator",
        category: TopicCategory::Art,
    },
    CreatorSeedEntry {
        author_pattern: "did:plc:photographer",
        category: TopicCategory::Art,
    },
    CreatorSeedEntry {
        author_pattern: "did:plc:designer",
        category: TopicCategory::Art,
    },
    CreatorSeedEntry {
        author_pattern: "art.bsky.social",
        category: TopicCategory::Art,
    },
    CreatorSeedEntry {
        author_pattern: "illustration.bsky.social",
        category: TopicCategory::Art,
    },
    CreatorSeedEntry {
        author_pattern: "photography.bsky.social",
        category: TopicCategory::Art,
    },
    CreatorSeedEntry {
        author_pattern: "design.bsky.social",
        category: TopicCategory::Art,
    },
    CreatorSeedEntry {
        author_pattern: "generativeart.bsky.social",
        category: TopicCategory::Art,
    },
    CreatorSeedEntry {
        author_pattern: "sketchbook.bsky.social",
        category: TopicCategory::Art,
    },
    // Tech
    CreatorSeedEntry {
        author_pattern: "did:plc:tech_seed",
        category: TopicCategory::Tech,
    },
    CreatorSeedEntry {
        author_pattern: "did:plc:developer",
        category: TopicCategory::Tech,
    },
    CreatorSeedEntry {
        author_pattern: "did:plc:coder",
        category: TopicCategory::Tech,
    },
    CreatorSeedEntry {
        author_pattern: "did:plc:engineer",
        category: TopicCategory::Tech,
    },
    CreatorSeedEntry {
        author_pattern: "did:plc:programmer",
        category: TopicCategory::Tech,
    },
    CreatorSeedEntry {
        author_pattern: "did:plc:rustacean",
        category: TopicCategory::Tech,
    },
    CreatorSeedEntry {
        author_pattern: "did:plc:tech",
        category: TopicCategory::Tech,
    },
    CreatorSeedEntry {
        author_pattern: "tech.bsky.social",
        category: TopicCategory::Tech,
    },
    CreatorSeedEntry {
        author_pattern: "rustlang.bsky.social",
        category: TopicCategory::Tech,
    },
    CreatorSeedEntry {
        author_pattern: "linux.bsky.social",
        category: TopicCategory::Tech,
    },
    CreatorSeedEntry {
        author_pattern: "opensource.bsky.social",
        category: TopicCategory::Tech,
    },
    CreatorSeedEntry {
        author_pattern: "dev.bsky.social",
        category: TopicCategory::Tech,
    },
    CreatorSeedEntry {
        author_pattern: "software.bsky.social",
        category: TopicCategory::Tech,
    },
    CreatorSeedEntry {
        author_pattern: "github.bsky.social",
        category: TopicCategory::Tech,
    },
    // Science
    CreatorSeedEntry {
        author_pattern: "did:plc:science_seed",
        category: TopicCategory::Science,
    },
    CreatorSeedEntry {
        author_pattern: "did:plc:scientist",
        category: TopicCategory::Science,
    },
    CreatorSeedEntry {
        author_pattern: "did:plc:astronomy",
        category: TopicCategory::Science,
    },
    CreatorSeedEntry {
        author_pattern: "did:plc:biology",
        category: TopicCategory::Science,
    },
    CreatorSeedEntry {
        author_pattern: "did:plc:physics",
        category: TopicCategory::Science,
    },
    CreatorSeedEntry {
        author_pattern: "did:plc:space",
        category: TopicCategory::Science,
    },
    CreatorSeedEntry {
        author_pattern: "did:plc:nature",
        category: TopicCategory::Science,
    },
    CreatorSeedEntry {
        author_pattern: "did:plc:science",
        category: TopicCategory::Science,
    },
    CreatorSeedEntry {
        author_pattern: "science.bsky.social",
        category: TopicCategory::Science,
    },
    CreatorSeedEntry {
        author_pattern: "nature.bsky.social",
        category: TopicCategory::Science,
    },
    CreatorSeedEntry {
        author_pattern: "physics.bsky.social",
        category: TopicCategory::Science,
    },
    CreatorSeedEntry {
        author_pattern: "space.bsky.social",
        category: TopicCategory::Science,
    },
    CreatorSeedEntry {
        author_pattern: "climate.bsky.social",
        category: TopicCategory::Science,
    },
    CreatorSeedEntry {
        author_pattern: "nasa.bsky.social",
        category: TopicCategory::Science,
    },
    CreatorSeedEntry {
        author_pattern: "arxiv.bsky.social",
        category: TopicCategory::Science,
    },
    // News
    CreatorSeedEntry {
        author_pattern: "did:plc:news_seed",
        category: TopicCategory::News,
    },
    CreatorSeedEntry {
        author_pattern: "did:plc:journalist",
        category: TopicCategory::News,
    },
    CreatorSeedEntry {
        author_pattern: "did:plc:reporter",
        category: TopicCategory::News,
    },
    CreatorSeedEntry {
        author_pattern: "did:plc:times",
        category: TopicCategory::News,
    },
    CreatorSeedEntry {
        author_pattern: "did:plc:press",
        category: TopicCategory::News,
    },
    CreatorSeedEntry {
        author_pattern: "did:plc:breaking",
        category: TopicCategory::News,
    },
    CreatorSeedEntry {
        author_pattern: "did:plc:news",
        category: TopicCategory::News,
    },
    CreatorSeedEntry {
        author_pattern: "news.bsky.social",
        category: TopicCategory::News,
    },
    CreatorSeedEntry {
        author_pattern: "journalism.bsky.social",
        category: TopicCategory::News,
    },
    CreatorSeedEntry {
        author_pattern: "breaking.bsky.social",
        category: TopicCategory::News,
    },
    CreatorSeedEntry {
        author_pattern: "press.bsky.social",
        category: TopicCategory::News,
    },
    CreatorSeedEntry {
        author_pattern: "worldnews.bsky.social",
        category: TopicCategory::News,
    },
    CreatorSeedEntry {
        author_pattern: "reuters.bsky.social",
        category: TopicCategory::News,
    },
    CreatorSeedEntry {
        author_pattern: "apnews.bsky.social",
        category: TopicCategory::News,
    },
    // Culture
    CreatorSeedEntry {
        author_pattern: "did:plc:culture_seed",
        category: TopicCategory::Culture,
    },
    CreatorSeedEntry {
        author_pattern: "did:plc:writer",
        category: TopicCategory::Culture,
    },
    CreatorSeedEntry {
        author_pattern: "did:plc:author",
        category: TopicCategory::Culture,
    },
    CreatorSeedEntry {
        author_pattern: "did:plc:music",
        category: TopicCategory::Culture,
    },
    CreatorSeedEntry {
        author_pattern: "did:plc:cinema",
        category: TopicCategory::Culture,
    },
    CreatorSeedEntry {
        author_pattern: "did:plc:film",
        category: TopicCategory::Culture,
    },
    CreatorSeedEntry {
        author_pattern: "did:plc:books",
        category: TopicCategory::Culture,
    },
    CreatorSeedEntry {
        author_pattern: "did:plc:culture",
        category: TopicCategory::Culture,
    },
    CreatorSeedEntry {
        author_pattern: "culture.bsky.social",
        category: TopicCategory::Culture,
    },
    CreatorSeedEntry {
        author_pattern: "books.bsky.social",
        category: TopicCategory::Culture,
    },
    CreatorSeedEntry {
        author_pattern: "film.bsky.social",
        category: TopicCategory::Culture,
    },
    CreatorSeedEntry {
        author_pattern: "music.bsky.social",
        category: TopicCategory::Culture,
    },
    CreatorSeedEntry {
        author_pattern: "philosophy.bsky.social",
        category: TopicCategory::Culture,
    },
    CreatorSeedEntry {
        author_pattern: "history.bsky.social",
        category: TopicCategory::Culture,
    },
    CreatorSeedEntry {
        author_pattern: "cinema.bsky.social",
        category: TopicCategory::Culture,
    },
];

/// Matches an author DID or handle against curated starter creator seeds and domain keywords.
#[must_use]
pub fn match_creator_seed(author: &str) -> Option<TopicCategory> {
    let lower = author.to_ascii_lowercase();

    // 1. Direct seed pattern lookup
    for seed in CURATED_CREATOR_SEEDS {
        if lower == seed.author_pattern || lower.starts_with(seed.author_pattern) {
            return Some(seed.category);
        }
    }

    // 2. Tokenized author handle / DID matching
    for token in lower.split(|c: char| !c.is_alphanumeric()) {
        if token.is_empty() {
            continue;
        }
        match token {
            "art" | "artist" | "painter" | "illustrator" | "photographer" | "drawing"
            | "mastoart" | "designer" | "creative" => return Some(TopicCategory::Art),
            "tech" | "developer" | "coder" | "engineer" | "programmer" | "rustacean" | "linux"
            | "software" | "github" | "compiler" | "hacker" => return Some(TopicCategory::Tech),
            "science" | "scientist" | "astronomy" | "biology" | "physics" | "space" | "nature"
            | "climate" | "quantum" | "chemistry" | "nasa" | "arxiv" => {
                return Some(TopicCategory::Science)
            }
            "news" | "journalist" | "reporter" | "journalism" | "breaking" | "press" | "times"
            | "tribune" | "gazette" | "reuters" | "chronicle" => return Some(TopicCategory::News),
            "culture" | "writer" | "books" | "book" | "music" | "musician" | "cinema" | "film"
            | "movie" | "history" | "philosophy" | "literature" | "poetry" => {
                return Some(TopicCategory::Culture)
            }
            _ => {}
        }
    }

    None
}

/// Matches a post URI or hashtag string against topic domain keywords.
#[must_use]
pub fn match_uri_keywords(uri: &str) -> Option<TopicCategory> {
    let lower = uri.to_ascii_lowercase();

    for token in lower.split(|c: char| !c.is_alphanumeric()) {
        if token.is_empty() {
            continue;
        }
        match token {
            "art" | "arts" | "artwork" | "illustration" | "illustrator" | "drawing"
            | "painting" | "photo" | "photography" | "photographer" | "sketch" | "design"
            | "generativeart" | "mastoart" | "conceptart" | "3dart" | "digitalart"
            | "watercolor" | "creative" | "gallery" | "portrait" => {
                return Some(TopicCategory::Art)
            }
            "tech" | "technology" | "programming" | "coding" | "coder" | "rust" | "rustlang"
            | "python" | "golang" | "typescript" | "javascript" | "linux" | "ai" | "ml"
            | "machinelearning" | "software" | "dev" | "cloud" | "crypto" | "webdev"
            | "computerscience" | "opensource" | "backend" | "frontend" | "fullstack"
            | "kernel" | "database" => return Some(TopicCategory::Tech),
            "science" | "scientific" | "physics" | "physicist" | "astronomy" | "astrophysics"
            | "biology" | "biologist" | "chemistry" | "chemist" | "space" | "nasa" | "climate"
            | "genetics" | "neuroscience" | "quantum" | "ecology" | "geology" | "paleontology"
            | "evolution" | "telescope" | "cosmos" => return Some(TopicCategory::Science),
            "news" | "breaking" | "breakingnews" | "press" | "journalism" | "journalist"
            | "politics" | "political" | "election" | "worldnews" | "headline" | "economy"
            | "economics" | "investigative" | "report" | "reporting" | "daily" | "gazette" => {
                return Some(TopicCategory::News)
            }
            "culture" | "cultural" | "book" | "books" | "booksky" | "literature" | "literary"
            | "novel" | "music" | "musician" | "film" | "films" | "movie" | "movies" | "cinema"
            | "history" | "historical" | "philosophy" | "philosophical" | "gaming" | "poetry"
            | "poet" | "theatre" | "humanities" => return Some(TopicCategory::Culture),
            _ => {}
        }
    }

    None
}

/// Deterministic topic hash partition fallback for unclassified posts.
///
/// Ensures uniform and deterministic mapping across the 5 primary topic categories:
/// [`TopicCategory::Art`], [`TopicCategory::Tech`], [`TopicCategory::Science`],
/// [`TopicCategory::News`], [`TopicCategory::Culture`].
#[must_use]
pub fn deterministic_topic_fallback(post_id: u32, uri: &str) -> TopicCategory {
    let mut hash: u64 = 0xcbf2_9ce4_8422_2325;
    for &byte in uri.as_bytes() {
        hash ^= u64::from(byte);
        hash = hash.wrapping_mul(0x0100_0000_01b3);
    }
    hash ^= u64::from(post_id);
    hash = hash.wrapping_mul(0x0100_0000_01b3);

    let index = (hash % (NUM_TOPIC_CATEGORIES as u64)) as usize;
    TOPIC_CATEGORIES[index]
}

/// Classifies a post into a [`TopicCategory`] using creator seeds, URI/hashtag keywords,
/// or deterministic hash fallback.
#[must_use]
pub fn classify_post(post_id: u32, uri: &str, author_str: Option<&str>) -> TopicCategory {
    if let Some(author) = author_str {
        if let Some(category) = match_creator_seed(author) {
            return category;
        }
    }

    if let Some(category) = match_uri_keywords(uri) {
        return category;
    }

    deterministic_topic_fallback(post_id, uri)
}

/// Interleaves candidates round-robin across topic buckets with graceful backfill.
///
/// Ensures single-topic viral spikes cannot monopolize the top positions in the feed,
/// while guaranteeing representation from all non-empty topic domains.
#[must_use]
pub fn interleave_topic_buckets(
    buckets: &[Vec<ScoredPost>; NUM_TOPIC_CATEGORIES],
) -> Vec<ScoredPost> {
    let total_candidates: usize = buckets.iter().map(Vec::len).sum();
    if total_candidates == 0 {
        return Vec::new();
    }

    let mut result = Vec::with_capacity(total_candidates);
    let max_len = buckets.iter().map(Vec::len).max().unwrap_or(0);

    for round in 0..max_len {
        for bucket in buckets {
            if round < bucket.len() {
                result.push(bucket[round].clone());
            }
        }
    }

    result
}

/// Blends top exploitation candidates with exploration serendipity candidates.
fn apply_serendipity(
    posts: Vec<ScoredPost>,
    explore_ratio: f32,
    _primary_source: RecommendationSource,
) -> Vec<ScoredPost> {
    let total = posts.len();
    let explore_count = ((total as f32) * explore_ratio).round() as usize;
    if explore_count == 0 || explore_count >= total {
        return posts;
    }

    let exploit_count = total - explore_count;
    let mut result = Vec::with_capacity(total);

    // Exploit top items
    for p in posts.iter().take(exploit_count) {
        result.push(p.clone());
    }

    // Explore remaining items with adjusted source tag
    for p in posts.iter().skip(exploit_count) {
        let mut expl = p.clone();
        expl.source = RecommendationSource::ExplorationSerendipity;
        result.push(expl);
    }

    result
}

/// Paginates candidate posts using stable, deterministic offset cursors.
fn paginate_posts(
    posts: &[ScoredPost],
    limit: usize,
    cursor: Option<&str>,
) -> (Vec<ScoredPost>, Option<String>) {
    let start_idx = cursor.map_or(0, |c| {
        c.parse::<usize>().unwrap_or_else(|_| {
            // Resilient Base64 decode fallback
            use base64::engine::general_purpose::URL_SAFE_NO_PAD;
            use base64::Engine;
            URL_SAFE_NO_PAD
                .decode(c)
                .ok()
                .and_then(|bytes| String::from_utf8(bytes).ok())
                .and_then(|s| s.parse::<usize>().ok())
                .unwrap_or(0)
        })
    });

    if start_idx >= posts.len() {
        return (Vec::new(), None);
    }

    let effective_limit = if limit == 0 {
        DEFAULT_PAGE_LIMIT
    } else {
        limit
    };

    let end_idx = (start_idx + effective_limit).min(posts.len());
    let page = posts[start_idx..end_idx].to_vec();

    let next_cursor = if end_idx < posts.len() {
        Some(end_idx.to_string())
    } else {
        None
    };

    (page, next_cursor)
}

/// Helper for defensive system time computation.
fn current_time_secs() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(BLUESKY_EPOCH_SECS, |d| d.as_secs())
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used, clippy::panic, missing_docs)]
mod tests {
    use super::*;
    use crate::types::SignalType;
    use ahash::AHashSet;

    #[test]
    fn test_recommender_creation_and_accessors() {
        let interner = Arc::new(StringInterner::new());
        let graph = Arc::new(GraphStore::new());
        let rec = Recommender::new(Arc::clone(&interner), Arc::clone(&graph));

        assert_eq!(rec.interner().len(), 0);
        assert_eq!(rec.graph().stats().total_users, 0);
    }

    #[test]
    fn test_tier1_traversal_and_scoring() {
        let interner = Arc::new(StringInterner::new());
        let graph = Arc::new(GraphStore::new());

        let viewer = interner.intern("did:plc:viewer");
        let co_user = interner.intern("did:plc:co_user");
        let author = interner.intern("did:plc:author");

        let seed_post = interner.intern("at://did:plc:author/app.bsky.feed.post/seed");
        let seed_post_2 = interner.intern("at://did:plc:author/app.bsky.feed.post/seed_2");
        let cand_post = interner.intern("at://did:plc:author/app.bsky.feed.post/cand");

        let now = BLUESKY_EPOCH_SECS + 10_000;

        graph.record_post_meta(seed_post, author, None, None, now - 500);
        graph.record_post_meta(seed_post_2, author, None, None, now - 500);
        graph.record_post_meta(cand_post, author, None, None, now - 300);

        // Viewer likes seed posts (2 shared posts with co_user)
        graph.record_interaction(viewer, seed_post, SignalType::Like, now - 200);
        graph.record_interaction(viewer, seed_post_2, SignalType::Like, now - 200);
        // Co-user likes seed posts and cand post
        graph.record_interaction(co_user, seed_post, SignalType::Like, now - 180);
        graph.record_interaction(co_user, seed_post_2, SignalType::Like, now - 180);
        graph.record_interaction(co_user, cand_post, SignalType::Repost, now - 150);

        let rec = Recommender::new(interner, graph);
        let dials = RecommendationDials::default();
        let candidates = rec.traverse_tier1(viewer, &dials, now);

        assert_ne!(candidates, Vec::new());
        // Candidate post should be discovered
        assert!(candidates.iter().any(|c| c.post_id == cand_post));
    }

    #[test]
    fn test_tier2_follow_walk_traversal() {
        let interner = Arc::new(StringInterner::new());
        let graph = Arc::new(GraphStore::new());

        let viewer = interner.intern("did:plc:viewer");
        let followed = interner.intern("did:plc:followed");
        let author = interner.intern("did:plc:author");
        let post = interner.intern("at://did:plc:author/app.bsky.feed.post/1");

        let now = BLUESKY_EPOCH_SECS + 10_000;
        graph.record_post_meta(post, author, None, None, now - 100);
        graph.record_follow(viewer, followed);
        graph.record_interaction(followed, post, SignalType::Like, now - 50);

        let rec = Recommender::new(interner, graph);
        let dials = RecommendationDials::default();
        let candidates = rec.traverse_tier2(viewer, &dials, now);

        assert_eq!(candidates.len(), 1);
        assert_eq!(candidates[0].post_id, post);
        assert_eq!(candidates[0].source, RecommendationSource::Tier2FollowWalk);
    }

    #[test]
    fn test_author_diversity_enforced() {
        let interner = Arc::new(StringInterner::new());
        let graph = Arc::new(GraphStore::new());

        let viewer = interner.intern("did:plc:viewer");
        let followed = interner.intern("did:plc:followed");
        let dominant_author = interner.intern("did:plc:dominant_author");

        let now = BLUESKY_EPOCH_SECS + 10_000;
        graph.record_follow(viewer, followed);

        // Dominant author has 5 posts liked by followed
        for i in 1..=5 {
            let pid = interner.intern(&format!("at://did:plc:dominant_author/post/{i}"));
            graph.record_post_meta(pid, dominant_author, None, None, now - 100);
            graph.record_interaction(followed, pid, SignalType::Like, now - 50);
        }

        let rec = Recommender::new(interner, graph);
        let dials = RecommendationDials {
            min_likes: 1,
            ..Default::default()
        };
        let res = rec.recommend(Some("did:plc:viewer"), &dials, now).unwrap();

        // Max 2 posts from dominant_author allowed
        let author_posts_count = res
            .posts
            .iter()
            .filter(|p| p.author_id == dominant_author)
            .count();
        assert_eq!(author_posts_count, 2);
    }

    #[test]
    fn test_thread_dampening_enforced() {
        let interner = Arc::new(StringInterner::new());
        let graph = Arc::new(GraphStore::new());

        let viewer = interner.intern("did:plc:viewer");
        let followed = interner.intern("did:plc:followed");
        let author1 = interner.intern("did:plc:author1");
        let author2 = interner.intern("did:plc:author2");

        let root_post = interner.intern("at://did:plc:author1/post/root");
        let reply_post = interner.intern("at://did:plc:author2/post/reply");

        let now = BLUESKY_EPOCH_SECS + 10_000;
        graph.record_post_meta(root_post, author1, None, None, now - 100);
        graph.record_post_meta(
            reply_post,
            author2,
            Some(root_post),
            Some(root_post),
            now - 50,
        );

        graph.record_follow(viewer, followed);
        graph.record_interaction(followed, root_post, SignalType::Like, now - 40);
        graph.record_interaction(followed, reply_post, SignalType::Like, now - 30);

        let rec = Recommender::new(interner, graph);
        let dials = RecommendationDials {
            min_likes: 1,
            ..Default::default()
        };
        let res = rec.recommend(Some("did:plc:viewer"), &dials, now).unwrap();

        // Only 1 post from the root conversation tree
        assert_eq!(res.posts.len(), 1);
    }

    #[test]
    fn test_pagination_and_cursor() {
        let interner = Arc::new(StringInterner::new());
        let graph = Arc::new(GraphStore::new());

        let viewer = interner.intern("did:plc:viewer");
        let followed = interner.intern("did:plc:followed");

        let now = BLUESKY_EPOCH_SECS + 10_000;
        graph.record_follow(viewer, followed);

        for i in 1..=10 {
            let author = interner.intern(&format!("did:plc:author_{i}"));
            let pid = interner.intern(&format!("at://did:plc:author_{i}/post/1"));
            graph.record_post_meta(pid, author, None, None, now - 100);
            graph.record_interaction(followed, pid, SignalType::Like, now - 50);
        }

        let rec = Recommender::new(interner, graph);
        let dials = RecommendationDials {
            limit: 4,
            min_likes: 1,
            ..Default::default()
        };

        let page1 = rec.recommend(Some("did:plc:viewer"), &dials, now).unwrap();
        assert_eq!(page1.posts.len(), 4);
        assert_eq!(page1.cursor.as_deref(), Some("4"));

        let dials2 = RecommendationDials {
            limit: 4,
            cursor: page1.cursor,
            min_likes: 1,
            ..Default::default()
        };
        let page2 = rec.recommend(Some("did:plc:viewer"), &dials2, now).unwrap();
        assert_eq!(page2.posts.len(), 4);
        assert_eq!(page2.cursor.as_deref(), Some("8"));

        let dials3 = RecommendationDials {
            limit: 4,
            cursor: page2.cursor,
            min_likes: 1,
            ..Default::default()
        };
        let page3 = rec.recommend(Some("did:plc:viewer"), &dials3, now).unwrap();
        assert_eq!(page3.posts.len(), 2);
        assert_eq!(page3.cursor, None);
    }

    #[test]
    fn test_explainability_trace_populated() {
        let interner = Arc::new(StringInterner::new());
        let graph = Arc::new(GraphStore::new());

        let viewer = interner.intern("did:plc:viewer");
        let followed = interner.intern("did:plc:followed");
        let author = interner.intern("did:plc:author");
        let post = interner.intern("at://did:plc:author/post/1");

        let now = BLUESKY_EPOCH_SECS + 10_000;
        graph.record_post_meta(post, author, None, None, now - 100);
        graph.record_follow(viewer, followed);
        graph.record_interaction(followed, post, SignalType::Like, now - 50);

        let rec = Recommender::new(interner, graph);
        let dials = RecommendationDials {
            explain: true,
            min_likes: 1,
            ..Default::default()
        };

        let res = rec.recommend(Some("did:plc:viewer"), &dials, now).unwrap();
        assert_eq!(res.posts.len(), 1);
        let explain = res.posts[0].explain.as_ref().unwrap();
        assert!(explain.contains("source=tier2_follow_walk"));
        assert!(explain.contains("score="));
        assert!(explain.contains("root_id="));
    }

    #[test]
    fn test_impression_store_hard_suppression_and_decay_evaluation() {
        let store = ImpressionStore::new(100);
        let viewer_id = 42;
        let post_id = 100;
        let served_at = 1_000_000;

        store.record_impressions(viewer_id, &[post_id], served_at);

        // Immediately viewed (dt = 0 to 100s): smoothly dampened with minimum floor of 0.15
        let mult_100s = store
            .evaluate_fatigue_penalty(viewer_id, post_id, served_at + 100)
            .unwrap();
        let expected_100s = (1.0 - FATIGUE_MIN_FLOOR).mul_add(
            1.0 - (-100.0f32 / FATIGUE_TAU_SECS).exp(),
            FATIGUE_MIN_FLOOR,
        );
        assert!((mult_100s - expected_100s).abs() < 1e-4);
        assert!(mult_100s >= FATIGUE_MIN_FLOOR);

        // At 30m (1800s): smooth exponential recovery
        let mult_30m = store
            .evaluate_fatigue_penalty(viewer_id, post_id, served_at + 1800)
            .unwrap();
        let expected_30m = (1.0 - FATIGUE_MIN_FLOOR).mul_add(
            1.0 - (-1800.0f32 / FATIGUE_TAU_SECS).exp(),
            FATIGUE_MIN_FLOOR,
        );
        assert!((mult_30m - expected_30m).abs() < 1e-4);

        // At 2h (7200s): soft decay at tau
        let mult_2h = store
            .evaluate_fatigue_penalty(viewer_id, post_id, served_at + 7200)
            .unwrap();
        let expected_2h =
            (1.0 - FATIGUE_MIN_FLOOR).mul_add(1.0 - (-1.0f32).exp(), FATIGUE_MIN_FLOOR); // 0.15 + 0.85 * (1 - 1/e) ≈ 0.6873
        assert!((mult_2h - expected_2h).abs() < 1e-4);

        // At 6h (21600s): full recovery
        let mult_6h = store
            .evaluate_fatigue_penalty(viewer_id, post_id, served_at + 21600)
            .unwrap();
        assert_eq!(mult_6h, 1.0);

        // Unseen post receives 1.0
        assert_eq!(
            store.evaluate_fatigue_penalty(viewer_id, 999, served_at + 100),
            Some(1.0)
        );
    }

    #[test]
    fn test_recommender_record_impressions_and_anti_fatigue_recommendation() {
        let interner = Arc::new(StringInterner::new());
        let graph = Arc::new(GraphStore::new());

        let viewer = interner.intern("did:plc:viewer");
        let followed = interner.intern("did:plc:followed");
        let author = interner.intern("did:plc:author");

        let p1 = interner.intern("at://did:plc:author/post/1");
        let p2 = interner.intern("at://did:plc:author/post/2");

        let now = BLUESKY_EPOCH_SECS + 10_000;
        graph.record_post_meta(p1, author, None, None, now - 100);
        graph.record_post_meta(p2, author, None, None, now - 100);
        graph.record_follow(viewer, followed);
        graph.record_interaction(followed, p1, SignalType::Like, now - 50);
        graph.record_interaction(followed, p2, SignalType::Like, now - 50);

        let rec = Recommender::new(interner, graph);
        let dials = RecommendationDials {
            min_likes: 1,
            ..Default::default()
        };

        // Initial recommendation returns both posts
        let initial = rec.recommend(Some("did:plc:viewer"), &dials, now).unwrap();
        assert_eq!(initial.posts.len(), 2);

        // Record impression for p1
        rec.record_impressions(Some("did:plc:viewer"), &[p1], now);

        // Immediate refresh (at now + 60s): p1 is smoothly dampened, so fresh p2 ranks #1 and p1 is ranked #2
        let refresh = rec
            .recommend(Some("did:plc:viewer"), &dials, now + 60)
            .unwrap();
        assert_eq!(refresh.posts.len(), 2);
        assert_eq!(refresh.posts[0].post_id, p2); // fresh p2 ranked first
        assert_eq!(refresh.posts[1].post_id, p1); // seen p1 pushed down to second

        // 2 hours later (now + 7200): p1 has recovered more score but is still ranked below fresh p2
        let later = rec
            .recommend(Some("did:plc:viewer"), &dials, now + 7200)
            .unwrap();
        assert_eq!(later.posts.len(), 2);
        assert_eq!(later.posts[0].post_id, p2); // fresh p2 ranked first
        assert_eq!(later.posts[1].post_id, p1); // recovering p1 ranked second
    }

    #[test]
    fn test_viewer_impression_history_capacity_bounding() {
        let mut history = ViewerImpressionHistory::new(3);
        history.record_impression(1, 100);
        history.record_impression(2, 200);
        history.record_impression(3, 300);
        assert_eq!(history.len(), 3);
        assert!(history.contains(1));

        // 4th impression evicts post 1
        history.record_impression(4, 400);
        assert_eq!(history.len(), 3);
        assert!(!history.contains(1));
        assert!(history.contains(2));
        assert!(history.contains(3));
        assert!(history.contains(4));
    }

    #[test]
    fn test_creator_seed_matching() {
        assert_eq!(
            match_creator_seed("did:plc:art_seed"),
            Some(TopicCategory::Art)
        );
        assert_eq!(
            match_creator_seed("tech.bsky.social"),
            Some(TopicCategory::Tech)
        );
        assert_eq!(
            match_creator_seed("science.bsky.social"),
            Some(TopicCategory::Science)
        );
        assert_eq!(
            match_creator_seed("news.bsky.social"),
            Some(TopicCategory::News)
        );
        assert_eq!(
            match_creator_seed("culture.bsky.social"),
            Some(TopicCategory::Culture)
        );
        assert_eq!(match_creator_seed("did:plc:random_user_12345"), None);
    }

    #[test]
    fn test_uri_keyword_matching() {
        assert_eq!(
            match_uri_keywords("at://did:plc:user/app.bsky.feed.post/my_cool_drawing_art"),
            Some(TopicCategory::Art)
        );
        assert_eq!(
            match_uri_keywords("at://did:plc:user/app.bsky.feed.post/rust_compiler_optimization"),
            Some(TopicCategory::Tech)
        );
        assert_eq!(
            match_uri_keywords("at://did:plc:user/app.bsky.feed.post/quantum_physics_paper"),
            Some(TopicCategory::Science)
        );
        assert_eq!(
            match_uri_keywords("at://did:plc:user/app.bsky.feed.post/breakingnews_election_update"),
            Some(TopicCategory::News)
        );
        assert_eq!(
            match_uri_keywords("at://did:plc:user/app.bsky.feed.post/booksky_novel_review"),
            Some(TopicCategory::Culture)
        );
        assert_eq!(
            match_uri_keywords("at://did:plc:user/app.bsky.feed.post/3k1234567"),
            None
        );
    }

    #[test]
    fn test_deterministic_topic_fallback_consistency_and_distribution() {
        let uri = "at://did:plc:anon/app.bsky.feed.post/3kgeneric123";
        let cat1 = deterministic_topic_fallback(42, uri);
        let cat2 = deterministic_topic_fallback(42, uri);
        assert_eq!(cat1, cat2);

        // Verify that across various posts, all 5 categories are hit
        let mut counts = [0usize; 5];
        for pid in 1..=500 {
            let sample_uri = format!("at://did:plc:anon/app.bsky.feed.post/post_{pid}");
            let cat = deterministic_topic_fallback(pid, &sample_uri);
            counts[cat.to_index()] += 1;
        }

        for &c in &counts {
            assert!(
                c > 50,
                "Bucket count {c} should be well-represented across 500 posts"
            );
        }
    }

    #[test]
    fn test_interleave_topic_buckets_round_robin_and_backfill() {
        let mut buckets: [Vec<ScoredPost>; NUM_TOPIC_CATEGORIES] = Default::default();

        // 1 Art, 3 Tech, 1 Science, 0 News, 0 Culture
        buckets[TopicCategory::Art.to_index()].push(ScoredPost {
            post_id: 1,
            uri: "at://did:plc:art/post/1".into(),
            author_id: 10,
            score: 100.0,
            source: RecommendationSource::Tier3VelocityPool,
            explain: None,
        });

        for i in 1..=3 {
            buckets[TopicCategory::Tech.to_index()].push(ScoredPost {
                post_id: 10 + i,
                uri: format!("at://did:plc:tech/post/{i}").into(),
                author_id: 20,
                score: 90.0,
                source: RecommendationSource::Tier3VelocityPool,
                explain: None,
            });
        }

        buckets[TopicCategory::Science.to_index()].push(ScoredPost {
            post_id: 30,
            uri: "at://did:plc:sci/post/1".into(),
            author_id: 30,
            score: 80.0,
            source: RecommendationSource::Tier3VelocityPool,
            explain: None,
        });

        let interleaved = interleave_topic_buckets(&buckets);
        assert_eq!(interleaved.len(), 5);

        // Round 0: Art(1), Tech(11), Science(30)
        assert_eq!(interleaved[0].post_id, 1);
        assert_eq!(interleaved[1].post_id, 11);
        assert_eq!(interleaved[2].post_id, 30);

        // Round 1: Tech(12)
        assert_eq!(interleaved[3].post_id, 12);

        // Round 2: Tech(13)
        assert_eq!(interleaved[4].post_id, 13);
    }

    #[test]
    fn test_traverse_tier3_topic_diversity_interleaving() {
        let interner = Arc::new(StringInterner::new());
        let graph = Arc::new(GraphStore::new());
        let now = BLUESKY_EPOCH_SECS + 10_000;

        let art_author = interner.intern("did:plc:art_seed");
        let tech_author = interner.intern("did:plc:tech_seed");
        let sci_author = interner.intern("did:plc:science_seed");

        let art_post = interner.intern("at://did:plc:art_seed/post/1");
        let tech_post = interner.intern("at://did:plc:tech_seed/post/1");
        let sci_post = interner.intern("at://did:plc:science_seed/post/1");

        graph.record_post_meta(art_post, art_author, None, None, now - 100);
        graph.record_post_meta(tech_post, tech_author, None, None, now - 100);
        graph.record_post_meta(sci_post, sci_author, None, None, now - 100);

        // Simulate interaction velocity
        let liker = interner.intern("did:plc:liker");
        graph.record_interaction(liker, art_post, SignalType::Like, now - 50);
        graph.record_interaction(liker, tech_post, SignalType::Like, now - 40);
        graph.record_interaction(liker, sci_post, SignalType::Like, now - 30);

        let rec = Recommender::new(interner, graph);
        let dials = RecommendationDials {
            explain: true,
            min_likes: 1,
            ..Default::default()
        };

        let tier3_candidates = rec.traverse_tier3(&dials, now);
        assert_eq!(tier3_candidates.len(), 3);

        // Verify that candidates from Art, Tech, Science are all present
        let mut categories_found = AHashSet::new();
        for cand in &tier3_candidates {
            if let Some(ref exp) = cand.explain {
                for cat in &TOPIC_CATEGORIES {
                    if exp.contains(&format!("topic={}", cat.as_str())) {
                        categories_found.insert(*cat);
                    }
                }
            }
        }

        assert!(categories_found.contains(&TopicCategory::Art));
        assert!(categories_found.contains(&TopicCategory::Tech));
        assert!(categories_found.contains(&TopicCategory::Science));
    }

    #[test]
    fn test_traverse_tier1_single_overlap_filtered_out() {
        let interner = Arc::new(StringInterner::new());
        let graph = Arc::new(GraphStore::new());
        let now = BLUESKY_EPOCH_SECS + 50_000;

        let viewer = interner.intern("did:plc:viewer");
        let single_overlap_user = interner.intern("did:plc:single_overlap");
        let multi_overlap_user = interner.intern("did:plc:multi_overlap");
        let author = interner.intern("did:plc:author");

        let p_shared1 = interner.intern("at://did:plc:author/post/shared1");
        let p_shared2 = interner.intern("at://did:plc:author/post/shared2");
        let p_single = interner.intern("at://did:plc:author/post/single_only");

        let cand_single = interner.intern("at://did:plc:author/post/cand_single");
        let cand_multi = interner.intern("at://did:plc:author/post/cand_multi");

        for &p in &[p_shared1, p_shared2, p_single, cand_single, cand_multi] {
            graph.record_post_meta(p, author, None, None, now - 1000);
        }

        // Viewer likes 10 padding posts + shared1 + shared2 + single
        for i in 1..=10 {
            let pad = interner.intern(&format!("at://did:plc:author/post/pad_{i}"));
            graph.record_post_meta(pad, author, None, None, now - 1000);
            graph.record_interaction(viewer, pad, SignalType::Like, now - 500);
        }
        graph.record_interaction(viewer, p_shared1, SignalType::Like, now - 400);
        graph.record_interaction(viewer, p_shared2, SignalType::Like, now - 400);
        graph.record_interaction(viewer, p_single, SignalType::Like, now - 400);

        // single_overlap_user ONLY shares p_single (overlap = 1)
        graph.record_interaction(single_overlap_user, p_single, SignalType::Like, now - 300);
        graph.record_interaction(
            single_overlap_user,
            cand_single,
            SignalType::Like,
            now - 200,
        );

        // multi_overlap_user shares p_shared1 AND p_shared2 (overlap = 2)
        graph.record_interaction(multi_overlap_user, p_shared1, SignalType::Like, now - 300);
        graph.record_interaction(multi_overlap_user, p_shared2, SignalType::Like, now - 300);
        graph.record_interaction(multi_overlap_user, cand_multi, SignalType::Like, now - 200);

        let rec = Recommender::new(interner, graph);
        let dials = RecommendationDials::default();
        let candidates = rec.traverse_tier1(viewer, &dials, now);

        let candidate_uris: Vec<&str> = candidates.iter().map(|c| c.uri.as_str()).collect();

        // cand_multi must be present because multi_overlap_user has overlap >= 2
        assert!(candidate_uris.contains(&"at://did:plc:author/post/cand_multi"));

        // cand_single must NOT be present because single_overlap_user only has overlap = 1 (< 2)
        assert!(!candidate_uris.contains(&"at://did:plc:author/post/cand_single"));
    }

    #[test]
    fn test_find_taste_twins_bayesian_confidence_and_single_overlap_filtering() {
        let interner = Arc::new(StringInterner::new());
        let graph = Arc::new(GraphStore::new());
        let now = BLUESKY_EPOCH_SECS + 50_000;

        let viewer = interner.intern("did:plc:viewer");
        let twin_1_overlap = interner.intern("did:plc:twin_1");
        let twin_2_overlap = interner.intern("did:plc:twin_2");
        let twin_3_overlap = interner.intern("did:plc:twin_3");
        let author = interner.intern("did:plc:author");

        let p1 = interner.intern("at://did:plc:author/post/1");
        let p2 = interner.intern("at://did:plc:author/post/2");
        let p3 = interner.intern("at://did:plc:author/post/3");
        let p4 = interner.intern("at://did:plc:author/post/4");
        let p5 = interner.intern("at://did:plc:author/post/5");
        let p6 = interner.intern("at://did:plc:author/post/6");

        for &p in &[p1, p2, p3, p4, p5, p6] {
            graph.record_post_meta(p, author, None, None, now - 1000);
        }

        // Viewer likes p1, p2, p3, p4 (len = 4)
        graph.record_interaction(viewer, p1, SignalType::Like, now - 500);
        graph.record_interaction(viewer, p2, SignalType::Like, now - 500);
        graph.record_interaction(viewer, p3, SignalType::Like, now - 500);
        graph.record_interaction(viewer, p4, SignalType::Like, now - 500);

        // twin_1_overlap only likes p1 (overlap = 1) -> must be filtered out
        graph.record_interaction(twin_1_overlap, p1, SignalType::Like, now - 400);

        // twin_2_overlap likes p1, p2 (len = 2, overlap = 2)
        // raw cosine = 2 / sqrt(4 * 2) = 2 / sqrt(8) ≈ 0.7071
        // confidence = 0.7071 * (2 / (2 + 3)) = 0.7071 * 0.40 ≈ 0.2828
        graph.record_interaction(twin_2_overlap, p1, SignalType::Like, now - 400);
        graph.record_interaction(twin_2_overlap, p2, SignalType::Like, now - 400);

        // twin_3_overlap likes p2, p3, p4, p5, p6 (len = 5, overlap = 3)
        // raw cosine = 3 / sqrt(4 * 5) = 3 / sqrt(20) ≈ 0.6708
        // confidence = 0.6708 * (3 / (3 + 3)) = 0.6708 * 0.50 ≈ 0.3354
        graph.record_interaction(twin_3_overlap, p2, SignalType::Like, now - 400);
        graph.record_interaction(twin_3_overlap, p3, SignalType::Like, now - 400);
        graph.record_interaction(twin_3_overlap, p4, SignalType::Like, now - 400);
        graph.record_interaction(twin_3_overlap, p5, SignalType::Like, now - 400);
        graph.record_interaction(twin_3_overlap, p6, SignalType::Like, now - 400);

        let rec = Recommender::new(interner, graph);
        let resp = rec.find_taste_twins("did:plc:viewer", 10).unwrap();

        // 1-overlap twin must be excluded
        assert_eq!(resp.twins.len(), 2);
        assert!(!resp.twins.iter().any(|t| t.user_did == "did:plc:twin_1"));

        // twin_3 has higher confidence (0.3354) than twin_2 (0.2828), despite twin_2 having higher raw cosine!
        assert_eq!(resp.twins[0].user_did, "did:plc:twin_3");
        let expected_conf_3 = (3.0 / (4.0 * 5.0f32).sqrt()) * (3.0 / 6.0);
        assert!((resp.twins[0].similarity_score - expected_conf_3).abs() < 1e-4);
        assert_eq!(resp.twins[0].shared_posts_count, 3);

        assert_eq!(resp.twins[1].user_did, "did:plc:twin_2");
        let expected_conf_2 = (2.0 / (4.0 * 2.0f32).sqrt()) * (2.0 / 5.0);
        assert!((resp.twins[1].similarity_score - expected_conf_2).abs() < 1e-4);
        assert_eq!(resp.twins[1].shared_posts_count, 2);
    }

    #[test]
    fn test_pagination_with_live_impression_recording_no_skipped_or_duplicate_posts() {
        let interner = Arc::new(StringInterner::new());
        let graph = Arc::new(GraphStore::new());
        let now = BLUESKY_EPOCH_SECS + 50_000;

        let viewer = interner.intern("did:plc:paginated_viewer");
        let co_user = interner.intern("did:plc:paginated_co_user");
        let author = interner.intern("did:plc:paginated_author");

        let seed1 = interner.intern("at://did:plc:paginated_author/post/seed1");
        let seed2 = interner.intern("at://did:plc:paginated_author/post/seed2");
        graph.record_post_meta(seed1, author, None, None, now - 1000);
        graph.record_post_meta(seed2, author, None, None, now - 1000);
        graph.record_interaction(viewer, seed1, SignalType::Like, now - 900);
        graph.record_interaction(viewer, seed2, SignalType::Like, now - 900);
        graph.record_interaction(co_user, seed1, SignalType::Like, now - 800);
        graph.record_interaction(co_user, seed2, SignalType::Like, now - 800);

        for idx in 0..25 {
            let post_author = interner.intern(&format!("did:plc:paginated_author_{idx:02}"));
            let pid = interner.intern(&format!(
                "at://did:plc:paginated_author_{idx:02}/post/cand_{idx:02}"
            ));
            graph.record_post_meta(pid, post_author, None, None, now - 500 + idx);
            graph.record_interaction(co_user, pid, SignalType::Like, now - 400 + idx);
            // Meet default min_likes = 3
            for liker in 0..3 {
                let lid = interner.intern(&format!("did:plc:liker_{idx}_{liker}"));
                graph.record_interaction(lid, pid, SignalType::Like, now - 300);
            }
        }

        let rec = Recommender::new(Arc::clone(&interner), Arc::clone(&graph));

        // 1. Fetch full 20-post reference list before impressions
        let full_dials = RecommendationDials {
            limit: 20,
            cursor: None,
            ..RecommendationDials::default()
        };
        let full_baseline = rec
            .recommend(Some("did:plc:paginated_viewer"), &full_dials, now)
            .unwrap();
        assert_eq!(full_baseline.posts.len(), 20);
        let expected_uris: Vec<String> = full_baseline
            .posts
            .iter()
            .map(|p| p.uri.to_string())
            .collect();

        // 2. Fetch Page 1 (limit = 10, cursor = None) and record impressions as the server does
        let page1_dials = RecommendationDials {
            limit: 10,
            cursor: None,
            ..RecommendationDials::default()
        };
        let page1 = rec
            .recommend(Some("did:plc:paginated_viewer"), &page1_dials, now)
            .unwrap();
        assert_eq!(page1.posts.len(), 10);
        assert_eq!(page1.cursor.as_deref(), Some("10"));
        let page1_ids: Vec<u32> = page1.posts.iter().map(|p| p.post_id).collect();
        rec.impression_store()
            .record_impressions(viewer, &page1_ids, now);

        // 3. Fetch Page 2 (limit = 10, cursor = Some("10")) AFTER Page 1 impressions were recorded
        let page2_dials = RecommendationDials {
            limit: 10,
            cursor: page1.cursor.clone(),
            ..RecommendationDials::default()
        };
        let page2 = rec
            .recommend(Some("did:plc:paginated_viewer"), &page2_dials, now)
            .unwrap();
        assert_eq!(page2.posts.len(), 10);

        let mut combined_uris: Vec<String> =
            page1.posts.iter().map(|p| p.uri.to_string()).collect();
        combined_uris.extend(page2.posts.iter().map(|p| p.uri.to_string()));

        // Page 1 + Page 2 must match the contiguous 20-post sequence with zero skipped or duplicate posts
        assert_eq!(combined_uris, expected_uris);
    }

    #[test]
    fn test_block_event_filtering_across_recommendations_and_taste_twins() {
        let interner = Arc::new(StringInterner::new());
        let graph = Arc::new(GraphStore::new());
        let now = BLUESKY_EPOCH_SECS + 50_000;

        let viewer = interner.intern("did:plc:block_viewer");
        let blocked_twin = interner.intern("did:plc:blocked_twin");
        let clean_twin = interner.intern("did:plc:clean_twin");
        let blocked_author = interner.intern("did:plc:blocked_author");
        let clean_author = interner.intern("did:plc:clean_author");

        let seed1 = interner.intern("at://did:plc:clean_author/post/seed1");
        let seed2 = interner.intern("at://did:plc:clean_author/post/seed2");
        let cand_from_blocked_twin =
            interner.intern("at://did:plc:clean_author/post/from_blocked_twin");
        let cand_by_blocked_author =
            interner.intern("at://did:plc:blocked_author/post/by_blocked_author");
        let cand_clean = interner.intern("at://did:plc:clean_author/post/cand_clean");

        graph.record_post_meta(seed1, clean_author, None, None, now - 1000);
        graph.record_post_meta(seed2, clean_author, None, None, now - 1000);
        graph.record_post_meta(cand_from_blocked_twin, clean_author, None, None, now - 500);
        graph.record_post_meta(
            cand_by_blocked_author,
            blocked_author,
            None,
            None,
            now - 500,
        );
        graph.record_post_meta(cand_clean, clean_author, None, None, now - 500);

        // Shared likes
        for &u in &[viewer, blocked_twin, clean_twin] {
            graph.record_interaction(u, seed1, SignalType::Like, now - 800);
            graph.record_interaction(u, seed2, SignalType::Like, now - 800);
        }

        // blocked_twin likes cand_from_blocked_twin
        graph.record_interaction(
            blocked_twin,
            cand_from_blocked_twin,
            SignalType::Like,
            now - 400,
        );
        // clean_twin likes cand_by_blocked_author and cand_clean
        graph.record_interaction(
            clean_twin,
            cand_by_blocked_author,
            SignalType::Like,
            now - 400,
        );
        graph.record_interaction(clean_twin, cand_clean, SignalType::Like, now - 400);

        for &p in &[cand_from_blocked_twin, cand_by_blocked_author, cand_clean] {
            for liker in 0..3 {
                let lid = interner.intern(&format!("did:plc:extra_liker_{p}_{liker}"));
                graph.record_interaction(lid, p, SignalType::Like, now - 300);
            }
        }

        // Viewer blocks blocked_twin, and blocked_author blocks viewer (mutual block directions)
        graph.record_block(viewer, blocked_twin);
        graph.record_block(blocked_author, viewer);

        let rec = Recommender::new(Arc::clone(&interner), Arc::clone(&graph));

        // 1. Taste twins must exclude blocked_twin
        let twins = rec.find_taste_twins("did:plc:block_viewer", 10).unwrap();
        assert_eq!(twins.twins.len(), 1);
        assert_eq!(twins.twins[0].user_did, "did:plc:clean_twin");

        // 2. Tier 1 co-interactor walk must exclude cand_from_blocked_twin and cand_by_blocked_author
        let dials = RecommendationDials {
            min_likes: 1,
            ..RecommendationDials::default()
        };
        let tier1_cands = rec.traverse_tier1(viewer, &dials, now);
        let tier1_uris: Vec<&str> = tier1_cands.iter().map(|p| p.uri.as_str()).collect();
        assert!(tier1_uris.contains(&"at://did:plc:clean_author/post/cand_clean"));
        assert!(!tier1_uris.contains(&"at://did:plc:clean_author/post/from_blocked_twin"));
        assert!(!tier1_uris.contains(&"at://did:plc:blocked_author/post/by_blocked_author"));

        // 3. Full recommendations (including Tier 3 fallback) must exclude posts by blocked_author
        let feed = rec
            .recommend(Some("did:plc:block_viewer"), &dials, now)
            .unwrap();
        let uris: Vec<&str> = feed.posts.iter().map(|p| p.uri.as_str()).collect();
        assert!(uris.contains(&"at://did:plc:clean_author/post/cand_clean"));
        assert!(!uris.contains(&"at://did:plc:blocked_author/post/by_blocked_author"));
    }

    #[test]
    fn test_select_seed_posts_deduplicates_and_strides_history() {
        let base_ts = BLUESKY_EPOCH_SECS + 10_000;
        let mut edges = Vec::new();

        // 105 older distinct posts (post_id 1..=105)
        for pid in 1..=105u32 {
            edges.push(CompactEdge::new(
                pid,
                SignalType::Like,
                base_ts + u64::from(pid),
            ));
        }
        // 15 newest distinct posts (post_id 106..=120), each with Like followed by Repost
        for pid in 106..=120u32 {
            let ts = base_ts + u64::from(pid) * 10;
            edges.push(CompactEdge::new(pid, SignalType::Like, ts));
            edges.push(CompactEdge::new(pid, SignalType::Repost, ts + 1));
        }

        let selected = select_seed_posts(&edges, MAX_SEED_POSTS, RECENT_SEED_POSTS);
        assert_eq!(selected.len(), MAX_SEED_POSTS);

        let unique_pids: AHashSet<u32> = selected.iter().map(|&(pid, _)| pid).collect();
        assert_eq!(unique_pids.len(), MAX_SEED_POSTS);

        // Newest 15 duplicated posts appear once each with latest signal (Repost), never twice
        for (i, pid) in (106..=120u32).rev().enumerate() {
            assert_eq!(selected[i], (pid, SignalType::Repost));
        }
        // Newest RECENT_SEED_POSTS (40) distinct posts are all retained upfront (120 down to 81)
        for (i, pid) in (81..=120u32).rev().enumerate() {
            assert_eq!(selected[i].0, pid);
        }
        // Remaining 60 slots evenly stride older history down into earliest posts (1..=10)
        assert!(
            selected.iter().any(|&(pid, _)| pid <= 10),
            "Strided historical seeds must reach earliest history"
        );
    }

    #[test]
    fn test_tier1_deduplicates_multiple_signals_per_curator() {
        let interner = Arc::new(StringInterner::new());
        let graph = Arc::new(GraphStore::new());
        let now = BLUESKY_EPOCH_SECS + 100_000;

        let viewer = interner.intern("did:plc:dedup_viewer");
        let twin = interner.intern("did:plc:dedup_twin");
        let other = interner.intern("did:plc:dedup_other");
        let author_a = interner.intern("did:plc:dedup_auth_a");
        let author_b = interner.intern("did:plc:dedup_auth_b");

        for i in 0..10 {
            let sp = interner.intern(&format!(
                "at://did:plc:dedup_auth_a/app.bsky.feed.post/s_{i}"
            ));
            graph.record_post_meta(sp, author_a, None, None, now - 3_000);
            graph.record_interaction(viewer, sp, SignalType::Like, now - 2_000);
            graph.record_interaction(twin, sp, SignalType::Like, now - 1_900);
        }

        // Candidate A: twin BOTH liked AND reposted at `now - 100` (total interactions = 2)
        let uri_multi = "at://did:plc:dedup_auth_a/app.bsky.feed.post/multi_sig";
        let cand_multi = interner.intern(uri_multi);
        graph.record_post_meta(cand_multi, author_a, None, None, now - 200);
        graph.record_interaction(twin, cand_multi, SignalType::Like, now - 100);
        graph.record_interaction(twin, cand_multi, SignalType::Repost, now - 100);

        // Candidate B: twin ONLY reposted at `now - 100`, plus 1 unrelated liker -> exact same global N=2
        let uri_single = "at://did:plc:dedup_auth_b/app.bsky.feed.post/single_rp";
        let cand_single = interner.intern(uri_single);
        graph.record_post_meta(cand_single, author_b, None, None, now - 200);
        graph.record_interaction(twin, cand_single, SignalType::Repost, now - 100);
        graph.record_interaction(other, cand_single, SignalType::Like, now - 100);

        let rec = Recommender::new(interner, graph);
        let dials = RecommendationDials {
            min_likes: 1,
            explore_ratio: 0.0,
            ..Default::default()
        };

        let feed = rec
            .recommend(Some("did:plc:dedup_viewer"), &dials, now)
            .unwrap();
        let sc_multi = feed
            .posts
            .iter()
            .find(|p| p.post_id == cand_multi)
            .unwrap()
            .score;
        let sc_single = feed
            .posts
            .iter()
            .find(|p| p.post_id == cand_single)
            .unwrap()
            .score;
        assert!(
            (sc_multi - sc_single).abs() < 1e-4,
            "Same twin Like+Repost must score identically to Repost alone (multi={sc_multi}, single={sc_single})"
        );

        let preview = rec
            .recommend_preview_at(Some("did:plc:dedup_viewer"), &dials, now)
            .unwrap();
        let pm = preview
            .items
            .iter()
            .find(|p| p.uri.as_str() == uri_multi)
            .unwrap();
        let ps = preview
            .items
            .iter()
            .find(|p| p.uri.as_str() == uri_single)
            .unwrap();
        assert!((pm.score_breakdown.final_score - ps.score_breakdown.final_score).abs() < 1e-4);
        assert!(
            (pm.score_breakdown.taste_similarity - ps.score_breakdown.taste_similarity).abs()
                < 1e-4,
            "Same twin Like+Repost must not double-count taste_similarity"
        );
        for item in &preview.items {
            let b = &item.score_breakdown;
            let expected = b.taste_similarity * b.time_decay * b.topic_boost * b.fatigue_penalty;
            assert!((b.final_score - expected).abs() < 1e-4);
        }
    }

    #[test]
    fn test_post_age_staleness_dampens_resurfaced_old_posts() {
        let now = BLUESKY_EPOCH_SECS + 300 * 86_400;
        assert_eq!(calculate_post_age_staleness(now - 3600, now), 1.0);
        assert_eq!(
            calculate_post_age_staleness(now - POST_AGE_GRACE_SECS, now),
            1.0
        );
        let stale_9mo = calculate_post_age_staleness(now - 270 * 86_400, now);
        assert!(stale_9mo > 0.0 && stale_9mo < 0.03);

        let interner = Arc::new(StringInterner::new());
        let graph = Arc::new(GraphStore::new());
        let viewer = interner.intern("did:plc:age_viewer");
        let twin = interner.intern("did:plc:age_twin");
        let auth_fresh = interner.intern("did:plc:age_auth_fresh");
        let auth_old = interner.intern("did:plc:age_auth_old");

        for i in 0..10 {
            let sp = interner.intern(&format!(
                "at://did:plc:age_auth_fresh/app.bsky.feed.post/s_{i}"
            ));
            graph.record_post_meta(sp, auth_fresh, None, None, now - 3_000);
            graph.record_interaction(viewer, sp, SignalType::Like, now - 2_000);
            graph.record_interaction(twin, sp, SignalType::Like, now - 1_900);
        }

        let uri_fresh = "at://did:plc:age_auth_fresh/app.bsky.feed.post/fresh_post";
        let pid_fresh = interner.intern(uri_fresh);
        graph.record_post_meta(pid_fresh, auth_fresh, None, None, now - 600);
        graph.record_interaction(twin, pid_fresh, SignalType::Repost, now - 600);

        let uri_old = "at://did:plc:age_auth_old/app.bsky.feed.post/ancient_post";
        let pid_old = interner.intern(uri_old);
        graph.record_post_meta(pid_old, auth_old, None, None, now - 270 * 86_400);
        graph.record_interaction(twin, pid_old, SignalType::Repost, now - 600);

        let rec = Recommender::new(interner, graph);
        let dials = RecommendationDials {
            half_life_secs: 2.0 * 3600.0,
            min_likes: 1,
            explore_ratio: 0.0,
            ..Default::default()
        };

        let feed = rec
            .recommend(Some("did:plc:age_viewer"), &dials, now)
            .unwrap();
        assert_eq!(feed.posts[0].post_id, pid_fresh);
        assert_eq!(feed.posts[1].post_id, pid_old);
        assert!(feed.posts[0].score > feed.posts[1].score * 40.0);
        assert!(feed.posts[1].score > 0.0);

        let preview = rec
            .recommend_preview_at(Some("did:plc:age_viewer"), &dials, now)
            .unwrap();
        assert_eq!(preview.items[0].uri.as_str(), uri_fresh);
        assert_eq!(preview.items[1].uri.as_str(), uri_old);
        for item in &preview.items {
            let b = &item.score_breakdown;
            let expected = b.taste_similarity * b.time_decay * b.topic_boost * b.fatigue_penalty;
            assert!((b.final_score - expected).abs() < 1e-4);
        }
    }

    #[test]
    fn test_single_curator_diversity_defers_prolific_twin_without_dropping() {
        let interner = Arc::new(StringInterner::new());
        let graph = Arc::new(GraphStore::new());
        let now = BLUESKY_EPOCH_SECS + 100_000;

        let viewer = interner.intern("did:plc:div_viewer");
        let seed_auth = interner.intern("did:plc:div_seed_auth");
        let mut seeds = Vec::new();
        for i in 0..10 {
            let sp = interner.intern(&format!(
                "at://did:plc:div_seed_auth/app.bsky.feed.post/s_{i}"
            ));
            graph.record_post_meta(sp, seed_auth, None, None, now - 5_000);
            graph.record_interaction(viewer, sp, SignalType::Like, now - 4_000);
            seeds.push(sp);
        }

        // Prolific twin A (shares all 10 seeds) has 6 solo posts by 6 distinct authors
        let twin_a = interner.intern("did:plc:div_twin_a");
        for &sp in &seeds {
            graph.record_interaction(twin_a, sp, SignalType::Like, now - 3_000);
        }
        let mut twin_a_posts = Vec::new();
        for i in 0..6u64 {
            let aid = interner.intern(&format!("did:plc:div_auth_a_{i}"));
            let pid = interner.intern(&format!(
                "at://did:plc:div_auth_a_{i}/app.bsky.feed.post/p_{i}"
            ));
            graph.record_post_meta(pid, aid, None, None, now - 200);
            graph.record_interaction(twin_a, pid, SignalType::Repost, now - 10 - i);
            twin_a_posts.push(pid);
        }

        // Three less-prolific twins B, C, D (share 9 seeds) each have 1 solo post
        let mut other_posts = Vec::new();
        for (t_idx, name) in ["b", "c", "d"].iter().enumerate() {
            let twin = interner.intern(&format!("did:plc:div_twin_{name}"));
            for &sp in &seeds[..9] {
                graph.record_interaction(twin, sp, SignalType::Like, now - 3_000);
            }
            let aid = interner.intern(&format!("did:plc:div_auth_{name}"));
            let pid = interner.intern(&format!(
                "at://did:plc:div_auth_{name}/app.bsky.feed.post/p_{t_idx}"
            ));
            graph.record_post_meta(pid, aid, None, None, now - 200);
            graph.record_interaction(twin, pid, SignalType::Like, now - 500);
            other_posts.push(pid);
        }

        let rec = Recommender::new(Arc::clone(&interner), Arc::clone(&graph));
        let dials = RecommendationDials {
            limit: 20,
            min_likes: 1,
            explore_ratio: 0.0,
            ..Default::default()
        };

        let feed = rec
            .recommend(Some("did:plc:div_viewer"), &dials, now)
            .unwrap();
        assert_eq!(
            feed.posts.len(),
            9,
            "Deferred posts must be backfilled, not dropped"
        );
        let top5_from_a = feed.posts[..5]
            .iter()
            .filter(|p| twin_a_posts.contains(&p.post_id))
            .count();
        assert_eq!(
            top5_from_a, MAX_SINGLE_CURATOR_POSTS_PER_TWIN,
            "Top 5 must include at most {MAX_SINGLE_CURATOR_POSTS_PER_TWIN} solo picks from prolific twin A before other curators"
        );
        for op in &other_posts {
            assert!(
                feed.posts[..5].iter().any(|p| p.post_id == *op),
                "Other twins' solo posts must precede twin A's deferred 3rd..6th solo picks"
            );
        }

        // Single-twin edge case: 1 twin with 5 solo posts still returns all 5 via backfill
        let interner_solo = Arc::new(StringInterner::new());
        let graph_solo = Arc::new(GraphStore::new());
        let sv = interner_solo.intern("did:plc:solo_v");
        let st = interner_solo.intern("did:plc:solo_t");
        let sa = interner_solo.intern("did:plc:solo_sa");
        for i in 0..10 {
            let sp =
                interner_solo.intern(&format!("at://did:plc:solo_sa/app.bsky.feed.post/s_{i}"));
            graph_solo.record_post_meta(sp, sa, None, None, now - 5_000);
            graph_solo.record_interaction(sv, sp, SignalType::Like, now - 4_000);
            graph_solo.record_interaction(st, sp, SignalType::Like, now - 3_000);
        }
        for i in 0..5 {
            let aid = interner_solo.intern(&format!("did:plc:solo_ca_{i}"));
            let pid = interner_solo.intern(&format!(
                "at://did:plc:solo_ca_{i}/app.bsky.feed.post/p_{i}"
            ));
            graph_solo.record_post_meta(pid, aid, None, None, now - 200);
            graph_solo.record_interaction(st, pid, SignalType::Like, now - 100);
        }
        let rec_solo = Recommender::new(interner_solo, graph_solo);
        let solo_feed = rec_solo
            .recommend(Some("did:plc:solo_v"), &dials, now)
            .unwrap();
        assert_eq!(solo_feed.posts.len(), 5);
    }

    #[test]
    fn test_pagination_session_not_clobbered_by_poll_probe() {
        let interner = Arc::new(StringInterner::new());
        let graph = Arc::new(GraphStore::new());
        let now = BLUESKY_EPOCH_SECS + 50_000;

        let viewer = interner.intern("did:plc:poll_sess_viewer");
        let followed = interner.intern("did:plc:poll_sess_curator");
        graph.record_follow(viewer, followed);

        for idx in 0..20 {
            let aid = interner.intern(&format!("did:plc:poll_sess_auth_{idx:02}"));
            let pid = interner.intern(&format!(
                "at://did:plc:poll_sess_auth_{idx:02}/post/{idx:02}"
            ));
            graph.record_post_meta(pid, aid, None, None, now - 500 + idx);
            graph.record_interaction(followed, pid, SignalType::Like, now - 400 + idx);
        }

        let rec = Recommender::new(interner, graph);
        let baseline = rec
            .recommend(
                Some("did:plc:poll_sess_viewer"),
                &RecommendationDials {
                    limit: 10,
                    min_likes: 1,
                    ..Default::default()
                },
                now,
            )
            .unwrap();
        assert_eq!(baseline.posts.len(), 10);

        // 1. Page 1 (limit = 5, cursor = None) caches full session and records impressions
        let page1 = rec
            .recommend(
                Some("did:plc:poll_sess_viewer"),
                &RecommendationDials {
                    limit: 5,
                    min_likes: 1,
                    ..Default::default()
                },
                now,
            )
            .unwrap();
        assert_eq!(page1.posts.len(), 5);
        let page1_ids: Vec<u32> = page1.posts.iter().map(|p| p.post_id).collect();
        rec.impression_store()
            .record_impressions(viewer, &page1_ids, now);

        // 2. Poll probes (limit = 1 and limit = 2, cursor = None) must NOT clobber cached Page 1 session
        for poll_limit in [1usize, 2usize] {
            let poll = rec
                .recommend(
                    Some("did:plc:poll_sess_viewer"),
                    &RecommendationDials {
                        limit: poll_limit,
                        min_likes: 1,
                        ..Default::default()
                    },
                    now + 5,
                )
                .unwrap();
            assert_eq!(poll.posts.len(), poll_limit);
        }

        // 3. Page 2 (limit = 5, cursor = Some("5")) still hits the cached Page 1 session
        let page2 = rec
            .recommend(
                Some("did:plc:poll_sess_viewer"),
                &RecommendationDials {
                    limit: 5,
                    min_likes: 1,
                    cursor: page1.cursor,
                    ..Default::default()
                },
                now + 10,
            )
            .unwrap();
        assert_eq!(page2.posts.len(), 5);

        let mut combined: Vec<u32> = page1_ids;
        combined.extend(page2.posts.iter().map(|p| p.post_id));
        let expected: Vec<u32> = baseline.posts.iter().map(|p| p.post_id).collect();
        assert_eq!(combined, expected);
    }
}
