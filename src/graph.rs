use std::sync::atomic::{AtomicU64, Ordering};

use ahash::{AHashMap, AHashSet};
use parking_lot::RwLock;
use roaring::RoaringBitmap;
use serde::{Deserialize, Serialize};

use crate::error::{FeedError, Result};
use crate::types::{CompactEdge, PostMeta, SignalType, TopicCategory};

/// Snapshot metadata flag bit 4 indicating a synthesized placeholder [`PostMeta`] entry
/// (created from an interaction AT-URI before an authoritative `app.bsky.feed.post` commit arrived).
pub(crate) const POST_META_FLAG_SYNTHESIZED: u8 = 1 << 4;

/// Encodes an optional [`TopicCategory`] into bits `1..=3` of the snapshot metadata flags byte.
#[inline]
#[must_use]
pub(crate) const fn encode_topic_flag(topic: Option<TopicCategory>) -> u8 {
    match topic {
        None => 0,
        Some(TopicCategory::Art) => 1 << 1,
        Some(TopicCategory::Tech) => 2 << 1,
        Some(TopicCategory::Science) => 3 << 1,
        Some(TopicCategory::News) => 4 << 1,
        Some(TopicCategory::Culture) => 5 << 1,
        Some(TopicCategory::General) => 6 << 1,
    }
}

/// Decodes an optional [`TopicCategory`] from bits `1..=3` of the snapshot metadata flags byte.
#[inline]
#[must_use]
pub(crate) const fn decode_topic_flag(flags: u8) -> Option<TopicCategory> {
    match (flags >> 1) & 0x07 {
        1 => Some(TopicCategory::Art),
        2 => Some(TopicCategory::Tech),
        3 => Some(TopicCategory::Science),
        4 => Some(TopicCategory::News),
        5 => Some(TopicCategory::Culture),
        6 => Some(TopicCategory::General),
        _ => None,
    }
}

/// Default TTL duration in seconds for velocity pool candidate caching (10 seconds).
pub const VELOCITY_CACHE_TTL_SECS: u64 = 10;

/// Memoized cache entry for the 6-hour high-velocity pool candidates with time-windowed TTL.
#[derive(Debug, Clone)]
pub struct VelocityCandidateCache {
    /// Monotonic timestamp (in seconds) when the candidate pool was evaluated.
    pub evaluated_at_secs: u64,
    /// Cached candidates sorted descending by velocity score.
    pub candidates: Vec<u32>,
}

const RING_BUFFER_CAPACITY: usize = 65_536;

#[derive(Debug, Clone)]
struct RecentActiveRingBuffer {
    buffer: Vec<(u64, u32)>,
    head: usize,
    count: usize,
}

impl Default for RecentActiveRingBuffer {
    fn default() -> Self {
        Self {
            buffer: vec![(0, 0); RING_BUFFER_CAPACITY],
            head: 0,
            count: 0,
        }
    }
}

impl RecentActiveRingBuffer {
    #[inline]
    fn push(&mut self, ts: u64, pid: u32) {
        self.buffer[self.head] = (ts, pid);
        self.head = (self.head + 1) % RING_BUFFER_CAPACITY;
        if self.count < RING_BUFFER_CAPACITY {
            self.count += 1;
        }
    }

    #[inline]
    const fn clear(&mut self) {
        self.head = 0;
        self.count = 0;
    }

    #[inline]
    const fn is_empty(&self) -> bool {
        self.count == 0
    }

    fn collect_candidates(
        &self,
        window_start: u64,
        current_time_secs: u64,
        out: &mut AHashSet<u32>,
    ) {
        if self.count == 0 {
            return;
        }
        for &(ts, pid) in self.buffer.iter().take(self.count) {
            if ts >= window_start && ts <= current_time_secs {
                out.insert(pid);
            }
        }
    }

    #[inline]
    fn linearize(&mut self) {
        if self.count == RING_BUFFER_CAPACITY && self.head != 0 {
            self.buffer.rotate_left(self.head);
            self.head = 0;
        }
    }

    fn remap(&mut self, id_map: &AHashMap<u32, u32>) {
        if self.count == 0 {
            return;
        }
        self.linearize();
        let mut write_idx = 0;
        for i in 0..self.count {
            let (ts, old_pid) = self.buffer[i];
            if let Some(&new_pid) = id_map.get(&old_pid) {
                self.buffer[write_idx] = (ts, new_pid);
                write_idx += 1;
            }
        }
        self.count = write_idx;
        self.head = write_idx % RING_BUFFER_CAPACITY;
    }

    fn prune_older_than(&mut self, cutoff_secs: u64) {
        if self.count == 0 {
            return;
        }
        self.linearize();
        let mut write_idx = 0;
        for i in 0..self.count {
            let (ts, pid) = self.buffer[i];
            if ts >= cutoff_secs {
                self.buffer[write_idx] = (ts, pid);
                write_idx += 1;
            }
        }
        self.count = write_idx;
        self.head = write_idx % RING_BUFFER_CAPACITY;
    }

    fn remove_post(&mut self, target_pid: u32) {
        if self.count == 0 {
            return;
        }
        self.linearize();
        let mut write_idx = 0;
        for i in 0..self.count {
            let (ts, pid) = self.buffer[i];
            if pid != target_pid {
                self.buffer[write_idx] = (ts, pid);
                write_idx += 1;
            }
        }
        self.count = write_idx;
        self.head = write_idx % RING_BUFFER_CAPACITY;
    }
}

/// Number of parallel lock shards to minimize contention under high write/read concurrency.
pub const NUM_SHARDS: usize = 64;

/// 6 hours in seconds (used for Tier 3 cold-start high-velocity window).
pub const SIX_HOURS_SECS: u64 = 6 * 3600;

/// Default half-life in seconds (12 hours, per PRD §3.1/§3.6).
pub const DEFAULT_HALF_LIFE_SECS: f32 = 12.0 * 3600.0;

/// Returns the shard index for a given 32-bit identifier.
#[inline]
const fn shard_idx(id: u32) -> usize {
    (id as usize) & (NUM_SHARDS - 1)
}

/// Shrinks an [`AHashMap`] only when its allocated capacity exceeds more than twice its
/// current length (with a floor of 64 entries), avoiding expensive full-table rehashes on
/// every periodic prune pass when table size is in steady state.
#[inline]
fn shrink_map_if_sparse<K: Eq + std::hash::Hash, V>(map: &mut AHashMap<K, V>) {
    if map.capacity() > map.len().saturating_mul(2).max(64) {
        map.shrink_to_fit();
    }
}

/// Computes exponential time decay for an interaction edge.
///
/// Formula:
/// $$W(e) = W_{\text{signal}} \cdot e^{-\frac{\Delta t}{\tau}}$$
///
/// where $\Delta t = t_{\text{current}} - t_{\text{event}}$ (saturating), and $\tau$ is `half_life_secs`.
#[must_use]
pub fn calculate_time_decay(
    signal: SignalType,
    event_time_secs: u64,
    current_time_secs: u64,
    half_life_secs: f32,
) -> f32 {
    let dt = current_time_secs.saturating_sub(event_time_secs) as f32;
    let tau = if half_life_secs <= 0.0 {
        DEFAULT_HALF_LIFE_SECS
    } else {
        half_life_secs
    };
    let decay = (-dt / tau).exp();
    signal.weight() * decay
}

/// Default sublinear social proof alpha growth parameter ($\alpha = 0.15$).
pub const DEFAULT_SOCIAL_PROOF_ALPHA: f32 = 0.15;

/// Default soft viral plateau lambda taper parameter ($\lambda = 0.10$).
pub const DEFAULT_SOCIAL_PROOF_LAMBDA: f32 = 0.10;

/// Interaction threshold where the social proof curve transitions to the soft viral plateau ($N = 500$).
pub const SOCIAL_PROOF_PLATEAU_THRESHOLD: usize = 500;

/// Default multi-curator consensus boost parameter ($\mu = 0.45$).
pub const DEFAULT_CONSENSUS_BOOST_MU: f32 = 0.45;

/// Computes the continuous social proof quality curve factor for a candidate post.
///
/// Formula:
/// $$S(N) = \left(\frac{N + 1.0}{N + 3.0}\right) \times \left(1.0 + \alpha \cdot \ln(1 + \min(N, 500))\right) \times \frac{1.0}{1.0 + \lambda \cdot \ln\left(1 + \frac{\max(0, N - 500)}{500}\right)}$$
///
/// where $\alpha = 0.15$, $\lambda = 0.10$.
///
/// Numerical invariants:
/// - $N = 0 \implies S(0) \approx 0.333$ (unvetted noise moderation baseline)
/// - $N = 3 \implies S(3) \approx 0.806$ (rapid quality ramp for early community signal)
/// - $N = 10 \implies S(10) \approx 1.150$
/// - $N = 50 \implies S(50) \approx 1.529$ (strong boost for validated posts)
/// - $N = 500 \implies S(500) \approx 1.924$ (peak quality plateau)
/// - $N = 5000 \implies S(5000) \approx 1.570$ (smooth logarithmic taper preventing viral monopoly)
#[must_use]
pub fn calculate_social_proof_factor(global_interactions_count: usize) -> f32 {
    let n = global_interactions_count as f32;
    let baseline_ratio = (n + 1.0) / (n + 3.0);

    let growth_n = if global_interactions_count <= SOCIAL_PROOF_PLATEAU_THRESHOLD {
        n
    } else {
        SOCIAL_PROOF_PLATEAU_THRESHOLD as f32
    };
    let growth_factor = DEFAULT_SOCIAL_PROOF_ALPHA.mul_add(growth_n.ln_1p(), 1.0);

    let taper_excess = if global_interactions_count > SOCIAL_PROOF_PLATEAU_THRESHOLD {
        (global_interactions_count - SOCIAL_PROOF_PLATEAU_THRESHOLD) as f32
    } else {
        0.0
    };
    let taper_factor = 1.0
        / DEFAULT_SOCIAL_PROOF_LAMBDA.mul_add(
            (taper_excess / (SOCIAL_PROOF_PLATEAU_THRESHOLD as f32)).ln_1p(),
            1.0,
        );

    baseline_ratio * growth_factor * taper_factor
}

/// Computes the social proof quality curve factor for a candidate post.
///
/// Alias for [`calculate_social_proof_factor`] maintained for backward compatibility.
#[must_use]
#[inline]
pub fn calculate_popularity_dampener(global_interactions_count: usize) -> f32 {
    calculate_social_proof_factor(global_interactions_count)
}

/// Computes the multi-curator consensus multiplier for a candidate post endorsed by $k$ taste twins.
///
/// Formula:
/// $$\text{ConsensusBoost}(k) = 1.0 + \mu \cdot \ln(k), \quad \mu = 0.45$$
///
/// where for $k \le 1$, returns `1.0`.
///
/// Numerical profile:
/// - $k \le 1 \implies 1.000$ (single-curator baseline)
/// - $k = 2 \implies 1.0 + 0.45 \cdot \ln(2) \approx 1.312$ (+31.2% boost)
/// - $k = 3 \implies 1.0 + 0.45 \cdot \ln(3) \approx 1.494$ (+49.4% boost)
/// - $k = 10 \implies 1.0 + 0.45 \cdot \ln(10) \approx 2.036$ (+103.6% boost)
#[must_use]
pub fn calculate_consensus_boost(curator_count: usize) -> f32 {
    if curator_count <= 1 {
        1.0
    } else {
        DEFAULT_CONSENSUS_BOOST_MU.mul_add((curator_count as f32).ln(), 1.0)
    }
}

/// Default Bayesian shrinkage smoothing parameter beta ($\beta = 3.0$).
pub const DEFAULT_BAYESIAN_BETA: f32 = 3.0;

/// Minimum shared interaction overlap required to qualify as a valid co-interactor / taste twin.
pub const MIN_SHARED_OVERLAP: usize = 2;

/// Computes Bayesian statistical confidence shrinkage factor for a given shared interaction count.
///
/// Formula:
/// $$\text{Shrinkage}(S, \beta) = \frac{S}{S + \beta}$$
///
/// where $S = \text{shared\_count}$, and $\beta$ is a smoothing parameter (default 3.0).
/// When $S = 0$, returns `0.0`. If $\beta \le 0.0$, defaults to [`DEFAULT_BAYESIAN_BETA`].
#[must_use]
pub fn calculate_bayesian_shrinkage(shared_count: usize, beta: f32) -> f32 {
    if shared_count == 0 {
        0.0
    } else {
        let s = shared_count as f32;
        let b = if beta <= 0.0 {
            DEFAULT_BAYESIAN_BETA
        } else {
            beta
        };
        s / (s + b)
    }
}

/// Computes Bayesian shrunk taste similarity confidence:
///
/// Formula:
/// $$\text{Confidence}(u, v) = \text{Cosine}(u, v) \times \frac{|\text{SharedLikes}(u, v)|}{|\text{SharedLikes}(u, v)| + \beta}$$
#[must_use]
pub fn calculate_bayesian_confidence(raw_cosine: f32, shared_count: usize, beta: f32) -> f32 {
    raw_cosine * calculate_bayesian_shrinkage(shared_count, beta)
}

/// High-performance multi-signal in-memory bipartite graph store.
///
/// Manages:
/// - Forward user->post interactions (`Vec<CompactEdge>`)
/// - Reverse post->user interactions (`Vec<CompactEdge>`)
/// - User interaction sets using [`RoaringBitmap`] for rapid Jaccard/Cosine taste similarity
/// - Directed follow relationships (`follower_id -> Vec<u32>`)
/// - Post metadata index (`post_id -> PostMeta`)
/// - Author post index (`author_id -> Vec<u32>`)
/// - 6-hour high-velocity sliding pool for cold start
#[derive(Debug)]
pub struct GraphStore {
    /// Forward adjacency: `user_id -> Vec<CompactEdge>`
    user_interactions: [RwLock<AHashMap<u32, Vec<CompactEdge>>>; NUM_SHARDS],
    /// Reverse adjacency: `post_id -> Vec<CompactEdge>`
    post_interactions: [RwLock<AHashMap<u32, Vec<CompactEdge>>>; NUM_SHARDS],
    /// User interaction bitmap for rapid set intersections and similarity
    user_likes_bitmaps: [RwLock<AHashMap<u32, RoaringBitmap>>; NUM_SHARDS],
    /// Follow graph: `follower_id -> Vec<u32>`
    follows: [RwLock<AHashMap<u32, Vec<u32>>>; NUM_SHARDS],
    /// Directed block graph: `blocker_id -> RoaringBitmap` of blocked user IDs
    user_blocks: [RwLock<AHashMap<u32, RoaringBitmap>>; NUM_SHARDS],
    /// Post metadata: `post_id -> PostMeta`
    post_metadata: [RwLock<AHashMap<u32, PostMeta>>; NUM_SHARDS],
    /// Post topic classification recorded at ingest time: `post_id -> TopicCategory`
    post_topics: [RwLock<AHashMap<u32, TopicCategory>>; NUM_SHARDS],
    /// Author posts: `author_id -> Vec<u32>`
    author_posts: [RwLock<AHashMap<u32, Vec<u32>>>; NUM_SHARDS],
    /// Active recent posts tracker for the 6-hour sliding pool: `post_id -> latest_timestamp`
    active_recent_posts: [RwLock<AHashMap<u32, u64>>; NUM_SHARDS],
    /// Monotonic mutation counter for cache invalidation
    mutation_counter: AtomicU64,
    /// Highest interaction timestamp ever recorded (monotonic max), tracked in O(1) so read paths
    /// never rescan `active_recent_posts`.
    latest_timestamp: AtomicU64,
    /// Cached velocity pool candidates
    velocity_cache: RwLock<Option<VelocityCandidateCache>>,
    /// Chronological circular ring buffer of recent post interactions: `(timestamp_secs, post_id)`
    recent_active_log: RwLock<RecentActiveRingBuffer>,
}

impl Default for GraphStore {
    fn default() -> Self {
        Self::new()
    }
}

impl GraphStore {
    /// Creates a new, empty [`GraphStore`] with sharded concurrency.
    #[must_use]
    pub fn new() -> Self {
        Self {
            user_interactions: std::array::from_fn(|_| RwLock::new(AHashMap::new())),
            post_interactions: std::array::from_fn(|_| RwLock::new(AHashMap::new())),
            user_likes_bitmaps: std::array::from_fn(|_| RwLock::new(AHashMap::new())),
            follows: std::array::from_fn(|_| RwLock::new(AHashMap::new())),
            user_blocks: std::array::from_fn(|_| RwLock::new(AHashMap::new())),
            post_metadata: std::array::from_fn(|_| RwLock::new(AHashMap::new())),
            post_topics: std::array::from_fn(|_| RwLock::new(AHashMap::new())),
            author_posts: std::array::from_fn(|_| RwLock::new(AHashMap::new())),
            active_recent_posts: std::array::from_fn(|_| RwLock::new(AHashMap::new())),
            mutation_counter: AtomicU64::new(0),
            latest_timestamp: AtomicU64::new(crate::types::BLUESKY_EPOCH_SECS),
            velocity_cache: RwLock::new(None),
            recent_active_log: RwLock::new(RecentActiveRingBuffer::default()),
        }
    }

    /// Records a multi-signal interaction from a user on a post.
    ///
    /// Updates forward adjacency, reverse adjacency, the user's Roaring Bitmap,
    /// and the 6-hour high-velocity active tracker.
    pub fn record_interaction(
        &self,
        user_id: u32,
        post_id: u32,
        signal: SignalType,
        timestamp: u64,
    ) {
        let forward_edge = CompactEdge::new(post_id, signal, timestamp);
        let reverse_edge = CompactEdge::new(user_id, signal, timestamp);

        // 1. Forward adjacency
        {
            let u_shard = shard_idx(user_id);
            let mut guard = self.user_interactions[u_shard].write();
            let edges = guard.entry(user_id).or_default();
            // Avoid duplicate exact interaction if already present
            if !edges
                .iter()
                .any(|e| e.target == post_id && e.signal() == signal)
            {
                edges.push(forward_edge);
            }
        }

        // 2. Reverse adjacency
        {
            let p_shard = shard_idx(post_id);
            let mut guard = self.post_interactions[p_shard].write();
            let edges = guard.entry(post_id).or_default();
            if !edges
                .iter()
                .any(|e| e.target == user_id && e.signal() == signal)
            {
                edges.push(reverse_edge);
            }
        }

        // 3. User interaction Roaring Bitmap
        {
            let u_shard = shard_idx(user_id);
            let mut guard = self.user_likes_bitmaps[u_shard].write();
            guard.entry(user_id).or_default().insert(post_id);
        }

        // 4. Active recent posts tracking for velocity pool
        {
            let p_shard = shard_idx(post_id);
            let mut guard = self.active_recent_posts[p_shard].write();
            let entry = guard.entry(post_id).or_insert(timestamp);
            if timestamp > *entry {
                *entry = timestamp;
            }
        }
        // Track the global max timestamp in O(1) for read-path ordering decisions.
        self.latest_timestamp
            .fetch_max(timestamp, Ordering::Relaxed);

        self.mutation_counter.fetch_add(1, Ordering::Relaxed);
        self.recent_active_log.write().push(timestamp, post_id);
    }

    /// Removes an interaction (e.g. like deletion or un-repost).
    pub fn remove_interaction(&self, user_id: u32, post_id: u32, signal: SignalType) {
        // Forward
        {
            let u_shard = shard_idx(user_id);
            let mut guard = self.user_interactions[u_shard].write();
            if let Some(edges) = guard.get_mut(&user_id) {
                edges.retain(|e| !(e.target == post_id && e.signal() == signal));
            }
        }

        // Reverse
        {
            let p_shard = shard_idx(post_id);
            let mut guard = self.post_interactions[p_shard].write();
            if let Some(edges) = guard.get_mut(&post_id) {
                edges.retain(|e| !(e.target == user_id && e.signal() == signal));
            }
        }

        // Bitmap: check if user has other remaining interactions on this post
        {
            let u_shard = shard_idx(user_id);
            let forward_guard = self.user_interactions[u_shard].read();
            let has_other = forward_guard
                .get(&user_id)
                .is_some_and(|edges| edges.iter().any(|e| e.target == post_id));

            if !has_other {
                let mut bm_guard = self.user_likes_bitmaps[u_shard].write();
                if let Some(bm) = bm_guard.get_mut(&user_id) {
                    bm.remove(post_id);
                }
            }
        }

        self.mutation_counter.fetch_add(1, Ordering::Relaxed);
    }

    /// Records a directed follow relationship (`follower_id -> followed_id`).
    pub fn record_follow(&self, follower_id: u32, followed_id: u32) {
        let shard = shard_idx(follower_id);
        let mut guard = self.follows[shard].write();
        let list = guard.entry(follower_id).or_default();
        if !list.contains(&followed_id) {
            list.push(followed_id);
        }
        self.mutation_counter.fetch_add(1, Ordering::Relaxed);
    }

    /// Removes a follow relationship (`follower_id -> followed_id`).
    pub fn remove_follow(&self, follower_id: u32, followed_id: u32) {
        let shard = shard_idx(follower_id);
        let mut guard = self.follows[shard].write();
        if let Some(list) = guard.get_mut(&follower_id) {
            list.retain(|&id| id != followed_id);
        }
        self.mutation_counter.fetch_add(1, Ordering::Relaxed);
    }

    /// Records a directed block relationship (`blocker_id -> blocked_id`).
    pub fn record_block(&self, blocker_id: u32, blocked_id: u32) {
        let shard = shard_idx(blocker_id);
        let mut guard = self.user_blocks[shard].write();
        guard.entry(blocker_id).or_default().insert(blocked_id);
        self.mutation_counter.fetch_add(1, Ordering::Relaxed);
    }

    /// Removes a directed block relationship (`blocker_id -> blocked_id`).
    pub fn remove_block(&self, blocker_id: u32, blocked_id: u32) {
        let shard = shard_idx(blocker_id);
        let mut guard = self.user_blocks[shard].write();
        if let Some(bm) = guard.get_mut(&blocker_id) {
            bm.remove(blocked_id);
            if bm.is_empty() {
                guard.remove(&blocker_id);
            }
        }
        self.mutation_counter.fetch_add(1, Ordering::Relaxed);
    }

    /// Returns whether `blocker_id` has blocked `blocked_id`.
    #[must_use]
    pub fn is_blocked(&self, blocker_id: u32, blocked_id: u32) -> bool {
        let shard = shard_idx(blocker_id);
        self.user_blocks[shard]
            .read()
            .get(&blocker_id)
            .is_some_and(|bm| bm.contains(blocked_id))
    }

    /// Returns whether `user_a` has blocked `user_b` or `user_b` has blocked `user_a`.
    #[must_use]
    pub fn is_mutually_blocked(&self, user_a: u32, user_b: u32) -> bool {
        self.is_blocked(user_a, user_b) || self.is_blocked(user_b, user_a)
    }

    /// Retrieves all user IDs blocked by `blocker_id`.
    #[must_use]
    pub fn get_user_blocks(&self, blocker_id: u32) -> Vec<u32> {
        let shard = shard_idx(blocker_id);
        self.user_blocks[shard]
            .read()
            .get(&blocker_id)
            .map_or_else(Vec::new, |bm| bm.iter().collect())
    }

    /// Records metadata for a post and updates the author posts index.
    pub fn record_post_meta(
        &self,
        post_id: u32,
        author_id: u32,
        root_id: Option<u32>,
        parent_id: Option<u32>,
        created_at: u64,
    ) {
        self.record_post_meta_with_nsfw(post_id, author_id, root_id, parent_id, created_at, false);
    }

    /// Records metadata for a post including its author self-label NSFW classification.
    pub fn record_post_meta_with_nsfw(
        &self,
        post_id: u32,
        author_id: u32,
        root_id: Option<u32>,
        parent_id: Option<u32>,
        created_at: u64,
        is_nsfw: bool,
    ) {
        let meta = PostMeta::with_nsfw(author_id, root_id, parent_id, created_at, is_nsfw);

        // 1. Post metadata
        let previous_author = {
            let p_shard = shard_idx(post_id);
            let mut guard = self.post_metadata[p_shard].write();
            guard.insert(post_id, meta).map(|old| old.author_id)
        };

        if let Some(old_author) = previous_author {
            if old_author != author_id {
                let old_shard = shard_idx(old_author);
                let mut guard = self.author_posts[old_shard].write();
                if let Some(posts) = guard.get_mut(&old_author) {
                    posts.retain(|&pid| pid != post_id);
                    if posts.is_empty() {
                        guard.remove(&old_author);
                    }
                }
            }
        }

        // 2. Author posts
        {
            let a_shard = shard_idx(author_id);
            let mut guard = self.author_posts[a_shard].write();
            let posts = guard.entry(author_id).or_default();
            if !posts.contains(&post_id) {
                posts.push(post_id);
            }
        }
        self.mutation_counter.fetch_add(1, Ordering::Relaxed);
    }

    /// Atomically records synthesized placeholder metadata for a post from an interaction AT-URI
    /// **only if** no metadata entry currently exists for `post_id`.
    ///
    /// Never overwrites an existing authoritative (or previously synthesized) [`PostMeta`] entry,
    /// preventing race conditions when `app.bsky.feed.post` and `app.bsky.feed.like` arrive concurrently.
    pub fn record_synthesized_post_meta(&self, post_id: u32, author_id: u32, created_at: u64) {
        let inserted = {
            let p_shard = shard_idx(post_id);
            let mut guard = self.post_metadata[p_shard].write();
            if guard.contains_key(&post_id) {
                false
            } else {
                guard.insert(post_id, PostMeta::synthesized(author_id, created_at));
                true
            }
        };

        if inserted {
            let a_shard = shard_idx(author_id);
            let mut guard = self.author_posts[a_shard].write();
            let posts = guard.entry(author_id).or_default();
            if !posts.contains(&post_id) {
                posts.push(post_id);
            }
            self.mutation_counter.fetch_add(1, Ordering::Relaxed);
        }
    }

    /// Records the content-classified [`TopicCategory`] for a post.
    pub fn record_post_topic(&self, post_id: u32, topic: TopicCategory) {
        let p_shard = shard_idx(post_id);
        self.post_topics[p_shard].write().insert(post_id, topic);
        self.mutation_counter.fetch_add(1, Ordering::Relaxed);
    }

    /// Retrieves the content-classified [`TopicCategory`] for a post, if recorded.
    #[must_use]
    pub fn get_post_topic(&self, post_id: u32) -> Option<TopicCategory> {
        let p_shard = shard_idx(post_id);
        self.post_topics[p_shard].read().get(&post_id).copied()
    }

    /// Removes a deleted post and all of its interaction edges, metadata, author links,
    /// velocity tracking, and bitmaps from the graph.
    ///
    /// Returns `true` if any graph state for `post_id` was present and removed.
    pub fn remove_post(&self, post_id: u32) -> bool {
        let p_shard = shard_idx(post_id);
        let reverse_edges = self.post_interactions[p_shard].write().remove(&post_id);
        let mut removed_any = reverse_edges.is_some();

        if let Some(edges) = reverse_edges {
            for edge in edges {
                let uid = edge.target;
                let u_shard = shard_idx(uid);
                let mut u_empty = false;
                {
                    let mut u_guard = self.user_interactions[u_shard].write();
                    if let Some(u_edges) = u_guard.get_mut(&uid) {
                        u_edges.retain(|e| e.target != post_id);
                        if u_edges.is_empty() {
                            u_guard.remove(&uid);
                            u_empty = true;
                        }
                    }
                }
                {
                    let mut bm_guard = self.user_likes_bitmaps[u_shard].write();
                    if u_empty {
                        bm_guard.remove(&uid);
                    } else if let Some(bm) = bm_guard.get_mut(&uid) {
                        bm.remove(post_id);
                        if bm.is_empty() {
                            bm_guard.remove(&uid);
                        }
                    }
                }
            }
        }

        let removed_meta = self.post_metadata[p_shard].write().remove(&post_id);
        if let Some(meta) = removed_meta {
            removed_any = true;
            let a_shard = shard_idx(meta.author_id);
            let mut a_guard = self.author_posts[a_shard].write();
            if let Some(posts) = a_guard.get_mut(&meta.author_id) {
                posts.retain(|&pid| pid != post_id);
                if posts.is_empty() {
                    a_guard.remove(&meta.author_id);
                }
            }
        }

        if self.post_topics[p_shard].write().remove(&post_id).is_some() {
            removed_any = true;
        }

        if self.active_recent_posts[p_shard]
            .write()
            .remove(&post_id)
            .is_some()
        {
            removed_any = true;
        }

        if removed_any {
            self.recent_active_log.write().remove_post(post_id);
            self.mutation_counter.fetch_add(1, Ordering::Relaxed);
            *self.velocity_cache.write() = None;
        }

        removed_any
    }

    /// Retrieves a cloned [`RoaringBitmap`] of all post IDs interacted with by the user.
    #[must_use]
    pub fn get_user_likes_bitmap(&self, user_id: u32) -> Option<RoaringBitmap> {
        let shard = shard_idx(user_id);
        let guard = self.user_likes_bitmaps[shard].read();
        guard.get(&user_id).cloned()
    }

    /// Executes a closure with a borrowed slice of forward interactions for the specified user,
    /// avoiding heap vector allocations on the query hot path.
    pub fn with_user_interactions<F, R>(&self, user_id: u32, f: F) -> R
    where
        F: FnOnce(&[CompactEdge]) -> R,
    {
        let shard = shard_idx(user_id);
        let guard = self.user_interactions[shard].read();
        let slice = guard.get(&user_id).map_or(&[][..], |v| &v[..]);
        f(slice)
    }

    /// Executes a closure with a borrowed slice of reverse interactions for the specified post,
    /// avoiding heap vector allocations on the query hot path.
    pub fn with_post_interactions<F, R>(&self, post_id: u32, f: F) -> R
    where
        F: FnOnce(&[CompactEdge]) -> R,
    {
        let shard = shard_idx(post_id);
        let guard = self.post_interactions[shard].read();
        let slice = guard.get(&post_id).map_or(&[][..], |v| &v[..]);
        f(slice)
    }

    /// Executes a closure with a reference to the user's likes [`RoaringBitmap`], if present,
    /// eliminating bitmap cloning overhead on the query hot path.
    pub fn with_user_likes_bitmap<F, R>(&self, user_id: u32, f: F) -> R
    where
        F: FnOnce(Option<&RoaringBitmap>) -> R,
    {
        let shard = shard_idx(user_id);
        let guard = self.user_likes_bitmaps[shard].read();
        f(guard.get(&user_id))
    }

    /// Executes a closure with a borrowed slice of followed user IDs for the specified user.
    pub fn with_user_follows<F, R>(&self, user_id: u32, f: F) -> R
    where
        F: FnOnce(&[u32]) -> R,
    {
        let shard = shard_idx(user_id);
        let guard = self.follows[shard].read();
        let slice = guard.get(&user_id).map_or(&[][..], |v| &v[..]);
        f(slice)
    }

    /// Executes a closure with a borrowed slice of authored post IDs for the specified author.
    pub fn with_author_posts<F, R>(&self, author_id: u32, f: F) -> R
    where
        F: FnOnce(&[u32]) -> R,
    {
        let shard = shard_idx(author_id);
        let guard = self.author_posts[shard].read();
        let slice = guard.get(&author_id).map_or(&[][..], |v| &v[..]);
        f(slice)
    }

    /// Retrieves all forward interactions recorded for a user.
    #[must_use]
    pub fn get_user_interactions(&self, user_id: u32) -> Vec<CompactEdge> {
        let shard = shard_idx(user_id);
        let guard = self.user_interactions[shard].read();
        guard.get(&user_id).cloned().unwrap_or_default()
    }

    /// Retrieves all reverse interactions recorded for a post.
    #[must_use]
    pub fn get_post_interactions(&self, post_id: u32) -> Vec<CompactEdge> {
        let shard = shard_idx(post_id);
        let guard = self.post_interactions[shard].read();
        guard.get(&post_id).cloned().unwrap_or_default()
    }

    /// Retrieves the count of interactions on a post.
    #[must_use]
    pub fn get_post_interaction_count(&self, post_id: u32) -> usize {
        let shard = shard_idx(post_id);
        let guard = self.post_interactions[shard].read();
        guard.get(&post_id).map_or(0, Vec::len)
    }

    /// Retrieves all user IDs followed by the specified follower.
    #[must_use]
    pub fn get_user_follows(&self, user_id: u32) -> Vec<u32> {
        let shard = shard_idx(user_id);
        let guard = self.follows[shard].read();
        guard.get(&user_id).cloned().unwrap_or_default()
    }

    /// Retrieves metadata for the given post.
    #[must_use]
    pub fn get_post_meta(&self, post_id: u32) -> Option<PostMeta> {
        let shard = shard_idx(post_id);
        let guard = self.post_metadata[shard].read();
        guard.get(&post_id).cloned()
    }

    /// Retrieves all post IDs authored by the given user.
    #[must_use]
    pub fn get_author_posts(&self, author_id: u32) -> Vec<u32> {
        let shard = shard_idx(author_id);
        let guard = self.author_posts[shard].read();
        guard.get(&author_id).cloned().unwrap_or_default()
    }

    /// Computes Jaccard taste similarity between two users based on their Roaring Bitmaps.
    ///
    /// $$J(A, B) = \frac{|A \cap B|}{|A \cup B|}$$
    #[must_use]
    pub fn compute_jaccard_similarity(&self, user_a: u32, user_b: u32) -> f32 {
        if user_a == user_b {
            return 1.0;
        }

        let shard_a = shard_idx(user_a);
        let shard_b = shard_idx(user_b);

        if shard_a == shard_b {
            let guard = self.user_likes_bitmaps[shard_a].read();
            match (guard.get(&user_a), guard.get(&user_b)) {
                (Some(a), Some(b)) => {
                    let union_len = a.union_len(b);
                    if union_len == 0 {
                        0.0
                    } else {
                        let inter_len = a.intersection_len(b);
                        inter_len as f32 / union_len as f32
                    }
                }
                _ => 0.0,
            }
        } else {
            let (first, second) = if shard_a < shard_b {
                (shard_a, shard_b)
            } else {
                (shard_b, shard_a)
            };
            let guard_first = self.user_likes_bitmaps[first].read();
            let guard_second = self.user_likes_bitmaps[second].read();
            let bm_a = if shard_a == first {
                guard_first.get(&user_a)
            } else {
                guard_second.get(&user_a)
            };
            let bm_b = if shard_b == first {
                guard_first.get(&user_b)
            } else {
                guard_second.get(&user_b)
            };

            match (bm_a, bm_b) {
                (Some(a), Some(b)) => {
                    let union_len = a.union_len(b);
                    if union_len == 0 {
                        0.0
                    } else {
                        let inter_len = a.intersection_len(b);
                        inter_len as f32 / union_len as f32
                    }
                }
                _ => 0.0,
            }
        }
    }

    /// Computes Cosine taste similarity between two users based on their Roaring Bitmaps.
    ///
    /// $$\text{Cosine}(A, B) = \frac{|A \cap B|}{\sqrt{|A| \cdot |B|}}$$
    #[must_use]
    pub fn compute_cosine_similarity(&self, user_a: u32, user_b: u32) -> f32 {
        if user_a == user_b {
            return 1.0;
        }

        let shard_a = shard_idx(user_a);
        let shard_b = shard_idx(user_b);

        if shard_a == shard_b {
            let guard = self.user_likes_bitmaps[shard_a].read();
            match (guard.get(&user_a), guard.get(&user_b)) {
                (Some(a), Some(b)) => {
                    let len_a = a.len() as f32;
                    let len_b = b.len() as f32;
                    if len_a == 0.0 || len_b == 0.0 {
                        0.0
                    } else {
                        let inter_len = a.intersection_len(b) as f32;
                        inter_len / (len_a * len_b).sqrt()
                    }
                }
                _ => 0.0,
            }
        } else {
            let (first, second) = if shard_a < shard_b {
                (shard_a, shard_b)
            } else {
                (shard_b, shard_a)
            };
            let guard_first = self.user_likes_bitmaps[first].read();
            let guard_second = self.user_likes_bitmaps[second].read();
            let bm_a = if shard_a == first {
                guard_first.get(&user_a)
            } else {
                guard_second.get(&user_a)
            };
            let bm_b = if shard_b == first {
                guard_first.get(&user_b)
            } else {
                guard_second.get(&user_b)
            };

            match (bm_a, bm_b) {
                (Some(a), Some(b)) => {
                    let len_a = a.len() as f32;
                    let len_b = b.len() as f32;
                    if len_a == 0.0 || len_b == 0.0 {
                        0.0
                    } else {
                        let inter_len = a.intersection_len(b) as f32;
                        inter_len / (len_a * len_b).sqrt()
                    }
                }
                _ => 0.0,
            }
        }
    }

    /// Computes Bayesian confidence-shrunk Cosine taste similarity between two users based on their Roaring Bitmaps.
    ///
    /// Formula:
    /// $$\text{Confidence}(A, B) = \text{Cosine}(A, B) \times \frac{|A \cap B|}{|A \cap B| + \beta}$$
    ///
    /// If `user_a == user_b`, returns `1.0`.
    #[must_use]
    pub fn compute_bayesian_cosine_similarity(&self, user_a: u32, user_b: u32, beta: f32) -> f32 {
        if user_a == user_b {
            return 1.0;
        }

        let shard_a = shard_idx(user_a);
        let shard_b = shard_idx(user_b);

        if shard_a == shard_b {
            let guard = self.user_likes_bitmaps[shard_a].read();
            match (guard.get(&user_a), guard.get(&user_b)) {
                (Some(a), Some(b)) => {
                    let len_a = a.len() as f32;
                    let len_b = b.len() as f32;
                    if len_a == 0.0 || len_b == 0.0 {
                        0.0
                    } else {
                        let inter_len = a.intersection_len(b);
                        let raw_cosine = (inter_len as f32) / (len_a * len_b).sqrt();
                        calculate_bayesian_confidence(raw_cosine, inter_len as usize, beta)
                    }
                }
                _ => 0.0,
            }
        } else {
            let (first, second) = if shard_a < shard_b {
                (shard_a, shard_b)
            } else {
                (shard_b, shard_a)
            };
            let guard_first = self.user_likes_bitmaps[first].read();
            let guard_second = self.user_likes_bitmaps[second].read();
            let bm_a = if shard_a == first {
                guard_first.get(&user_a)
            } else {
                guard_second.get(&user_a)
            };
            let bm_b = if shard_b == first {
                guard_first.get(&user_b)
            } else {
                guard_second.get(&user_b)
            };

            match (bm_a, bm_b) {
                (Some(a), Some(b)) => {
                    let len_a = a.len() as f32;
                    let len_b = b.len() as f32;
                    if len_a == 0.0 || len_b == 0.0 {
                        0.0
                    } else {
                        let inter_len = a.intersection_len(b);
                        let raw_cosine = (inter_len as f32) / (len_a * len_b).sqrt();
                        calculate_bayesian_confidence(raw_cosine, inter_len as usize, beta)
                    }
                }
                _ => 0.0,
            }
        }
    }

    /// Retrieves candidate post IDs from the 6-hour high-velocity pool using the latest known timestamp.
    #[must_use]
    pub fn get_velocity_pool_candidates(&self, limit: usize) -> Vec<u32> {
        let max_time = self.get_latest_interaction_timestamp();
        self.get_velocity_pool_candidates_at(max_time, limit)
    }

    /// Retrieves candidate post IDs from the 6-hour high-velocity pool evaluated at `current_time_secs`.
    ///
    /// Scores each candidate post by summing decayed signal weights of all interactions
    /// that occurred within the 6-hour window ($[t_{\text{current}} - 21600, t_{\text{current}}]$),
    /// multiplied by the social proof quality curve.
    ///
    /// Utilizes a sliding active log and fast memoized cache for sub-millisecond query evaluation.
    #[must_use]
    pub fn get_velocity_pool_candidates_at(
        &self,
        current_time_secs: u64,
        limit: usize,
    ) -> Vec<u32> {
        if limit == 0 {
            return Vec::new();
        }

        // 1. Fast path: check velocity cache with clock-warp safety
        {
            let cache_guard = self.velocity_cache.read();
            if let Some(ref cache) = *cache_guard {
                if current_time_secs >= cache.evaluated_at_secs
                    && current_time_secs.saturating_sub(cache.evaluated_at_secs)
                        < VELOCITY_CACHE_TTL_SECS
                {
                    if cache.candidates.len() >= limit {
                        return cache.candidates[..limit].to_vec();
                    }
                    return cache.candidates.clone();
                }
            }
        }

        // 2. Slow path: evaluate velocity pool for candidate posts in sliding window
        let window_start = current_time_secs.saturating_sub(SIX_HOURS_SECS);

        let mut candidate_pids = AHashSet::new();
        {
            let log_guard = self.recent_active_log.read();
            if log_guard.is_empty() {
                // Fallback: scan active_recent_posts shards if log is empty
                for shard in &self.active_recent_posts {
                    let guard = shard.read();
                    for (&pid, &ts) in guard.iter() {
                        if ts >= window_start && ts <= current_time_secs {
                            candidate_pids.insert(pid);
                        }
                    }
                }
            } else {
                log_guard.collect_candidates(window_start, current_time_secs, &mut candidate_pids);
            }
        }

        let mut scored_candidates: Vec<(u32, f32)> = Vec::with_capacity(candidate_pids.len());

        for pid in candidate_pids {
            let p_shard = shard_idx(pid);
            let post_guard = self.post_interactions[p_shard].read();
            if let Some(edges) = post_guard.get(&pid) {
                let mut post_score = 0.0f32;
                let mut recent_count = 0usize;

                for edge in edges {
                    let edge_ts = edge.timestamp_secs();
                    if edge_ts >= window_start && edge_ts <= current_time_secs {
                        let decay_weight = calculate_time_decay(
                            edge.signal(),
                            edge_ts,
                            current_time_secs,
                            SIX_HOURS_SECS as f32,
                        );
                        post_score += decay_weight;
                        recent_count += 1;
                    }
                }

                if recent_count > 0 {
                    let social_proof = calculate_social_proof_factor(edges.len());
                    let final_score = post_score * social_proof;
                    scored_candidates.push((pid, final_score));
                }
            }
        }

        // Sort descending by score, tie-break by post_id ascending
        scored_candidates.sort_by(|a, b| {
            b.1.partial_cmp(&a.1)
                .unwrap_or(std::cmp::Ordering::Equal)
                .then_with(|| a.0.cmp(&b.0))
        });

        let all_result: Vec<u32> = scored_candidates.into_iter().map(|(pid, _)| pid).collect();

        // Update cache if non-empty
        if !all_result.is_empty() {
            let mut cache_guard = self.velocity_cache.write();
            *cache_guard = Some(VelocityCandidateCache {
                evaluated_at_secs: current_time_secs,
                candidates: all_result.clone(),
            });
        }

        if all_result.len() > limit {
            all_result[..limit].to_vec()
        } else {
            all_result
        }
    }

    /// Returns the latest interaction timestamp recorded in the graph.
    #[must_use]
    pub fn get_latest_interaction_timestamp(&self) -> u64 {
        self.latest_timestamp.load(Ordering::Relaxed)
    }

    /// Prunes stale interaction edges and metadata older than `cutoff_timestamp_secs`.
    pub fn prune_older_than(&self, cutoff_timestamp_secs: u64) {
        let mut valid_users = RoaringBitmap::new();

        // Prune forward interactions and remove empty entries in a single pass per shard
        for shard in &self.user_interactions {
            {
                let mut guard = shard.write();
                guard.retain(|&uid, edges| {
                    edges.retain(|e| e.timestamp_secs() >= cutoff_timestamp_secs);
                    if edges.is_empty() {
                        false
                    } else {
                        if edges.capacity() > edges.len().saturating_mul(2) + 16 {
                            edges.shrink_to_fit();
                        }
                        valid_users.insert(uid);
                        true
                    }
                });
                shrink_map_if_sparse(&mut guard);
            }
            std::thread::yield_now();
        }

        // Prune reverse interactions and remove empty entries in a single pass per shard
        for shard in &self.post_interactions {
            {
                let mut guard = shard.write();
                guard.retain(|_, edges| {
                    edges.retain(|e| e.timestamp_secs() >= cutoff_timestamp_secs);
                    if edges.is_empty() {
                        false
                    } else {
                        if edges.capacity() > edges.len().saturating_mul(2) + 16 {
                            edges.shrink_to_fit();
                        }
                        true
                    }
                });
                shrink_map_if_sparse(&mut guard);
            }
            std::thread::yield_now();
        }

        // Prune active recent posts
        for shard in &self.active_recent_posts {
            {
                let mut guard = shard.write();
                guard.retain(|_, &mut ts| ts >= cutoff_timestamp_secs);
                shrink_map_if_sparse(&mut guard);
            }
            std::thread::yield_now();
        }

        let mut valid_posts = RoaringBitmap::new();

        // Prune stale post metadata entries
        for shard in &self.post_metadata {
            {
                let mut guard = shard.write();
                guard.retain(|&pid, meta| {
                    let keep = meta.created_at >= cutoff_timestamp_secs;
                    if keep {
                        valid_posts.insert(pid);
                    }
                    keep
                });
                shrink_map_if_sparse(&mut guard);
            }
            std::thread::yield_now();
        }

        // Prune author_posts: remove posts that are no longer in post_metadata in a single pass
        for shard in &self.author_posts {
            {
                let mut guard = shard.write();
                guard.retain(|_, posts| {
                    posts.retain(|pid| valid_posts.contains(*pid));
                    if posts.is_empty() {
                        false
                    } else {
                        if posts.capacity() > posts.len().saturating_mul(2) + 16 {
                            posts.shrink_to_fit();
                        }
                        true
                    }
                });
                shrink_map_if_sparse(&mut guard);
            }
            std::thread::yield_now();
        }

        // Prune post_topics: retain topics for posts still in post_metadata or post_interactions
        for (s, shard) in self.post_topics.iter().enumerate() {
            {
                let p_guard = self.post_interactions[s].read();
                let mut guard = shard.write();
                guard.retain(|pid, _| valid_posts.contains(*pid) || p_guard.contains_key(pid));
                shrink_map_if_sparse(&mut guard);
            }
            std::thread::yield_now();
        }

        // Rebuild user_likes_bitmaps from remaining forward interactions so expired post IDs are purged
        for (s, shard) in self.user_interactions.iter().enumerate() {
            let mut new_bitmaps = {
                let u_guard = shard.read();
                let mut bms = AHashMap::with_capacity(u_guard.len());
                for (&uid, edges) in u_guard.iter() {
                    let mut bm = RoaringBitmap::new();
                    for edge in edges {
                        bm.insert(edge.target);
                    }
                    if !bm.is_empty() {
                        bms.insert(uid, bm);
                    }
                }
                bms
            };
            shrink_map_if_sparse(&mut new_bitmaps);
            *self.user_likes_bitmaps[s].write() = new_bitmaps;
            std::thread::yield_now();
        }

        self.recent_active_log
            .write()
            .prune_older_than(cutoff_timestamp_secs);
        self.mutation_counter.fetch_add(1, Ordering::Relaxed);
        *self.velocity_cache.write() = None;
    }

    /// Collects all string IDs currently referenced anywhere across all graph shards into a [`RoaringBitmap`].
    #[must_use]
    pub fn collect_referenced_ids(&self) -> RoaringBitmap {
        let mut ids = RoaringBitmap::new();

        for shard in &self.user_interactions {
            let guard = shard.read();
            for (&uid, edges) in guard.iter() {
                ids.insert(uid);
                for edge in edges {
                    ids.insert(edge.target);
                }
            }
        }

        for shard in &self.post_interactions {
            let guard = shard.read();
            for (&pid, edges) in guard.iter() {
                ids.insert(pid);
                for edge in edges {
                    ids.insert(edge.target);
                }
            }
        }

        for shard in &self.follows {
            let guard = shard.read();
            for (&fid, list) in guard.iter() {
                ids.insert(fid);
                for &tid in list {
                    ids.insert(tid);
                }
            }
        }

        for shard in &self.user_blocks {
            let guard = shard.read();
            for (&bid, bm) in guard.iter() {
                if !bm.is_empty() {
                    ids.insert(bid);
                    ids |= bm;
                }
            }
        }

        for shard in &self.post_metadata {
            let guard = shard.read();
            for (&pid, meta) in guard.iter() {
                ids.insert(pid);
                ids.insert(meta.author_id);
                if let Some(r) = meta.root_id {
                    ids.insert(r);
                }
                if let Some(p) = meta.parent_id {
                    ids.insert(p);
                }
            }
        }

        for shard in &self.post_topics {
            let guard = shard.read();
            for &pid in guard.keys() {
                ids.insert(pid);
            }
        }

        for shard in &self.active_recent_posts {
            let guard = shard.read();
            for &pid in guard.keys() {
                ids.insert(pid);
            }
        }

        ids
    }

    /// Compacts and remaps all graph structures with the given old-to-new ID mapping.
    ///
    /// Replaces forward/reverse interaction edges, follows, post metadata, and active posts,
    /// rebuilds user like bitmaps and author indices with clean capacities, and invalidates caches.
    pub fn compact(&self, id_map: &AHashMap<u32, u32>) {
        // 1. Remap user_interactions shard-by-shard
        for (s, shard) in self.user_interactions.iter().enumerate() {
            {
                let mut guard = shard.write();
                let old_map = std::mem::take(&mut *guard);
                let mut new_map = AHashMap::with_capacity(old_map.len());
                for (old_uid, old_edges) in old_map {
                    if let Some(&new_uid) = id_map.get(&old_uid) {
                        debug_assert_eq!(shard_idx(new_uid), s);
                        let mut new_edges = Vec::with_capacity(old_edges.len());
                        for edge in old_edges {
                            if let Some(&new_target) = id_map.get(&edge.target) {
                                new_edges.push(CompactEdge {
                                    target: new_target,
                                    packed: edge.packed,
                                });
                            }
                        }
                        if !new_edges.is_empty() {
                            new_edges.shrink_to_fit();
                            new_map.insert(new_uid, new_edges);
                        }
                    }
                }
                new_map.shrink_to_fit();
                *guard = new_map;
            }
            std::thread::yield_now();
        }

        // 2. Rebuild user_likes_bitmaps shard-by-shard directly from compacted user_interactions
        //    preserving all positive interaction signals (Like, Repost, Quote).
        for (s, shard) in self.user_interactions.iter().enumerate() {
            let mut new_bitmaps = {
                let u_guard = shard.read();
                let mut bms = AHashMap::with_capacity(u_guard.len());
                for (&uid, edges) in u_guard.iter() {
                    let mut bm = RoaringBitmap::new();
                    for edge in edges {
                        bm.insert(edge.target);
                    }
                    if !bm.is_empty() {
                        bms.insert(uid, bm);
                    }
                }
                bms
            };
            new_bitmaps.shrink_to_fit();
            *self.user_likes_bitmaps[s].write() = new_bitmaps;
            std::thread::yield_now();
        }

        // 3. Remap post_interactions shard-by-shard
        for (s, shard) in self.post_interactions.iter().enumerate() {
            {
                let mut guard = shard.write();
                let old_map = std::mem::take(&mut *guard);
                let mut new_map = AHashMap::with_capacity(old_map.len());
                for (old_pid, old_edges) in old_map {
                    if let Some(&new_pid) = id_map.get(&old_pid) {
                        debug_assert_eq!(shard_idx(new_pid), s);
                        let mut new_edges = Vec::with_capacity(old_edges.len());
                        for edge in old_edges {
                            if let Some(&new_target) = id_map.get(&edge.target) {
                                new_edges.push(CompactEdge {
                                    target: new_target,
                                    packed: edge.packed,
                                });
                            }
                        }
                        if !new_edges.is_empty() {
                            new_edges.shrink_to_fit();
                            new_map.insert(new_pid, new_edges);
                        }
                    }
                }
                new_map.shrink_to_fit();
                *guard = new_map;
            }
            std::thread::yield_now();
        }

        // 4. Remap follows shard-by-shard
        for (s, shard) in self.follows.iter().enumerate() {
            {
                let mut guard = shard.write();
                let old_map = std::mem::take(&mut *guard);
                let mut new_map = AHashMap::with_capacity(old_map.len());
                for (old_fid, old_list) in old_map {
                    if let Some(&new_fid) = id_map.get(&old_fid) {
                        debug_assert_eq!(shard_idx(new_fid), s);
                        let mut new_list = Vec::with_capacity(old_list.len());
                        for old_tid in old_list {
                            if let Some(&new_tid) = id_map.get(&old_tid) {
                                new_list.push(new_tid);
                            }
                        }
                        if !new_list.is_empty() {
                            new_list.shrink_to_fit();
                            new_map.insert(new_fid, new_list);
                        }
                    }
                }
                new_map.shrink_to_fit();
                *guard = new_map;
            }
            std::thread::yield_now();
        }

        // 4b. Remap user_blocks shard-by-shard
        for (s, shard) in self.user_blocks.iter().enumerate() {
            {
                let mut guard = shard.write();
                let old_map = std::mem::take(&mut *guard);
                let mut new_map = AHashMap::with_capacity(old_map.len());
                for (old_bid, old_bm) in old_map {
                    if let Some(&new_bid) = id_map.get(&old_bid) {
                        debug_assert_eq!(shard_idx(new_bid), s);
                        let mut new_bm = RoaringBitmap::new();
                        for old_tid in old_bm {
                            if let Some(&new_tid) = id_map.get(&old_tid) {
                                new_bm.insert(new_tid);
                            }
                        }
                        if !new_bm.is_empty() {
                            new_map.insert(new_bid, new_bm);
                        }
                    }
                }
                new_map.shrink_to_fit();
                *guard = new_map;
            }
            std::thread::yield_now();
        }

        // 5. Remap post_metadata shard-by-shard and accumulate rebuilt author_posts
        let mut author_shards: [AHashMap<u32, Vec<u32>>; NUM_SHARDS] =
            std::array::from_fn(|_| AHashMap::new());
        for (s, shard) in self.post_metadata.iter().enumerate() {
            {
                let mut guard = shard.write();
                let old_map = std::mem::take(&mut *guard);
                let mut new_map = AHashMap::with_capacity(old_map.len());
                for (old_pid, meta) in old_map {
                    if let Some(&new_pid) = id_map.get(&old_pid) {
                        debug_assert_eq!(shard_idx(new_pid), s);
                        let new_author = id_map
                            .get(&meta.author_id)
                            .copied()
                            .unwrap_or(meta.author_id);
                        let new_root = meta.root_id.and_then(|r| id_map.get(&r).copied());
                        let new_parent = meta.parent_id.and_then(|p| id_map.get(&p).copied());
                        new_map.insert(
                            new_pid,
                            PostMeta::with_flags(
                                new_author,
                                new_root,
                                new_parent,
                                meta.created_at,
                                meta.is_nsfw,
                                meta.is_synthesized,
                            ),
                        );
                        let a_shard = shard_idx(new_author);
                        author_shards[a_shard]
                            .entry(new_author)
                            .or_default()
                            .push(new_pid);
                    }
                }
                new_map.shrink_to_fit();
                *guard = new_map;
            }
            std::thread::yield_now();
        }

        // 6. Swap rebuilt author_posts shard-by-shard
        for (s, mut map) in author_shards.into_iter().enumerate() {
            for posts in map.values_mut() {
                posts.shrink_to_fit();
            }
            map.shrink_to_fit();
            *self.author_posts[s].write() = map;
            std::thread::yield_now();
        }

        // 7. Remap post_topics shard-by-shard
        for (s, shard) in self.post_topics.iter().enumerate() {
            {
                let mut guard = shard.write();
                let old_map = std::mem::take(&mut *guard);
                let mut new_map = AHashMap::with_capacity(old_map.len());
                for (old_pid, topic) in old_map {
                    if let Some(&new_pid) = id_map.get(&old_pid) {
                        debug_assert_eq!(shard_idx(new_pid), s);
                        new_map.insert(new_pid, topic);
                    }
                }
                new_map.shrink_to_fit();
                *guard = new_map;
            }
            std::thread::yield_now();
        }

        // 8. Remap active_recent_posts shard-by-shard
        for (s, shard) in self.active_recent_posts.iter().enumerate() {
            {
                let mut guard = shard.write();
                let old_map = std::mem::take(&mut *guard);
                let mut new_map = AHashMap::with_capacity(old_map.len());
                for (old_pid, ts) in old_map {
                    if let Some(&new_pid) = id_map.get(&old_pid) {
                        debug_assert_eq!(shard_idx(new_pid), s);
                        new_map.insert(new_pid, ts);
                    }
                }
                new_map.shrink_to_fit();
                *guard = new_map;
            }
            std::thread::yield_now();
        }

        // 9. Remap recent_active_log in-place and invalidate velocity cache & mutation counter
        self.recent_active_log.write().remap(id_map);
        self.mutation_counter.fetch_add(1, Ordering::Relaxed);
        *self.velocity_cache.write() = None;
    }

    /// Returns aggregated statistics for the graph store.
    #[must_use]
    pub fn stats(&self) -> GraphStats {
        let mut total_users = 0;
        let mut total_interactions = 0;
        let mut total_posts = 0;
        let mut total_follows = 0;
        let mut total_metadata_entries = 0;
        let mut active_velocity_posts = 0;

        for shard in &self.user_interactions {
            let guard = shard.read();
            total_users += guard.len();
            for edges in guard.values() {
                total_interactions += edges.len();
            }
        }

        for shard in &self.post_interactions {
            let guard = shard.read();
            total_posts += guard.len();
        }

        for shard in &self.follows {
            let guard = shard.read();
            for list in guard.values() {
                total_follows += list.len();
            }
        }

        for shard in &self.post_metadata {
            let guard = shard.read();
            total_metadata_entries += guard.len();
        }

        for shard in &self.active_recent_posts {
            let guard = shard.read();
            active_velocity_posts += guard.len();
        }

        GraphStats {
            total_users,
            total_posts,
            total_interactions,
            total_follows,
            total_metadata_entries,
            active_velocity_posts,
        }
    }

    /// Returns aggregated statistics for the graph store.
    ///
    /// Alias for [`GraphStore::stats`].
    #[must_use]
    pub fn get_stats(&self) -> GraphStats {
        self.stats()
    }

    /// Returns the total active node count (`total_users + total_posts`) in `O(NUM_SHARDS)` time
    /// without scanning inner edge vectors.
    #[must_use]
    pub fn total_nodes(&self) -> usize {
        let total_users: usize = self.user_interactions.iter().map(|s| s.read().len()).sum();
        let total_posts: usize = self.post_interactions.iter().map(|s| s.read().len()).sum();
        total_users + total_posts
    }

    /// Returns the estimated heap memory footprint in bytes across all 64 shards.
    #[must_use]
    pub fn estimated_size_bytes(&self) -> usize {
        let mut total = std::mem::size_of::<Self>();
        for shard in 0..NUM_SHARDS {
            let u_guard = self.user_interactions[shard].read();
            total += u_guard.capacity() * 32;
            for edges in u_guard.values() {
                total += edges.capacity() * std::mem::size_of::<CompactEdge>();
            }

            let p_guard = self.post_interactions[shard].read();
            total += p_guard.capacity() * 32;
            for edges in p_guard.values() {
                total += edges.capacity() * std::mem::size_of::<CompactEdge>();
            }

            let b_guard = self.user_likes_bitmaps[shard].read();
            total += b_guard.capacity() * 32;
            for bm in b_guard.values() {
                total += bm.serialized_size();
            }

            let f_guard = self.follows[shard].read();
            total += f_guard.capacity() * 32;
            for follows in f_guard.values() {
                total += follows.capacity() * 4;
            }

            let blk_guard = self.user_blocks[shard].read();
            total += blk_guard.capacity() * 32;
            for bm in blk_guard.values() {
                total += bm.serialized_size();
            }

            let m_guard = self.post_metadata[shard].read();
            total += m_guard.capacity() * (32 + std::mem::size_of::<PostMeta>());

            let t_guard = self.post_topics[shard].read();
            total += t_guard.capacity() * (32 + std::mem::size_of::<TopicCategory>());

            let a_guard = self.author_posts[shard].read();
            total += a_guard.capacity() * 32;
            for posts in a_guard.values() {
                total += posts.capacity() * 4;
            }

            let r_guard = self.active_recent_posts[shard].read();
            total += r_guard.capacity() * (32 + std::mem::size_of::<(u32, u64)>());
        }
        total
    }

    /// Clears all graph data (useful for test setup/teardown).
    pub fn clear(&self) {
        for shard in &self.user_interactions {
            shard.write().clear();
        }
        for shard in &self.post_interactions {
            shard.write().clear();
        }
        for shard in &self.user_likes_bitmaps {
            shard.write().clear();
        }
        for shard in &self.follows {
            shard.write().clear();
        }
        for shard in &self.user_blocks {
            shard.write().clear();
        }
        for shard in &self.post_metadata {
            shard.write().clear();
        }
        for shard in &self.post_topics {
            shard.write().clear();
        }
        for shard in &self.author_posts {
            shard.write().clear();
        }
        for shard in &self.active_recent_posts {
            shard.write().clear();
        }
        self.mutation_counter.fetch_add(1, Ordering::Relaxed);
        self.latest_timestamp
            .store(crate::types::BLUESKY_EPOCH_SECS, Ordering::Relaxed);
        self.recent_active_log.write().clear();
        *self.velocity_cache.write() = None;
    }

    /// Extracts a complete snapshot of all graph data across all 64 shards.
    #[must_use]
    pub fn snapshot_data(&self) -> GraphSnapshotData {
        let mut user_interactions = Vec::new();
        for shard in &self.user_interactions {
            let guard = shard.read();
            for (&uid, edges) in guard.iter() {
                if !edges.is_empty() {
                    user_interactions.push((uid, edges.clone()));
                }
            }
        }

        let mut post_interactions = Vec::new();
        for shard in &self.post_interactions {
            let guard = shard.read();
            for (&pid, edges) in guard.iter() {
                if !edges.is_empty() {
                    post_interactions.push((pid, edges.clone()));
                }
            }
        }

        let mut user_likes_bitmaps = Vec::new();
        for shard in &self.user_likes_bitmaps {
            let guard = shard.read();
            for (&uid, bm) in guard.iter() {
                if !bm.is_empty() {
                    user_likes_bitmaps.push((uid, bm.clone()));
                }
            }
        }

        let mut follows = Vec::new();
        for shard in &self.follows {
            let guard = shard.read();
            for (&fid, list) in guard.iter() {
                if !list.is_empty() {
                    follows.push((fid, list.clone()));
                }
            }
        }

        let mut post_metadata = Vec::new();
        for shard in &self.post_metadata {
            let guard = shard.read();
            for (&pid, meta) in guard.iter() {
                post_metadata.push((pid, meta.clone()));
            }
        }

        let mut active_recent_posts = Vec::new();
        for shard in &self.active_recent_posts {
            let guard = shard.read();
            for (&pid, &ts) in guard.iter() {
                active_recent_posts.push((pid, ts));
            }
        }

        GraphSnapshotData {
            user_interactions,
            post_interactions,
            user_likes_bitmaps,
            follows,
            post_metadata,
            active_recent_posts,
        }
    }

    /// Restores graph state from raw snapshot data, resetting existing state.
    pub fn restore_from_snapshot(&self, data: GraphSnapshotData) {
        let GraphSnapshotData {
            user_interactions,
            post_interactions,
            user_likes_bitmaps,
            follows,
            post_metadata,
            active_recent_posts,
        } = data;

        std::thread::scope(|s| {
            // 1. User interactions
            s.spawn(|| {
                let cap = (user_interactions.len() / NUM_SHARDS).saturating_add(4);
                let mut user_shards: [AHashMap<u32, Vec<CompactEdge>>; NUM_SHARDS] =
                    std::array::from_fn(|_| AHashMap::with_capacity(cap));
                for (uid, edges) in user_interactions {
                    user_shards[shard_idx(uid)].insert(uid, edges);
                }
                for (idx, map) in user_shards.into_iter().enumerate() {
                    *self.user_interactions[idx].write() = map;
                }
            });

            // 2. Post interactions
            s.spawn(|| {
                let cap = (post_interactions.len() / NUM_SHARDS).saturating_add(4);
                let mut post_shards: [AHashMap<u32, Vec<CompactEdge>>; NUM_SHARDS] =
                    std::array::from_fn(|_| AHashMap::with_capacity(cap));
                for (pid, edges) in post_interactions {
                    post_shards[shard_idx(pid)].insert(pid, edges);
                }
                for (idx, map) in post_shards.into_iter().enumerate() {
                    *self.post_interactions[idx].write() = map;
                }
            });

            // 3. User likes bitmaps
            s.spawn(|| {
                let cap = (user_likes_bitmaps.len() / NUM_SHARDS).saturating_add(4);
                let mut bm_shards: [AHashMap<u32, RoaringBitmap>; NUM_SHARDS] =
                    std::array::from_fn(|_| AHashMap::with_capacity(cap));
                for (uid, bm) in user_likes_bitmaps {
                    bm_shards[shard_idx(uid)].insert(uid, bm);
                }
                for (idx, map) in bm_shards.into_iter().enumerate() {
                    *self.user_likes_bitmaps[idx].write() = map;
                }
            });

            // 4. Follows
            s.spawn(|| {
                let cap = (follows.len() / NUM_SHARDS).saturating_add(4);
                let mut follow_shards: [AHashMap<u32, Vec<u32>>; NUM_SHARDS] =
                    std::array::from_fn(|_| AHashMap::with_capacity(cap));
                for (fid, list) in follows {
                    follow_shards[shard_idx(fid)].insert(fid, list);
                }
                for (idx, map) in follow_shards.into_iter().enumerate() {
                    *self.follows[idx].write() = map;
                }
            });

            // 5. Post metadata & Author posts
            s.spawn(|| {
                let meta_cap = (post_metadata.len() / NUM_SHARDS).saturating_add(4);
                let author_cap = (meta_cap / 2).saturating_add(4);
                let mut meta_shards: [AHashMap<u32, PostMeta>; NUM_SHARDS] =
                    std::array::from_fn(|_| AHashMap::with_capacity(meta_cap));
                let mut author_shards: [AHashMap<u32, Vec<u32>>; NUM_SHARDS] =
                    std::array::from_fn(|_| AHashMap::with_capacity(author_cap));
                for (pid, meta) in post_metadata {
                    let author_id = meta.author_id;
                    let p_shard = shard_idx(pid);
                    if meta_shards[p_shard].insert(pid, meta).is_none() {
                        let a_shard = shard_idx(author_id);
                        author_shards[a_shard]
                            .entry(author_id)
                            .or_default()
                            .push(pid);
                    }
                }
                for (idx, map) in meta_shards.into_iter().enumerate() {
                    *self.post_metadata[idx].write() = map;
                }
                for (idx, map) in author_shards.into_iter().enumerate() {
                    *self.author_posts[idx].write() = map;
                }
            });
        });

        for shard in &self.user_blocks {
            shard.write().clear();
        }
        for shard in &self.post_topics {
            shard.write().clear();
        }

        // 6. Active recent posts
        let active_cap = (active_recent_posts.len() / NUM_SHARDS).saturating_add(4);
        let mut active_shards: [AHashMap<u32, u64>; NUM_SHARDS] =
            std::array::from_fn(|_| AHashMap::with_capacity(active_cap));
        for (pid, ts) in &active_recent_posts {
            let s = shard_idx(*pid);
            active_shards[s].insert(*pid, *ts);
        }
        for (s, map) in active_shards.into_iter().enumerate() {
            *self.active_recent_posts[s].write() = map;
        }

        self.mutation_counter.fetch_add(1, Ordering::Relaxed);
        {
            let mut log = self.recent_active_log.write();
            log.clear();
            for &(pid, ts) in &active_recent_posts {
                log.push(ts, pid);
            }
        }
        // Recompute the O(1) max-timestamp tracker from the restored active posts.
        let mut max_ts = crate::types::BLUESKY_EPOCH_SECS;
        for &(_, ts) in &active_recent_posts {
            if ts > max_ts {
                max_ts = ts;
            }
        }
        self.latest_timestamp.store(max_ts, Ordering::Relaxed);
        *self.velocity_cache.write() = None;
    }

    /// Counts the total number of non-empty user interaction shards across all 64 shards.
    #[must_use]
    pub fn count_non_empty_users(&self) -> usize {
        let mut count = 0;
        for shard in &self.user_interactions {
            let guard = shard.read();
            count += guard.values().filter(|edges| !edges.is_empty()).count();
        }
        count
    }

    /// Counts the total number of non-empty post reverse interaction shards across all 64 shards.
    #[must_use]
    pub fn count_non_empty_posts(&self) -> usize {
        let mut count = 0;
        for shard in &self.post_interactions {
            let guard = shard.read();
            count += guard.values().filter(|edges| !edges.is_empty()).count();
        }
        count
    }

    /// Counts the total number of non-empty user likes bitmaps across all 64 shards.
    #[must_use]
    pub fn count_non_empty_bitmaps(&self) -> usize {
        let mut count = 0;
        for shard in &self.user_likes_bitmaps {
            let guard = shard.read();
            count += guard.values().filter(|bm| !bm.is_empty()).count();
        }
        count
    }

    /// Counts the total number of non-empty follow lists across all 64 shards.
    #[must_use]
    pub fn count_non_empty_follows(&self) -> usize {
        let mut count = 0;
        for shard in &self.follows {
            let guard = shard.read();
            count += guard.values().filter(|list| !list.is_empty()).count();
        }
        count
    }

    /// Counts the total number of post metadata entries across all 64 shards.
    #[must_use]
    pub fn count_post_metadata(&self) -> usize {
        let mut count = 0;
        for shard in &self.post_metadata {
            let guard = shard.read();
            count += guard.len();
        }
        count
    }

    /// Counts the total number of active recent posts across all 64 shards.
    #[must_use]
    pub fn count_active_recent_posts(&self) -> usize {
        let mut count = 0;
        for shard in &self.active_recent_posts {
            let guard = shard.read();
            count += guard.len();
        }
        count
    }

    /// Streams forward user interactions shard-by-shard to a writer callback without clone vectors.
    ///
    /// Writes the 32-bit user count prefix followed by `(uid, edge_count, [CompactEdge])` records.
    /// Returns `(num_users, total_forward_edges)`.
    pub fn stream_user_interactions_to<F>(&self, write_chunk: &mut F) -> Result<(u32, u64)>
    where
        F: FnMut(&[u8]) -> std::io::Result<()>,
    {
        let guards: [_; NUM_SHARDS] = std::array::from_fn(|i| self.user_interactions[i].read());
        let total_users: usize = guards
            .iter()
            .map(|g| g.values().filter(|edges| !edges.is_empty()).count())
            .sum();
        let num_users = u32::try_from(total_users)
            .map_err(|e| FeedError::Snapshot(format!("Too many users for snapshot: {e}")))?;
        write_chunk(&num_users.to_le_bytes())?;

        let mut total_forward_edges = 0u64;
        for guard in &guards {
            for (&uid, edges) in guard.iter() {
                if edges.is_empty() {
                    continue;
                }
                write_chunk(&uid.to_le_bytes())?;
                let edge_count = u32::try_from(edges.len())
                    .map_err(|e| FeedError::Snapshot(format!("Too many edges for user: {e}")))?;
                write_chunk(&edge_count.to_le_bytes())?;
                for e in edges {
                    write_chunk(&e.target.to_le_bytes())?;
                    write_chunk(&e.packed.to_le_bytes())?;
                }
                total_forward_edges = total_forward_edges.saturating_add(edges.len() as u64);
            }
        }
        Ok((num_users, total_forward_edges))
    }

    /// Streams reverse post interactions shard-by-shard to a writer callback without clone vectors.
    ///
    /// Writes the 32-bit post count prefix followed by `(pid, edge_count, [CompactEdge])` records.
    /// Returns `num_posts`.
    pub fn stream_post_interactions_to<F>(&self, write_chunk: &mut F) -> Result<u32>
    where
        F: FnMut(&[u8]) -> std::io::Result<()>,
    {
        let guards: [_; NUM_SHARDS] = std::array::from_fn(|i| self.post_interactions[i].read());
        let total_posts: usize = guards
            .iter()
            .map(|g| g.values().filter(|edges| !edges.is_empty()).count())
            .sum();
        let num_posts = u32::try_from(total_posts)
            .map_err(|e| FeedError::Snapshot(format!("Too many posts for snapshot: {e}")))?;
        write_chunk(&num_posts.to_le_bytes())?;

        for guard in &guards {
            for (&pid, edges) in guard.iter() {
                if edges.is_empty() {
                    continue;
                }
                write_chunk(&pid.to_le_bytes())?;
                let edge_count = u32::try_from(edges.len())
                    .map_err(|e| FeedError::Snapshot(format!("Too many edges for post: {e}")))?;
                write_chunk(&edge_count.to_le_bytes())?;
                for e in edges {
                    write_chunk(&e.target.to_le_bytes())?;
                    write_chunk(&e.packed.to_le_bytes())?;
                }
            }
        }
        Ok(num_posts)
    }

    /// Streams user likes Roaring Bitmaps shard-by-shard to a writer callback using a reusable buffer.
    ///
    /// Writes the 32-bit user count prefix followed by `(uid, bm_len, bm_bytes)` records.
    /// Returns `num_bm_users`.
    pub fn stream_user_likes_bitmaps_to<F>(
        &self,
        write_chunk: &mut F,
        bm_buf: &mut Vec<u8>,
    ) -> Result<u32>
    where
        F: FnMut(&[u8]) -> std::io::Result<()>,
    {
        let guards: [_; NUM_SHARDS] = std::array::from_fn(|i| self.user_likes_bitmaps[i].read());
        let total_bms: usize = guards
            .iter()
            .map(|g| g.values().filter(|bm| !bm.is_empty()).count())
            .sum();
        let num_bm_users = u32::try_from(total_bms)
            .map_err(|e| FeedError::Snapshot(format!("Too many bitmap users: {e}")))?;
        write_chunk(&num_bm_users.to_le_bytes())?;

        for guard in &guards {
            for (&uid, bm) in guard.iter() {
                if bm.is_empty() {
                    continue;
                }
                bm_buf.clear();
                bm.serialize_into(&mut *bm_buf).map_err(|e| {
                    FeedError::Snapshot(format!("RoaringBitmap serialization error: {e}"))
                })?;
                write_chunk(&uid.to_le_bytes())?;
                let bm_len = u32::try_from(bm_buf.len()).map_err(|e| {
                    FeedError::Snapshot(format!("Bitmap byte length exceeds u32: {e}"))
                })?;
                write_chunk(&bm_len.to_le_bytes())?;
                write_chunk(bm_buf)?;
            }
        }
        Ok(num_bm_users)
    }

    /// Streams follow relationships shard-by-shard to a writer callback without clone vectors.
    ///
    /// Writes the 32-bit follower count prefix followed by `(fid, followed_count, [followed_id])` records.
    /// Returns `num_followers`.
    pub fn stream_follows_to<F>(&self, write_chunk: &mut F) -> Result<u32>
    where
        F: FnMut(&[u8]) -> std::io::Result<()>,
    {
        let guards: [_; NUM_SHARDS] = std::array::from_fn(|i| self.follows[i].read());
        let total_follows: usize = guards
            .iter()
            .map(|g| g.values().filter(|list| !list.is_empty()).count())
            .sum();
        let num_followers = u32::try_from(total_follows)
            .map_err(|e| FeedError::Snapshot(format!("Too many followers: {e}")))?;
        write_chunk(&num_followers.to_le_bytes())?;

        for guard in &guards {
            for (&fid, list) in guard.iter() {
                if list.is_empty() {
                    continue;
                }
                write_chunk(&fid.to_le_bytes())?;
                let count = u32::try_from(list.len())
                    .map_err(|e| FeedError::Snapshot(format!("Too many followed users: {e}")))?;
                write_chunk(&count.to_le_bytes())?;
                for &target in list {
                    write_chunk(&target.to_le_bytes())?;
                }
            }
        }
        Ok(num_followers)
    }

    /// Streams post metadata entries shard-by-shard to a writer callback without clone vectors.
    ///
    /// Writes the 32-bit count prefix followed by `(pid, author_id, root_id, parent_id, created_at, is_nsfw)` records.
    /// Returns `num_post_metadata`.
    pub fn stream_post_metadata_to<F>(&self, write_chunk: &mut F) -> Result<u32>
    where
        F: FnMut(&[u8]) -> std::io::Result<()>,
    {
        let guards: [_; NUM_SHARDS] = std::array::from_fn(|i| self.post_metadata[i].read());
        let total_meta: usize = guards.iter().map(|g| g.len()).sum();
        let num_post_metadata = u32::try_from(total_meta)
            .map_err(|e| FeedError::Snapshot(format!("Too many metadata entries: {e}")))?;
        write_chunk(&num_post_metadata.to_le_bytes())?;

        for guard in &guards {
            for (&pid, meta) in guard.iter() {
                write_chunk(&pid.to_le_bytes())?;
                write_chunk(&meta.author_id.to_le_bytes())?;
                if let Some(r) = meta.root_id {
                    write_chunk(&1u8.to_le_bytes())?;
                    write_chunk(&r.to_le_bytes())?;
                } else {
                    write_chunk(&0u8.to_le_bytes())?;
                    write_chunk(&0u32.to_le_bytes())?;
                }
                if let Some(p) = meta.parent_id {
                    write_chunk(&1u8.to_le_bytes())?;
                    write_chunk(&p.to_le_bytes())?;
                } else {
                    write_chunk(&0u8.to_le_bytes())?;
                    write_chunk(&0u32.to_le_bytes())?;
                }
                write_chunk(&meta.created_at.to_le_bytes())?;
                let topic = self.post_topics[shard_idx(pid)].read().get(&pid).copied();
                let flags = u8::from(meta.is_nsfw)
                    | encode_topic_flag(topic)
                    | if meta.is_synthesized {
                        POST_META_FLAG_SYNTHESIZED
                    } else {
                        0
                    };
                write_chunk(&[flags])?;
            }
        }
        Ok(num_post_metadata)
    }

    /// Streams active recent posts tracker shard-by-shard to a writer callback without clone vectors.
    ///
    /// Writes the 32-bit count prefix followed by `(pid, timestamp)` records.
    /// Returns `num_recent`.
    pub fn stream_active_recent_posts_to<F>(&self, write_chunk: &mut F) -> Result<u32>
    where
        F: FnMut(&[u8]) -> std::io::Result<()>,
    {
        let guards: [_; NUM_SHARDS] = std::array::from_fn(|i| self.active_recent_posts[i].read());
        let total_recent: usize = guards.iter().map(|g| g.len()).sum();
        let num_recent = u32::try_from(total_recent)
            .map_err(|e| FeedError::Snapshot(format!("Too many active recent posts: {e}")))?;
        write_chunk(&num_recent.to_le_bytes())?;

        for guard in &guards {
            for (&pid, &ts) in guard.iter() {
                write_chunk(&pid.to_le_bytes())?;
                write_chunk(&ts.to_le_bytes())?;
            }
        }
        Ok(num_recent)
    }
}

/// Raw snapshot representation of in-memory graph state for persistence.
#[derive(Debug, Clone, Default)]
pub struct GraphSnapshotData {
    /// Forward adjacency: `(user_id, Vec<CompactEdge>)`
    pub user_interactions: Vec<(u32, Vec<CompactEdge>)>,
    /// Reverse adjacency: `(post_id, Vec<CompactEdge>)`
    pub post_interactions: Vec<(u32, Vec<CompactEdge>)>,
    /// User interaction Roaring Bitmaps: `(user_id, RoaringBitmap)`
    pub user_likes_bitmaps: Vec<(u32, RoaringBitmap)>,
    /// Follow graph: `(follower_id, Vec<u32>)`
    pub follows: Vec<(u32, Vec<u32>)>,
    /// Post metadata: `(post_id, PostMeta)`
    pub post_metadata: Vec<(u32, PostMeta)>,
    /// High-velocity 6-hour active posts: `(post_id, timestamp)`
    pub active_recent_posts: Vec<(u32, u64)>,
}

/// Aggregated graph metrics and diagnostics.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct GraphStats {
    /// Number of distinct users with interactions recorded.
    pub total_users: usize,
    /// Number of distinct posts with interactions recorded.
    pub total_posts: usize,
    /// Total count of interaction edges stored in the forward adjacency list.
    pub total_interactions: usize,
    /// Total count of directed follow edges stored.
    pub total_follows: usize,
    /// Total count of post metadata entries stored.
    pub total_metadata_entries: usize,
    /// Number of posts tracked in the high-velocity window.
    pub active_velocity_posts: usize,
}

impl GraphStats {
    /// Returns the total active node count (distinct users + distinct posts).
    #[must_use]
    pub const fn total_nodes(&self) -> usize {
        self.total_users + self.total_posts
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used, clippy::panic, missing_docs)]
mod tests {
    use super::*;
    use crate::types::BLUESKY_EPOCH_SECS;

    #[test]
    fn test_record_and_get_interactions() {
        let graph = GraphStore::new();
        let u1 = 1;
        let p1 = 100;
        let ts = BLUESKY_EPOCH_SECS + 1000;

        graph.record_interaction(u1, p1, SignalType::Like, ts);
        graph.record_interaction(u1, p1, SignalType::Repost, ts + 10);

        let user_edges = graph.get_user_interactions(u1);
        assert_eq!(user_edges.len(), 2);
        assert_eq!(user_edges[0].target(), p1);
        assert_eq!(user_edges[0].signal(), SignalType::Like);
        assert_eq!(user_edges[1].signal(), SignalType::Repost);

        let post_edges = graph.get_post_interactions(p1);
        assert_eq!(post_edges.len(), 2);
        assert_eq!(post_edges[0].target(), u1);

        let bitmap = graph.get_user_likes_bitmap(u1).unwrap();
        assert!(bitmap.contains(p1));
        assert_eq!(bitmap.len(), 1);
    }

    #[test]
    fn test_latest_interaction_timestamp_is_monotonic_max() {
        let graph = GraphStore::new();
        assert_eq!(graph.get_latest_interaction_timestamp(), BLUESKY_EPOCH_SECS);

        // Out-of-order inserts must still track the running maximum in O(1).
        graph.record_interaction(1, 100, SignalType::Like, BLUESKY_EPOCH_SECS + 500);
        assert_eq!(
            graph.get_latest_interaction_timestamp(),
            BLUESKY_EPOCH_SECS + 500
        );
        graph.record_interaction(2, 101, SignalType::Like, BLUESKY_EPOCH_SECS + 100);
        assert_eq!(
            graph.get_latest_interaction_timestamp(),
            BLUESKY_EPOCH_SECS + 500,
            "older timestamp must not lower the tracked maximum"
        );
        graph.record_interaction(3, 102, SignalType::Repost, BLUESKY_EPOCH_SECS + 900);
        assert_eq!(
            graph.get_latest_interaction_timestamp(),
            BLUESKY_EPOCH_SECS + 900
        );

        // clear() resets the tracker.
        graph.clear();
        assert_eq!(graph.get_latest_interaction_timestamp(), BLUESKY_EPOCH_SECS);
    }

    #[test]
    fn test_remove_interaction() {
        let graph = GraphStore::new();
        let u1 = 1;
        let p1 = 100;
        let ts = BLUESKY_EPOCH_SECS + 1000;

        graph.record_interaction(u1, p1, SignalType::Like, ts);
        graph.record_interaction(u1, p1, SignalType::Repost, ts + 10);
        assert_eq!(graph.get_user_interactions(u1).len(), 2);

        graph.remove_interaction(u1, p1, SignalType::Like);
        assert_eq!(graph.get_user_interactions(u1).len(), 1);
        assert_eq!(
            graph.get_user_interactions(u1)[0].signal(),
            SignalType::Repost
        );
        assert!(graph.get_user_likes_bitmap(u1).unwrap().contains(p1));

        graph.remove_interaction(u1, p1, SignalType::Repost);
        assert_eq!(graph.get_user_interactions(u1).len(), 0);
        assert!(!graph.get_user_likes_bitmap(u1).unwrap().contains(p1));
    }

    #[test]
    fn test_follow_graph() {
        let graph = GraphStore::new();
        let u1 = 1;
        let u2 = 2;
        let u3 = 3;

        graph.record_follow(u1, u2);
        graph.record_follow(u1, u3);
        graph.record_follow(u1, u2); // idempotent

        let follows = graph.get_user_follows(u1);
        assert_eq!(follows.len(), 2);
        assert!(follows.contains(&u2));
        assert!(follows.contains(&u3));

        graph.remove_follow(u1, u2);
        let follows_after = graph.get_user_follows(u1);
        assert_eq!(follows_after, vec![u3]);
    }

    #[test]
    fn test_post_metadata_and_author_index() {
        let graph = GraphStore::new();
        let author = 42;
        let p1 = 101;
        let p2 = 102;
        let ts = BLUESKY_EPOCH_SECS + 5000;

        graph.record_post_meta(p1, author, None, None, ts);
        graph.record_post_meta(p2, author, Some(p1), Some(p1), ts + 60);

        let meta1 = graph.get_post_meta(p1).unwrap();
        assert_eq!(meta1.author_id, author);
        assert!(meta1.is_root());

        let meta2 = graph.get_post_meta(p2).unwrap();
        assert_eq!(meta2.author_id, author);
        assert_eq!(meta2.root_id, Some(p1));
        assert_eq!(meta2.parent_id, Some(p1));
        assert!(meta2.is_reply());

        let author_posts = graph.get_author_posts(author);
        assert_eq!(author_posts.len(), 2);
        assert!(author_posts.contains(&p1));
        assert!(author_posts.contains(&p2));
    }

    #[test]
    fn test_taste_similarity_calculations() {
        let graph = GraphStore::new();
        let u1 = 1;
        let u2 = 2;
        let u3 = 3;
        let ts = BLUESKY_EPOCH_SECS + 1000;

        // u1 liked [10, 20, 30, 40]
        for p in [10, 20, 30, 40] {
            graph.record_interaction(u1, p, SignalType::Like, ts);
        }

        // u2 liked [10, 20, 30, 50] (3 common, union = 5)
        for p in [10, 20, 30, 50] {
            graph.record_interaction(u2, p, SignalType::Like, ts);
        }

        // u3 liked [60, 70] (0 common)
        for p in [60, 70] {
            graph.record_interaction(u3, p, SignalType::Like, ts);
        }

        // Jaccard: 3 / 5 = 0.6
        let jaccard_1_2 = graph.compute_jaccard_similarity(u1, u2);
        assert!((jaccard_1_2 - 0.6).abs() < 1e-4);

        // Cosine: 3 / sqrt(4 * 4) = 3 / 4 = 0.75
        let cosine_1_2 = graph.compute_cosine_similarity(u1, u2);
        assert!((cosine_1_2 - 0.75).abs() < 1e-4);

        // Disjoint users
        assert_eq!(graph.compute_jaccard_similarity(u1, u3), 0.0);
        assert_eq!(graph.compute_cosine_similarity(u1, u3), 0.0);

        // Same user
        assert_eq!(graph.compute_jaccard_similarity(u1, u1), 1.0);
        assert_eq!(graph.compute_cosine_similarity(u1, u1), 1.0);
        assert_eq!(
            graph.compute_bayesian_cosine_similarity(u1, u1, DEFAULT_BAYESIAN_BETA),
            1.0
        );

        // Bayesian Cosine: 0.75 * (3 / (3 + 3)) = 0.75 * 0.5 = 0.375
        let bayesian_1_2 = graph.compute_bayesian_cosine_similarity(u1, u2, DEFAULT_BAYESIAN_BETA);
        assert!((bayesian_1_2 - 0.375).abs() < 1e-4);

        // Disjoint users bayesian
        assert_eq!(
            graph.compute_bayesian_cosine_similarity(u1, u3, DEFAULT_BAYESIAN_BETA),
            0.0
        );
    }

    #[test]
    fn test_bayesian_shrinkage_and_confidence_math() {
        // Zero overlap
        assert_eq!(calculate_bayesian_shrinkage(0, 3.0), 0.0);
        assert_eq!(calculate_bayesian_confidence(1.0, 0, 3.0), 0.0);

        // 1 overlap: 1 / (1 + 3) = 0.25 (75% penalty)
        let s1 = calculate_bayesian_shrinkage(1, 3.0);
        assert!((s1 - 0.25).abs() < 1e-5);
        let c1 = calculate_bayesian_confidence(1.0, 1, 3.0);
        assert!((c1 - 0.25).abs() < 1e-5);

        // 2 overlap: 2 / (2 + 3) = 0.40 (60% penalty)
        let s2 = calculate_bayesian_shrinkage(2, 3.0);
        assert!((s2 - 0.40).abs() < 1e-5);
        let raw2 = 0.8f32;
        let c2 = calculate_bayesian_confidence(raw2, 2, 3.0);
        let expected_c2 = raw2 * 0.40;
        assert!((c2 - expected_c2).abs() < 1e-5);

        // 3 overlap: 3 / (3 + 3) = 0.50 (50% penalty)
        let s3 = calculate_bayesian_shrinkage(3, 3.0);
        assert!((s3 - 0.50).abs() < 1e-5);
        let raw3 = 0.6f32;
        let c3 = calculate_bayesian_confidence(raw3, 3, 3.0);
        let expected_c3 = raw3 * 0.50;
        assert!((c3 - expected_c3).abs() < 1e-5);

        // High overlap (50 items): 50 / 53 ≈ 0.9434
        let s50 = calculate_bayesian_shrinkage(50, 3.0);
        assert!((s50 - (50.0 / 53.0)).abs() < 1e-5);

        // Fallback for non-positive beta
        assert!((calculate_bayesian_shrinkage(3, 0.0) - 0.50).abs() < 1e-5);
        assert!((calculate_bayesian_shrinkage(3, -1.5) - 0.50).abs() < 1e-5);
    }

    #[test]
    fn test_exponential_time_decay_math() {
        let event_ts = 1_700_000_000;
        let tau = 36.0 * 3600.0;

        // At event time: decay = exp(0) = 1.0
        let w0 = calculate_time_decay(SignalType::Like, event_ts, event_ts, tau);
        assert_eq!(w0, 1.0);

        let w0_quote = calculate_time_decay(SignalType::Quote, event_ts, event_ts, tau);
        assert_eq!(w0_quote, 2.0);

        let w0_repost = calculate_time_decay(SignalType::Repost, event_ts, event_ts, tau);
        assert_eq!(w0_repost, 3.0);

        // At event time + tau (36 hours): decay = exp(-1) = 0.36787944
        let w_tau = calculate_time_decay(SignalType::Like, event_ts, event_ts + 36 * 3600, tau);
        assert!((w_tau - (-1.0f32).exp()).abs() < 1e-5);

        // Saturated time (event in future): decay = exp(0) = 1.0
        let w_future = calculate_time_decay(SignalType::Like, event_ts + 100, event_ts, tau);
        assert_eq!(w_future, 1.0);
    }

    #[test]
    fn test_social_proof_quality_curve() {
        // N = 0: baseline moderation (1/3)
        let s0 = calculate_social_proof_factor(0);
        assert!((s0 - 1.0 / 3.0).abs() < 1e-5);
        assert!((calculate_popularity_dampener(0) - s0).abs() < f32::EPSILON);

        // N = 3: early community validation (~0.806)
        let s3 = calculate_social_proof_factor(3);
        assert!((s3 - 0.805_296).abs() < 1e-4);

        // N = 10: established post (~1.150)
        let s10 = calculate_social_proof_factor(10);
        assert!((s10 - 1.1505).abs() < 1e-3);

        // N = 50: strong community proof (~1.530)
        let s50 = calculate_social_proof_factor(50);
        assert!((s50 - 1.5298).abs() < 1e-3);

        // N = 500: peak plateau (~1.925)
        let s500 = calculate_social_proof_factor(500);
        assert!((s500 - 1.9248).abs() < 1e-3);

        // N = 5000: smooth logarithmic taper (~1.570)
        let s5000 = calculate_social_proof_factor(5000);
        assert!((s5000 - 1.5702).abs() < 1e-3);

        // Monotonic increase up to threshold (500)
        assert!(s0 < s3);
        assert!(s3 < s10);
        assert!(s10 < s50);
        assert!(s50 < s500);

        // Soft plateau / taper above threshold
        assert!(s500 > s5000);
        assert!(s5000 > 1.0); // Never collapses to zero

        // Extreme bounds check
        let s_10m = calculate_social_proof_factor(10_000_000);
        assert!(!s_10m.is_nan());
        assert!(!s_10m.is_infinite());
        assert!(s_10m > 0.0);
    }

    #[test]
    fn test_multi_curator_consensus_boost() {
        // k <= 1: single curator or empty -> 1.0
        assert_eq!(calculate_consensus_boost(0), 1.0);
        assert_eq!(calculate_consensus_boost(1), 1.0);

        // k = 2: ~1.312 (+31.2% boost)
        let b2 = calculate_consensus_boost(2);
        assert!((b2 - 1.311_916).abs() < 1e-4);

        // k = 3: ~1.494 (+49.4% boost)
        let b3 = calculate_consensus_boost(3);
        assert!((b3 - 1.494_375).abs() < 1e-4);

        // k = 10: ~2.036 (+103.6% boost)
        let b10 = calculate_consensus_boost(10);
        assert!((b10 - 2.036_163).abs() < 1e-4);

        // Monotonic growth for k >= 1
        assert!(calculate_consensus_boost(1) < calculate_consensus_boost(2));
        assert!(calculate_consensus_boost(2) < calculate_consensus_boost(3));
        assert!(calculate_consensus_boost(3) < calculate_consensus_boost(5));
        assert!(calculate_consensus_boost(5) < calculate_consensus_boost(10));
    }

    #[test]
    fn test_velocity_pool_candidates() {
        let graph = GraphStore::new();
        let base_ts = BLUESKY_EPOCH_SECS + 50_000;

        // Post 1: 5 likes recently
        for u in 1..=5 {
            graph.record_interaction(u, 101, SignalType::Like, base_ts - 100);
        }

        // Post 2: 1 like recently
        graph.record_interaction(1, 102, SignalType::Like, base_ts - 50);

        // Post 3: 10 likes 10 hours ago (outside 6-hour window)
        for u in 1..=10 {
            graph.record_interaction(u, 103, SignalType::Like, base_ts - 10 * 3600);
        }

        let candidates = graph.get_velocity_pool_candidates_at(base_ts, 10);
        assert_eq!(candidates.len(), 2);
        assert_eq!(candidates[0], 101); // Post 1 has highest velocity
        assert_eq!(candidates[1], 102); // Post 2 has second
        assert!(!candidates.contains(&103)); // Post 3 was outside window
    }

    #[test]
    fn test_prune_older_than() {
        let graph = GraphStore::new();
        let ts_old = BLUESKY_EPOCH_SECS + 100;
        let ts_new = BLUESKY_EPOCH_SECS + 10_000;

        graph.record_interaction(1, 100, SignalType::Like, ts_old);
        graph.record_interaction(1, 200, SignalType::Like, ts_new);

        assert_eq!(graph.get_user_interactions(1).len(), 2);

        graph.prune_older_than(BLUESKY_EPOCH_SECS + 5_000);

        let edges = graph.get_user_interactions(1);
        assert_eq!(edges.len(), 1);
        assert_eq!(edges[0].target(), 200);
    }

    #[test]
    fn test_stats() {
        let graph = GraphStore::new();
        let ts = BLUESKY_EPOCH_SECS + 100;

        graph.record_interaction(1, 100, SignalType::Like, ts);
        graph.record_follow(1, 2);
        graph.record_post_meta(100, 2, None, None, ts);

        let stats = graph.stats();
        assert_eq!(stats.total_users, 1);
        assert_eq!(stats.total_posts, 1);
        assert_eq!(stats.total_interactions, 1);
        assert_eq!(stats.total_follows, 1);
        assert_eq!(stats.total_metadata_entries, 1);
        assert_eq!(stats.active_velocity_posts, 1);
    }

    #[test]
    fn test_snapshot_data_and_restore() {
        let graph = GraphStore::new();
        let ts = BLUESKY_EPOCH_SECS + 500;

        graph.record_interaction(1, 100, SignalType::Like, ts);
        graph.record_interaction(1, 200, SignalType::Repost, ts + 10);
        graph.record_interaction(2, 100, SignalType::Quote, ts + 20);
        graph.record_follow(1, 2);
        graph.record_follow(2, 3);
        graph.record_post_meta(100, 10, None, None, ts);
        graph.record_post_meta(200, 10, Some(100), Some(100), ts + 5);

        let snap = graph.snapshot_data();
        assert_eq!(snap.user_interactions.len(), 2);
        assert_eq!(snap.post_interactions.len(), 2);
        assert_eq!(snap.user_likes_bitmaps.len(), 2);
        assert_eq!(snap.follows.len(), 2);
        assert_eq!(snap.post_metadata.len(), 2);
        assert_eq!(snap.active_recent_posts.len(), 2);

        let restored = GraphStore::new();
        restored.restore_from_snapshot(snap);

        let stats_orig = graph.stats();
        let stats_rest = restored.stats();
        assert_eq!(stats_orig, stats_rest);

        assert_eq!(restored.get_user_interactions(1).len(), 2);
        assert_eq!(restored.get_user_follows(1), vec![2]);
        assert_eq!(restored.get_author_posts(10).len(), 2);
        assert_eq!(restored.get_post_meta(200).unwrap().root_id, Some(100));
    }

    #[test]
    fn test_compact_preserves_quote_repost_bitmaps_and_recent_active_log() {
        let graph = GraphStore::new();
        let ts = BLUESKY_EPOCH_SECS + 5_000;

        // User 1 has a Repost on 100 and a Quote on 200 (no Likes).
        graph.record_interaction(1, 100, SignalType::Repost, ts);
        graph.record_interaction(1, 200, SignalType::Quote, ts + 10);
        graph.record_post_topic(100, TopicCategory::Tech);
        graph.record_post_topic(200, TopicCategory::Science);

        let mut id_map = AHashMap::new();
        id_map.insert(1, 1);
        id_map.insert(100, 100);
        id_map.insert(200, 200);

        graph.compact(&id_map);

        // Repost and Quote targets must remain in user_likes_bitmaps after compaction!
        let bm = graph.get_user_likes_bitmap(1).unwrap();
        assert!(bm.contains(100));
        assert!(bm.contains(200));

        // Topics must remain mapped after compaction!
        assert_eq!(graph.get_post_topic(100), Some(TopicCategory::Tech));
        assert_eq!(graph.get_post_topic(200), Some(TopicCategory::Science));

        // Adding a single new post interaction after compaction must NOT cause velocity pool
        // 1-item blindness (posts 100 and 200 must still be returned alongside post 300).
        graph.record_interaction(2, 300, SignalType::Like, ts + 20);
        let candidates = graph.get_velocity_pool_candidates_at(ts + 20, 10);
        assert!(candidates.contains(&100));
        assert!(candidates.contains(&200));
        assert!(candidates.contains(&300));
    }

    #[test]
    fn test_remove_post_cleans_all_graph_indexes() {
        let graph = GraphStore::new();
        let ts = BLUESKY_EPOCH_SECS + 1_000;

        graph.record_post_meta(100, 10, None, None, ts);
        graph.record_post_topic(100, TopicCategory::Art);
        graph.record_interaction(1, 100, SignalType::Like, ts);
        graph.record_interaction(2, 100, SignalType::Repost, ts + 5);

        assert!(graph.remove_post(100));
        assert!(!graph.remove_post(100));

        assert!(graph.get_post_meta(100).is_none());
        assert!(graph.get_post_topic(100).is_none());
        assert_eq!(graph.get_author_posts(10), [] as [u32; 0]);
        assert_eq!(graph.get_post_interactions(100), [] as [CompactEdge; 0]);
        assert_eq!(graph.get_user_interactions(1), [] as [CompactEdge; 0]);
        assert!(graph.get_user_likes_bitmap(1).is_none());
        assert_eq!(
            graph.get_velocity_pool_candidates_at(ts + 10, 10),
            [] as [u32; 0]
        );
    }

    #[test]
    fn test_ring_buffer_linearize_preserves_order_after_wraparound() {
        let mut ring = RecentActiveRingBuffer::default();
        for i in 0..(RING_BUFFER_CAPACITY + 10) {
            ring.push(1000 + i as u64, (i + 1) as u32);
        }
        assert_eq!(ring.count, RING_BUFFER_CAPACITY);
        assert_eq!(ring.head, 10);

        // Prune nothing so count remains RING_BUFFER_CAPACITY, then push one more item:
        // the oldest entry (pid = 11, ts = 1010) must be evicted, NOT the newest wrapped entry (pid = 65546).
        ring.prune_older_than(1000);
        ring.push(200_000, 999_999);

        let mut out = AHashSet::new();
        ring.collect_candidates(1000, 200_000, &mut out);
        assert!(
            !out.contains(&11),
            "oldest entry after wrap must be evicted"
        );
        assert!(
            out.contains(&((RING_BUFFER_CAPACITY + 10) as u32)),
            "newest wrapped entry must not be overwritten"
        );
        assert!(out.contains(&999_999));
    }

    #[test]
    fn test_restore_from_snapshot_clears_stale_blocks_and_topics() {
        let graph = GraphStore::new();
        graph.record_block(1, 2);
        graph.record_post_topic(100, TopicCategory::Tech);
        assert!(graph.is_blocked(1, 2));
        assert_eq!(graph.get_post_topic(100), Some(TopicCategory::Tech));

        graph.restore_from_snapshot(GraphSnapshotData::default());
        assert!(!graph.is_blocked(1, 2));
        assert!(graph.get_post_topic(100).is_none());
    }
}
