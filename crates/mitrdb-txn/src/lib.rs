use parking_lot::{Condvar, Mutex};
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::ops::{Bound as RangeBound, Deref, DerefMut};
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, OnceLock};

use mitrdb_common::{Error, INVALID_LSN, Lsn, PAGE_HEADER_SIZE, PAGE_SIZE, PageId, Result, TxnId};
use mitrdb_observe::GLOBAL_METRICS;
pub use mitrdb_storage::{
    BPlusTree, BufferPoolManager, KeyBound, KeyRange, LogRecord, OverflowDescriptor, WalManager,
    collect_tuple_overflow_heads, read_overflow_chain, stage_free_overflow_chain,
    write_overflow_chain,
};

/// Detailed per-scan profiling is opt-in because console output and metric snapshots
/// can distort benchmark results. Set MITRDB_PROFILE_SCAN=1 to enable it.
fn scan_profiling_enabled() -> bool {
    static ENABLED: OnceLock<bool> = OnceLock::new();
    *ENABLED.get_or_init(|| {
        std::env::var_os("MITRDB_PROFILE_SCAN").is_some_and(|value| value.to_str() == Some("1"))
    })
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct VacuumReport {
    pub horizon_ts: u64,
    pub versions_pruned: usize,
    pub keys_cleared: usize,
    pub txns_reclaimed: usize,
}

/// Transaction isolation level.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum IsolationLevel {
    ReadCommitted,
    SnapshotIsolation,
    Serializable,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TxnState {
    Active,
    Committing,
    Committed { commit_ts: u64 },
    Aborted,
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum LockKey {
    Table(u32),
    Page(PageId),
    Record(PageId, u16),
    Key(Arc<[u8]>),
    Range {
        tree_prefix: [u8; 8],
        range: KeyRange,
    },
    Gap {
        tree_prefix: [u8; 8],
        range: KeyRange,
    },
    NextKey {
        tree_prefix: [u8; 8],
        range: KeyRange,
    },
}

impl LockKey {
    pub fn scoped_tree_range(&self) -> Option<([u8; 8], KeyRange)> {
        match self {
            LockKey::Key(skey) if skey.len() >= 8 => {
                let mut prefix = [0u8; 8];
                prefix.copy_from_slice(&skey[..8]);
                Some((prefix, KeyRange::point(skey[8..].to_vec())))
            }
            LockKey::Range { tree_prefix, range }
            | LockKey::Gap { tree_prefix, range }
            | LockKey::NextKey { tree_prefix, range } => Some((*tree_prefix, range.clone())),
            _ => None,
        }
    }

    pub fn overlaps(&self, other: &LockKey) -> bool {
        if let (Some((p1, r1)), Some((p2, r2))) =
            (self.scoped_tree_range(), other.scoped_tree_range())
        {
            return p1 == p2 && r1.overlaps(&r2);
        }
        self == other
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LockMode {
    Shared,
    Exclusive,
}

#[derive(Debug, Clone)]
struct LockEntry {
    shared_holders: HashSet<TxnId>,
    exclusive_holder: Option<TxnId>,
}

impl LockEntry {
    fn new() -> Self {
        LockEntry {
            shared_holders: HashSet::new(),
            exclusive_holder: None,
        }
    }

    fn is_free(&self) -> bool {
        self.shared_holders.is_empty() && self.exclusive_holder.is_none()
    }

    fn mode_for(&self, txn_id: TxnId) -> Option<LockMode> {
        if self.exclusive_holder == Some(txn_id) {
            Some(LockMode::Exclusive)
        } else if self.shared_holders.contains(&txn_id) {
            Some(LockMode::Shared)
        } else {
            None
        }
    }
}

#[derive(Debug, Clone, Default)]
pub struct LockDelta {
    pub changes: Vec<(LockKey, Option<LockMode>)>,
}

struct LockManagerState {
    locks: HashMap<LockKey, LockEntry>,
    point_by_tree: HashMap<[u8; 8], BTreeMap<Vec<u8>, LockKey>>,
    point_counts: HashMap<[u8; 8], usize>,
    ranges_by_tree: HashMap<[u8; 8], HashSet<LockKey>>,
    by_txn: HashMap<TxnId, Vec<LockKey>>,
    wait_for: HashMap<TxnId, HashSet<TxnId>>,
}

impl LockManagerState {
    fn new() -> Self {
        LockManagerState {
            locks: HashMap::new(),
            point_by_tree: HashMap::new(),
            point_counts: HashMap::new(),
            ranges_by_tree: HashMap::new(),
            by_txn: HashMap::new(),
            wait_for: HashMap::new(),
        }
    }

    fn rebuild_point_index_for_tree(&mut self, prefix: [u8; 8]) {
        let keys: Vec<LockKey> = self
            .locks
            .keys()
            .filter(|k| match k {
                LockKey::Key(skey) if skey.len() >= 8 => skey[..8] == prefix,
                _ => false,
            })
            .cloned()
            .collect();
        for key in keys {
            if let LockKey::Key(skey) = &key {
                let raw = skey[8..].to_vec();
                self.point_by_tree
                    .entry(prefix)
                    .or_default()
                    .entry(raw)
                    .or_insert_with(|| key.clone());
            }
        }
    }

    fn index_lock_key(&mut self, key: &LockKey) {
        match key {
            LockKey::Key(skey) if skey.len() >= 8 => {
                if self.locks.contains_key(key) {
                    return;
                }
                let mut prefix = [0u8; 8];
                prefix.copy_from_slice(&skey[..8]);
                *self.point_counts.entry(prefix).or_default() += 1;
                // Lazy point index: BTree only when a range lock exists for this tree.
                // Range conflict check is the sole reader of point_by_tree.
                if self
                    .ranges_by_tree
                    .get(&prefix)
                    .is_some_and(|s| !s.is_empty())
                {
                    let raw = skey[8..].to_vec();
                    self.point_by_tree
                        .entry(prefix)
                        .or_default()
                        .entry(raw)
                        .or_insert_with(|| key.clone());
                }
            }
            LockKey::Range { tree_prefix, .. }
            | LockKey::Gap { tree_prefix, .. }
            | LockKey::NextKey { tree_prefix, .. } => {
                let was_empty = self
                    .ranges_by_tree
                    .get(tree_prefix)
                    .map(|s| s.is_empty())
                    .unwrap_or(true);
                self.ranges_by_tree
                    .entry(*tree_prefix)
                    .or_default()
                    .insert(key.clone());
                if was_empty {
                    self.rebuild_point_index_for_tree(*tree_prefix);
                }
            }
            _ => {}
        }
    }

    fn unindex_lock_key(&mut self, key: &LockKey) {
        match key {
            LockKey::Key(skey) if skey.len() >= 8 => {
                let mut prefix = [0u8; 8];
                prefix.copy_from_slice(&skey[..8]);
                if let Some(c) = self.point_counts.get_mut(&prefix) {
                    *c = c.saturating_sub(1);
                    if *c == 0 {
                        self.point_counts.remove(&prefix);
                    }
                }
                if let Some(tree_map) = self.point_by_tree.get_mut(&prefix) {
                    tree_map.remove(&skey[8..]);
                    if tree_map.is_empty() {
                        self.point_by_tree.remove(&prefix);
                    }
                }
            }
            LockKey::Range { tree_prefix, .. }
            | LockKey::Gap { tree_prefix, .. }
            | LockKey::NextKey { tree_prefix, .. } => {
                if let Some(set) = self.ranges_by_tree.get_mut(tree_prefix) {
                    set.remove(key);
                    if set.is_empty() {
                        self.ranges_by_tree.remove(tree_prefix);
                        // No range left: drop point index, rebuild on next range.
                        self.point_by_tree.remove(tree_prefix);
                    }
                }
            }
            _ => {}
        }
    }

    fn record_conflict(
        entry: &LockEntry,
        txn_id: TxnId,
        mode: LockMode,
        conflicting_holders: &mut BTreeSet<TxnId>,
    ) {
        if entry.is_free() {
            return;
        }
        match mode {
            LockMode::Shared => {
                if let Some(ex_holder) = entry.exclusive_holder
                    && ex_holder != txn_id
                {
                    conflicting_holders.insert(ex_holder);
                }
            }
            LockMode::Exclusive => {
                if let Some(ex_holder) = entry.exclusive_holder
                    && ex_holder != txn_id
                {
                    conflicting_holders.insert(ex_holder);
                }
                for &sh_holder in &entry.shared_holders {
                    if sh_holder != txn_id {
                        conflicting_holders.insert(sh_holder);
                    }
                }
            }
        }
    }

    fn collect_conflicts_for_key(
        &self,
        req_key: &LockKey,
        txn_id: TxnId,
        mode: LockMode,
        conflicting_holders: &mut BTreeSet<TxnId>,
    ) {
        if let Some(entry) = self.locks.get(req_key) {
            Self::record_conflict(entry, txn_id, mode, conflicting_holders);
        }

        match req_key {
            LockKey::Key(skey) if skey.len() >= 8 => {
                let mut prefix = [0u8; 8];
                prefix.copy_from_slice(&skey[..8]);
                let raw_key = &skey[8..];

                if let Some(range_keys) = self.ranges_by_tree.get(&prefix) {
                    for rkey in range_keys {
                        if let Some((_, range)) = rkey.scoped_tree_range()
                            && range.contains(raw_key)
                            && let Some(entry) = self.locks.get(rkey)
                        {
                            Self::record_conflict(entry, txn_id, mode, conflicting_holders);
                        }
                    }
                }
            }
            LockKey::Range { tree_prefix, range }
            | LockKey::Gap { tree_prefix, range }
            | LockKey::NextKey { tree_prefix, range } => {
                if range.is_empty() {
                    return;
                }
                if let Some(point_map) = self.point_by_tree.get(tree_prefix) {
                    let start = match &range.start {
                        KeyBound::Unbounded => RangeBound::Unbounded,
                        KeyBound::Included(k) => RangeBound::Included(k.clone()),
                        KeyBound::Excluded(k) => RangeBound::Excluded(k.clone()),
                    };
                    let end = match &range.end {
                        KeyBound::Unbounded => RangeBound::Unbounded,
                        KeyBound::Included(k) => RangeBound::Included(k.clone()),
                        KeyBound::Excluded(k) => RangeBound::Excluded(k.clone()),
                    };
                    for (_, p_lock_key) in point_map.range((start, end)) {
                        if let Some(entry) = self.locks.get(p_lock_key) {
                            Self::record_conflict(entry, txn_id, mode, conflicting_holders);
                        }
                    }
                }

                if let Some(range_keys) = self.ranges_by_tree.get(tree_prefix) {
                    for rkey in range_keys {
                        if let Some((_, existing_range)) = rkey.scoped_tree_range()
                            && range.overlaps(&existing_range)
                            && let Some(entry) = self.locks.get(rkey)
                        {
                            Self::record_conflict(entry, txn_id, mode, conflicting_holders);
                        }
                    }
                }
            }
            _ => {}
        }
    }
    #[inline]
    fn has_range_locks_for_tree(&self, prefix: &[u8; 8]) -> bool {
        self.ranges_by_tree
            .get(prefix)
            .is_some_and(|set| !set.is_empty())
    }

    #[inline]
    fn is_point_exclusive_available(&self, key: &LockKey, txn_id: TxnId) -> bool {
        match self.locks.get(key) {
            None => true,
            Some(entry) => {
                if entry.exclusive_holder == Some(txn_id) {
                    true
                } else {
                    entry.is_free()
                }
            }
        }
    }
}

const LOCK_SHARDS: usize = 64;

#[inline]
fn lock_shard_idx(skey: &[u8]) -> usize {
    let mut h: u64 = 0xcbf29ce484222325;
    for &b in skey {
        h ^= b as u64;
        h = h.wrapping_mul(0x100000001b3);
    }
    ((h ^ (h >> 32)) as usize) & (LOCK_SHARDS - 1)
}

#[derive(Default)]
struct PointLockShard {
    locks: HashMap<Arc<[u8]>, TxnId>,
    by_txn: HashMap<TxnId, Vec<Arc<[u8]>>>,
}

pub struct LockManager {
    point_shards: Box<[Mutex<PointLockShard>; LOCK_SHARDS]>,
    active_slow_locks: AtomicUsize,
    state: Mutex<LockManagerState>,
    cv: Condvar,
}

impl LockManager {
    pub fn new() -> Self {
        LockManager {
            point_shards: Box::new(std::array::from_fn(|_| {
                Mutex::new(PointLockShard::default())
            })),
            active_slow_locks: AtomicUsize::new(0),
            state: Mutex::new(LockManagerState::new()),
            cv: Condvar::new(),
        }
    }

    fn drain_fast_shards_into_state(&self, state: &mut LockManagerState) {
        for shard_mutex in self.point_shards.iter() {
            let mut shard = shard_mutex.lock();
            if shard.locks.is_empty() {
                continue;
            }
            for (skey, owner) in shard.locks.drain() {
                let lkey = LockKey::Key(skey);
                state.index_lock_key(&lkey);
                let entry = state
                    .locks
                    .entry(lkey.clone())
                    .or_insert_with(LockEntry::new);
                let prev_mode = entry.mode_for(owner);
                entry.shared_holders.remove(&owner);
                entry.exclusive_holder = Some(owner);
                if prev_mode.is_none() {
                    state.by_txn.entry(owner).or_default().push(lkey);
                }
            }
            shard.by_txn.clear();
        }
    }

    /// Point-only batch ke liye sirf batch ke keys drain karo, pura shard nahi.
    /// Cluster-ready: cluster me batch ek hi shard pe hoga, to sirf wahi shard ke
    /// keys drain honge. Range batch ke liye full drain hi chahiye, kyunki range
    /// kisi bhi point se takra sakta hai.
    fn drain_fast_shards_for_keys(&self, state: &mut LockManagerState, keys: &[LockKey]) {
        let mut by_shard: Vec<Vec<usize>> = vec![Vec::new(); LOCK_SHARDS];
        for (i, k) in keys.iter().enumerate() {
            if let LockKey::Key(skey) = k {
                by_shard[lock_shard_idx(skey)].push(i);
            }
        }
        for (idx, indices) in by_shard.iter().enumerate() {
            if indices.is_empty() {
                continue;
            }
            let mut shard = self.point_shards[idx].lock();
            if shard.locks.is_empty() {
                continue;
            }
            for &ki in indices {
                let skey = match &keys[ki] {
                    LockKey::Key(s) => s,
                    _ => continue,
                };
                if let Some(owner) = shard.locks.remove(skey) {
                    if let Some(v) = shard.by_txn.get_mut(&owner) {
                        if let Some(pos) = v.iter().position(|x| x == skey) {
                            v.swap_remove(pos);
                        }
                        if v.is_empty() {
                            shard.by_txn.remove(&owner);
                        }
                    }
                    let lkey = LockKey::Key(Arc::clone(skey));
                    state.index_lock_key(&lkey);
                    let entry = state
                        .locks
                        .entry(lkey.clone())
                        .or_insert_with(LockEntry::new);
                    let prev_mode = entry.mode_for(owner);
                    entry.shared_holders.remove(&owner);
                    entry.exclusive_holder = Some(owner);
                    if prev_mode.is_none() {
                        state.by_txn.entry(owner).or_default().push(lkey);
                    }
                }
            }
        }
    }

    pub fn acquire_point_exclusive_sharded(
        &self,
        txn_id: TxnId,
        skey: &[u8],
    ) -> Result<Option<LockDelta>> {
        let profiling = mitrdb_observe::profiling_enabled();
        if self.active_slow_locks.load(Ordering::Acquire) == 0 {
            let idx = lock_shard_idx(skey);
            let mutex_started = profiling.then(std::time::Instant::now);
            let mut shard = self.point_shards[idx].lock();
            if let Some(started) = mutex_started {
                mitrdb_observe::record_profile_duration(
                    mitrdb_observe::ProfilePhase::LockMutexWait,
                    started.elapsed().as_nanos().min(u64::MAX as u128) as u64,
                );
            }
            if self.active_slow_locks.load(Ordering::Acquire) == 0 {
                match shard.locks.get(skey) {
                    None => {
                        let book_started = profiling.then(std::time::Instant::now);
                        let owned: Arc<[u8]> = Arc::from(skey);
                        shard.locks.insert(Arc::clone(&owned), txn_id);
                        shard.by_txn.entry(txn_id).or_default().push(owned);
                        if let Some(started) = book_started {
                            mitrdb_observe::record_profile_duration(
                                mitrdb_observe::ProfilePhase::LockBookkeeping,
                                started.elapsed().as_nanos().min(u64::MAX as u128) as u64,
                            );
                        }
                        return Ok(None);
                    }
                    Some(&holder) if holder == txn_id => {
                        return Ok(None);
                    }
                    Some(_) => {}
                }
            }
        }

        self.active_slow_locks.fetch_add(1, Ordering::AcqRel);
        let delta = self.acquire_batch_with_rollback(
            txn_id,
            std::slice::from_ref(&LockKey::Key(Arc::from(skey))),
            LockMode::Exclusive,
        )?;
        Ok(Some(delta))
    }

    pub fn acquire(&self, txn_id: TxnId, key: LockKey, mode: LockMode) -> Result<()> {
        let _ = self.acquire_batch_with_rollback(txn_id, std::slice::from_ref(&key), mode)?;
        Ok(())
    }

    pub fn acquire_point_exclusive(
        &self,
        txn_id: TxnId,
        tree_prefix: [u8; 8],
        raw_key: &[u8],
        scoped_key: &LockKey,
    ) -> Result<()> {
        let profiling = mitrdb_observe::profiling_enabled();
        let mutex_started = profiling.then(std::time::Instant::now);
        let mut state = self.state.lock();

        if let Some(started) = mutex_started {
            mitrdb_observe::record_profile_duration(
                mitrdb_observe::ProfilePhase::LockMutexWait,
                started.elapsed().as_nanos().min(u64::MAX as u128) as u64,
            );
        }

        // Fast path: No active range/gap locks on this tree AND the key is not locked by another txn
        if !state.has_range_locks_for_tree(&tree_prefix)
            && state.is_point_exclusive_available(scoped_key, txn_id)
        {
            let book_started = profiling.then(std::time::Instant::now);

            let is_new_global = !state.locks.contains_key(scoped_key);
            if is_new_global {
                *state.point_counts.entry(tree_prefix).or_default() += 1;
                // Lazy: only index when a range lock exists for this tree.
                if state.has_range_locks_for_tree(&tree_prefix) {
                    state
                        .point_by_tree
                        .entry(tree_prefix)
                        .or_default()
                        .entry(raw_key.to_vec())
                        .or_insert_with(|| scoped_key.clone());
                }
            }

            let entry = state
                .locks
                .entry(scoped_key.clone())
                .or_insert_with(LockEntry::new);

            let prev_mode = entry.mode_for(txn_id);
            entry.shared_holders.remove(&txn_id);
            entry.exclusive_holder = Some(txn_id);
            if prev_mode.is_none() {
                state
                    .by_txn
                    .entry(txn_id)
                    .or_default()
                    .push(scoped_key.clone());
            }

            if let Some(started) = book_started {
                mitrdb_observe::record_profile_duration(
                    mitrdb_observe::ProfilePhase::LockBookkeeping,
                    started.elapsed().as_nanos().min(u64::MAX as u128) as u64,
                );
            }
            return Ok(());
        }

        // Fallback to general batch algorithm if conflicts or range locks exist
        drop(state);
        let _ = self.acquire_batch_with_rollback(
            txn_id,
            std::slice::from_ref(scoped_key),
            LockMode::Exclusive,
        )?;
        Ok(())
    }

    pub fn acquire_with_rollback(
        &self,
        txn_id: TxnId,
        key: LockKey,
        mode: LockMode,
    ) -> Result<LockDelta> {
        self.acquire_batch_with_rollback(txn_id, std::slice::from_ref(&key), mode)
    }

    pub fn acquire_batch(&self, txn_id: TxnId, keys: &[LockKey], mode: LockMode) -> Result<()> {
        let _ = self.acquire_batch_with_rollback(txn_id, keys, mode)?;
        Ok(())
    }

    pub fn acquire_batch_with_rollback(
        &self,
        txn_id: TxnId,
        keys: &[LockKey],
        mode: LockMode,
    ) -> Result<LockDelta> {
        let effective_keys: Vec<LockKey> = keys
            .iter()
            .filter(|k| {
                !k.scoped_tree_range()
                    .is_some_and(|(_, range)| range.is_empty())
            })
            .cloned()
            .collect();
        if effective_keys.is_empty() {
            return Ok(LockDelta::default());
        }

        let profiling = mitrdb_observe::profiling_enabled();
        let start_time = std::time::Instant::now();
        let timeout = std::time::Duration::from_millis(50);

        self.active_slow_locks.fetch_add(1, Ordering::AcqRel);
        let mutex_started = profiling.then(std::time::Instant::now);
        let mut state = self.state.lock();
        // Reserve for this batch: avoids HashMap rehash spike mid-batch.
        // locks + by_txn both grow by up to batch size.
        state.locks.reserve(effective_keys.len());
        state
            .by_txn
            .entry(txn_id)
            .or_default()
            .reserve(effective_keys.len());
        // Point-only batch: sirf batch ke keys drain karo, O(batch) not O(64 shards).
        // Range batch: full drain, kyunki range kisi bhi point se takra sakta hai.
        let point_only = effective_keys.iter().all(|k| matches!(k, LockKey::Key(_)));
        if point_only {
            self.drain_fast_shards_for_keys(&mut state, &effective_keys);
        } else {
            self.drain_fast_shards_into_state(&mut state);
        }
        if let Some(started) = mutex_started {
            mitrdb_observe::record_profile_duration(
                mitrdb_observe::ProfilePhase::LockMutexWait,
                started.elapsed().as_nanos().min(u64::MAX as u128) as u64,
            );
        }

        // Fast exit: this txn already holds every requested key in a sufficient mode.
        if !state.wait_for.contains_key(&txn_id)
            && effective_keys.iter().all(|k| {
                state.locks.get(k).is_some_and(|e| {
                    e.exclusive_holder == Some(txn_id)
                        || (matches!(mode, LockMode::Shared) && e.shared_holders.contains(&txn_id))
                })
            })
        {
            return Ok(LockDelta::default());
        }

        loop {
            let scan_started = profiling.then(std::time::Instant::now);
            let mut conflicting_holders = BTreeSet::new();
            for req_key in &effective_keys {
                state.collect_conflicts_for_key(req_key, txn_id, mode, &mut conflicting_holders);
            }
            if let Some(started) = scan_started {
                mitrdb_observe::record_profile_duration(
                    mitrdb_observe::ProfilePhase::LockTableScan,
                    started.elapsed().as_nanos().min(u64::MAX as u128) as u64,
                );
            }

            if conflicting_holders.is_empty() {
                let book_started = profiling.then(std::time::Instant::now);
                let had_wait_edges = state.wait_for.remove(&txn_id).is_some();
                let mut changes = Vec::new();

                for req_key in effective_keys {
                    state.index_lock_key(&req_key);
                    let entry = state
                        .locks
                        .entry(req_key.clone())
                        .or_insert_with(LockEntry::new);
                    let prev_mode = entry.mode_for(txn_id);
                    let needs_push = prev_mode.is_none();

                    match mode {
                        LockMode::Shared => {
                            if entry.exclusive_holder != Some(txn_id) {
                                entry.shared_holders.insert(txn_id);
                            }
                        }
                        LockMode::Exclusive => {
                            entry.shared_holders.remove(&txn_id);
                            entry.exclusive_holder = Some(txn_id);
                        }
                    }

                    let new_mode = entry.mode_for(txn_id);
                    if prev_mode != new_mode {
                        changes.push((req_key.clone(), prev_mode));
                    }
                    if needs_push {
                        state.by_txn.entry(txn_id).or_default().push(req_key);
                    }
                }

                if let Some(started) = book_started {
                    mitrdb_observe::record_profile_duration(
                        mitrdb_observe::ProfilePhase::LockBookkeeping,
                        started.elapsed().as_nanos().min(u64::MAX as u128) as u64,
                    );
                }
                drop(state);
                if had_wait_edges {
                    self.cv.notify_all();
                }
                return Ok(LockDelta { changes });
            }

            let holders: Vec<TxnId> = conflicting_holders.into_iter().collect();
            let edges = state.wait_for.entry(txn_id).or_default();
            for &h in &holders {
                edges.insert(h);
            }

            if Self::detect_cycle(&state.wait_for, txn_id) {
                state.wait_for.remove(&txn_id);
                drop(state);
                self.cv.notify_all();
                return Err(Error::Deadlock);
            }

            let elapsed = start_time.elapsed();
            if elapsed >= timeout {
                state.wait_for.remove(&txn_id);
                drop(state);
                self.cv.notify_all();
                return Err(Error::LockTimeout);
            }

            let remaining = timeout - elapsed;
            let wait_started = profiling.then(std::time::Instant::now);
            let timed_out = self.cv.wait_for(&mut state, remaining).timed_out();
            if let Some(started) = wait_started {
                mitrdb_observe::record_profile_duration(
                    mitrdb_observe::ProfilePhase::LockConditionWait,
                    started.elapsed().as_nanos().min(u64::MAX as u128) as u64,
                );
            }

            if timed_out && start_time.elapsed() >= timeout {
                state.wait_for.remove(&txn_id);
                drop(state);
                self.cv.notify_all();
                return Err(Error::LockTimeout);
            }
        }
    }

    pub fn rollback_delta(&self, txn_id: TxnId, delta: LockDelta) {
        if delta.changes.is_empty() {
            return;
        }
        let mut state = self.state.lock();
        for (key, prev_mode) in delta.changes.into_iter().rev() {
            let mut remove_entry = false;
            if let Some(entry) = state.locks.get_mut(&key) {
                entry.shared_holders.remove(&txn_id);
                if entry.exclusive_holder == Some(txn_id) {
                    entry.exclusive_holder = None;
                }
                match prev_mode {
                    Some(LockMode::Shared) => {
                        entry.shared_holders.insert(txn_id);
                    }
                    Some(LockMode::Exclusive) => {
                        entry.exclusive_holder = Some(txn_id);
                    }
                    None => {}
                }
                remove_entry = entry.is_free();
            }
            if prev_mode.is_none()
                && let Some(txn_set) = state.by_txn.get_mut(&txn_id)
            {
                if let Some(pos) = txn_set.iter().position(|k| k == &key) {
                    txn_set.swap_remove(pos);
                }
                if txn_set.is_empty() {
                    state.by_txn.remove(&txn_id);
                }
            }
            if remove_entry {
                state.locks.remove(&key);
                state.unindex_lock_key(&key);
            }
        }
        if state.locks.is_empty() {
            self.active_slow_locks.store(0, Ordering::Release);
        }
        drop(state);
        self.cv.notify_all();
    }

    fn detect_cycle(graph: &HashMap<TxnId, HashSet<TxnId>>, start: TxnId) -> bool {
        let mut visited = HashSet::new();
        let mut stack = vec![start];
        while let Some(curr) = stack.pop() {
            if let Some(neighbors) = graph.get(&curr) {
                for &next in neighbors {
                    if next == start {
                        return true;
                    }
                    if visited.insert(next) {
                        stack.push(next);
                    }
                }
            }
        }
        false
    }

    pub fn cancel_wait(&self, txn_id: TxnId) {
        let mut state = self.state.lock();
        state.wait_for.remove(&txn_id);
    }

    pub fn wait_for_holders(&self, waiter: TxnId) -> HashSet<TxnId> {
        let state = self.state.lock();
        state.wait_for.get(&waiter).cloned().unwrap_or_default()
    }

    pub fn active_lock_count(&self) -> usize {
        let state = self.state.lock();
        state.locks.values().filter(|e| !e.is_free()).count()
    }

    pub fn held_locks_for_txn(&self, txn_id: TxnId) -> Vec<(LockKey, LockMode)> {
        let state = self.state.lock();
        let mut out = Vec::new();
        if let Some(keys) = state.by_txn.get(&txn_id) {
            for k in keys {
                if let Some(entry) = state.locks.get(k) {
                    if entry.exclusive_holder == Some(txn_id) {
                        out.push((k.clone(), LockMode::Exclusive));
                    } else if entry.shared_holders.contains(&txn_id) {
                        out.push((k.clone(), LockMode::Shared));
                    }
                }
            }
        }
        out
    }

    pub fn restore_locks_for_txn(&self, txn_id: TxnId, snapshot: &[(LockKey, LockMode)]) {
        let mut state = self.state.lock();
        if let Some(held_keys) = state.by_txn.remove(&txn_id) {
            for k in held_keys {
                let mut remove_entry = false;
                if let Some(entry) = state.locks.get_mut(&k) {
                    entry.shared_holders.remove(&txn_id);
                    if entry.exclusive_holder == Some(txn_id) {
                        entry.exclusive_holder = None;
                    }
                    remove_entry = entry.is_free();
                }
                if remove_entry {
                    state.locks.remove(&k);
                    state.unindex_lock_key(&k);
                }
            }
        }
        for (k, mode) in snapshot {
            state.index_lock_key(k);
            let entry = state.locks.entry(k.clone()).or_insert_with(LockEntry::new);
            match mode {
                LockMode::Shared => {
                    entry.shared_holders.insert(txn_id);
                }
                LockMode::Exclusive => {
                    entry.exclusive_holder = Some(txn_id);
                }
            }
            state.by_txn.entry(txn_id).or_default().push(k.clone());
        }
        drop(state);
        self.cv.notify_all();
    }

    pub fn release_all(&self, txn_id: TxnId) {
        for shard_mutex in self.point_shards.iter() {
            let mut shard = shard_mutex.lock();
            if let Some(keys) = shard.by_txn.remove(&txn_id) {
                for k in keys {
                    if shard.locks.get(&k) == Some(&txn_id) {
                        shard.locks.remove(&k);
                    }
                }
            }
        }
        let mut state = self.state.lock();
        if let Some(held_keys) = state.by_txn.remove(&txn_id) {
            for k in held_keys {
                let mut remove_entry = false;
                if let Some(entry) = state.locks.get_mut(&k) {
                    entry.shared_holders.remove(&txn_id);
                    if entry.exclusive_holder == Some(txn_id) {
                        entry.exclusive_holder = None;
                    }
                    remove_entry = entry.is_free();
                }
                if remove_entry {
                    state.locks.remove(&k);
                    state.unindex_lock_key(&k);
                }
            }
        }

        state.wait_for.remove(&txn_id);
        for edges in state.wait_for.values_mut() {
            edges.remove(&txn_id);
        }
        state.wait_for.retain(|_, edges| !edges.is_empty());

        drop(state);
        self.cv.notify_all();
    }
    pub fn is_key_exclusively_locked_by_other(&self, key: &LockKey, txn_id: TxnId) -> bool {
        let state = self.state.lock();
        state
            .locks
            .get(key)
            .is_some_and(|e| e.exclusive_holder.is_some_and(|h| h != txn_id))
    }
    pub fn has_active_prefix_locks(&self, prefix: &[u8; 8]) -> bool {
        for shard_mutex in self.point_shards.iter() {
            let shard = shard_mutex.lock();
            if shard
                .locks
                .keys()
                .any(|k| k.len() >= 8 && &k[..8] == prefix)
            {
                return true;
            }
        }
        let state = self.state.lock();
        state.point_counts.get(prefix).is_some_and(|c| *c > 0)
            || state
                .ranges_by_tree
                .get(prefix)
                .is_some_and(|s| !s.is_empty())
    }
}

impl Default for LockManager {
    fn default() -> Self {
        Self::new()
    }
}

#[derive(Debug, Clone)]
pub struct VersionedValue {
    pub xmin: TxnId,
    pub xmax: Option<TxnId>,
    pub value: Option<Vec<u8>>,
}

/// Primary MVCC point-lookup map plus a tree-scoped ordered key index.
#[derive(Default)]
pub struct MvccVersionStore {
    versions: HashMap<Vec<u8>, Vec<VersionedValue>>,
    keys_by_tree: HashMap<[u8; 8], BTreeSet<Vec<u8>>>,
}

impl MvccVersionStore {
    fn index_tree_key(&mut self, prefix: [u8; 8], raw_key: &[u8]) {
        self.keys_by_tree
            .entry(prefix)
            .or_default()
            .insert(raw_key.to_vec());
    }

    pub fn rebuild_tree_index(&mut self) {
        let mut rebuilt: HashMap<[u8; 8], BTreeSet<Vec<u8>>> = HashMap::new();
        for (scoped_key, chain) in &self.versions {
            if scoped_key.len() < 8 || chain.is_empty() {
                continue;
            }
            let mut prefix = [0u8; 8];
            prefix.copy_from_slice(&scoped_key[..8]);
            rebuilt
                .entry(prefix)
                .or_default()
                .insert(scoped_key[8..].to_vec());
        }
        self.keys_by_tree = rebuilt;
    }

    pub fn keys_in_range(&self, prefix: [u8; 8], range: &KeyRange) -> Vec<Vec<u8>> {
        let Some(keys) = self.keys_by_tree.get(&prefix) else {
            return Vec::new();
        };
        if range.is_empty() {
            return Vec::new();
        }
        let start = match &range.start {
            KeyBound::Unbounded => RangeBound::Unbounded,
            KeyBound::Included(key) => RangeBound::Included(key.clone()),
            KeyBound::Excluded(key) => RangeBound::Excluded(key.clone()),
        };
        let end = match &range.end {
            KeyBound::Unbounded => RangeBound::Unbounded,
            KeyBound::Included(key) => RangeBound::Included(key.clone()),
            KeyBound::Excluded(key) => RangeBound::Excluded(key.clone()),
        };
        keys.range((start, end)).cloned().collect()
    }

    pub fn extend_keys_in_range(
        &self,
        prefix: [u8; 8],
        range: &KeyRange,
        target: &mut BTreeSet<Vec<u8>>,
    ) -> usize {
        let Some(keys) = self.keys_by_tree.get(&prefix) else {
            return 0;
        };
        if range.is_empty() {
            return 0;
        }
        let start = match &range.start {
            KeyBound::Unbounded => RangeBound::Unbounded,
            KeyBound::Included(key) => RangeBound::Included(key.clone()),
            KeyBound::Excluded(key) => RangeBound::Excluded(key.clone()),
        };
        let end = match &range.end {
            KeyBound::Unbounded => RangeBound::Unbounded,
            KeyBound::Included(key) => RangeBound::Included(key.clone()),
            KeyBound::Excluded(key) => RangeBound::Excluded(key.clone()),
        };

        let mut inspected = 0;
        for key in keys.range((start, end)) {
            if !target.contains(key.as_slice()) {
                target.insert(key.clone());
            }
            inspected += 1;
        }
        inspected
    }

    /// Same result as `extend_keys_in_range`, but keys already present in `known`
    /// (the raw tree entries the caller has collected) are skipped with an O(1) hash
    /// probe instead of an O(log n) BTreeSet probe. Anything not in `known` still
    /// goes through the BTreeSet check, so `target` ends up identical.
    pub fn extend_keys_in_range_known(
        &self,
        prefix: [u8; 8],
        range: &KeyRange,
        target: &mut BTreeSet<Vec<u8>>,
        known: &HashMap<Vec<u8>, Vec<u8>>,
    ) -> usize {
        let Some(keys) = self.keys_by_tree.get(&prefix) else {
            return 0;
        };
        if range.is_empty() {
            return 0;
        }
        let start = match &range.start {
            KeyBound::Unbounded => RangeBound::Unbounded,
            KeyBound::Included(key) => RangeBound::Included(key.clone()),
            KeyBound::Excluded(key) => RangeBound::Excluded(key.clone()),
        };
        let end = match &range.end {
            KeyBound::Unbounded => RangeBound::Unbounded,
            KeyBound::Included(key) => RangeBound::Included(key.clone()),
            KeyBound::Excluded(key) => RangeBound::Excluded(key.clone()),
        };

        let mut inspected = 0;
        for key in keys.range((start, end)) {
            if !known.contains_key(key.as_slice()) {
                target.insert(key.clone());
            }
            inspected += 1;
        }
        inspected
    }
}

impl Deref for MvccVersionStore {
    type Target = HashMap<Vec<u8>, Vec<VersionedValue>>;

    fn deref(&self) -> &Self::Target {
        &self.versions
    }
}

impl DerefMut for MvccVersionStore {
    fn deref_mut(&mut self) -> &mut Self::Target {
        &mut self.versions
    }
}

#[derive(Clone)]
pub enum UndoAction {
    PageSlice {
        page_id: PageId,
        offset: u16,
        old_data: Vec<u8>,
        update_lsn: Lsn,
        prev_lsn: Lsn,
    },
    BTreeKey {
        tree: Arc<BPlusTree>,
        key: Vec<u8>,
        old_value: Option<Vec<u8>>,
    },
    OverflowChain {
        head_page_id: PageId,
    },
    /// Pages of a streaming blob, shared with the `BlobWriter` that is filling them.
    OverflowPages {
        pages: Arc<std::sync::Mutex<Vec<PageId>>>,
    },
}

pub struct TransactionContext {
    pub txn_id: TxnId,
    pub isolation: IsolationLevel,
    pub state: TxnState,
    pub read_ts: u64,
    pub commit_ts: Option<u64>,
    pub last_lsn: Lsn,
    pub write_set: Vec<UndoAction>,
    pub savepoints: Vec<(String, usize)>,
    pub read_keys: HashSet<Vec<u8>>,
    pub read_ranges: Vec<([u8; 8], KeyRange)>,
    in_rollback: bool,
    rollback_poisoned: bool,
    commit_poisoned: bool,
    poisoned_commit_lsn: Option<Lsn>,
    abort_lsn_logged: Option<Lsn>,
}

struct TxnTableView<'a> {
    guards: Vec<parking_lot::MutexGuard<'a, HashMap<TxnId, TransactionContext>>>,
}

impl<'a> TxnTableView<'a> {
    #[inline]
    fn get(&self, txn_id: &TxnId) -> Option<&TransactionContext> {
        self.guards[(*txn_id as usize) & (LOCK_SHARDS - 1)].get(txn_id)
    }

    #[inline]
    fn get_mut(&mut self, txn_id: &TxnId) -> Option<&mut TransactionContext> {
        self.guards[(*txn_id as usize) & (LOCK_SHARDS - 1)].get_mut(txn_id)
    }

    fn values(&self) -> impl Iterator<Item = &TransactionContext> {
        self.guards.iter().flat_map(|g| g.values())
    }

    fn values_mut(&mut self) -> impl Iterator<Item = &mut TransactionContext> {
        self.guards.iter_mut().flat_map(|g| g.values_mut())
    }

    fn len(&self) -> usize {
        self.guards.iter().map(|g| g.len()).sum()
    }

    fn iter(&self) -> impl Iterator<Item = (&TxnId, &TransactionContext)> {
        self.guards.iter().flat_map(|g| g.iter())
    }

    fn retain<F>(&mut self, mut f: F)
    where
        F: FnMut(&TxnId, &mut TransactionContext) -> bool,
    {
        for g in self.guards.iter_mut() {
            g.retain(|k, v| f(k, v));
        }
    }
}

pub struct TxnManager {
    next_txn_id: AtomicU64,
    oracle_ts: AtomicU64,
    wal: Option<Arc<WalManager>>,
    bpm: Option<Arc<BufferPoolManager>>,
    lock_manager: Arc<LockManager>,
    txn_shards: Box<[Mutex<HashMap<TxnId, TransactionContext>>; LOCK_SHARDS]>,
    poisoned_commits: std::sync::atomic::AtomicUsize,
    mvcc_shards: Box<[Mutex<MvccVersionStore>; LOCK_SHARDS]>,
    chain_epoch: AtomicU64,
}

impl TxnManager {
    pub fn new() -> Self {
        TxnManager {
            next_txn_id: AtomicU64::new(1),
            oracle_ts: AtomicU64::new(1),
            wal: None,
            bpm: None,
            lock_manager: Arc::new(LockManager::new()),
            txn_shards: Box::new(std::array::from_fn(|_| Mutex::new(HashMap::new()))),
            poisoned_commits: std::sync::atomic::AtomicUsize::new(0),
            mvcc_shards: Box::new(std::array::from_fn(|_| {
                Mutex::new(MvccVersionStore::default())
            })),
            chain_epoch: AtomicU64::new(0),
        }
    }

    pub fn with_storage(wal: Arc<WalManager>, bpm: Arc<BufferPoolManager>) -> Self {
        let initial_tid = wal
            .read_all_records()
            .ok()
            .and_then(|records| {
                records
                    .iter()
                    .map(|r| r.txn_id)
                    .filter(|&tid| tid < 1_000_000_000)
                    .max()
            })
            .unwrap_or(0)
            .max(wal.max_user_txn_id())
            + 1;
        TxnManager {
            next_txn_id: AtomicU64::new(initial_tid),
            oracle_ts: AtomicU64::new(1),
            wal: Some(wal),
            bpm: Some(bpm),
            lock_manager: Arc::new(LockManager::new()),
            txn_shards: Box::new(std::array::from_fn(|_| Mutex::new(HashMap::new()))),
            poisoned_commits: std::sync::atomic::AtomicUsize::new(0),
            mvcc_shards: Box::new(std::array::from_fn(|_| {
                Mutex::new(MvccVersionStore::default())
            })),
            chain_epoch: AtomicU64::new(0),
        }
    }

    fn tree_scope_prefix(tree: &Arc<BPlusTree>) -> [u8; 8] {
        tree.tree_id().to_le_bytes()
    }

    #[inline]
    fn txn_shard(&self, txn_id: TxnId) -> &Mutex<HashMap<TxnId, TransactionContext>> {
        &self.txn_shards[(txn_id as usize) & (LOCK_SHARDS - 1)]
    }

    fn lock_all_txn_shards(&self) -> TxnTableView<'_> {
        let mut guards = Vec::with_capacity(LOCK_SHARDS);
        for s in self.txn_shards.iter() {
            guards.push(s.lock());
        }
        TxnTableView { guards }
    }

    #[inline]
    fn mvcc_shard(&self, skey: &[u8]) -> &Mutex<MvccVersionStore> {
        &self.mvcc_shards[lock_shard_idx(skey)]
    }

    fn lock_all_mvcc_shards(&self) -> Vec<parking_lot::MutexGuard<'_, MvccVersionStore>> {
        let mut guards = Vec::with_capacity(LOCK_SHARDS);
        for s in self.mvcc_shards.iter() {
            guards.push(s.lock());
        }
        guards
    }

    fn scoped_key(tree: &Arc<BPlusTree>, key: &[u8]) -> Vec<u8> {
        let prefix = Self::tree_scope_prefix(tree);
        let mut out = Vec::with_capacity(8 + key.len());
        out.extend_from_slice(&prefix);
        out.extend_from_slice(key);
        out
    }

    fn has_active_tree_references_locked(
        prefix: &[u8; 8],
        tid: u64,
        versions: &HashMap<Vec<u8>, Vec<VersionedValue>>,
        txns: &TxnTableView<'_>,
    ) -> bool {
        for ctx in txns.values() {
            if ctx.state != TxnState::Active
                && ctx.state != TxnState::Committing
                && !ctx.in_rollback
            {
                continue;
            }
            if ctx
                .read_keys
                .iter()
                .any(|skey| skey.len() >= 8 && &skey[..8] == prefix)
            {
                return true;
            }
            if ctx.read_ranges.iter().any(|(p, _)| p == prefix) {
                return true;
            }
            if ctx.write_set.iter().any(|action| match action {
                UndoAction::BTreeKey { tree: t, .. } => t.tree_id() == tid,
                _ => false,
            }) {
                return true;
            }
        }
        for (skey, chain) in versions.iter() {
            if skey.len() >= 8 && &skey[..8] == prefix {
                for v in chain {
                    if txns.get(&v.xmin).is_some_and(|c| {
                        c.state == TxnState::Active
                            || c.state == TxnState::Committing
                            || c.in_rollback
                    }) {
                        return true;
                    }
                    if let Some(xmax) = v.xmax
                        && txns.get(&xmax).is_some_and(|c| {
                            c.state == TxnState::Active
                                || c.state == TxnState::Committing
                                || c.in_rollback
                        })
                    {
                        return true;
                    }
                }
            }
        }
        false
    }

    pub fn has_active_tree_references(&self, tree: &Arc<BPlusTree>) -> bool {
        let prefix = Self::tree_scope_prefix(tree);
        let tid = tree.tree_id();
        if self.lock_manager.has_active_prefix_locks(&prefix) {
            return true;
        }
        let shards = self.lock_all_mvcc_shards();
        let txns = self.lock_all_txn_shards();
        if self.lock_manager.has_active_prefix_locks(&prefix) {
            return true;
        }
        shards
            .iter()
            .any(|v| Self::has_active_tree_references_locked(&prefix, tid, v, &txns))
    }

    pub fn purge_tree_state(&self, tree: &Arc<BPlusTree>) -> Result<()> {
        self.purge_trees_state(std::slice::from_ref(tree))
    }

    pub fn purge_trees_state(&self, trees: &[Arc<BPlusTree>]) -> Result<()> {
        if trees.is_empty() {
            return Ok(());
        }
        let scoped: Vec<([u8; 8], u64)> = trees
            .iter()
            .map(|t| (Self::tree_scope_prefix(t), t.tree_id()))
            .collect();
        for (prefix, _) in &scoped {
            if self.lock_manager.has_active_prefix_locks(prefix) {
                return Err(Error::WriteConflict(
                    "Cannot purge tree state while referenced by an active transaction".to_string(),
                ));
            }
        }
        let mut shards = self.lock_all_mvcc_shards();
        let mut txns = self.lock_all_txn_shards();
        for (prefix, tid) in &scoped {
            if self.lock_manager.has_active_prefix_locks(prefix)
                || shards
                    .iter()
                    .any(|v| Self::has_active_tree_references_locked(prefix, *tid, v, &txns))
            {
                return Err(Error::WriteConflict(
                    "Cannot purge tree state while referenced by an active transaction".to_string(),
                ));
            }
        }
        for versions in shards.iter_mut() {
            versions.retain(|skey, _| {
                !(skey.len() >= 8 && scoped.iter().any(|(prefix, _)| &skey[..8] == prefix))
            });
            versions.rebuild_tree_index();
        }
        for ctx in txns.values_mut() {
            ctx.read_keys.retain(|skey| {
                !(skey.len() >= 8 && scoped.iter().any(|(prefix, _)| &skey[..8] == prefix))
            });
            ctx.read_ranges
                .retain(|(p, _)| !scoped.iter().any(|(prefix, _)| p == prefix));
        }
        Ok(())
    }

    pub fn lock_manager(&self) -> &Arc<LockManager> {
        &self.lock_manager
    }

    pub fn begin(&self) -> Result<TxnId> {
        self.begin_with_isolation(IsolationLevel::SnapshotIsolation)
    }

    pub fn begin_with_isolation(&self, isolation: IsolationLevel) -> Result<TxnId> {
        let txn_id = self.next_txn_id.fetch_add(1, Ordering::SeqCst);
        let last_lsn = if let Some(ref wal) = self.wal {
            wal.append_record(LogRecord::new_begin(0, txn_id))?
        } else {
            INVALID_LSN
        };

        let mut txns = self.txn_shard(txn_id).lock();
        let read_ts = self.oracle_ts.load(Ordering::SeqCst);
        let ctx = TransactionContext {
            txn_id,
            isolation,
            state: TxnState::Active,
            read_ts,
            commit_ts: None,
            last_lsn,
            write_set: Vec::new(),
            savepoints: Vec::new(),
            read_keys: HashSet::new(),
            read_ranges: Vec::new(),
            in_rollback: false,
            rollback_poisoned: false,
            commit_poisoned: false,
            poisoned_commit_lsn: None,
            abort_lsn_logged: None,
        };

        txns.insert(txn_id, ctx);
        Ok(txn_id)
    }

    pub fn isolation_level(&self, txn_id: TxnId) -> Option<IsolationLevel> {
        self.txn_shard(txn_id)
            .lock()
            .get(&txn_id)
            .map(|t| t.isolation)
    }

    pub fn txn_state(&self, txn_id: TxnId) -> Option<TxnState> {
        self.txn_shard(txn_id).lock().get(&txn_id).map(|t| t.state)
    }

    pub fn is_in_rollback(&self, txn_id: TxnId) -> bool {
        self.txn_shard(txn_id)
            .lock()
            .get(&txn_id)
            .is_some_and(|t| t.in_rollback)
    }

    pub fn is_rollback_poisoned(&self, txn_id: TxnId) -> bool {
        self.txn_shard(txn_id)
            .lock()
            .get(&txn_id)
            .is_some_and(|t| t.rollback_poisoned)
    }

    pub fn is_commit_poisoned(&self, txn_id: TxnId) -> bool {
        self.txn_shard(txn_id)
            .lock()
            .get(&txn_id)
            .is_some_and(|t| t.commit_poisoned)
    }

    pub fn oldest_active_snapshot_ts(&self) -> u64 {
        let txns = self.lock_all_txn_shards();
        let current_oracle_ts = self.oracle_ts.load(Ordering::SeqCst);
        txns.values()
            .filter(|ctx| {
                ctx.state == TxnState::Active
                    || ctx.state == TxnState::Committing
                    || ctx.in_rollback
            })
            .map(|ctx| ctx.read_ts)
            .min()
            .unwrap_or(current_oracle_ts)
    }

    pub fn tracked_txn_count(&self) -> usize {
        self.lock_all_txn_shards().len()
    }

    pub fn active_txn_count(&self) -> usize {
        self.lock_all_txn_shards()
            .values()
            .filter(|ctx| ctx.state == TxnState::Active)
            .count()
    }

    pub fn mvcc_key_count(&self) -> usize {
        self.mvcc_shards.iter().map(|s| s.lock().len()).sum()
    }

    pub fn mvcc_version_count(&self) -> usize {
        self.mvcc_shards
            .iter()
            .map(|s| s.lock().values().map(Vec::len).sum::<usize>())
            .sum()
    }

    pub fn vacuum(&self) -> VacuumReport {
        let mut shards = self.lock_all_mvcc_shards();
        let mut txns = self.lock_all_txn_shards();

        let current_oracle_ts = self.oracle_ts.load(Ordering::SeqCst);
        let horizon_ts = txns
            .values()
            .filter(|ctx| {
                ctx.state == TxnState::Active
                    || ctx.state == TxnState::Committing
                    || ctx.in_rollback
            })
            .map(|ctx| ctx.read_ts)
            .min()
            .unwrap_or(current_oracle_ts);

        let mut versions_pruned = 0usize;
        let mut keys_cleared = 0usize;
        let mut dead_overflow_heads: Vec<PageId> = Vec::new();

        for versions in shards.iter_mut() {
            for chain in versions.values_mut() {
                if chain.is_empty() {
                    continue;
                }

                let has_in_flight_abort = chain.iter().any(|v| {
                    let xmin_rb = v.xmin != 0
                        && txns
                            .get(&v.xmin)
                            .is_some_and(|c| c.in_rollback || c.state == TxnState::Committing);
                    let xmax_rb = v.xmax.is_some_and(|xmax| {
                        txns.get(&xmax)
                            .is_some_and(|c| c.in_rollback || c.state == TxnState::Committing)
                    });
                    xmin_rb || xmax_rb
                });
                if has_in_flight_abort {
                    continue;
                }

                let before_abort_clean = chain.len();
                chain.retain(|v| {
                    let aborted = v.xmin != 0
                        && txns
                            .get(&v.xmin)
                            .is_some_and(|c| c.state == TxnState::Aborted && !c.in_rollback);
                    if aborted {
                        if let Some(ref val) = v.value {
                            dead_overflow_heads.extend(collect_tuple_overflow_heads(val));
                        }
                        false
                    } else {
                        true
                    }
                });
                versions_pruned += before_abort_clean - chain.len();

                for v in chain.iter_mut() {
                    if let Some(xmax) = v.xmax
                        && txns
                            .get(&xmax)
                            .is_some_and(|c| c.state == TxnState::Aborted && !c.in_rollback)
                    {
                        v.xmax = None;
                    }
                }

                let before_prune = chain.len();
                chain.retain(|v| {
                    let Some(xmax) = v.xmax else {
                        return true;
                    };
                    if let Some(deleter) = txns.get(&xmax)
                        && let TxnState::Committed { commit_ts } = deleter.state
                    {
                        if commit_ts > horizon_ts {
                            true
                        } else {
                            if let Some(ref val) = v.value {
                                dead_overflow_heads.extend(collect_tuple_overflow_heads(val));
                            }
                            false
                        }
                    } else {
                        true
                    }
                });
                versions_pruned += before_prune - chain.len();

                if chain.len() == 1 && chain[0].xmax.is_none() {
                    let can_collapse = if chain[0].xmin == 0 {
                        chain[0].value.is_some()
                    } else if let Some(creator) = txns.get(&chain[0].xmin)
                        && let TxnState::Committed { commit_ts } = creator.state
                    {
                        commit_ts <= horizon_ts
                    } else {
                        false
                    };

                    if can_collapse {
                        chain.clear();
                        versions_pruned += 1;
                    }
                }
            }

            let before_keys = versions.len();
            versions.retain(|_, chain| !chain.is_empty());
            keys_cleared += before_keys - versions.len();
            versions.rebuild_tree_index();
        }

        if versions_pruned > 0 || keys_cleared > 0 {
            self.chain_epoch.fetch_add(1, Ordering::SeqCst);
        }

        let mut referenced_txns = HashSet::new();
        for versions in shards.iter() {
            for chain in versions.values() {
                for v in chain {
                    if v.xmin != 0 {
                        referenced_txns.insert(v.xmin);
                    }
                    if let Some(xmax) = v.xmax {
                        referenced_txns.insert(xmax);
                    }
                }
            }
        }

        for ctx in txns.values_mut() {
            if ctx.state != TxnState::Active
                && ctx.state != TxnState::Committing
                && !ctx.in_rollback
            {
                ctx.read_keys.clear();
                ctx.read_ranges.clear();
                ctx.write_set.clear();
            }
        }

        let before_txns = txns.len();
        txns.retain(|tid, ctx| {
            if ctx.state == TxnState::Active || ctx.state == TxnState::Committing || ctx.in_rollback
            {
                return true;
            }
            referenced_txns.contains(tid)
        });
        let txns_reclaimed = before_txns - txns.len();

        // Overflow free ko MVCC/txn lock ke bahar karo, warna vacuum ke disk IO tak saare writer rukte hain.
        // dead_overflow_heads pehle se collect hai, iske liye shard lock nahi chahiye.
        drop(shards);
        drop(txns);
        if !dead_overflow_heads.is_empty()
            && let Some(ref bpm) = self.bpm
        {
            dead_overflow_heads.sort_unstable();
            dead_overflow_heads.dedup();
            for head_pid in dead_overflow_heads {
                let _ = stage_free_overflow_chain(bpm, 0, head_pid);
            }
            let _ = bpm.finalize_free_pages(0);
        }

        GLOBAL_METRICS.record_vacuum(
            versions_pruned as u64,
            keys_cleared as u64,
            txns_reclaimed as u64,
        );

        VacuumReport {
            horizon_ts,
            versions_pruned,
            keys_cleared,
            txns_reclaimed,
        }
    }

    pub fn update_page(
        &self,
        txn_id: TxnId,
        page_id: PageId,
        offset: u16,
        new_data: &[u8],
    ) -> Result<Lsn> {
        let bpm = self.bpm.as_ref().ok_or_else(|| {
            Error::TransactionError("BufferPoolManager not attached to TxnManager".to_string())
        })?;
        let off = offset as usize;
        let len = new_data.len();
        if off < PAGE_HEADER_SIZE || off + len > PAGE_SIZE {
            return Err(Error::PageCorrupted(
                "Transactional page update out of bounds".to_string(),
            ));
        }

        let _ = self.ensure_active_txn_info(txn_id)?;
        let lock_delta = self.lock_manager.acquire_with_rollback(
            txn_id,
            LockKey::Page(page_id),
            LockMode::Exclusive,
        )?;

        let res = (|| -> Result<Lsn> {
            let mut txns = self.txn_shard(txn_id).lock();
            let ctx = txns.get_mut(&txn_id).ok_or_else(|| {
                Error::TransactionError(format!("Unknown transaction ID {}", txn_id))
            })?;
            if ctx.state != TxnState::Active {
                return Err(Error::TransactionError(format!(
                    "Transaction {} is not active",
                    txn_id
                )));
            }

            let _op_guard = bpm.acquire_op_shared();
            let current_page = bpm.fetch_page(page_id)?;
            let old_data = current_page.data[off..off + len].to_vec();
            bpm.unpin_page(page_id, false)?;

            let prev_lsn = ctx.last_lsn;
            let assigned_lsn = if let Some(ref wal) = self.wal {
                let lsn = wal.append_record(LogRecord::new_update(
                    0,
                    txn_id,
                    prev_lsn,
                    page_id,
                    offset,
                    new_data.to_vec(),
                    old_data.clone(),
                ))?;
                ctx.last_lsn = lsn;
                lsn
            } else {
                INVALID_LSN
            };

            bpm.update_page_data(page_id, |page| {
                page.data[off..off + len].copy_from_slice(new_data);
                if assigned_lsn != INVALID_LSN && assigned_lsn > page.page_lsn() {
                    page.set_page_lsn(assigned_lsn);
                } else {
                    page.update_checksum();
                }
                Ok(())
            })?;

            ctx.write_set.push(UndoAction::PageSlice {
                page_id,
                offset,
                old_data,
                update_lsn: assigned_lsn,
                prev_lsn,
            });

            Ok(assigned_lsn)
        })();

        if res.is_err() {
            self.lock_manager.rollback_delta(txn_id, lock_delta);
        }
        res
    }

    fn ensure_active_txn_info(&self, txn_id: TxnId) -> Result<(IsolationLevel, u64)> {
        let txns = self.txn_shard(txn_id).lock();
        let ctx = txns
            .get(&txn_id)
            .ok_or_else(|| Error::TransactionError(format!("Unknown transaction ID {}", txn_id)))?;
        if ctx.state != TxnState::Active {
            return Err(Error::TransactionError(format!(
                "Transaction {} is not active",
                txn_id
            )));
        }
        Ok((ctx.isolation, ctx.read_ts))
    }
    fn read_key_visible_value(
        &self,
        txn_id: TxnId,
        isolation: IsolationLevel,
        read_ts: u64,
        tree: &Arc<BPlusTree>,
        key: &[u8],
        skey: &[u8],
    ) -> Result<Option<Vec<u8>>> {
        let lock_key = LockKey::Key(Arc::from(skey));

        // Agar koi writer is key par exclusive lock hold kar raha hai,
        // toh short yield karke wait karein taaki uncommitted B-Tree mutation leak na ho.
        let mut retries = 0;
        while retries < 200 {
            if !self
                .lock_manager
                .is_key_exclusively_locked_by_other(&lock_key, txn_id)
            {
                break;
            }
            std::thread::yield_now();
            retries += 1;
        }

        let versions = self.mvcc_shard(skey).lock();

        if let Some(chain) = versions.get(skey)
            && !chain.is_empty()
        {
            let txns = self.lock_all_txn_shards();
            for ver in chain.iter().rev() {
                if self.is_version_visible(txn_id, isolation, read_ts, ver, &txns) {
                    return Ok(ver.value.clone());
                }
            }
            return Ok(None);
        }

        // IMPORTANT: keep `versions` locked while reading the B+Tree. Writers mutate the
        // tree while holding this same mutex, so we can never observe an uncommitted
        // tree value for a key that has no MVCC chain (vacuum race fix).
        let res = tree.get(key);
        drop(versions);
        res
    }
    pub fn get(&self, txn_id: TxnId, tree: &Arc<BPlusTree>, key: &[u8]) -> Result<Option<Vec<u8>>> {
        let skey = Self::scoped_key(tree, key);
        let (isolation, read_ts) = self.ensure_active_txn_info(txn_id)?;
        let lock_delta = if isolation == IsolationLevel::Serializable {
            self.lock_manager.acquire_with_rollback(
                txn_id,
                LockKey::Key(Arc::from(skey.as_slice())),
                LockMode::Shared,
            )?
        } else {
            LockDelta::default()
        };

        let val_res = self.read_key_visible_value(txn_id, isolation, read_ts, tree, key, &skey);
        match val_res {
            Ok(val) => {
                let mut txns = self.txn_shard(txn_id).lock();
                if let Some(ctx) = txns.get_mut(&txn_id) {
                    ctx.read_keys.insert(skey);
                }
                Ok(val)
            }
            Err(e) => {
                self.lock_manager.rollback_delta(txn_id, lock_delta);
                Err(e)
            }
        }
    }

    pub fn lock_range(&self, txn_id: TxnId, tree: &Arc<BPlusTree>, range: &KeyRange) -> Result<()> {
        let (isolation, _) = self.ensure_active_txn_info(txn_id)?;
        if isolation != IsolationLevel::Serializable || range.is_empty() {
            return Ok(());
        }
        let _ = self.range_scan(txn_id, tree, range)?;
        Ok(())
    }

    pub fn range_scan(
        &self,
        txn_id: TxnId,
        tree: &Arc<BPlusTree>,
        range: &KeyRange,
    ) -> Result<Vec<(Vec<u8>, Vec<u8>)>> {
        self.range_scan_directed(txn_id, tree, range, false)
    }

    pub fn range_scan_directed_limited(
        &self,
        txn_id: TxnId,
        tree: &Arc<BPlusTree>,
        range: &KeyRange,
        descending: bool,
        limit: usize,
    ) -> Result<Vec<(Vec<u8>, Vec<u8>)>> {
        if limit == 0 {
            return Ok(Vec::new());
        }
        let cutoff = if descending {
            tree.range_scan_bounds_rev_limited(range, limit)?
        } else {
            tree.range_scan_bounds_limited(range, limit)?
        };
        if cutoff.len() < limit {
            return self.range_scan_directed(txn_id, tree, range, descending);
        }
        let last_key = cutoff.last().unwrap().0.clone();
        let truncated = if descending {
            KeyRange::new(KeyBound::Included(last_key), range.end.clone())
        } else {
            KeyRange::new(range.start.clone(), KeyBound::Included(last_key))
        };
        self.range_scan_directed(txn_id, tree, &truncated, descending)
    }

    pub fn range_scan_directed(
        &self,
        txn_id: TxnId,
        tree: &Arc<BPlusTree>,
        range: &KeyRange,
        descending: bool,
    ) -> Result<Vec<(Vec<u8>, Vec<u8>)>> {
        let (isolation, read_ts) = self.ensure_active_txn_info(txn_id)?;
        if range.is_empty() {
            return Ok(Vec::new());
        }
        let scan_started = std::time::Instant::now();
        let profile_scan = scan_profiling_enabled();

        let prefix = Self::tree_scope_prefix(tree);

        let direct_lock_started = std::time::Instant::now();
        let mut scan_lock_delta = if isolation == IsolationLevel::Serializable {
            self.lock_manager.acquire_with_rollback(
                txn_id,
                LockKey::Range {
                    tree_prefix: prefix,
                    range: range.clone(),
                },
                LockMode::Shared,
            )?
        } else {
            LockDelta::default()
        };
        let direct_lock_elapsed = direct_lock_started.elapsed();

        let scan_res = (|| -> Result<Vec<(Vec<u8>, Vec<u8>)>> {
            let bounds_started = std::time::Instant::now();
            let chain_epoch0 = self.chain_epoch.load(Ordering::SeqCst);
            let fast_path_candidate = (isolation == IsolationLevel::ReadCommitted
                || isolation == IsolationLevel::SnapshotIsolation)
                && (isolation != IsolationLevel::SnapshotIsolation
                    || self.oracle_ts.load(Ordering::SeqCst) == read_ts)
                && !self.has_active_other_txn(txn_id);
            let mut raw_values: HashMap<Vec<u8>, Vec<u8>> = HashMap::new();
            let tree_metrics_before = profile_scan.then(|| GLOBAL_METRICS.snapshot());
            let tree_range_started = std::time::Instant::now();
            let raw_entries = if descending {
                tree.range_scan_bounds_rev(range)?
            } else {
                tree.range_scan_bounds(range)?
            };
            let tree_range_elapsed = tree_range_started.elapsed();
            let (tree_page_reads, tree_buffer_hits, tree_buffer_misses, tree_buffer_evictions) =
                if let Some(before) = tree_metrics_before {
                    let after = GLOBAL_METRICS.snapshot();
                    (
                        after.page_reads.saturating_sub(before.page_reads),
                        after.buffer_hits.saturating_sub(before.buffer_hits),
                        after.buffer_misses.saturating_sub(before.buffer_misses),
                        after
                            .buffer_evictions
                            .saturating_sub(before.buffer_evictions),
                    )
                } else {
                    (0, 0, 0, 0)
                };

            if fast_path_candidate {
                let chain_epoch_after = self.chain_epoch.load(Ordering::SeqCst);
                let oracle_after = self.oracle_ts.load(Ordering::SeqCst);
                if chain_epoch_after == chain_epoch0
                    && (isolation != IsolationLevel::SnapshotIsolation || oracle_after == read_ts)
                {
                    let has_writer_after = self.has_active_other_txn(txn_id);
                    if !has_writer_after {
                        {
                            let mut txns = self.txn_shard(txn_id).lock();
                            if let Some(ctx) = txns.get_mut(&txn_id) {
                                ctx.read_keys.insert(Self::scoped_key(tree, &[]));
                            }
                        }
                        if profile_scan {
                            println!(
                                "[PROFILE SCAN] total={:?} bounds_total={:?} tree_range={:?} tree_page_reads={} tree_buffer_hits={} tree_buffer_misses={} tree_buffer_evictions={} candidate_collect={:?} mvcc_index_merge={:?} direct_lock={:?} serializable_locks={:?} mvcc_resolution={:?} fallback_value_lookup={:?} raw_entries={} mvcc_index_keys_inspected={} candidates={} no_mvcc_chain={}",
                                scan_started.elapsed(),
                                bounds_started.elapsed(),
                                tree_range_elapsed,
                                tree_page_reads,
                                tree_buffer_hits,
                                tree_buffer_misses,
                                tree_buffer_evictions,
                                std::time::Duration::ZERO,
                                std::time::Duration::ZERO,
                                direct_lock_elapsed,
                                std::time::Duration::ZERO,
                                std::time::Duration::ZERO,
                                std::time::Duration::ZERO,
                                raw_entries.len(),
                                0,
                                raw_entries.len(),
                                0,
                            );
                        }
                        return Ok(raw_entries);
                    }
                }
            }
            let candidate_collect_started = std::time::Instant::now();
            let raw_entry_count = raw_entries.len();
            let mut candidate_keys: BTreeSet<Vec<u8>> =
                raw_entries.iter().map(|(k, _)| k.clone()).collect();
            raw_values.reserve(raw_entry_count);
            for (key, value) in raw_entries {
                raw_values.insert(key, value);
            }
            let candidate_collect_elapsed = candidate_collect_started.elapsed();

            let mvcc_merge_started = std::time::Instant::now();
            let mvcc_index_keys_inspected = {
                let mut inspected = 0usize;
                for s in self.mvcc_shards.iter() {
                    inspected += s.lock().extend_keys_in_range_known(
                        prefix,
                        range,
                        &mut candidate_keys,
                        &raw_values,
                    );
                }
                GLOBAL_METRICS.record_mvcc_entries_inspected(inspected as u64);
                inspected
            };
            let mvcc_merge_elapsed = mvcc_merge_started.elapsed();
            let bounds_elapsed = bounds_started.elapsed();

            let serializable_locks_started = std::time::Instant::now();
            if isolation == IsolationLevel::Serializable {
                let mut decomposed = Vec::new();
                if candidate_keys.is_empty() {
                    decomposed.push(LockKey::Gap {
                        tree_prefix: prefix,
                        range: range.clone(),
                    });
                } else {
                    let keys_vec: Vec<&Vec<u8>> = candidate_keys.iter().collect();
                    let first_nk =
                        KeyRange::new(range.start.clone(), KeyBound::Included(keys_vec[0].clone()));
                    if !first_nk.is_empty() {
                        decomposed.push(LockKey::NextKey {
                            tree_prefix: prefix,
                            range: first_nk,
                        });
                    }
                    decomposed.push(LockKey::Key(Arc::from(Self::scoped_key(tree, keys_vec[0]))));

                    for w in keys_vec.windows(2) {
                        let nk = KeyRange::new(
                            KeyBound::Excluded(w[0].clone()),
                            KeyBound::Included(w[1].clone()),
                        );
                        if !nk.is_empty() {
                            decomposed.push(LockKey::NextKey {
                                tree_prefix: prefix,
                                range: nk,
                            });
                        }
                        decomposed.push(LockKey::Key(Arc::from(Self::scoped_key(tree, w[1]))));
                    }

                    let last_key = *keys_vec.last().unwrap();
                    let trail_gap =
                        KeyRange::new(KeyBound::Excluded(last_key.clone()), range.end.clone());
                    if !trail_gap.is_empty() {
                        decomposed.push(LockKey::Gap {
                            tree_prefix: prefix,
                            range: trail_gap,
                        });
                    }
                }
                let batch_delta = self.lock_manager.acquire_batch_with_rollback(
                    txn_id,
                    &decomposed,
                    LockMode::Shared,
                )?;
                scan_lock_delta.changes.extend(batch_delta.changes);
            }
            let serializable_locks_elapsed = serializable_locks_started.elapsed();

            let mut visible_entries = Vec::new();
            let ordered_keys: Vec<&Vec<u8>> = if descending {
                candidate_keys.iter().rev().collect()
            } else {
                candidate_keys.iter().collect()
            };

            const MVCC_SCAN_BATCH_SIZE: usize = 128;
            let mut mvcc_time_total = std::time::Duration::ZERO;
            let mut fallback_time_total = std::time::Duration::ZERO;
            let mut fallback_keys = 0usize;

            let mut skey_buf: Vec<u8> = Vec::with_capacity(64);
            for key_batch in ordered_keys.chunks(MVCC_SCAN_BATCH_SIZE) {
                #[allow(clippy::type_complexity)]
                let mut resolved: Vec<(&Vec<u8>, Option<Vec<u8>>, bool)> =
                    Vec::with_capacity(key_batch.len());

                let mvcc_chunk_started = std::time::Instant::now();
                {
                    let chain_epoch_changed =
                        self.chain_epoch.load(Ordering::SeqCst) != chain_epoch0;
                    for key in key_batch {
                        skey_buf.clear();
                        skey_buf.extend_from_slice(&prefix);
                        skey_buf.extend_from_slice((*key).as_slice());
                        let chain_opt = {
                            let g = self.mvcc_shard(&skey_buf).lock();
                            g.get(skey_buf.as_slice()).cloned()
                        };
                        if let Some(chain) = chain_opt
                            && !chain.is_empty()
                        {
                            let visible = chain
                                .iter()
                                .rev()
                                .find(|ver| {
                                    self.is_version_visible_sharded(txn_id, isolation, read_ts, ver)
                                })
                                .and_then(|ver| ver.value.clone());
                            resolved.push((*key, visible, true));
                        } else {
                            if chain_epoch_changed {
                                let fresh = tree.get((**key).as_slice())?;
                                resolved.push((*key, fresh, true));
                            } else {
                                resolved.push((*key, None, false));
                            }
                        }
                    }
                }
                mvcc_time_total += mvcc_chunk_started.elapsed();

                let fallback_chunk_started = std::time::Instant::now();
                for (key, mvcc_value, had_mvcc_chain) in resolved {
                    if had_mvcc_chain {
                        if let Some(value) = mvcc_value {
                            visible_entries.push((key.clone(), value));
                        }
                    } else {
                        fallback_keys += 1;
                        if let Some((k, v)) = raw_values.remove_entry(key) {
                            visible_entries.push((k, v));
                        }
                    }
                }
                fallback_time_total += fallback_chunk_started.elapsed();
            }

            {
                let mut txns = self.txn_shard(txn_id).lock();
                if let Some(ctx) = txns.get_mut(&txn_id) {
                    if isolation == IsolationLevel::Serializable {
                        ctx.read_ranges.push((prefix, range.clone()));
                        for key in &candidate_keys {
                            ctx.read_keys.insert(Self::scoped_key(tree, key));
                        }
                    } else {
                        // Only Serializable validates the read set at commit. Keep one
                        // prefix-only entry so tree-reference checks (drop/purge) still
                        // see that this txn read from the tree.
                        ctx.read_keys.insert(Self::scoped_key(tree, &[]));
                    }
                }
            }

            if profile_scan {
                println!(
                    "[PROFILE SCAN] total={:?} bounds_total={:?} tree_range={:?} tree_page_reads={} tree_buffer_hits={} tree_buffer_misses={} tree_buffer_evictions={} candidate_collect={:?} mvcc_index_merge={:?} direct_lock={:?} serializable_locks={:?} mvcc_resolution={:?} fallback_value_lookup={:?} raw_entries={} mvcc_index_keys_inspected={} candidates={} no_mvcc_chain={}",
                    scan_started.elapsed(),
                    bounds_elapsed,
                    tree_range_elapsed,
                    tree_page_reads,
                    tree_buffer_hits,
                    tree_buffer_misses,
                    tree_buffer_evictions,
                    candidate_collect_elapsed,
                    mvcc_merge_elapsed,
                    direct_lock_elapsed,
                    serializable_locks_elapsed,
                    mvcc_time_total,
                    fallback_time_total,
                    raw_entry_count,
                    mvcc_index_keys_inspected,
                    candidate_keys.len(),
                    fallback_keys,
                );
            }

            Ok(visible_entries)
        })();

        if scan_res.is_err() {
            self.lock_manager.rollback_delta(txn_id, scan_lock_delta);
        }
        GLOBAL_METRICS
            .record_mvcc_scan_ns(scan_started.elapsed().as_nanos().min(u64::MAX as u128) as u64);
        scan_res
    }

    pub fn scan(&self, txn_id: TxnId, tree: &Arc<BPlusTree>) -> Result<Vec<(Vec<u8>, Vec<u8>)>> {
        self.range_scan(txn_id, tree, &KeyRange::full())
    }

    pub fn scan_unlocked(
        &self,
        txn_id: TxnId,
        tree: &Arc<BPlusTree>,
    ) -> Result<Vec<(Vec<u8>, Vec<u8>)>> {
        let (isolation, read_ts) = self.ensure_active_txn_info(txn_id)?;
        let prefix = Self::tree_scope_prefix(tree);
        let chain_epoch0 = self.chain_epoch.load(Ordering::SeqCst);
        let tree_entries = tree.range_scan_bounds(&KeyRange::full())?;
        let mut mvcc_keys: BTreeSet<Vec<u8>> = BTreeSet::new();
        {
            let mut inspected = 0usize;
            for s in self.mvcc_shards.iter() {
                inspected +=
                    s.lock()
                        .extend_keys_in_range(prefix, &KeyRange::full(), &mut mvcc_keys);
            }
            GLOBAL_METRICS.record_mvcc_entries_inspected(inspected as u64);
        }
        let mut candidate_keys: Vec<Vec<u8>> =
            Vec::with_capacity(tree_entries.len() + mvcc_keys.len());
        candidate_keys.extend(tree_entries.iter().map(|(k, _)| k.clone()));
        candidate_keys.extend(mvcc_keys);
        candidate_keys.sort();
        candidate_keys.dedup();
        let mut visible_entries = Vec::new();
        const MVCC_SCAN_BATCH_SIZE: usize = 128;
        for key_batch in candidate_keys.chunks(MVCC_SCAN_BATCH_SIZE) {
            let mut resolved: Vec<(Vec<u8>, Option<Vec<u8>>, bool)> =
                Vec::with_capacity(key_batch.len());
            {
                let chain_epoch_changed = self.chain_epoch.load(Ordering::SeqCst) != chain_epoch0;
                for key in key_batch {
                    let skey = Self::scoped_key(tree, key.as_slice());
                    let chain_opt = {
                        let g = self.mvcc_shard(&skey).lock();
                        g.get(&skey).cloned()
                    };
                    if let Some(chain) = chain_opt
                        && !chain.is_empty()
                    {
                        let visible = chain
                            .iter()
                            .rev()
                            .find(|ver| {
                                self.is_version_visible_sharded(txn_id, isolation, read_ts, ver)
                            })
                            .and_then(|ver| ver.value.clone());
                        resolved.push((key.clone(), visible, true));
                    } else if chain_epoch_changed {
                        let fresh = tree.get(key.as_slice())?;
                        resolved.push((key.clone(), fresh, true));
                    } else {
                        let raw = tree_entries
                            .binary_search_by(|(k, _)| k.as_slice().cmp(key.as_slice()))
                            .ok()
                            .map(|idx| tree_entries[idx].1.clone());
                        resolved.push((key.clone(), raw, true));
                    }
                }
            }
            for (key, mvcc_value, _) in resolved {
                if let Some(value) = mvcc_value {
                    visible_entries.push((key, value));
                }
            }
        }
        Ok(visible_entries)
    }

    fn has_active_other_txn(&self, txn_id: TxnId) -> bool {
        for shard in self.txn_shards.iter() {
            let g = shard.lock();
            for (id, ctx) in g.iter() {
                if (*id != txn_id
                    && (ctx.state == TxnState::Active
                        || ctx.state == TxnState::Committing
                        || ctx.in_rollback))
                    || (*id == txn_id && ctx.in_rollback)
                {
                    return true;
                }
            }
        }
        false
    }

    fn is_version_visible_sharded(
        &self,
        reader_txn: TxnId,
        isolation: IsolationLevel,
        read_ts: u64,
        ver: &VersionedValue,
    ) -> bool {
        let created_visible = if ver.xmin == reader_txn || ver.xmin == 0 {
            true
        } else {
            let g = self.txn_shard(ver.xmin).lock();
            if let Some(creator) = g.get(&ver.xmin) {
                match creator.state {
                    TxnState::Committed { commit_ts } => match isolation {
                        IsolationLevel::ReadCommitted => true,
                        IsolationLevel::SnapshotIsolation | IsolationLevel::Serializable => {
                            commit_ts <= read_ts
                        }
                    },
                    _ => false,
                }
            } else {
                false
            }
        };
        if !created_visible {
            return false;
        }
        if let Some(xmax) = ver.xmax {
            if xmax == reader_txn {
                return false;
            }
            let g = self.txn_shard(xmax).lock();
            if let Some(deleter) = g.get(&xmax)
                && let TxnState::Committed { commit_ts } = deleter.state
            {
                return match isolation {
                    IsolationLevel::ReadCommitted => false,
                    IsolationLevel::SnapshotIsolation | IsolationLevel::Serializable => {
                        commit_ts > read_ts
                    }
                };
            }
        }
        true
    }

    fn is_version_visible(
        &self,
        reader_txn: TxnId,
        isolation: IsolationLevel,
        read_ts: u64,
        ver: &VersionedValue,
        txns: &TxnTableView<'_>,
    ) -> bool {
        let created_visible = if ver.xmin == reader_txn || ver.xmin == 0 {
            true
        } else if let Some(creator) = txns.get(&ver.xmin) {
            match creator.state {
                TxnState::Committed { commit_ts } => match isolation {
                    IsolationLevel::ReadCommitted => true,
                    IsolationLevel::SnapshotIsolation | IsolationLevel::Serializable => {
                        commit_ts <= read_ts
                    }
                },
                _ => false,
            }
        } else {
            false
        };

        if !created_visible {
            return false;
        }

        if let Some(xmax) = ver.xmax {
            if xmax == reader_txn {
                return false;
            }
            if let Some(deleter) = txns.get(&xmax)
                && let TxnState::Committed { commit_ts } = deleter.state
            {
                return match isolation {
                    IsolationLevel::ReadCommitted => false,
                    IsolationLevel::SnapshotIsolation | IsolationLevel::Serializable => {
                        commit_ts > read_ts
                    }
                };
            }
        }

        true
    }

    fn has_concurrent_committed_modification(
        chain: &[VersionedValue],
        txn_id: TxnId,
        read_ts: u64,
        txns: &TxnTableView<'_>,
    ) -> bool {
        for ver in chain {
            if ver.xmin != 0
                && ver.xmin != txn_id
                && let Some(creator) = txns.get(&ver.xmin)
                && let TxnState::Committed { commit_ts } = creator.state
                && commit_ts > read_ts
            {
                return true;
            }
            if let Some(xmax) = ver.xmax
                && xmax != txn_id
                && let Some(deleter) = txns.get(&xmax)
                && let TxnState::Committed { commit_ts } = deleter.state
                && commit_ts > read_ts
            {
                return true;
            }
        }
        false
    }

    pub fn acquire_exclusive_key(
        &self,
        txn_id: TxnId,
        tree: &Arc<BPlusTree>,
        key: &[u8],
    ) -> Result<()> {
        let _ = self.ensure_active_txn_info(txn_id)?;
        let lock_key = LockKey::Key(Arc::from(Self::scoped_key(tree, key)));
        self.lock_manager.acquire_batch(
            txn_id,
            std::slice::from_ref(&lock_key),
            LockMode::Exclusive,
        )
    }

    pub fn acquire_exclusive_keys(
        &self,
        txn_id: TxnId,
        targets: &[(&Arc<BPlusTree>, Vec<u8>)],
    ) -> Result<()> {
        if targets.len() == 1 {
            let (tree, k) = &targets[0];
            return self.acquire_exclusive_key(txn_id, tree, k);
        }
        let _ = self.ensure_active_txn_info(txn_id)?;
        let lock_keys: Vec<LockKey> = targets
            .iter()
            .map(|(tree, k)| LockKey::Key(Arc::from(Self::scoped_key(tree, k))))
            .collect();
        self.lock_manager
            .acquire_batch(txn_id, &lock_keys, LockMode::Exclusive)
    }

    pub fn alloc_overflow_chain(
        &self,
        txn_id: TxnId,
        payload: &[u8],
    ) -> Result<OverflowDescriptor> {
        let bpm = self.bpm.as_ref().ok_or_else(|| {
            Error::TransactionError("BufferPoolManager not attached to TxnManager".to_string())
        })?;
        let mut last_lsn = {
            let txns = self.txn_shard(txn_id).lock();
            let ctx = txns.get(&txn_id).ok_or_else(|| {
                Error::TransactionError(format!("Unknown transaction ID {}", txn_id))
            })?;
            if ctx.state != TxnState::Active {
                return Err(Error::TransactionError(format!(
                    "Transaction {} is not active",
                    txn_id
                )));
            }
            ctx.last_lsn
        };

        let desc = write_overflow_chain(bpm, self.wal.as_deref(), txn_id, &mut last_lsn, payload)?;

        {
            let mut txns = self.txn_shard(txn_id).lock();
            let ctx = txns.get_mut(&txn_id).ok_or_else(|| {
                Error::TransactionError(format!("Unknown transaction ID {}", txn_id))
            })?;
            ctx.last_lsn = last_lsn;
            ctx.write_set.push(UndoAction::OverflowChain {
                head_page_id: desc.head_page_id as PageId,
            });
        }
        Ok(desc)
    }

    /// Start a streaming BLOB write inside `txn_id`. Its pages are registered for undo
    /// right away, so rollback, abort and statement rollback free them even when the writer
    /// is dropped mid-stream. The writer continues the transaction's `prev_lsn` chain, so the
    /// transaction must not log other records until `finish_blob_write`.
    pub fn begin_blob_write(
        &self,
        txn_id: TxnId,
        max_len: u64,
    ) -> Result<mitrdb_storage::BlobWriter> {
        let bpm = self.bpm.as_ref().ok_or_else(|| {
            Error::TransactionError("BufferPoolManager not attached to TxnManager".to_string())
        })?;
        let tracker = Arc::new(std::sync::Mutex::new(Vec::new()));
        let start_lsn = {
            let mut txns = self.txn_shard(txn_id).lock();
            let ctx = txns.get_mut(&txn_id).ok_or_else(|| {
                Error::TransactionError(format!("Unknown transaction ID {}", txn_id))
            })?;
            if ctx.state != TxnState::Active {
                return Err(Error::TransactionError(format!(
                    "Transaction {} is not active",
                    txn_id
                )));
            }
            ctx.write_set.push(UndoAction::OverflowPages {
                pages: tracker.clone(),
            });
            ctx.last_lsn
        };
        Ok(mitrdb_storage::BlobWriter::new(
            bpm.clone(),
            self.wal.clone(),
            txn_id,
            start_lsn,
            max_len,
        )
        .with_tracker(tracker))
    }

    /// Flush the last page and return the descriptor. Errors if the transaction logged
    /// other records while the writer was open (the caller must roll back).
    pub fn finish_blob_write(
        &self,
        txn_id: TxnId,
        mut writer: mitrdb_storage::BlobWriter,
    ) -> Result<mitrdb_storage::OverflowDescriptorV2> {
        let start_lsn = writer.start_lsn();
        let result = writer.finish_descriptor();
        let end_lsn = writer.last_lsn();
        let mut txns = self.txn_shard(txn_id).lock();
        let ctx = txns
            .get_mut(&txn_id)
            .ok_or_else(|| Error::TransactionError(format!("Unknown transaction ID {}", txn_id)))?;
        if end_lsn != start_lsn {
            if ctx.last_lsn != start_lsn {
                return Err(Error::TransactionError(
                    "transaction logged other records while a blob write was open; roll it back"
                        .to_string(),
                ));
            }
            ctx.last_lsn = end_lsn;
        }
        result
    }

    pub fn read_overflow_chain(&self, desc: &OverflowDescriptor) -> Result<Vec<u8>> {
        let bpm = self.bpm.as_ref().ok_or_else(|| {
            Error::TransactionError("BufferPoolManager not attached to TxnManager".to_string())
        })?;
        read_overflow_chain(bpm, desc)
    }

    pub fn put(
        &self,
        txn_id: TxnId,
        tree: &Arc<BPlusTree>,
        key: &[u8],
        value: &[u8],
    ) -> Result<()> {
        let started = mitrdb_observe::profiling_enabled().then(std::time::Instant::now);
        let result = self
            .write_key_internal(txn_id, tree, key, Some(value), false)
            .map(|_| ());
        if let Some(started) = started {
            mitrdb_observe::record_profile_duration(
                mitrdb_observe::ProfilePhase::TxnPut,
                started.elapsed().as_nanos().min(u64::MAX as u128) as u64,
            );
        }
        result
    }

    pub fn put_pre_locked(
        &self,
        txn_id: TxnId,
        tree: &Arc<BPlusTree>,
        key: &[u8],
        value: &[u8],
    ) -> Result<Option<Vec<u8>>> {
        let started = mitrdb_observe::profiling_enabled().then(std::time::Instant::now);
        let result = self.write_key_internal(txn_id, tree, key, Some(value), true);
        if let Some(started) = started {
            mitrdb_observe::record_profile_duration(
                mitrdb_observe::ProfilePhase::TxnPut,
                started.elapsed().as_nanos().min(u64::MAX as u128) as u64,
            );
        }
        result
    }

    pub fn put_batch_pre_locked(
        &self,
        txn_id: TxnId,
        tree: &Arc<BPlusTree>,
        kvs: &[(Vec<u8>, Vec<u8>)],
    ) -> Result<usize> {
        if kvs.is_empty() {
            return Ok(0);
        }
        let (isolation, read_ts) = {
            let txns = self.txn_shard(txn_id).lock();
            let ctx = txns.get(&txn_id).ok_or_else(|| {
                Error::TransactionError(format!("Unknown transaction ID {}", txn_id))
            })?;
            if ctx.state != TxnState::Active {
                return Err(Error::TransactionError(format!(
                    "Transaction {} is not active",
                    txn_id
                )));
            }
            (ctx.isolation, ctx.read_ts)
        };
        let mut sorted: Vec<&(Vec<u8>, Vec<u8>)> = kvs.iter().collect();
        sorted.sort_by(|a, b| a.0.cmp(&b.0));
        for w in sorted.windows(2) {
            if w[0].0 == w[1].0 {
                return Err(Error::WriteConflict("Duplicate key in batch".to_string()));
            }
        }
        let skeys: Vec<Vec<u8>> = sorted
            .iter()
            .map(|(k, _)| Self::scoped_key(tree, k))
            .collect();
        let mut shard_indices: Vec<usize> = skeys.iter().map(|s| lock_shard_idx(s)).collect();
        shard_indices.sort_unstable();
        shard_indices.dedup();
        let mut guards = Vec::new();
        let mut shard_to_pos = std::collections::HashMap::new();
        for idx in shard_indices.iter() {
            shard_to_pos.insert(*idx, guards.len());
            guards.push(self.mvcc_shards[*idx].lock());
        }
        for (i, (_key, _)) in sorted.iter().enumerate() {
            let skey = &skeys[i];
            let shard_idx = lock_shard_idx(skey);
            let pos = shard_to_pos[&shard_idx];
            let versions = &guards[pos];
            if let Some(chain) = versions.get(skey)
                && let Some(latest) = chain.last()
                && latest.xmin != txn_id
            {
                let xmin = latest.xmin;
                let writer = self.txn_shard(xmin).lock().get(&xmin).map(|c| {
                    (
                        c.state,
                        c.in_rollback,
                        match c.state {
                            TxnState::Committed { commit_ts } => Some(commit_ts),
                            _ => None,
                        },
                    )
                });
                if let Some((wstate, in_rb, cts)) = writer {
                    match wstate {
                        TxnState::Active | TxnState::Committing => {
                            return Err(Error::WriteConflict(format!(
                                "Key modified by active/committing transaction {}",
                                xmin
                            )));
                        }
                        TxnState::Aborted if in_rb => {
                            return Err(Error::WriteConflict(format!(
                                "Key modified by rolling-back transaction {}",
                                xmin
                            )));
                        }
                        TxnState::Committed { .. }
                            if isolation != IsolationLevel::ReadCommitted
                                && cts.map(|ts| ts > read_ts).unwrap_or(false) =>
                        {
                            return Err(Error::WriteConflict(format!(
                                "First-committer-wins conflict with transaction {}",
                                xmin
                            )));
                        }
                        _ => {}
                    }
                }
            }
        }
        let mut last_lsn = {
            let txns = self.txn_shard(txn_id).lock();
            txns.get(&txn_id).map(|c| c.last_lsn).unwrap_or(0)
        };
        let slices: Vec<_> = sorted
            .iter()
            .map(|(k, v)| (k.as_slice(), v.as_slice()))
            .collect();
        let batch_res = tree.try_insert_batch_single_leaf(txn_id, &mut last_lsn, &slices);
        match batch_res {
            Err(e) => {
                drop(guards);
                Err(e)
            }
            Ok(None) => {
                drop(guards);
                for (k, v) in sorted.iter() {
                    let old = self.put_pre_locked(txn_id, tree, k, v)?;
                    if old.is_some() {
                        return Err(Error::WriteConflict(
                            "Duplicate key in batch fallback".to_string(),
                        ));
                    }
                }
                Ok(kvs.len())
            }
            Ok(Some(n)) => {
                for (i, (key, val)) in sorted.iter().enumerate() {
                    let skey = &skeys[i];
                    let shard_idx = lock_shard_idx(skey);
                    let pos = shard_to_pos[&shard_idx];
                    let versions = &mut guards[pos];
                    let chain = versions.entry(skey.clone()).or_default();
                    if let Some(prev) = chain.last_mut() {
                        if prev.xmax.is_none() {
                            if prev.xmin == txn_id {
                                prev.value = Some((*val).clone());
                            } else {
                                prev.xmax = Some(txn_id);
                                chain.push(VersionedValue {
                                    xmin: txn_id,
                                    xmax: None,
                                    value: Some((*val).clone()),
                                });
                            }
                        } else {
                            chain.push(VersionedValue {
                                xmin: txn_id,
                                xmax: None,
                                value: Some((*val).clone()),
                            });
                        }
                    } else {
                        chain.push(VersionedValue {
                            xmin: txn_id,
                            xmax: None,
                            value: Some((*val).clone()),
                        });
                    }
                    versions.index_tree_key(Self::tree_scope_prefix(tree), key);
                }
                {
                    let mut txns = self.txn_shard(txn_id).lock();
                    if let Some(ctx) = txns.get_mut(&txn_id) {
                        ctx.last_lsn = last_lsn;
                        for (key, _) in sorted.iter() {
                            ctx.write_set.push(UndoAction::BTreeKey {
                                tree: tree.clone(),
                                key: (*key).clone(),
                                old_value: None,
                            });
                        }
                    }
                }
                drop(guards);
                Ok(n)
            }
        }
    }

    pub fn delete(&self, txn_id: TxnId, tree: &Arc<BPlusTree>, key: &[u8]) -> Result<bool> {
        let (isolation, read_ts) = self.ensure_active_txn_info(txn_id)?;
        let skey = Self::scoped_key(tree, key);
        let lock_delta = self.lock_manager.acquire_with_rollback(
            txn_id,
            LockKey::Key(Arc::from(skey.as_slice())),
            LockMode::Exclusive,
        )?;

        let existing =
            match self.read_key_visible_value(txn_id, isolation, read_ts, tree, key, &skey) {
                Ok(v) => v,
                Err(e) => {
                    self.lock_manager.rollback_delta(txn_id, lock_delta);
                    return Err(e);
                }
            };

        {
            let mut txns = self.txn_shard(txn_id).lock();
            if let Some(ctx) = txns.get_mut(&txn_id) {
                ctx.read_keys.insert(skey);
            }
        }

        if existing.is_none() {
            return Ok(false);
        }
        if let Err(e) = self.write_key_internal(txn_id, tree, key, None, false) {
            self.lock_manager.rollback_delta(txn_id, lock_delta);
            return Err(e);
        }
        Ok(true)
    }

    pub fn delete_batch(
        &self,
        txn_id: TxnId,
        tree: &Arc<BPlusTree>,
        keys: &[&[u8]],
    ) -> Result<usize> {
        if keys.is_empty() {
            return Ok(0);
        }
        let (isolation, read_ts) = self.ensure_active_txn_info(txn_id)?;

        // 1. Identify which keys exist and collect their visible values
        let mut to_delete = Vec::new();
        for &k in keys {
            let skey = Self::scoped_key(tree, k);
            let lock_delta = self.lock_manager.acquire_with_rollback(
                txn_id,
                LockKey::Key(Arc::from(skey.as_slice())),
                LockMode::Exclusive,
            )?;
            let visible =
                match self.read_key_visible_value(txn_id, isolation, read_ts, tree, k, &skey) {
                    Ok(v) => v,
                    Err(e) => {
                        self.lock_manager.rollback_delta(txn_id, lock_delta);
                        return Err(e);
                    }
                };
            {
                let mut txns = self.txn_shard(txn_id).lock();
                if let Some(ctx) = txns.get_mut(&txn_id) {
                    ctx.read_keys.insert(skey.clone());
                }
            }
            if visible.is_some() {
                to_delete.push((k, skey));
            }
        }

        if to_delete.is_empty() {
            return Ok(0);
        }

        // 2. Sort keys to maximize B+Tree leaf locality
        to_delete.sort_by(|a, b| a.0.cmp(b.0));
        let sorted_keys: Vec<&[u8]> = to_delete.iter().map(|(k, _)| *k).collect();

        // 3. Physical batch delete on BPlusTree
        let mut last_lsn = {
            let txns = self.lock_all_txn_shards();
            txns.get(&txn_id).map(|ctx| ctx.last_lsn).unwrap_or(0)
        };

        // Collect old btree values for undo actions
        let mut old_values = Vec::with_capacity(sorted_keys.len());
        for &k in &sorted_keys {
            old_values.push(tree.get(k)?);
        }

        tree.delete_batch_logged(txn_id, &mut last_lsn, &sorted_keys)?;

        // 4. Update MVCC version chains & transaction write-set
        {
            let mut shards = self.lock_all_mvcc_shards();
            let mut txns = self.lock_all_txn_shards();
            let ctx = txns.get_mut(&txn_id).ok_or_else(|| {
                Error::TransactionError(format!("Transaction {} context missing", txn_id))
            })?;
            ctx.last_lsn = last_lsn;

            for (i, (k, skey)) in to_delete.into_iter().enumerate() {
                let old_val = old_values[i].clone();
                let versions = &mut shards[lock_shard_idx(&skey)];
                let chain = versions.entry(skey).or_default();
                if chain.is_empty()
                    && let Some(ref baseline) = old_val
                {
                    chain.push(VersionedValue {
                        xmin: 0,
                        xmax: Some(txn_id),
                        value: Some(baseline.clone()),
                    });
                    chain.push(VersionedValue {
                        xmin: txn_id,
                        xmax: None,
                        value: None,
                    });
                } else if let Some(prev) = chain.last_mut()
                    && prev.xmax.is_none()
                {
                    prev.xmax = Some(txn_id);
                    chain.push(VersionedValue {
                        xmin: txn_id,
                        xmax: None,
                        value: None,
                    });
                }
                versions.index_tree_key(Self::tree_scope_prefix(tree), k);

                ctx.write_set.push(UndoAction::BTreeKey {
                    tree: tree.clone(),
                    key: k.to_vec(),
                    old_value: old_val,
                });
            }
        }

        Ok(sorted_keys.len())
    }

    fn write_key_internal(
        &self,
        txn_id: TxnId,
        tree: &Arc<BPlusTree>,
        key: &[u8],
        new_value: Option<&[u8]>,
        skip_lock: bool,
    ) -> Result<Option<Vec<u8>>> {
        let profiling = mitrdb_observe::profiling_enabled();
        let skey = Self::scoped_key(tree, key);

        let lock_delta_opt = if skip_lock {
            None
        } else {
            let lock_started = profiling.then(std::time::Instant::now);
            let d = self
                .lock_manager
                .acquire_point_exclusive_sharded(txn_id, &skey)?;
            if let Some(started) = lock_started {
                mitrdb_observe::record_profile_duration(
                    mitrdb_observe::ProfilePhase::LockAcquire,
                    started.elapsed().as_nanos().min(u64::MAX as u128) as u64,
                );
            }
            d
        };

        let res = (|| -> Result<Option<Vec<u8>>> {
            // PHASE 1-3: Keep this key's 1/64th MVCC shard locked across B+Tree mutation
            // so readers never observe an in-flight chain missing its xmin=0 disk baseline.
            let mvcc_lock_started = profiling.then(std::time::Instant::now);
            let mut versions = self.mvcc_shard(&skey).lock();
            if let Some(started) = mvcc_lock_started {
                mitrdb_observe::record_profile_duration(
                    mitrdb_observe::ProfilePhase::MvccMutexWait,
                    started.elapsed().as_nanos().min(u64::MAX as u128) as u64,
                );
            }
            let mut last_lsn = {
                let (isolation, read_ts, lsn) = {
                    let txn_lock_started = profiling.then(std::time::Instant::now);
                    let txns = self.txn_shard(txn_id).lock();
                    if let Some(started) = txn_lock_started {
                        mitrdb_observe::record_profile_duration(
                            mitrdb_observe::ProfilePhase::TxnMutexWait,
                            started.elapsed().as_nanos().min(u64::MAX as u128) as u64,
                        );
                    }
                    let ctx = txns.get(&txn_id).ok_or_else(|| {
                        Error::TransactionError(format!("Unknown transaction ID {}", txn_id))
                    })?;
                    if ctx.state != TxnState::Active {
                        return Err(Error::TransactionError(format!(
                            "Transaction {} is not active",
                            txn_id
                        )));
                    }
                    (ctx.isolation, ctx.read_ts, ctx.last_lsn)
                };

                let latest_xmin = versions
                    .get(&skey)
                    .and_then(|chain| chain.last())
                    .map(|latest| latest.xmin)
                    .filter(|&xmin| xmin != txn_id);
                if let Some(xmin) = latest_xmin
                    && let Some(writer) = self.txn_shard(xmin).lock().get(&xmin)
                {
                    match writer.state {
                        TxnState::Active | TxnState::Committing => {
                            return Err(Error::WriteConflict(format!(
                                "Key modified by active/committing transaction {}",
                                xmin
                            )));
                        }
                        TxnState::Aborted if writer.in_rollback => {
                            return Err(Error::WriteConflict(format!(
                                "Key modified by rolling-back transaction {}",
                                xmin
                            )));
                        }
                        TxnState::Committed { commit_ts }
                            if isolation != IsolationLevel::ReadCommitted
                                && commit_ts > read_ts =>
                        {
                            return Err(Error::WriteConflict(format!(
                                "First-committer-wins conflict with transaction {}",
                                xmin
                            )));
                        }
                        _ => {}
                    }
                }

                // Register uncommitted version in MVCC chain BEFORE mutating B-Tree
                // so concurrent scans never interpret this in-flight key as an old committed baseline.
                let chain = versions.entry(skey.clone()).or_default();
                if let Some(prev) = chain.last_mut()
                    && prev.xmax.is_none()
                {
                    if prev.xmin == txn_id {
                        prev.value = new_value.map(|v| v.to_vec());
                    } else {
                        prev.xmax = Some(txn_id);
                        chain.push(VersionedValue {
                            xmin: txn_id,
                            xmax: None,
                            value: new_value.map(|v| v.to_vec()),
                        });
                    }
                } else {
                    chain.push(VersionedValue {
                        xmin: txn_id,
                        xmax: None,
                        value: new_value.map(|v| v.to_vec()),
                    });
                }
                versions.index_tree_key(Self::tree_scope_prefix(tree), key);

                lsn
            };

            // PHASE 2: B+Tree mutation executed WITHOUT holding mvcc or txn locks
            let btree_started = profiling.then(std::time::Instant::now);
            let old_btree_val = match new_value {
                Some(val) => tree.insert_or_replace_logged(txn_id, &mut last_lsn, key, val)?,
                None => {
                    let old = tree.get(key)?;
                    let _ = tree.delete_logged(txn_id, &mut last_lsn, key)?;
                    old
                }
            };
            if let Some(started) = btree_started {
                mitrdb_observe::record_profile_duration(
                    mitrdb_observe::ProfilePhase::BtreeMutation,
                    started.elapsed().as_nanos().min(u64::MAX as u128) as u64,
                );
            }

            // PHASE 3: Attach synthetic baseline only if pre-existing disk record had no prior MVCC chain
            let version_chain_started = profiling.then(std::time::Instant::now);
            if let Some(ref baseline) = old_btree_val
                && let Some(chain) = versions.get_mut(&skey)
                // Only inject baseline if the chain only contains our in-flight version from Phase 1
                && chain.len() == 1
                && chain[0].xmin == txn_id
            {
                chain.insert(
                    0,
                    VersionedValue {
                        xmin: 0,
                        xmax: Some(txn_id),
                        value: Some(baseline.clone()),
                    },
                );
            }
            drop(versions);
            if let Some(started) = version_chain_started {
                mitrdb_observe::record_profile_duration(
                    mitrdb_observe::ProfilePhase::VersionChainMutation,
                    started.elapsed().as_nanos().min(u64::MAX as u128) as u64,
                );
            }

            let old_for_caller = old_btree_val.clone();
            {
                let mut txns = self.txn_shard(txn_id).lock();
                let ctx = txns.get_mut(&txn_id).unwrap();
                ctx.last_lsn = last_lsn;
                ctx.write_set.push(UndoAction::BTreeKey {
                    tree: tree.clone(),
                    key: key.to_vec(),
                    old_value: old_btree_val,
                });
            }

            Ok(old_for_caller)
        })();

        if res.is_err() && !skip_lock {
            if let Some(d) = lock_delta_opt {
                self.lock_manager.rollback_delta(txn_id, d);
            } else {
                let idx = lock_shard_idx(&skey);
                let mut sh = self.lock_manager.point_shards[idx].lock();
                if sh.locks.get(skey.as_slice()) == Some(&txn_id) {
                    sh.locks.remove(skey.as_slice());
                }
            }
        }
        res
    }
    #[allow(clippy::collapsible_if)]
    pub fn commit(&self, txn_id: TxnId) -> Result<u64> {
        self.commit_with_durability(txn_id, false)
    }

    pub fn commit_async(&self, txn_id: TxnId) -> Result<u64> {
        self.commit_with_durability(txn_id, true)
    }

    fn commit_with_durability(&self, txn_id: TxnId, is_async: bool) -> Result<u64> {
        let profiling = mitrdb_observe::profiling_enabled();
        let commit_started = profiling.then(std::time::Instant::now);
        // Fast path: ReadCommitted / Snapshot ko Serializable validation nahi chahiye,
        // isliye sirf apna txn shard lock karo. lock_all_txn_shards() har commit pe
        // 64 lock pakadta tha, wahi serialize karta tha.
        {
            let peek_iso = {
                let g = self.txn_shard(txn_id).lock();
                let c = g.get(&txn_id).ok_or_else(|| {
                    Error::TransactionError(format!("Unknown transaction ID {}", txn_id))
                })?;
                c.isolation
            };
            if peek_iso != IsolationLevel::Serializable {
                let txn_lock_started = std::time::Instant::now();
                let hold_started = std::time::Instant::now();
                let (has_writes, last_lsn) = {
                    let mut g = self.txn_shard(txn_id).lock();
                    GLOBAL_METRICS.record_txn_mutex_wait_ns(
                        txn_lock_started.elapsed().as_nanos().min(u64::MAX as u128) as u64,
                    );
                    let ctx = g.get_mut(&txn_id).ok_or_else(|| {
                        Error::TransactionError(format!("Unknown transaction ID {}", txn_id))
                    })?;
                    if ctx.state != TxnState::Active {
                        return Err(Error::TransactionError(format!(
                            "Cannot commit non-active transaction {}",
                            txn_id
                        )));
                    }
                    let hw = !ctx.write_set.is_empty();
                    let llsn = ctx.last_lsn;
                    ctx.state = TxnState::Committing;
                    GLOBAL_METRICS.record_txn_commit_lock_hold_ns(
                        hold_started.elapsed().as_nanos().min(u64::MAX as u128) as u64,
                    );
                    (hw, llsn)
                };
                let commit_lsn = if let Some(ref wal) = self.wal {
                    let lsn = match wal.append_record(LogRecord::new_commit(0, txn_id, last_lsn)) {
                        Ok(l) => l,
                        Err(err) => {
                            #[allow(clippy::collapsible_if)]
                            if let Some(ctx) = self.txn_shard(txn_id).lock().get_mut(&txn_id) {
                                if ctx.state == TxnState::Committing && !ctx.commit_poisoned {
                                    ctx.state = TxnState::Active;
                                }
                            }
                            return Err(err);
                        }
                    };
                    let mut flush_res = if has_writes {
                        if is_async {
                            wal.flush_up_to_written(lsn)
                        } else {
                            wal.flush_up_to(lsn)
                        }
                    } else {
                        Ok(())
                    };
                    if flush_res.is_err() {
                        for attempt in 0..5u32 {
                            std::thread::sleep(std::time::Duration::from_millis(10u64 << attempt));
                            flush_res = if is_async {
                                wal.flush_up_to_written(lsn)
                            } else {
                                wal.flush_up_to(lsn)
                            };
                            if flush_res.is_ok() {
                                break;
                            }
                        }
                    }
                    if let Err(err) = flush_res {
                        let durable_lsn = if is_async {
                            wal.written_lsn()
                        } else {
                            wal.flushed_lsn()
                        };
                        if durable_lsn < lsn {
                            if let Some(ctx) = self.txn_shard(txn_id).lock().get_mut(&txn_id) {
                                ctx.commit_poisoned = true;
                                ctx.poisoned_commit_lsn = Some(lsn);
                                self.poisoned_commits.fetch_add(1, Ordering::SeqCst);
                            }
                            return Err(Error::TransactionError(format!(
                                "Transaction {} commit is poisoned after WAL flush failure; restart/crash recovery required to resolve in-doubt state: {}",
                                txn_id, err
                            )));
                        }
                    }
                    Some(lsn)
                } else {
                    None
                };
                return self.finish_commit(txn_id, commit_lsn, commit_started);
            }
        }
        let needs_mvcc = {
            let peek = self.txn_shard(txn_id).lock();
            let ctx = peek.get(&txn_id).ok_or_else(|| {
                Error::TransactionError(format!("Unknown transaction ID {}", txn_id))
            })?;
            ctx.isolation == IsolationLevel::Serializable && !ctx.write_set.is_empty()
        };
        let shards = if needs_mvcc {
            Some(self.lock_all_mvcc_shards())
        } else {
            None
        };
        let txn_lock_started = std::time::Instant::now();
        let mut txns = self.lock_all_txn_shards();
        GLOBAL_METRICS.record_txn_mutex_wait_ns(
            txn_lock_started.elapsed().as_nanos().min(u64::MAX as u128) as u64,
        );
        let txn_lock_hold_started = std::time::Instant::now();

        let (isolation, read_ts, has_writes, last_lsn) = {
            let ctx = txns.get(&txn_id).ok_or_else(|| {
                Error::TransactionError(format!("Unknown transaction ID {}", txn_id))
            })?;
            if ctx.state != TxnState::Active {
                return Err(Error::TransactionError(format!(
                    "Cannot commit non-active transaction {}",
                    txn_id
                )));
            }
            (
                ctx.isolation,
                ctx.read_ts,
                !ctx.write_set.is_empty(),
                ctx.last_lsn,
            )
        };

        if isolation == IsolationLevel::Serializable && has_writes {
            let shards_vec;
            let shards = if let Some(s) = shards.as_ref() {
                s
            } else {
                shards_vec = self.lock_all_mvcc_shards();
                &shards_vec
            };
            let (read_keys, read_ranges) = {
                let ctx = txns.get(&txn_id).ok_or_else(|| {
                    Error::TransactionError(format!("Unknown transaction ID {}", txn_id))
                })?;
                (ctx.read_keys.clone(), ctx.read_ranges.clone())
            };
            for skey in &read_keys {
                if let Some(chain) = shards[lock_shard_idx(skey)].get(skey)
                    && Self::has_concurrent_committed_modification(chain, txn_id, read_ts, &txns)
                {
                    return Err(Error::WriteConflict(format!(
                        "Serializable read-set conflict on transaction {}",
                        txn_id
                    )));
                }
            }
            for (prefix, range) in &read_ranges {
                for raw_key in shards.iter().flat_map(|s| s.keys_in_range(*prefix, range)) {
                    let mut scoped_key = Vec::with_capacity(8 + raw_key.len());
                    scoped_key.extend_from_slice(prefix);
                    scoped_key.extend_from_slice(&raw_key);
                    if let Some(chain) = shards[lock_shard_idx(&scoped_key)].get(&scoped_key)
                        && Self::has_concurrent_committed_modification(
                            chain, txn_id, read_ts, &txns,
                        )
                    {
                        return Err(Error::WriteConflict(format!(
                            "Serializable predicate-range conflict on transaction {}",
                            txn_id
                        )));
                    }
                }
            }
        }
        drop(shards);

        let ctx = txns.get_mut(&txn_id).expect("transaction validated above");
        ctx.state = TxnState::Committing;
        GLOBAL_METRICS.record_txn_commit_lock_hold_ns(
            txn_lock_hold_started
                .elapsed()
                .as_nanos()
                .min(u64::MAX as u128) as u64,
        );
        drop(txns);

        let commit_lsn = if let Some(ref wal) = self.wal {
            let lsn = match wal.append_record(LogRecord::new_commit(0, txn_id, last_lsn)) {
                Ok(lsn) => lsn,
                Err(err) => {
                    #[allow(clippy::collapsible_if)]
                    if let Some(ctx) = self.txn_shard(txn_id).lock().get_mut(&txn_id) {
                        if ctx.state == TxnState::Committing && !ctx.commit_poisoned {
                            ctx.state = TxnState::Active;
                        }
                    }
                    return Err(err);
                }
            };
            // Read-only txn ke paas durable karne ko kuch nahi: commit record buffer mein jata hai, fsync skip.
            let mut flush_res = if has_writes {
                if is_async {
                    wal.flush_up_to_written(lsn)
                } else {
                    wal.flush_up_to(lsn)
                }
            } else {
                Ok(())
            };
            // Error branch only: WAL flush error sticky nahi hai aur pending bytes bache rehte hain,
            // to bounded retry transient I/O failure ko poison hone se pehle resolve kar deta hai.
            if flush_res.is_err() {
                for attempt in 0..5u32 {
                    std::thread::sleep(std::time::Duration::from_millis(10u64 << attempt));
                    flush_res = if is_async {
                        wal.flush_up_to_written(lsn)
                    } else {
                        wal.flush_up_to(lsn)
                    };
                    if flush_res.is_ok() {
                        break;
                    }
                }
            }
            if let Err(err) = flush_res {
                let durable_lsn = if is_async {
                    wal.written_lsn()
                } else {
                    wal.flushed_lsn()
                };
                if durable_lsn < lsn {
                    if let Some(ctx) = self.txn_shard(txn_id).lock().get_mut(&txn_id) {
                        ctx.commit_poisoned = true;
                        ctx.poisoned_commit_lsn = Some(lsn);
                        self.poisoned_commits.fetch_add(1, Ordering::SeqCst);
                    }
                    return Err(Error::TransactionError(format!(
                        "Transaction {} commit is poisoned after WAL flush failure; restart/crash recovery required to resolve in-doubt state: {}",
                        txn_id, err
                    )));
                }
            }
            Some(lsn)
        } else {
            None
        };

        self.finish_commit(txn_id, commit_lsn, commit_started)
    }

    /// Poisoned commit (WAL flush kept failing) ko aage badhane ka raasta: commit record dobara
    /// flush karo, durable ho jaye to commit pura karo (commit_ts, locks release).
    /// Abort kabhi nahi: record durable ho sakta hai (doosre txn ka flush use likh deta hai).
    #[allow(clippy::collapsible_if)]
    pub fn resolve_poisoned_commit(&self, txn_id: TxnId) -> Result<u64> {
        let lsn = {
            let txns = self.txn_shard(txn_id).lock();
            let ctx = txns.get(&txn_id).ok_or_else(|| {
                Error::TransactionError(format!("Unknown transaction ID {}", txn_id))
            })?;
            if ctx.state != TxnState::Committing || !ctx.commit_poisoned {
                return Err(Error::TransactionError(format!(
                    "Transaction {} has no poisoned commit to resolve",
                    txn_id
                )));
            }
            ctx.poisoned_commit_lsn.ok_or_else(|| {
                Error::TransactionError(format!(
                    "Transaction {} has no recorded commit LSN",
                    txn_id
                ))
            })?
        };
        let wal = self
            .wal
            .as_ref()
            .ok_or_else(|| Error::TransactionError("no WAL attached".to_string()))?;
        if let Err(err) = wal.flush_up_to(lsn) {
            if wal.flushed_lsn() < lsn {
                return Err(Error::TransactionError(format!(
                    "Transaction {} commit is still poisoned: {}",
                    txn_id, err
                )));
            }
        }
        self.finish_commit(txn_id, Some(lsn), None)
    }

    /// Bulk statement ke beech WAL arena `limit_bytes` se bada ho to abhi flush karo. Uncommitted records
    /// flush karna safe hai (recovery loser txn ko undo karta hai); memory N se independent rehti hai.
    pub fn relieve_wal_pressure(&self, limit_bytes: usize) -> Result<()> {
        if let Some(ref wal) = self.wal
            && wal.pending_bytes_len() > limit_bytes
        {
            let last = wal.next_lsn().saturating_sub(1);
            if last > 0 {
                wal.flush_up_to(last)?;
            }
        }
        Ok(())
    }

    pub fn poisoned_commit_count(&self) -> usize {
        self.poisoned_commits.load(Ordering::Relaxed)
    }

    /// Sweep: har poisoned commit par resolve_poisoned_commit ek baar try karta hai.
    /// Flush `txns` lock ke bahar hota hai. Kitne resolve hue wo count lautata hai.
    pub fn resolve_poisoned_commits(&self) -> usize {
        if self.poisoned_commits.load(Ordering::Relaxed) == 0 {
            return 0;
        }
        let ids: Vec<TxnId> = {
            let txns = self.lock_all_txn_shards();
            txns.iter()
                .filter(|(_, c)| c.state == TxnState::Committing && c.commit_poisoned)
                .map(|(id, _)| *id)
                .collect()
        };
        let mut done = 0;
        for id in ids {
            if self.resolve_poisoned_commit(id).is_ok() {
                done += 1;
            }
        }
        done
    }

    fn finish_commit(
        &self,
        txn_id: TxnId,
        commit_lsn: Option<Lsn>,
        commit_started: Option<std::time::Instant>,
    ) -> Result<u64> {
        let txn_lock_started = std::time::Instant::now();
        let mut txns = self.txn_shard(txn_id).lock();
        GLOBAL_METRICS.record_txn_mutex_wait_ns(
            txn_lock_started.elapsed().as_nanos().min(u64::MAX as u128) as u64,
        );
        let ctx = txns.get_mut(&txn_id).ok_or_else(|| {
            Error::TransactionError(format!("Transaction {} disappeared during commit", txn_id))
        })?;
        if let TxnState::Committed { commit_ts } = ctx.state {
            // already completed (e.g. concurrent resolve_poisoned_commit)
            return Ok(commit_ts);
        }
        if let Some(lsn) = commit_lsn {
            ctx.last_lsn = lsn;
        }
        let commit_ts = self.oracle_ts.fetch_add(1, Ordering::SeqCst) + 1;
        ctx.state = TxnState::Committed { commit_ts };
        ctx.commit_ts = Some(commit_ts);
        if ctx.commit_poisoned {
            self.poisoned_commits.fetch_sub(1, Ordering::SeqCst);
        }
        ctx.commit_poisoned = false;
        ctx.poisoned_commit_lsn = None;
        ctx.write_set.clear();
        ctx.read_keys.clear();
        ctx.read_ranges.clear();
        drop(txns);

        let free_res = if let Some(ref bpm) = self.bpm {
            bpm.finalize_free_pages(txn_id)
        } else if let Some(ref wal) = self.wal {
            wal.notify_txn_finalized(txn_id)
        } else {
            Ok(())
        };
        self.lock_manager.release_all(txn_id);
        free_res?;
        if let Some(started) = commit_started {
            mitrdb_observe::record_profile_duration(
                mitrdb_observe::ProfilePhase::TxnCommit,
                started.elapsed().as_nanos().min(u64::MAX as u128) as u64,
            );
        }
        Ok(commit_ts)
    }

    /// SAVEPOINT: remember the current write position under `name`.
    pub fn savepoint(&self, txn_id: TxnId, name: &str) -> Result<()> {
        let mark = self.write_mark(txn_id)?;
        let mut txns = self.txn_shard(txn_id).lock();
        let ctx = txns
            .get_mut(&txn_id)
            .ok_or_else(|| Error::TransactionError(format!("Unknown transaction ID {}", txn_id)))?;
        ctx.savepoints.retain(|(n, _)| n != name);
        ctx.savepoints.push((name.to_string(), mark));
        Ok(())
    }

    /// RELEASE: forget `name` and every savepoint made after it (writes stay).
    pub fn release_savepoint(&self, txn_id: TxnId, name: &str) -> Result<()> {
        let mut txns = self.txn_shard(txn_id).lock();
        let ctx = txns
            .get_mut(&txn_id)
            .ok_or_else(|| Error::TransactionError(format!("Unknown transaction ID {}", txn_id)))?;
        let pos = ctx
            .savepoints
            .iter()
            .rposition(|(n, _)| n == name)
            .ok_or_else(|| Error::TransactionError(format!("no such savepoint: {}", name)))?;
        ctx.savepoints.truncate(pos);
        Ok(())
    }

    /// ROLLBACK TO: undo writes made after `name`; `name` stays, later savepoints go.
    /// An Err that is not "no such savepoint" means the caller must abort the txn.
    pub fn rollback_to_savepoint(&self, txn_id: TxnId, name: &str) -> Result<()> {
        let mark = {
            let mut txns = self.txn_shard(txn_id).lock();
            let ctx = txns.get_mut(&txn_id).ok_or_else(|| {
                Error::TransactionError(format!("Unknown transaction ID {}", txn_id))
            })?;
            let pos = ctx
                .savepoints
                .iter()
                .rposition(|(n, _)| n == name)
                .ok_or_else(|| Error::TransactionError(format!("no such savepoint: {}", name)))?;
            ctx.savepoints.truncate(pos + 1);
            ctx.savepoints[pos].1
        };
        self.rollback_to_mark(txn_id, mark)
    }

    /// Number of undo entries so far; used as a statement-rollback mark.
    pub fn write_mark(&self, txn_id: TxnId) -> Result<usize> {
        let txns = self.txn_shard(txn_id).lock();
        let ctx = txns
            .get(&txn_id)
            .ok_or_else(|| Error::TransactionError(format!("Unknown transaction ID {}", txn_id)))?;
        Ok(ctx.write_set.len())
    }

    /// Statement-level rollback: undo only writes made after `mark`; txn stays Active.
    /// Caller must abort the whole txn if this returns Err.
    pub fn rollback_to_mark(&self, txn_id: TxnId, mark: usize) -> Result<()> {
        let (mut last_lsn, earlier) = {
            let txns = self.lock_all_txn_shards();
            let ctx = txns.get(&txn_id).ok_or_else(|| {
                Error::TransactionError(format!("Unknown transaction ID {}", txn_id))
            })?;
            if ctx.state != TxnState::Active || ctx.rollback_poisoned || ctx.commit_poisoned {
                return Err(Error::TransactionError(format!(
                    "Transaction {} cannot roll back a statement in its current state",
                    txn_id
                )));
            }
            let earlier: HashSet<Vec<u8>> = ctx
                .write_set
                .iter()
                .take(mark)
                .filter_map(|a| match a {
                    UndoAction::BTreeKey { tree, key, .. } => Some(Self::scoped_key(tree, key)),
                    _ => None,
                })
                .collect();
            (ctx.last_lsn, earlier)
        };

        let mut undone = false;
        loop {
            let next_action = {
                let txns = self.lock_all_txn_shards();
                txns.get(&txn_id).and_then(|ctx| {
                    if ctx.write_set.len() > mark {
                        ctx.write_set.last().cloned()
                    } else {
                        None
                    }
                })
            };
            let Some(action) = next_action else {
                break;
            };
            match action {
                UndoAction::PageSlice { .. } => {
                    return Err(Error::TransactionError(
                        "statement rollback does not support page-slice undo".to_string(),
                    ));
                }
                UndoAction::OverflowPages { pages } => {
                    if let Some(ref bpm) = self.bpm {
                        let list = pages.lock().unwrap_or_else(|e| e.into_inner()).clone();
                        let _ = mitrdb_storage::free_blob_pages(bpm, txn_id, &list);
                        let _ = bpm.finalize_free_pages(txn_id);
                    }
                    undone = true;
                }
                UndoAction::OverflowChain { head_page_id } => {
                    if let Some(ref bpm) = self.bpm {
                        let _ = stage_free_overflow_chain(bpm, txn_id, head_page_id);
                        let _ = bpm.finalize_free_pages(txn_id);
                    }
                    undone = true;
                }
                UndoAction::BTreeKey {
                    tree,
                    key,
                    old_value,
                } => {
                    let lsn_before = last_lsn;
                    let undo_res = match &old_value {
                        Some(val) => tree
                            .insert_or_replace_logged(txn_id, &mut last_lsn, &key, val)
                            .map(|_| ()),
                        None => tree.delete_logged(txn_id, &mut last_lsn, &key).map(|_| ()),
                    };
                    if let Err(e) = undo_res {
                        let mut txns = self.txn_shard(txn_id).lock();
                        if let Some(ctx) = txns.get_mut(&txn_id) {
                            ctx.last_lsn = last_lsn;
                            if last_lsn != lsn_before || self.wal.is_none() {
                                ctx.rollback_poisoned = true;
                            }
                        }
                        return Err(e);
                    }
                    let skey = Self::scoped_key(&tree, &key);
                    {
                        let mut versions = self.mvcc_shard(&skey).lock();
                        if let Some(chain) = versions.get_mut(&skey) {
                            if earlier.contains(&skey) {
                                if let Some(last) = chain.last_mut()
                                    && last.xmin == txn_id
                                {
                                    last.value = old_value.clone();
                                }
                            } else {
                                chain.retain(|v| v.xmin != txn_id);
                                for v in chain.iter_mut() {
                                    if v.xmax == Some(txn_id) {
                                        v.xmax = None;
                                    }
                                }
                            }
                        }
                    }
                    undone = true;
                }
            }
            {
                let mut txns = self.lock_all_txn_shards();
                if let Some(ctx) = txns.get_mut(&txn_id) {
                    ctx.last_lsn = last_lsn;
                    ctx.write_set.pop();
                }
            }
        }

        if undone {
            for s in self.mvcc_shards.iter() {
                let mut versions = s.lock();
                versions.retain(|_, chain| !chain.is_empty());
                versions.rebuild_tree_index();
            }
            self.chain_epoch.fetch_add(1, Ordering::SeqCst);
        }
        Ok(())
    }

    pub fn abort(&self, txn_id: TxnId) -> Result<()> {
        let mut last_lsn = {
            let mut txns = self.txn_shard(txn_id).lock();
            let ctx = txns.get_mut(&txn_id).ok_or_else(|| {
                Error::TransactionError(format!("Unknown transaction ID {}", txn_id))
            })?;
            if ctx.rollback_poisoned {
                return Err(Error::TransactionError(format!(
                    "Transaction {} rollback is poisoned after partial undo failure; crash recovery required",
                    txn_id
                )));
            }
            match ctx.state {
                TxnState::Active => {
                    ctx.state = TxnState::Aborted;
                    ctx.in_rollback = true;
                }
                TxnState::Aborted if ctx.in_rollback => {}
                _ => {
                    return Err(Error::TransactionError(format!(
                        "Cannot abort non-active transaction {}",
                        txn_id
                    )));
                }
            }
            ctx.last_lsn
        };

        loop {
            let next_action = {
                let txns = self.txn_shard(txn_id).lock();
                txns.get(&txn_id)
                    .and_then(|ctx| ctx.write_set.last().cloned())
            };
            let Some(action) = next_action else {
                break;
            };

            match action {
                UndoAction::PageSlice {
                    page_id,
                    offset,
                    old_data,
                    prev_lsn,
                    ..
                } => {
                    let _op_guard = self.bpm.as_ref().map(|b| b.acquire_op_shared());
                    if let Some(ref bpm) = self.bpm {
                        bpm.unmark_page_free(page_id);
                        let _ = bpm.fetch_page(page_id)?;
                    }
                    let clr_lsn = if let Some(ref wal) = self.wal {
                        match wal.append_record(LogRecord::new_clr(
                            0,
                            txn_id,
                            last_lsn,
                            page_id,
                            offset,
                            prev_lsn,
                            old_data.clone(),
                        )) {
                            Ok(lsn) => {
                                last_lsn = lsn;
                                lsn
                            }
                            Err(e) => {
                                if let Some(ref bpm) = self.bpm {
                                    let _ = bpm.unpin_page(page_id, false);
                                }
                                return Err(e);
                            }
                        }
                    } else {
                        INVALID_LSN
                    };

                    if let Some(ref bpm) = self.bpm {
                        let off = offset as usize;
                        let len = old_data.len();
                        let update_res = bpm.update_page_data(page_id, |page| {
                            page.data[off..off + len].copy_from_slice(&old_data);
                            if clr_lsn != INVALID_LSN && clr_lsn > page.page_lsn() {
                                page.set_page_lsn(clr_lsn);
                            } else {
                                page.update_checksum();
                            }
                            Ok(())
                        });
                        let _ = bpm.unpin_page(page_id, update_res.is_ok());
                        drop(_op_guard);
                        if let Err(e) = update_res {
                            let mut txns = self.txn_shard(txn_id).lock();
                            if let Some(ctx) = txns.get_mut(&txn_id) {
                                ctx.last_lsn = last_lsn;
                                if clr_lsn != INVALID_LSN {
                                    ctx.rollback_poisoned = true;
                                }
                            }
                            return Err(e);
                        }
                    } else {
                        drop(_op_guard);
                    }
                }
                UndoAction::OverflowPages { pages } => {
                    if let Some(ref bpm) = self.bpm {
                        let list = pages.lock().unwrap_or_else(|e| e.into_inner()).clone();
                        let _ = mitrdb_storage::free_blob_pages(bpm, txn_id, &list);
                    }
                }
                UndoAction::OverflowChain { head_page_id } => {
                    if let Some(ref bpm) = self.bpm {
                        let _ = stage_free_overflow_chain(bpm, txn_id, head_page_id);
                    }
                }
                UndoAction::BTreeKey {
                    tree,
                    key,
                    old_value,
                } => {
                    let lsn_before = last_lsn;
                    let undo_res = match old_value {
                        Some(val) => tree
                            .insert_or_replace_logged(txn_id, &mut last_lsn, &key, &val)
                            .map(|_| ()),
                        None => tree.delete_logged(txn_id, &mut last_lsn, &key).map(|_| ()),
                    };
                    if let Err(e) = undo_res {
                        let mut txns = self.txn_shard(txn_id).lock();
                        if let Some(ctx) = txns.get_mut(&txn_id) {
                            ctx.last_lsn = last_lsn;
                            if last_lsn != lsn_before || self.wal.is_none() {
                                ctx.rollback_poisoned = true;
                            }
                        }
                        return Err(e);
                    }
                }
            }

            {
                let mut txns = self.txn_shard(txn_id).lock();
                if let Some(ctx) = txns.get_mut(&txn_id) {
                    ctx.last_lsn = last_lsn;
                    ctx.write_set.pop();
                }
            }
        }

        if let Some(ref wal) = self.wal {
            let already_logged = {
                let txns = self.txn_shard(txn_id).lock();
                txns.get(&txn_id).and_then(|ctx| ctx.abort_lsn_logged)
            };
            let abort_lsn = match already_logged {
                Some(lsn) => lsn,
                None => {
                    let lsn = wal.append_record(LogRecord::new_abort(0, txn_id, last_lsn))?;
                    let mut txns = self.lock_all_txn_shards();
                    if let Some(ctx) = txns.get_mut(&txn_id) {
                        ctx.last_lsn = lsn;
                        ctx.abort_lsn_logged = Some(lsn);
                    }
                    lsn
                }
            };
            wal.flush_up_to(abort_lsn)?;
        }

        {
            let mut shards = self.lock_all_mvcc_shards();
            let mut txns = self.lock_all_txn_shards();
            for versions in shards.iter_mut() {
                for chain in versions.values_mut() {
                    chain.retain(|v| v.xmin != txn_id);
                    for v in chain.iter_mut() {
                        if v.xmax == Some(txn_id) {
                            v.xmax = None;
                        }
                    }
                }
                versions.retain(|_, chain| !chain.is_empty());
                versions.rebuild_tree_index();
            }
            self.chain_epoch.fetch_add(1, Ordering::SeqCst);

            if let Some(ctx) = txns.get_mut(&txn_id) {
                ctx.read_keys.clear();
                ctx.read_ranges.clear();
                ctx.write_set.clear();
                ctx.in_rollback = false;
            }
        }

        let free_res = if let Some(ref bpm) = self.bpm {
            bpm.finalize_free_pages(txn_id)
        } else if let Some(ref wal) = self.wal {
            wal.notify_txn_finalized(txn_id)
        } else {
            Ok(())
        };
        self.lock_manager.release_all(txn_id);
        free_res?;
        Ok(())
    }
}

impl Default for TxnManager {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(test)]
mod mvcc_tree_index_tests {
    use super::*;

    fn scoped(prefix: [u8; 8], key: &[u8]) -> Vec<u8> {
        let mut out = prefix.to_vec();
        out.extend_from_slice(key);
        out
    }

    fn version(xmin: TxnId, value: u8) -> Vec<VersionedValue> {
        vec![VersionedValue {
            xmin,
            xmax: None,
            value: Some(vec![value]),
        }]
    }

    #[test]
    fn tree_index_scopes_keys_and_applies_inclusive_range_bounds() {
        let tree_a = 1u64.to_le_bytes();
        let tree_b = 2u64.to_le_bytes();
        let mut store = MvccVersionStore::default();
        store.versions.insert(scoped(tree_a, b"a"), version(1, 1));
        store.versions.insert(scoped(tree_a, b"b"), version(2, 2));
        store.versions.insert(scoped(tree_a, b"c"), version(3, 3));
        store.versions.insert(scoped(tree_b, b"b"), version(4, 4));
        store.rebuild_tree_index();

        assert_eq!(
            store.keys_in_range(tree_a, &KeyRange::inclusive(b"b".to_vec(), b"c".to_vec())),
            vec![b"b".to_vec(), b"c".to_vec()]
        );
        assert_eq!(
            store.keys_in_range(tree_b, &KeyRange::full()),
            vec![b"b".to_vec()]
        );
        assert!(
            store
                .keys_in_range(tree_a, &KeyRange::exclusive(b"b".to_vec(), b"b".to_vec()))
                .is_empty()
        );
    }

    #[test]
    fn rebuilding_tree_index_drops_empty_mvcc_chains() {
        let tree = 7u64.to_le_bytes();
        let mut store = MvccVersionStore::default();
        store
            .versions
            .insert(scoped(tree, b"visible"), version(1, 1));
        store.versions.insert(scoped(tree, b"empty"), Vec::new());
        store.rebuild_tree_index();

        assert_eq!(
            store.keys_in_range(tree, &KeyRange::full()),
            vec![b"visible".to_vec()]
        );
    }

    #[test]
    fn put_batch_single_leaf_insert_duplicate_and_rollback() {
        let temp_dir = std::env::temp_dir().join(format!(
            "mitrdb_batch_txn_{}",
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let _ = std::fs::create_dir_all(&temp_dir);
        let dm = Arc::new(
            mitrdb_storage::DiskManager::open_or_create(temp_dir.join("test.db")).unwrap(),
        );
        let wm = Arc::new(WalManager::open_or_create(temp_dir.join("test.wal")).unwrap());
        let bpm = Arc::new(BufferPoolManager::new(dm, 64));
        let tree = Arc::new(BPlusTree::create(bpm.clone(), Some(wm.clone()), 256).unwrap());
        let mgr = TxnManager::with_storage(wm.clone(), bpm.clone());
        let kvs: Vec<(Vec<u8>, Vec<u8>)> = (0..100)
            .map(|i| {
                (
                    format!("b{:05}", i).into_bytes(),
                    format!("v{}", i).into_bytes(),
                )
            })
            .collect();
        let txn1 = mgr.begin().unwrap();
        let n = mgr.put_batch_pre_locked(txn1, &tree, &kvs).unwrap();
        assert_eq!(n, 100);
        mgr.commit(txn1).unwrap();
        for (k, v) in &kvs {
            assert_eq!(tree.get(k).unwrap(), Some(v.clone()));
        }
        let txn2 = mgr.begin().unwrap();
        let dup = mgr.put_batch_pre_locked(txn2, &tree, &kvs);
        assert!(dup.is_err(), "duplicate batch must Err, got {:?}", dup);
        mgr.abort(txn2).unwrap();
        for (k, v) in &kvs {
            assert_eq!(tree.get(k).unwrap(), Some(v.clone()));
        }
        let kvs2: Vec<(Vec<u8>, Vec<u8>)> = (100..200)
            .map(|i| {
                (
                    format!("b{:05}", i).into_bytes(),
                    format!("v{}", i).into_bytes(),
                )
            })
            .collect();
        let txn3 = mgr.begin().unwrap();
        let n3 = mgr.put_batch_pre_locked(txn3, &tree, &kvs2).unwrap();
        assert_eq!(n3, 100);
        mgr.abort(txn3).unwrap();
        for (k, _) in &kvs2 {
            assert_eq!(
                tree.get(k).unwrap(),
                None,
                "aborted batch must not be visible"
            );
        }
        for (k, v) in &kvs {
            assert_eq!(tree.get(k).unwrap(), Some(v.clone()));
        }
        let _ = std::fs::remove_dir_all(&temp_dir);
    }

    #[test]
    fn put_batch_multi_leaf_fallback() {
        let temp_dir = std::env::temp_dir().join(format!(
            "mitrdb_batch_multi_{}",
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let _ = std::fs::create_dir_all(&temp_dir);
        let dm = Arc::new(
            mitrdb_storage::DiskManager::open_or_create(temp_dir.join("test.db")).unwrap(),
        );
        let wm = Arc::new(WalManager::open_or_create(temp_dir.join("test.wal")).unwrap());
        let bpm = Arc::new(BufferPoolManager::new(dm, 64));
        let tree = Arc::new(BPlusTree::create(bpm.clone(), Some(wm.clone()), 16).unwrap());
        let mgr = TxnManager::with_storage(wm.clone(), bpm.clone());
        let base: Vec<(Vec<u8>, Vec<u8>)> = (0..100)
            .map(|i| (format!("k{:05}", i).into_bytes(), b"base".to_vec()))
            .collect();
        let txn0 = mgr.begin().unwrap();
        for (k, v) in &base {
            let old = mgr.put_pre_locked(txn0, &tree, k, v).unwrap();
            assert!(old.is_none());
        }
        mgr.commit(txn0).unwrap();
        let spread: Vec<(Vec<u8>, Vec<u8>)> = vec![
            (b"a00000".to_vec(), b"n1".to_vec()),
            (b"m00000".to_vec(), b"n2".to_vec()),
            (b"z00000".to_vec(), b"n3".to_vec()),
        ];
        let txn1 = mgr.begin().unwrap();
        let n = mgr.put_batch_pre_locked(txn1, &tree, &spread).unwrap();
        assert_eq!(n, 3);
        mgr.commit(txn1).unwrap();
        for (k, v) in &spread {
            assert_eq!(tree.get(k).unwrap(), Some(v.clone()));
        }
        let _ = std::fs::remove_dir_all(&temp_dir);
    }
}
