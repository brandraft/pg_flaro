//! Table-backed cache entries and sampled LRU/LFU eviction.
//! Table-backed keys live in `Engine::entries` alongside ordinary cache keys,
//! tracked in `Engine::table_keys` so they are never persisted to `cache_store.entries`
//! and can be evicted independently when `pg_flaro.memory_mb` is reached.
use super::{access, cost, Bytes, Engine, Entry};
use std::collections::HashSet;

const EVICTION_SAMPLES: usize = 8;

impl Engine {
    pub fn is_table_backed(&self, key: &[u8]) -> bool {
        self.table_keys.contains_key(key)
    }

    pub fn table_backed_count(&self) -> usize {
        self.table_keys.len()
    }

    /// Insert or update a table-backed key directly in memory (without emitting
    /// a `cache_store` persistence mutation). Automatically evicts cold clean
    /// table-backed keys if needed to stay within `self.limit`.
    pub fn table_upsert(
        &mut self,
        key: Bytes,
        mut entry: Entry,
        mapping_id: i64,
        now: i64,
        dirty_keys: &HashSet<Bytes>,
    ) -> bool {
        self.access_time = now;
        if entry.expires_at_ms.is_some_and(|t| t <= now) {
            self.table_invalidate(&key);
            return true;
        }
        if let Some(cleaned) = entry.value.expire_hash_fields(now) {
            match cleaned {
                Some(value) => entry.value = value,
                None => {
                    self.table_invalidate(&key);
                    return true;
                }
            }
        }
        let old = self.entries.get(&key).map_or(0, |e| cost(&key, e));
        let new_cost = cost(&key, &entry);
        let growth = new_cost.saturating_sub(old);
        if self.used.saturating_sub(old) + new_cost > self.limit {
            if !self.evict_table_backed(growth, now, dirty_keys, Some(&key)) {
                return false;
            }
        }
        let old = self.entries.get(&key).map_or(0, |e| cost(&key, e));
        if self.used.saturating_sub(old) + new_cost > self.limit {
            return false;
        }
        self.used = self.used - old + new_cost;
        self.track_expiry(entry.expires_at_ms);
        self.sync_indices(&key, Some(&entry));
        self.touch_watch(&key);
        self.table_keys.insert(key.clone(), mapping_id);
        self.store_entry(key, entry);
        true
    }

    /// Remove a single table-backed key from memory without emitting a
    /// `cache_store` deletion mutation.
    pub fn table_invalidate(&mut self, key: &[u8]) -> bool {
        self.table_keys.remove(key);
        let Some(old_cost) = self.entries.get(key).map(|e| cost(key, e)) else {
            return false;
        };
        self.sync_indices(key, None);
        self.touch_watch_deletion(key);
        self.entries.remove(key);
        self.used = self.used.saturating_sub(old_cost);
        true
    }

    /// Remove all cached keys belonging to `mapping_id` (used for TRUNCATE,
    /// detach_table, or shmem ring-buffer overflow).
    pub fn table_invalidate_namespace(&mut self, mapping_id: i64) -> usize {
        let keys: Vec<Bytes> = self
            .table_keys
            .iter()
            .filter_map(|(k, &id)| (id == mapping_id).then_some(k.clone()))
            .collect();
        let mut removed = 0;
        for key in keys {
            if self.table_invalidate(&key) {
                removed += 1;
            }
        }
        removed
    }

    /// Sampled LRU/LFU eviction over clean table-backed keys until `bytes_needed`
    /// additional bytes fit under `self.limit`.
    pub fn evict_table_backed(
        &mut self,
        bytes_needed: usize,
        now: i64,
        dirty_keys: &HashSet<Bytes>,
        protect: Option<&[u8]>,
    ) -> bool {
        if self.used + bytes_needed <= self.limit {
            return true;
        }
        // First reclaim any expired entries.
        self.reap(now);
        self.table_keys.retain(|k, _| self.entries.contains_key(k));
        if self.used + bytes_needed <= self.limit {
            return true;
        }
        let mut rng = crate::random::Random::new();
        while self.used + bytes_needed > self.limit {
            let total = self.table_keys.len();
            if total == 0 {
                return false;
            }
            let skip = if total > EVICTION_SAMPLES {
                rng.below(total - EVICTION_SAMPLES + 1)
            } else {
                0
            };
            let mut victim: Option<(Bytes, u64)> = None;
            for key in self.table_keys.keys().skip(skip).take(EVICTION_SAMPLES * 2) {
                if protect.is_some_and(|p| p == key.as_ref()) || dirty_keys.contains(key) {
                    continue;
                }
                let Some(resident) = self.entries.get(key) else {
                    continue;
                };
                let coldness = match self.access_policy {
                    access::Policy::Lru => u64::from(resident.access.get().idle_seconds(now)),
                    access::Policy::Lfu { decay_minutes, .. } => {
                        u64::from(255 - resident.access.get().frequency(now, decay_minutes))
                    }
                };
                if victim.as_ref().is_none_or(|(_, best)| coldness > *best) {
                    victim = Some((key.clone(), coldness));
                }
            }
            // Fallback full scan if the random window only hit dirty/protected keys.
            if victim.is_none() {
                for key in self.table_keys.keys() {
                    if protect.is_some_and(|p| p == key.as_ref()) || dirty_keys.contains(key) {
                        continue;
                    }
                    let Some(resident) = self.entries.get(key) else {
                        continue;
                    };
                    let coldness = match self.access_policy {
                        access::Policy::Lru => u64::from(resident.access.get().idle_seconds(now)),
                        access::Policy::Lfu { decay_minutes, .. } => {
                            u64::from(255 - resident.access.get().frequency(now, decay_minutes))
                        }
                    };
                    if victim.as_ref().is_none_or(|(_, best)| coldness > *best) {
                        victim = Some((key.clone(), coldness));
                    }
                }
            }
            let Some((evict_key, _)) = victim else {
                return false;
            };
            self.table_invalidate(&evict_key);
        }
        true
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::value::Value;

    #[test]
    fn table_upsert_invalidate_and_namespace_flush() {
        let mut engine = Engine::new(64 * 1024);
        let dirty = HashSet::new();
        let entry = Entry {
            value: Value::from(b"{\"name\":\"ada\"}".as_slice()),
            expires_at_ms: None,
        };
        assert!(engine.table_upsert(b"user:1".as_slice().into(), entry.clone(), 1, 1000, &dirty));
        assert!(engine.table_upsert(b"user:2".as_slice().into(), entry.clone(), 1, 1000, &dirty));
        assert!(engine.table_upsert(b"order:9".as_slice().into(), entry, 2, 1000, &dirty));
        assert_eq!(engine.table_backed_count(), 3);
        assert!(engine.get(b"user:1", 1000).is_some());

        assert!(engine.table_invalidate(b"user:1"));
        assert!(engine.get(b"user:1", 1000).is_none());
        assert_eq!(engine.table_backed_count(), 2);

        assert_eq!(engine.table_invalidate_namespace(1), 1);
        assert!(engine.get(b"user:2", 1000).is_none());
        assert!(engine.get(b"order:9", 1000).is_some());
    }

    #[test]
    fn table_eviction_skips_dirty_keys_and_evicts_coldest() {
        // Enough memory for ~2 entries (~340 bytes each).
        let mut engine = Engine::new(900);
        let mut dirty = HashSet::new();
        let payload = vec![b'x'; 64];
        let entry = Entry {
            value: Value::from(payload.as_slice()),
            expires_at_ms: None,
        };
        let k1: Bytes = b"user:1".as_slice().into();
        let k2: Bytes = b"user:2".as_slice().into();
        let k3: Bytes = b"user:3".as_slice().into();

        // k1 inserted at t=1_000 (oldest), marked dirty so it must NOT be evicted.
        assert!(engine.table_upsert(k1.clone(), entry.clone(), 1, 1_000, &dirty));
        dirty.insert(k1.clone());
        // k2 inserted at t=2_000 (clean).
        assert!(engine.table_upsert(k2.clone(), entry.clone(), 1, 2_000, &dirty));
        // k3 inserted at t=5_000 should evict k2 (clean), keeping k1 (dirty) and k3.
        assert!(engine.table_upsert(k3.clone(), entry, 1, 5_000, &dirty));

        assert!(engine.get(b"user:1", 5_000).is_some());
        assert!(engine.get(b"user:2", 5_000).is_none());
        assert!(engine.get(b"user:3", 5_000).is_some());
    }
}
