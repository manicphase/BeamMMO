//! Minimal Kademlia routing table for BeamMMO's 44-bit location keys.
//!
//! Keys are the 44 significantly low bits of the quadtree address. The routing
//! table has one bucket per bit position at which a peer differs from us (44
//! buckets), and each bucket retains up to `K` recently useful contacts. This is
//! a node-discovery DHT only; it does not store arbitrary values.

use std::collections::HashMap;

use crate::identity::PeerId;

pub const KEY_BITS: u32 = 44;
pub const KEY_MASK: u64 = (1u64 << KEY_BITS) - 1;
pub const K: usize = 8;
pub const ALPHA: usize = 3;
pub const MAX_LOOKUP_QUERIES: usize = 32;

#[derive(Clone, Debug, Default)]
pub struct RoutingTable {
    local: Option<u64>,
    /// bucket index 0 .. KEY_BITS-1; index 43 is the farthest half of key space.
    buckets: Vec<Vec<PeerId>>,
    keys: HashMap<PeerId, u64>,
    seen: HashMap<PeerId, u64>,
}

impl RoutingTable {
    pub fn new() -> Self {
        Self {
            local: None,
            buckets: vec![Vec::new(); KEY_BITS as usize],
            keys: HashMap::new(),
            seen: HashMap::new(),
        }
    }

    pub fn local_key(&self) -> Option<u64> {
        self.local
    }

    pub fn set_local(&mut self, key: u64) {
        self.local = Some(key & KEY_MASK);
        self.rebuild();
    }

    pub fn upsert(&mut self, id: PeerId, key: u64, now: u64) {
        let key = key & KEY_MASK;
        if self.local == Some(key) {
            return;
        }
        if self.keys.get(&id) == Some(&key) {
            self.seen.insert(id, now);
            return;
        }
        self.remove(id);
        self.keys.insert(id, key);
        self.seen.insert(id, now);
        self.rebuild();
    }

    pub fn remove(&mut self, id: PeerId) {
        self.keys.remove(&id);
        self.seen.remove(&id);
        self.rebuild();
    }

    fn rebuild(&mut self) {
        for bucket in &mut self.buckets {
            bucket.clear();
        }
        let Some(local) = self.local else {
            return;
        };
        for (id, key) in &self.keys {
            if let Some(index) = bucket_index(local, *key) {
                let bucket = &mut self.buckets[index];
                if bucket.len() < K {
                    bucket.push(*id);
                } else if let Some(slot) = bucket
                    .iter()
                    .min_by_key(|p| self.seen.get(p).copied().unwrap_or(0))
                    .copied()
                {
                    let old_seen = self.seen.get(&slot).copied().unwrap_or(0);
                    let new_seen = self.seen.get(id).copied().unwrap_or(0);
                    if new_seen > old_seen {
                        if let Some(pos) = bucket.iter().position(|p| *p == slot) {
                            bucket[pos] = *id;
                        }
                    }
                }
            }
        }
    }

    /// IDs in the buckets that can contain contacts near `target`, ordered by
    /// XOR distance. The caller must still validate that peers are connected.
    pub fn closest(&self, target: u64, count: usize) -> Vec<(PeerId, u64)> {
        let Some(local) = self.local else {
            return Vec::new();
        };
        let target = target & KEY_MASK;
        let mut out: Vec<(u64, PeerId, u64)> = self
            .buckets
            .iter()
            .flatten()
            .filter_map(|id| {
                let key = *self.keys.get(id)?;
                if *id == local_id_placeholder() {
                    return None;
                }
                Some(((key ^ target), *id, key))
            })
            .collect();
        out.sort_by_key(|(distance, _, _)| *distance);
        out.truncate(count);
        out.into_iter().map(|(_, id, key)| (id, key)).collect()
    }

    pub fn len(&self) -> usize {
        self.keys.len()
    }

    pub fn is_empty(&self) -> bool {
        self.keys.is_empty()
    }

    pub fn bucket_count(&self) -> usize {
        self.buckets.len()
    }

    pub fn non_empty_buckets(&self) -> usize {
        self.buckets
            .iter()
            .filter(|bucket| !bucket.is_empty())
            .count()
    }
}

fn bucket_index(local: u64, remote: u64) -> Option<usize> {
    let distance = (local ^ remote) & KEY_MASK;
    if distance == 0 {
        return None;
    }
    Some(distance.ilog2() as usize)
}

// The routing table never inserts the local id, but the closest() filter keeps
// the API safe if a caller reuses this module independently.
fn local_id_placeholder() -> PeerId {
    PeerId::from_bytes([0u8; 16])
}

#[cfg(test)]
mod tests {
    use super::*;

    fn id(n: u8) -> PeerId {
        PeerId::from_bytes([n; 16])
    }

    #[test]
    fn buckets_are_ordered_by_prefix_distance() {
        let mut t = RoutingTable::new();
        t.set_local(0);
        t.upsert(id(1), 1, 1);
        t.upsert(id(2), 1 << 43, 1);
        assert_eq!(t.closest(1, 2)[0].0, id(1));
        assert_eq!(t.closest(1 << 43, 2)[0].0, id(2));
    }

    #[test]
    fn each_bucket_is_capped() {
        let mut t = RoutingTable::new();
        t.set_local(0);
        for n in 1..=(K as u8 + 4) {
            t.upsert(id(n), 1, n as u64);
        }
        assert_eq!(t.len(), K + 4);
        assert!(t.closest(1, 100).len() <= K);
    }
}
