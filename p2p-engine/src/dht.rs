//! Minimal Kademlia routing table for BeamMMO's 64-bit location keys.
//!
//! Keys are quadtree addresses with 32 bits per axis. The routing table has one
//! bucket per bit position at which a peer differs from us (64 buckets), and
//! each bucket retains up to `K` recently useful contacts. This is a
//! node-discovery DHT only; it does not store arbitrary values.

use std::collections::HashMap;

use crate::identity::PeerId;

pub const KEY_BITS: u32 = 64;
pub const KEY_MASK: u64 = u64::MAX;
pub const K: usize = 8;
pub const ALPHA: usize = 3;
pub const MAX_LOOKUP_QUERIES: usize = 32;

#[derive(Clone, Debug, Default)]
pub struct RoutingTable {
    local: Option<u64>,
    /// bucket index 0 .. KEY_BITS-1; index 63 is the farthest half of key space.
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

/// Interleave two 32-bit cell coordinates into a quadtree key (x in even
/// bits, y in odd bits).
pub fn join_key(x: u32, y: u32) -> u64 {
    let mut key = 0u64;
    for bit in 0..32 {
        key |= (((x >> bit) & 1) as u64) << (bit * 2);
        key |= (((y >> bit) & 1) as u64) << (bit * 2 + 1);
    }
    key
}

/// Inverse of [`join_key`].
pub fn split_key(key: u64) -> (u32, u32) {
    let (mut x, mut y) = (0u32, 0u32);
    for bit in 0..32 {
        x |= (((key >> (bit * 2)) & 1) as u32) << bit;
        y |= (((key >> (bit * 2 + 1)) & 1) as u32) << bit;
    }
    (x, y)
}

/// Which quarter of its level-`level` cell `key` lies in. Changes whenever
/// the set returned by [`corner_neighbour_keys`] changes.
pub fn cell_quadrant(key: u64, level: u32) -> u64 {
    let level = level.clamp(1, 32);
    key.checked_shr(2 * (level - 1)).unwrap_or(0)
}

/// XOR distance over Z-order keys is large across a cell boundary even for
/// neighbours a metre apart. To still find them, look up the three
/// level-`level` cells (size 2^level base cells) that touch our quarter of
/// our own cell: beside, above/below and diagonal. Anyone within half a cell
/// of us is in our cell or one of these. Each key is our position shifted by
/// one cell, so it shares that cell's prefix.
pub fn corner_neighbour_keys(key: u64, level: u32) -> Vec<u64> {
    let level = level.clamp(1, 31);
    let (x, y) = split_key(key);
    let step = 1u32 << level;
    let half = 1u32 << (level - 1);
    let shift = |v: u32| -> Option<u32> {
        if v & half == 0 {
            v.checked_sub(step)
        } else {
            v.checked_add(step)
        }
    };
    let (nx, ny) = (shift(x), shift(y));
    let mut out = Vec::new();
    for candidate in [
        nx.map(|nx| (nx, y)),
        ny.map(|ny| (x, ny)),
        nx.zip(ny),
    ]
    .into_iter()
    .flatten()
    {
        let k = join_key(candidate.0, candidate.1);
        if k != key && !out.contains(&k) {
            out.push(k);
        }
    }
    out
}

/// Side of one map-local base cell (`location_key_from_local`), metres.
pub const LOCAL_CELL_M: f64 = 10.0;
/// Metres per degree on a 6371 km sphere.
const M_PER_DEG: f64 = 111_195.0;

/// Size in metres `(x, y)` of one base cell at `key`. Earth keys split 360°
/// of longitude and 180° of latitude into 2^32 steps each: about
/// 9.3 mm × cos(lat) by 4.7 mm, so they are not square. Map-local keys use
/// fixed 10 m cells.
pub fn base_cell_m(key: u64, earth: bool) -> (f64, f64) {
    if !earth {
        return (LOCAL_CELL_M, LOCAL_CELL_M);
    }
    let steps = 4_294_967_296.0;
    let (_, y) = split_key(key);
    let lat = 90.0 - (y as f64 + 0.5) / steps * 180.0;
    let x_m = 360.0 / steps * M_PER_DEG * lat.to_radians().cos().abs();
    let y_m = 180.0 / steps * M_PER_DEG;
    (x_m, y_m)
}

/// How many distinct players the neighbour search tries to cover.
pub const NEIGHBOUR_TARGET: usize = 8;

/// Search scale by population, not distance: the smallest level whose search
/// area (our level-`level` cell plus its three [`corner_neighbour_keys`]
/// cells) holds at least `want` of the known players `others` (one key per
/// player, ourselves excluded). Busy areas get a small area, empty ones a
/// wide one. Falls back to the widest level (31) when fewer are known.
pub fn neighbour_level(key: u64, others: &[u64], want: usize) -> u32 {
    for level in 1..=31u32 {
        let shift = 2 * level;
        let mut cells = vec![key >> shift];
        cells.extend(
            corner_neighbour_keys(key, level)
                .into_iter()
                .map(|k| k >> shift),
        );
        let covered = others
            .iter()
            .filter(|k| cells.contains(&(**k >> shift)))
            .count();
        if covered >= want.max(1) {
            return level;
        }
    }
    31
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
        t.upsert(id(2), 1 << 63, 1);
        assert_eq!(t.closest(1, 2)[0].0, id(1));
        assert_eq!(t.closest(1 << 63, 2)[0].0, id(2));
    }

    #[test]
    fn keys_round_trip() {
        for (x, y) in [(0, 0), (1, 2), (u32::MAX, 7), (0x8000_0000, 0x7fff_ffff)] {
            assert_eq!(split_key(join_key(x, y)), (x, y));
        }
    }

    #[test]
    fn corner_neighbours_cross_the_boundary() {
        // Two cells a step apart either side of the map's main split: XOR
        // distance is maximal even though they are adjacent.
        let level = 7;
        let a = join_key(0x7fff_ffff, 0x8000_0010);
        let b = join_key(0x8000_0000, 0x8000_0010);
        assert!(a ^ b > 1 << 60);
        let n = corner_neighbour_keys(a, level);
        assert_eq!(n.len(), 3);
        // One neighbour key lands in b's level-7 cell: tiny distance to b.
        assert!(n.iter().any(|k| k ^ b < 1 << (2 * level)));
        // Lower-left quarter of a cell looks left and up instead.
        let c = join_key(0x100, 0x100);
        let (cx, cy) = (0x100 - 0x80, 0x100 - 0x80);
        assert_eq!(
            corner_neighbour_keys(c, level),
            vec![join_key(cx, 0x100), join_key(0x100, cy), join_key(cx, cy)]
        );
        // Map edge: no wrap-around.
        assert_eq!(corner_neighbour_keys(join_key(0, 0), level).len(), 0);
        assert_ne!(cell_quadrant(a, level), cell_quadrant(b, level));
        assert_eq!(cell_quadrant(c, level), cell_quadrant(c ^ 1, level));
    }

    #[test]
    fn base_cells_are_about_a_centimetre_on_earth() {
        assert_eq!(base_cell_m(0, false), (10.0, 10.0));
        let n = 4_294_967_296.0f64;
        let at = |lat: f64, lon: f64| {
            let x = ((lon + 180.0) / 360.0 * n) as u32;
            let y = ((90.0 - lat) / 180.0 * n) as u32;
            join_key(x, y)
        };
        // Equator: 9.3 mm x 4.7 mm.
        let (x_m, y_m) = base_cell_m(at(0.0, 0.0), true);
        assert!((x_m - 0.00932).abs() < 0.0001 && (y_m - 0.00466).abs() < 0.0001);
        // 80°N: longitude cells shrink below latitude cells.
        let (x_m, y_m) = base_cell_m(at(80.0, 0.0), true);
        assert!(x_m < y_m);
    }

    #[test]
    fn neighbour_level_grows_until_eight_players_are_covered() {
        let base = 0x8000_0000u32;
        let me = join_key(base, base);
        // Eight players 3 base cells west, across the top-level split: XOR
        // distance is huge, but the west neighbour cell covers them at level 2.
        let near: Vec<u64> = (0..8).map(|i| join_key(base - 3, base + (i % 2))).collect();
        assert!(near.iter().all(|k| k ^ me > 1 << 62));
        assert_eq!(neighbour_level(me, &near, NEIGHBOUR_TARGET), 2);
        // Seven nearby is not enough; the eighth is ~1000 cells away.
        let mut sparse: Vec<u64> = near[..7].to_vec();
        sparse.push(join_key(base + 1000, base));
        let level = neighbour_level(me, &sparse, NEIGHBOUR_TARGET);
        assert_eq!(level, 10, "2^10 = 1024 cells reaches the eighth player");
        // Crowd on our own spot: the smallest level is enough.
        assert_eq!(neighbour_level(me, &[me; 8], NEIGHBOUR_TARGET), 1);
        // Fewer than eight players known at all: widest search.
        assert_eq!(neighbour_level(me, &near[..3], NEIGHBOUR_TARGET), 31);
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
