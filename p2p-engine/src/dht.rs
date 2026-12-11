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

/// Routing table over moving keys.
///
/// Keys move with the cars, so both our own key and peers' keys change all the
/// time. Every contact is kept in `keys`; `members[i]` holds every contact
/// whose highest differing bit from our key is `i`, without a cap.
/// `buckets[i]` is the K-capped view: the K most recently seen members (ties
/// by id). Updates only touch the buckets they can affect:
///
/// * a peer key change moves one contact between two buckets;
/// * our own key changing only in bits `<= h` can only move contacts in
///   buckets `0..=h`, because higher bits of every distance are unchanged.
#[derive(Clone, Debug, Default)]
pub struct RoutingTable {
    local: Option<u64>,
    /// K-capped view; index 63 is the farthest half of key space.
    buckets: Vec<Vec<PeerId>>,
    /// Every contact per bucket index, uncapped.
    members: Vec<Vec<PeerId>>,
    /// Contacts whose key equals ours (distance 0): in no bucket.
    same_cell: Vec<PeerId>,
    keys: HashMap<PeerId, u64>,
    seen: HashMap<PeerId, u64>,
    full_rebuilds: u64,
    partial_rebuilds: u64,
}

impl RoutingTable {
    pub fn new() -> Self {
        Self {
            local: None,
            buckets: vec![Vec::new(); KEY_BITS as usize],
            members: vec![Vec::new(); KEY_BITS as usize],
            same_cell: Vec::new(),
            keys: HashMap::new(),
            seen: HashMap::new(),
            full_rebuilds: 0,
            partial_rebuilds: 0,
        }
    }

    pub fn local_key(&self) -> Option<u64> {
        self.local
    }

    /// Move our own key. No-op when unchanged; otherwise re-buckets only the
    /// buckets at or below the highest changed bit.
    pub fn set_local(&mut self, key: u64) {
        let key = key & KEY_MASK;
        match self.local {
            Some(old) if old == key => {}
            Some(old) => {
                let high = (old ^ key).ilog2() as usize;
                self.local = Some(key);
                let mut moved: Vec<PeerId> = std::mem::take(&mut self.same_cell);
                for index in 0..=high {
                    moved.append(&mut self.members[index]);
                }
                for id in moved {
                    self.place(id);
                }
                for index in 0..=high {
                    self.refill(index);
                }
                self.partial_rebuilds += 1;
            }
            None => {
                self.local = Some(key);
                self.rebuild();
            }
        }
    }

    pub fn upsert(&mut self, id: PeerId, key: u64, now: u64) {
        let key = key & KEY_MASK;
        let seen = self.seen.entry(id).or_insert(0);
        *seen = (*seen).max(now);
        match self.keys.get(&id).copied() {
            Some(old) if old == key => {
                // Recency may change who is in a full bucket.
                if let Some(index) = self.index_of(key) {
                    if self.members[index].len() > K {
                        self.refill(index);
                    }
                }
            }
            Some(old) => {
                let old_index = self.unplace(id, old);
                self.keys.insert(id, key);
                let new_index = self.place(id);
                for index in [old_index, new_index].into_iter().flatten() {
                    self.refill(index);
                }
            }
            None => {
                self.keys.insert(id, key);
                if let Some(index) = self.place(id) {
                    self.refill(index);
                }
            }
        }
    }

    pub fn remove(&mut self, id: PeerId) {
        self.seen.remove(&id);
        if let Some(old) = self.keys.remove(&id) {
            if let Some(index) = self.unplace(id, old) {
                self.refill(index);
            }
        }
    }

    pub fn key_of(&self, id: &PeerId) -> Option<u64> {
        self.keys.get(id).copied()
    }

    fn index_of(&self, key: u64) -> Option<usize> {
        bucket_index(self.local?, key)
    }

    /// Add `id` (already in `keys`) to the member list for its bucket.
    fn place(&mut self, id: PeerId) -> Option<usize> {
        let key = *self.keys.get(&id)?;
        match self.index_of(key) {
            Some(index) => {
                self.members[index].push(id);
                Some(index)
            }
            None => {
                if self.local.is_some() {
                    self.same_cell.push(id);
                }
                None
            }
        }
    }

    /// Take `id` (stored under `key`) out of its member list.
    fn unplace(&mut self, id: PeerId, key: u64) -> Option<usize> {
        match self.index_of(key) {
            Some(index) => {
                self.members[index].retain(|p| *p != id);
                Some(index)
            }
            None => {
                self.same_cell.retain(|p| *p != id);
                None
            }
        }
    }

    /// Recompute the K-capped view of one bucket: most recently seen first.
    fn refill(&mut self, index: usize) {
        let mut chosen = self.members[index].clone();
        chosen.sort_by(|a, b| {
            let sa = self.seen.get(a).copied().unwrap_or(0);
            let sb = self.seen.get(b).copied().unwrap_or(0);
            sb.cmp(&sa).then(a.cmp(b))
        });
        chosen.truncate(K);
        self.buckets[index] = chosen;
    }

    /// Full rebuild from `keys`. Only used when our key is first set; kept
    /// public for tests that compare against the incremental path.
    pub fn rebuild(&mut self) {
        for index in 0..KEY_BITS as usize {
            self.members[index].clear();
            self.buckets[index].clear();
        }
        self.same_cell.clear();
        let ids: Vec<PeerId> = self.keys.keys().copied().collect();
        for id in ids {
            self.place(id);
        }
        for index in 0..KEY_BITS as usize {
            self.refill(index);
        }
        self.full_rebuilds += 1;
    }

    /// Up to [`K`] known contacts closest to `target` by XOR distance,
    /// ordered by distance. All members are considered, not only the
    /// K-capped bucket view: a crowded cell can hold hundreds of keys, and
    /// the nearest child must not be hidden behind a more recently seen
    /// contact. The result is capped at `K` even when `count` asks for more,
    /// so one query never returns a whole cell. The caller must still
    /// validate that returned peers are connected.
    pub fn closest(&self, target: u64, count: usize) -> Vec<(PeerId, u64)> {
        if self.local.is_none() {
            return Vec::new();
        }
        let target = target & KEY_MASK;
        let mut out: Vec<(u64, PeerId, u64)> = self
            .members
            .iter()
            .flatten()
            .chain(self.same_cell.iter())
            .filter_map(|id| {
                let key = *self.keys.get(id)?;
                if *id == local_id_placeholder() {
                    return None;
                }
                Some(((key ^ target), *id, key))
            })
            .collect();
        out.sort_by_key(|(distance, id, _)| (*distance, *id));
        out.truncate(count.min(K));
        out.into_iter().map(|(_, id, key)| (id, key)).collect()
    }

    /// Up to `count` known contacts closest to `target` on the ground
    /// ([`key_distance_sq_m`]), nearest first. Unlike [`Self::closest`] this
    /// finds neighbours just across a Z-order cell boundary, whose keys are
    /// far apart in XOR. O(n) selection plus a sort of the `count` kept.
    pub fn closest_geo(&self, target: u64, count: usize, earth: bool) -> Vec<(PeerId, u64)> {
        if count == 0 {
            return Vec::new();
        }
        let mut out: Vec<(f64, PeerId, u64)> = self
            .keys
            .iter()
            .filter(|(id, _)| **id != local_id_placeholder())
            .map(|(id, key)| (key_distance_sq_m(target, *key, earth), *id, *key))
            .collect();
        let by_distance = |a: &(f64, PeerId, u64), b: &(f64, PeerId, u64)| {
            a.0.total_cmp(&b.0).then(a.1.cmp(&b.1))
        };
        if out.len() > count {
            out.select_nth_unstable_by(count - 1, by_distance);
            out.truncate(count);
        }
        out.sort_by(by_distance);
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

    /// Most recently seen contact of each non-empty bucket: one contact per
    /// distance range, which keeps routing possible across the key space.
    pub fn bucket_heads(&self) -> Vec<PeerId> {
        self.buckets
            .iter()
            .filter_map(|bucket| bucket.first().copied())
            .collect()
    }

    /// `(full, partial)` rebuild counts, for the dashboard and tests.
    pub fn rebuild_counts(&self) -> (u64, u64) {
        (self.full_rebuilds, self.partial_rebuilds)
    }

    #[cfg(test)]
    fn snapshot(&self) -> (Vec<Vec<PeerId>>, Vec<PeerId>) {
        let mut members: Vec<Vec<PeerId>> = self.members.clone();
        for m in &mut members {
            m.sort();
        }
        let mut same = self.same_cell.clone();
        same.sort();
        // Capped view per bucket (sorted) followed by the uncapped members.
        let buckets = self
            .buckets
            .iter()
            .zip(members)
            .map(|(b, m)| {
                let mut b = b.clone();
                b.sort();
                b.extend(m);
                b
            })
            .collect();
        (buckets, same)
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
pub const LOCAL_CELL_M: f64 = 0.01;
/// Metres per degree on a 6371 km sphere.
const M_PER_DEG: f64 = 111_195.0;

/// Size in metres `(x, y)` of one base cell at `key`. Earth keys split 360°
/// of longitude and 180° of latitude into 2^32 steps each: about
/// 9.3 mm × cos(lat) by 4.7 mm, so they are not square. Map-local keys use
/// fixed 1 cm cells.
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

/// Squared ground distance in metres between two location keys.
///
/// Map-local keys are 1 cm squares. Earth keys are scaled by the cosine of
/// their mean latitude (an equirectangular approximation: plenty for ranking
/// neighbours) and wrap at the antimeridian. Squared, so callers that only
/// compare distances need no square root.
pub fn key_distance_sq_m(a: u64, b: u64, earth: bool) -> f64 {
    let (ax, ay) = split_key(a);
    let (bx, by) = split_key(b);
    let mut dx = ax.abs_diff(bx) as f64;
    let dy = ay.abs_diff(by) as f64;
    if !earth {
        let dx = dx * LOCAL_CELL_M;
        let dy = dy * LOCAL_CELL_M;
        return dx * dx + dy * dy;
    }
    let steps = 4_294_967_296.0;
    // Longitude wraps: the short way round may cross the antimeridian.
    dx = dx.min(steps - dx);
    let mean_y = (ay as f64 + by as f64) / 2.0 + 0.5;
    let lat = 90.0 - mean_y / steps * 180.0;
    let dx = dx * 360.0 / steps * M_PER_DEG * lat.to_radians().cos().abs();
    let dy = dy * 180.0 / steps * M_PER_DEG;
    dx * dx + dy * dy
}

/// Minimum number of distinct players the neighbour search tries to cover.
/// The agent uses `max(max cars to render, MIN_NEIGHBOUR_TARGET)`, so the
/// search reaches at least as many players as it may render.
pub const MIN_NEIGHBOUR_TARGET: usize = 8;

/// Hierarchical cell queries stop refining at this level. A level-10 cell is
/// about 10 m on map-local or Earth keys, far above the 1 cm base cell, so a
/// dense cluster never makes the search drill down to square centimetres.
pub const CELL_QUERY_MIN_LEVEL: u32 = 10;
/// Maximum number of child levels queried below the first cell.
pub const CELL_QUERY_MAX_STEPS: u32 = 4;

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

/// Smallest level whose **single** cell containing `key` holds at least
/// `want` known players. Unlike [`neighbour_level`], the three corner cells do
/// not count: this is the scale of "our side of the map" for the hierarchical
/// cell query. Returns the widest level when fewer are known.
pub fn cell_level(key: u64, others: &[u64], want: usize) -> u32 {
    for level in 1..=31u32 {
        let shift = 2 * level;
        let cell = key >> shift;
        let covered = others
            .iter()
            .filter(|other| (**other >> shift) == cell)
            .count();
        if covered >= want.max(1) {
            return level;
        }
    }
    31
}

/// Interleaved key at the centre of the level-`level` cell containing `key`.
pub fn cell_center(key: u64, level: u32) -> u64 {
    let level = level.clamp(1, 31);
    let (x, y) = split_key(key);
    let mask = u32::MAX << level;
    let mid = 1u32 << (level - 1);
    join_key((x & mask) | mid, (y & mask) | mid)
}

/// True when `key` lies in the same level-`level` quadtree cell as `root`.
pub fn cell_contains(root: u64, level: u32, key: u64) -> bool {
    let level = level.clamp(1, 31);
    (root >> (2 * level)) == (key >> (2 * level))
}

/// Next child level to query after a cell response, or `None` when the
/// response was not full, the cell is small enough, or the depth budget is
/// spent.
pub fn next_cell_level(level: u32, full: bool, steps: u32) -> Option<u32> {
    if !full || level <= CELL_QUERY_MIN_LEVEL || steps >= CELL_QUERY_MAX_STEPS {
        None
    } else {
        Some(level - 1)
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
        t.upsert(id(2), 1 << 63, 1);
        assert_eq!(t.closest(1, 2)[0].0, id(1));
        assert_eq!(t.closest(1 << 63, 2)[0].0, id(2));
    }

    #[test]
    fn incremental_updates_match_a_full_rebuild() {
        // Pseudo-random walk: peers and we move; compare with a fresh rebuild.
        let mut rng = 0x1234_5678_9abc_def0u64;
        let mut next = move || {
            rng ^= rng << 13;
            rng ^= rng >> 7;
            rng ^= rng << 17;
            rng
        };
        let mut t = RoutingTable::new();
        t.set_local(next());
        let mut keys: Vec<u64> = (0..60).map(|_| next()).collect();
        // Cluster some peers so low buckets overflow K.
        for k in keys.iter_mut().take(30) {
            *k = (*k & 0xff) | 0xabcd_0000_0000_0000;
        }
        for (n, k) in keys.iter().enumerate() {
            t.upsert(id(n as u8), *k, n as u64);
        }
        for step in 0..500u64 {
            match next() % 4 {
                0 => {
                    // We move a little (low bits) or a lot.
                    let local = t.local_key().unwrap();
                    let bits = if next() % 5 == 0 { 64 } else { 8 };
                    let delta = next() & (u64::MAX >> (64 - bits));
                    t.set_local(local ^ delta);
                }
                1 => {
                    let n = (next() % 60) as usize;
                    keys[n] ^= next() & 0xffff;
                    t.upsert(id(n as u8), keys[n], 1000 + step);
                }
                2 => {
                    let n = (next() % 60) as u8;
                    t.upsert(id(n), keys[n as usize], 1000 + step);
                }
                _ => {
                    // Sometimes land exactly on our own key.
                    let n = (next() % 60) as usize;
                    keys[n] = t.local_key().unwrap();
                    t.upsert(id(n as u8), keys[n], 1000 + step);
                }
            }
            let mut full = t.clone();
            full.rebuild();
            // Membership must match; order inside a bucket is irrelevant.
            assert_eq!(t.snapshot(), full.snapshot(), "step {step}");
        }
        let (full, partial) = t.rebuild_counts();
        assert_eq!(full, 1, "only the first set_local rebuilds everything");
        assert!(partial > 50);
        // Unchanged key: no work.
        let local = t.local_key().unwrap();
        t.set_local(local);
        assert_eq!(t.rebuild_counts().1, partial);
    }

    #[test]
    fn peer_on_our_own_key_is_kept() {
        let mut t = RoutingTable::new();
        t.set_local(5);
        t.upsert(id(1), 5, 1);
        assert_eq!(t.len(), 1);
        assert_eq!(t.closest(5, 1)[0].0, id(1));
        t.set_local(6);
        assert_eq!(t.non_empty_buckets(), 1);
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
        assert_eq!(base_cell_m(0, false), (0.01, 0.01));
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
        assert_eq!(neighbour_level(me, &near, MIN_NEIGHBOUR_TARGET), 2);
        // Seven nearby is not enough; the eighth is ~1000 cells away.
        let mut sparse: Vec<u64> = near[..7].to_vec();
        sparse.push(join_key(base + 1000, base));
        let level = neighbour_level(me, &sparse, MIN_NEIGHBOUR_TARGET);
        assert_eq!(level, 10, "2^10 = 1024 cells reaches the eighth player");
        // Crowd on our own spot: the smallest level is enough.
        assert_eq!(neighbour_level(me, &[me; 8], MIN_NEIGHBOUR_TARGET), 1);
        // A higher render cap raises the target: 8 nearby no longer suffice.
        assert_eq!(neighbour_level(me, &near, 9), 31);
        let mut more = near.clone();
        more.push(join_key(base + 1000, base));
        assert_eq!(neighbour_level(me, &more, 9), 10);
        // Fewer than eight players known at all: widest search.
        assert_eq!(neighbour_level(me, &near[..3], MIN_NEIGHBOUR_TARGET), 31);
    }

    #[test]
    fn closest_returns_nearest_from_a_crowded_bucket() {
        // Every key differs from us at the same bit, so they all share one
        // routing bucket. The K-capped recent view holds the last eight;
        // a query must still return the eight nearest, not the eight newest.
        let mut t = RoutingTable::new();
        t.set_local(0);
        let base = 1u64 << 40;
        for n in 1..=100u64 {
            t.upsert(id(n as u8), base | n, n);
        }
        let keys: Vec<u64> = t.closest(0, 8).into_iter().map(|(_, key)| key).collect();
        assert_eq!(keys, (1..=8).map(|n| base | n).collect::<Vec<_>>());
    }

    #[test]
    fn cell_hierarchy_stays_inside_parent_cells() {
        let base = 0x4000_0000u32;
        let me = join_key(base, base);
        let others: Vec<u64> = (0..10)
            .map(|i| join_key(base + i, base + (i % 2)))
            .collect();
        let level = cell_level(me, &others, 8);
        assert!(level <= 31);
        let cell = me >> (2 * level);
        let covered = others
            .iter()
            .filter(|other| (**other >> (2 * level)) == cell)
            .count();
        assert!(covered >= 8, "chosen cell only covers {covered}");

        let center = cell_center(me, level);
        assert!(cell_contains(me, level, center));
        assert_eq!(center >> (2 * level), cell);
        if let Some(child) = next_cell_level(level, true, 0) {
            assert_eq!(cell_center(me, child) >> (2 * child), me >> (2 * child));
            assert!(cell_contains(me, child, cell_center(me, child)));
        }
        assert_eq!(next_cell_level(CELL_QUERY_MIN_LEVEL, true, 0), None);
        assert_eq!(next_cell_level(20, false, 0), None);
        assert_eq!(
            next_cell_level(20, true, CELL_QUERY_MAX_STEPS),
            None
        );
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

    #[test]
    fn local_key_distance_is_in_centimetre_cells() {
        let a = join_key(1 << 31, 1 << 31);
        let b = join_key((1 << 31) + 300, (1 << 31) + 400);
        // 300 x 400 cells of 1 cm: a 3 m by 4 m right triangle.
        assert!((key_distance_sq_m(a, b, false) - 25.0).abs() < 1e-9);
        assert_eq!(key_distance_sq_m(a, a, false), 0.0);
    }

    #[test]
    fn earth_key_distance_wraps_at_the_antimeridian() {
        let equator = 1u32 << 31;
        let west = join_key(0, equator);
        let east = join_key(u32::MAX, equator);
        // One cell apart the short way round, not the whole planet.
        assert!(key_distance_sq_m(west, east, true).sqrt() < 0.02);
    }

    #[test]
    fn earth_key_distance_shrinks_east_west_towards_the_poles() {
        let step = 1u32 << 20;
        let at = |y: u32| {
            key_distance_sq_m(join_key(0, y), join_key(step, y), true).sqrt()
        };
        let equator = at(1 << 31);
        let sixty_north = at(((90.0 - 60.0) / 180.0 * 4_294_967_296.0) as u32);
        assert!((sixty_north / equator - 0.5).abs() < 0.01);
    }

    #[test]
    fn geo_closest_finds_the_neighbour_across_a_cell_boundary() {
        // We sit just left of the x = 2^31 boundary (the top bit of the key).
        let here = join_key((1 << 31) - 1, 1 << 31);
        let mut t = RoutingTable::new();
        t.set_local(here);
        // 1 cm away but across the boundary: XOR-far.
        let across = join_key(1 << 31, 1 << 31);
        t.upsert(id(1), across, 1);
        // Same side of the boundary but metres away: XOR-near.
        for n in 0..K as u32 {
            t.upsert(id(10 + n as u8), join_key((1 << 31) - 1000 - n, 1 << 31), 1);
        }
        assert!(t.closest(here, K).iter().all(|(peer, _)| *peer != id(1)));
        let geo = t.closest_geo(here, K, false);
        assert_eq!(geo.len(), K);
        assert_eq!(geo[0].0, id(1));
    }
}
