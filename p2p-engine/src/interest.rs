use crate::identity::{fnv1a64, PeerId};
use crate::math::Vec3;
use crate::protocol::PeerDescriptor;

/// The interest we have in a peer.
///
/// The declaration order is meaningful: `None < Gossip < LowFreq < RealTime`.
/// `min()` of two tiers therefore means "the least intrusive tier both sides
/// agree on".
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum Tier {
    /// Too far away. No data is sent.
    #[default]
    None,
    /// Only hear about this peer through gossip so we can (re)connect later.
    Gossip,
    /// Low frequency position/interpolation data.
    LowFreq,
    /// High frequency, real-time position and game data.
    RealTime,
}

impl Tier {
    pub fn sends_position(self) -> bool {
        self >= Tier::LowFreq
    }

    pub fn as_str(self) -> &'static str {
        match self {
            Tier::None => "none",
            Tier::Gossip => "gossip",
            Tier::LowFreq => "lowfreq",
            Tier::RealTime => "realtime",
        }
    }

    /// Index into the three-element band arrays (realtime, lowfreq, gossip).
    pub fn band_index(self) -> Option<usize> {
        match self {
            Tier::RealTime => Some(0),
            Tier::LowFreq => Some(1),
            Tier::Gossip => Some(2),
            Tier::None => None,
        }
    }

    pub fn from_band_index(index: usize) -> Tier {
        match index {
            0 => Tier::RealTime,
            1 => Tier::LowFreq,
            2 => Tier::Gossip,
            _ => Tier::None,
        }
    }
}

/// The direction a set of radii applies to.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Direction {
    /// What we are willing to send to peers.
    Upload,
    /// What we want to receive from peers.
    Download,
}

impl Direction {
    pub fn as_str(self) -> &'static str {
        match self {
            Direction::Upload => "upload",
            Direction::Download => "download",
        }
    }
}

/// The three distance bands around a peer. All values are in metres.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct Radii {
    /// Within this radius: real-time, high frequency updates.
    pub realtime: f32,
    /// Within this radius: low frequency interpolation updates.
    pub lowfreq: f32,
    /// Within this radius: gossip about this peer so others can discover it.
    pub gossip: f32,
}

impl Default for Radii {
    fn default() -> Self {
        Self {
            realtime: 150.0,
            lowfreq: 650.0,
            gossip: 1600.0,
        }
    }
}

impl Radii {
    pub fn new(realtime: f32, lowfreq: f32, gossip: f32) -> Self {
        Self {
            realtime,
            lowfreq,
            gossip,
        }
        .sanitized()
    }

    /// Force the bands to be ordered and non-negative.
    pub fn sanitized(self) -> Self {
        let realtime = self.realtime.max(0.0);
        let lowfreq = self.lowfreq.max(realtime);
        let gossip = self.gossip.max(lowfreq);
        Self {
            realtime,
            lowfreq,
            gossip,
        }
    }

    pub fn clamp_max(self, max_radius: f32) -> Self {
        let max_radius = max_radius.max(1.0);
        Self {
            realtime: self.realtime.min(max_radius),
            lowfreq: self.lowfreq.min(max_radius),
            gossip: self.gossip.min(max_radius),
        }
        .sanitized()
    }

    /// Which tier this radius set grants at `distance`.
    pub fn tier_for(&self, distance: f32) -> Tier {
        if distance <= self.realtime {
            Tier::RealTime
        } else if distance <= self.lowfreq {
            Tier::LowFreq
        } else if distance <= self.gossip {
            Tier::Gossip
        } else {
            Tier::None
        }
    }

    /// Whether `distance` is inside `tier`'s band. Used to *respect* a remote
    /// peer's advertised radii before sending it data.
    pub fn allows(&self, distance: f32, tier: Tier) -> bool {
        match tier {
            Tier::None => true,
            Tier::Gossip => distance <= self.gossip,
            Tier::LowFreq => distance <= self.lowfreq,
            Tier::RealTime => distance <= self.realtime,
        }
    }

    pub fn scaled(self, scale: f32) -> Self {
        Self {
            realtime: self.realtime * scale,
            lowfreq: self.lowfreq * scale,
            gossip: self.gossip * scale,
        }
        .sanitized()
    }

    pub fn band(&self, index: usize) -> f32 {
        match index {
            0 => self.realtime,
            1 => self.lowfreq,
            2 => self.gossip,
            _ => self.gossip,
        }
    }
}

/// Base update cadence for each tier, in milliseconds.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct UpdateRates {
    pub realtime_ms: u64,
    pub lowfreq_ms: u64,
    pub gossip_ms: u64,
}

impl Default for UpdateRates {
    fn default() -> Self {
        Self {
            realtime_ms: 50,
            lowfreq_ms: 500,
            gossip_ms: 2000,
        }
    }
}

impl UpdateRates {
    pub fn for_tier(&self, tier: Tier) -> Option<u64> {
        match tier {
            Tier::None => None,
            Tier::Gossip => Some(self.gossip_ms),
            Tier::LowFreq => Some(self.lowfreq_ms),
            Tier::RealTime => Some(self.realtime_ms),
        }
    }
}

/// How the dynamic radii decide when to grow and shrink.
#[derive(Clone, Copy, Debug)]
pub struct BandConfig {
    /// Turn the adaptive behaviour off while still measuring usage.
    pub enabled: bool,
    /// Minimum time between adjustments, in milliseconds.
    pub interval_ms: u64,
    /// Grow a band when its measured usage is below this fraction of its share.
    pub grow_ratio: f32,
    /// Shrink a band when its measured usage is above this fraction of its share.
    pub shrink_ratio: f32,
    /// Hard upper bound for every radius, in metres.
    pub max_radius: f32,
}

impl Default for BandConfig {
    fn default() -> Self {
        Self {
            enabled: true,
            interval_ms: 1000,
            grow_ratio: 0.50,
            shrink_ratio: 1.00,
            max_radius: 50_000.0,
        }
    }
}

impl BandConfig {
    pub fn sanitized(mut self) -> Self {
        self.interval_ms = self.interval_ms.max(100);
        self.grow_ratio = self.grow_ratio.clamp(0.01, 0.99);
        self.shrink_ratio = self.shrink_ratio.clamp(0.51, 10.0);
        self.max_radius = self.max_radius.max(1.0);
        self
    }
}

#[derive(Clone, Copy, Debug, Default)]
pub struct BandInfo {
    pub tier: Tier,
    pub radius: f32,
    pub used_bps: f32,
    pub budget_bps: f32,
    /// Connected peers currently inside this geometric band.
    pub tracked: u32,
}

#[derive(Clone, Copy, Debug, Default)]
pub struct BandSnapshot {
    /// Realtime, low-frequency and gossip in that order.
    pub upload: [BandInfo; 3],
    pub download: [BandInfo; 3],
}

#[derive(Clone, Copy, Debug, PartialEq)]
pub struct RadiusAdjustment {
    pub direction: Direction,
    pub tier: Tier,
    pub from: f32,
    pub to: f32,
}

/// A small wall-clock window used to measure a band's actual byte rate.
#[derive(Clone, Copy, Debug, Default)]
struct RateMeter {
    started: bool,
    window_start: u64,
    bytes: u64,
    last_bps: f32,
}

impl RateMeter {
    fn record(&mut self, bytes: usize, now: u64) {
        if !self.started {
            self.started = true;
            self.window_start = now;
        }
        self.bytes = self.bytes.saturating_add(bytes as u64);
    }

    /// Finish the current window if at least one second has passed.
    fn poll(&mut self, now: u64) -> f32 {
        if !self.started {
            self.started = true;
            self.window_start = now;
            return self.last_bps;
        }
        let elapsed = now.saturating_sub(self.window_start);
        if elapsed >= 1_000 {
            self.last_bps = self.bytes as f32 * 1_000.0 / elapsed as f32;
            self.bytes = 0;
            self.window_start = now;
        }
        self.last_bps
    }
}

const BAND_COUNT: usize = 3;
const SHRINK_GAP_M: f32 = 0.5;

/// Three radii in one direction whose boundaries follow the measured traffic
/// against a per-band share of the target bandwidth.
///
/// The total target is split equally between the realtime, low-frequency and
/// gossip bands. When a band is over its share the radius shrinks just inside
/// the farthest contributing peer (moving that peer into the next band); when it
/// is well under its share the radius grows to the nearest peer outside the
/// band. Each direction (upload/download) has its own independent instance.
#[derive(Clone, Debug)]
pub struct DynamicRadii {
    direction: Direction,
    radii: Radii,
    budget_per_band: f32,
    config: BandConfig,
    meters: [RateMeter; BAND_COUNT],
    used_bps: [f32; BAND_COUNT],
    tracked: [u32; BAND_COUNT],
    last_adjust_ms: u64,
}

impl DynamicRadii {
    pub fn new(direction: Direction, initial: Radii, total_bps: u32, config: BandConfig) -> Self {
        let config = config.sanitized();
        let radii = initial.clamp_max(config.max_radius);
        Self {
            direction,
            radii,
            budget_per_band: (total_bps.max(BAND_COUNT as u32) as f32) / BAND_COUNT as f32,
            config,
            meters: [RateMeter::default(); BAND_COUNT],
            used_bps: [0.0; BAND_COUNT],
            tracked: [0; BAND_COUNT],
            last_adjust_ms: 0,
        }
    }

    pub fn current(&self) -> Radii {
        self.radii
    }

    pub fn budget_per_band(&self) -> f32 {
        self.budget_per_band
    }

    pub fn set_total_bps(&mut self, total_bps: u32) {
        self.budget_per_band = (total_bps.max(BAND_COUNT as u32) as f32) / BAND_COUNT as f32;
    }

    pub fn config(&self) -> BandConfig {
        self.config
    }

    pub fn used_bps(&self) -> [f32; BAND_COUNT] {
        self.used_bps
    }

    pub fn snapshot(&self) -> [BandInfo; BAND_COUNT] {
        [0, 1, 2].map(|index| BandInfo {
            tier: Tier::from_band_index(index),
            radius: self.radii.band(index),
            used_bps: self.used_bps[index],
            budget_bps: self.budget_per_band,
            tracked: self.tracked[index],
        })
    }

    pub fn record(&mut self, tier: Tier, bytes: usize, now: u64) {
        if let Some(index) = tier.band_index() {
            self.meters[index].record(bytes, now);
        }
    }

    /// Advance the measurement and, at most once per interval, adjust each
    /// boundary by one participant.
    pub fn tick(
        &mut self,
        now: u64,
        connected: &[f32],
        known: &[f32],
        rates: &UpdateRates,
    ) -> Vec<RadiusAdjustment> {
        if now.saturating_sub(self.last_adjust_ms) < self.config.interval_ms {
            return Vec::new();
        }
        self.last_adjust_ms = now;
        for index in 0..BAND_COUNT {
            self.used_bps[index] = self.meters[index].poll(now);
        }

        // How many connected peers currently sit in each geometric band. This
        // is both displayed in the dashboard and used to estimate a per-peer
        // rate so growth cannot pull in more traffic than the band's share.
        let mut counts = [0usize; BAND_COUNT];
        for distance in connected {
            if let Some(index) = self.radii.tier_for(*distance).band_index() {
                counts[index] += 1;
            }
        }
        for (index, count) in counts.iter().enumerate() {
            self.tracked[index] = u32::try_from(*count).unwrap_or(u32::MAX);
        }
        if !self.config.enabled {
            return Vec::new();
        }

        let mut adjustments = Vec::new();
        for index in 0..BAND_COUNT {
            let before = self.radii.band(index);
            let used = self.used_bps[index];
            if used > self.budget_per_band * self.config.shrink_ratio {
                if let Some(farthest) = farthest_in_band(self.radii, index, connected) {
                    let target = shrink_boundary(self.radii, index, farthest);
                    self.radii = set_band(self.radii, index, target).sanitized();
                }
            } else if used < self.budget_per_band * self.config.grow_ratio {
                if let Some((nearest, current_index)) =
                    nearest_outside_band(self.radii, index, known, self.config.max_radius)
                {
                    let projected = match current_index {
                        Some(current) => {
                            let per_peer = self.used_bps[current] / counts[current].max(1) as f32;
                            let from_ms = rates
                                .for_tier(Tier::from_band_index(current))
                                .unwrap_or(1_000) as f32;
                            let to_ms = rates
                                .for_tier(Tier::from_band_index(index))
                                .unwrap_or(1_000) as f32;
                            per_peer * (from_ms / to_ms.max(1.0))
                        }
                        // A peer outside everything has no data traffic yet;
                        // gossip itself is cheap.
                        None => 0.0,
                    };
                    if used + projected <= self.budget_per_band * self.config.shrink_ratio {
                        self.radii = set_band(self.radii, index, nearest).sanitized();
                    }
                }
            }
            let after = self.radii.band(index);
            if (after - before).abs() > 0.01 {
                adjustments.push(RadiusAdjustment {
                    direction: self.direction,
                    tier: Tier::from_band_index(index),
                    from: before,
                    to: after,
                });
            }
        }
        adjustments
    }
}

fn set_band(mut radii: Radii, index: usize, value: f32) -> Radii {
    match index {
        0 => radii.realtime = value,
        1 => radii.lowfreq = value,
        2 => radii.gossip = value,
        _ => {}
    }
    radii
}

fn farthest_in_band(radii: Radii, index: usize, distances: &[f32]) -> Option<f32> {
    let inner = if index == 0 {
        0.0
    } else {
        radii.band(index - 1)
    };
    let outer = radii.band(index);
    distances
        .iter()
        .copied()
        .filter(|distance| {
            let inside_inner = if index == 0 {
                *distance >= 0.0
            } else {
                *distance > inner
            };
            inside_inner && *distance <= outer && *distance > 0.0
        })
        .fold(None, |best, distance| match best {
            Some(current) if current >= distance => Some(current),
            _ => Some(distance),
        })
}

fn shrink_boundary(radii: Radii, index: usize, farthest: f32) -> f32 {
    let inner = if index == 0 {
        0.0
    } else {
        radii.band(index - 1)
    };
    (farthest - SHRINK_GAP_M).max(inner)
}

fn nearest_outside_band(
    radii: Radii,
    index: usize,
    distances: &[f32],
    max_radius: f32,
) -> Option<(f32, Option<usize>)> {
    let inner = radii.band(index);
    let outer = if index < BAND_COUNT - 1 {
        radii.band(index + 1)
    } else {
        max_radius
    };
    distances
        .iter()
        .copied()
        .filter(|distance| *distance > inner && *distance <= outer && *distance > 0.0)
        .fold(None, |best: Option<f32>, distance| match best {
            Some(current) if current <= distance => Some(current),
            _ => Some(distance),
        })
        .map(|distance| {
            let current = radii.tier_for(distance).band_index();
            (distance, current)
        })
}

/// A peer as seen from the local node, used by the connection policy helpers.
#[derive(Clone, Copy, Debug)]
pub struct PeerView {
    pub id: PeerId,
    pub distance: f32,
    /// What we may send to this peer (our upload interest capped by their
    /// advertised download consent).
    pub send_tier: Tier,
    /// What we may receive from this peer (our download interest capped by their
    /// advertised upload consent).
    pub recv_tier: Tier,
}

impl PeerView {
    pub fn priority(&self) -> Tier {
        self.send_tier.max(self.recv_tier)
    }
}

/// Which peers should be kept as direct connections.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct ConnectionPlan {
    /// Peers we keep/handshake with.
    pub active: Vec<PeerId>,
    /// Peers inside the low-frequency band but over the connection cap.
    /// They stay as gossip-only candidates so they can be promoted later.
    pub overflow: Vec<PeerId>,
}

/// Decide the active connection set.
///
/// A peer is worth connecting to when *either* direction has at least a gossip
/// interest. Peers in the union of the two realtime bands (and with at least
/// low-frequency consent in one direction) are mandatory; the remaining cap
/// slots are filled by priority and distance.
pub fn plan_connections(
    peers: &[PeerView],
    upload: &Radii,
    download: &Radii,
    cap: usize,
) -> ConnectionPlan {
    let near_realtime = upload.realtime.max(download.realtime);
    let near_lowfreq = upload.lowfreq.max(download.lowfreq);
    let near_gossip = upload.gossip.max(download.gossip);

    let mut mandatory: Vec<PeerView> = Vec::new();
    let mut optional: Vec<PeerView> = Vec::new();
    let mut soft: Vec<PeerView> = Vec::new();
    let mut overflow: Vec<PeerView> = Vec::new();

    for peer in peers {
        let priority = peer.priority();
        if peer.distance <= near_realtime && priority >= Tier::LowFreq {
            mandatory.push(*peer);
        } else if peer.distance <= near_lowfreq && priority >= Tier::LowFreq {
            optional.push(*peer);
        } else if peer.distance <= near_gossip && priority >= Tier::Gossip {
            soft.push(*peer);
        } else if peer.distance <= near_gossip {
            overflow.push(*peer);
        }
    }

    let by_distance = |a: &PeerView, b: &PeerView| a.distance.total_cmp(&b.distance);
    mandatory.sort_by(by_distance);
    optional.sort_by(by_distance);
    soft.sort_by(by_distance);

    let slots = cap.saturating_sub(mandatory.len());
    let mut active: Vec<PeerId> = mandatory.iter().map(|p| p.id).collect();
    let mut overflow_ids: Vec<PeerId> = Vec::new();

    let mut remaining = slots;
    let take_optional = remaining.min(optional.len());
    active.extend(optional[..take_optional].iter().map(|p| p.id));
    overflow_ids.extend(optional[take_optional..].iter().map(|p| p.id));
    remaining -= take_optional;

    let take_soft = remaining.min(soft.len());
    active.extend(soft[..take_soft].iter().map(|p| p.id));
    overflow_ids.extend(soft[take_soft..].iter().map(|p| p.id));
    overflow_ids.extend(overflow.iter().map(|p| p.id));

    ConnectionPlan {
        active,
        overflow: overflow_ids,
    }
}

/// Choose a small fan-out of peers to gossip through.
///
/// Selection is deterministic (hash-ordered) so tests reproduce, and it cycles
/// with `round` so the same peers aren't always chosen.
pub fn select_gossip_targets(peers: &[PeerView], fanout: usize, round: u64) -> Vec<PeerId> {
    let mut candidates: Vec<(u64, PeerId)> = peers
        .iter()
        .filter(|p| p.priority() >= Tier::Gossip)
        .map(|p| {
            let mut seed = Vec::with_capacity(24);
            seed.extend_from_slice(&p.id.0);
            seed.extend_from_slice(&round.to_le_bytes());
            (fnv1a64(&seed, 0xcbf2_9ce4_8422_2325), p.id)
        })
        .collect();
    candidates.sort_by_key(|(hash, _)| *hash);
    candidates
        .into_iter()
        .take(fanout)
        .map(|(_, id)| id)
        .collect()
}

/// Should we share `descriptor`'s position? Only if *we* are inside the radius
/// that descriptor grants for gossip, i.e. they are willing to be discovered by
/// peers near us.
pub fn may_share(our_position: Vec3, descriptor: &PeerDescriptor) -> bool {
    our_position.distance(descriptor.position) <= descriptor.upload_radii.gossip
}

#[cfg(test)]
mod tests {
    use super::*;

    fn band_config() -> BandConfig {
        BandConfig {
            enabled: true,
            interval_ms: 1000,
            grow_ratio: 0.5,
            shrink_ratio: 1.0,
            max_radius: 10_000.0,
        }
    }

    #[test]
    fn tier_boundaries() {
        let r = Radii::new(100.0, 400.0, 1000.0);
        assert_eq!(r.tier_for(0.0), Tier::RealTime);
        assert_eq!(r.tier_for(100.0), Tier::RealTime);
        assert_eq!(r.tier_for(100.1), Tier::LowFreq);
        assert_eq!(r.tier_for(400.0), Tier::LowFreq);
        assert_eq!(r.tier_for(400.1), Tier::Gossip);
        assert_eq!(r.tier_for(1000.0), Tier::Gossip);
        assert_eq!(r.tier_for(1000.1), Tier::None);
    }

    #[test]
    fn radii_are_sanitised() {
        let r = Radii::new(500.0, 100.0, 50.0);
        assert_eq!(r.realtime, 500.0);
        assert_eq!(r.lowfreq, 500.0);
        assert_eq!(r.gossip, 500.0);
    }

    #[test]
    fn budget_is_split_in_three() {
        let radii = DynamicRadii::new(Direction::Upload, Radii::default(), 3_000, band_config());
        assert!((radii.budget_per_band() - 1_000.0).abs() < 0.01);
    }

    #[test]
    fn over_budget_shrinks_one_player_into_the_next_band() {
        let mut radii =
            DynamicRadii::new(Direction::Upload, Radii::default(), 3_000, band_config());
        // 2 kB/s in the realtime band with a 1 kB/s share.
        radii.record(Tier::RealTime, 2_000, 0);
        radii.record(Tier::RealTime, 1, 1_000);
        radii.tick(
            1_000,
            &[10.0, 20.0, 30.0, 200.0],
            &[10.0, 20.0, 30.0, 200.0],
            &UpdateRates::default(),
        );
        assert!(
            radii.current().realtime < 30.0,
            "farthest realtime peer should be kicked: {:?}",
            radii.current()
        );
        assert!(
            radii.current().tier_for(30.0) >= Tier::LowFreq,
            "the peer should now be low-frequency"
        );
    }

    #[test]
    fn under_budget_grows_one_player_into_the_band() {
        let mut radii =
            DynamicRadii::new(Direction::Upload, Radii::default(), 3_000, band_config());
        radii.record(Tier::RealTime, 1, 0);
        radii.record(Tier::RealTime, 1, 1_000);
        radii.tick(1_000, &[10.0], &[10.0, 300.0], &UpdateRates::default());
        assert_eq!(radii.current().realtime, 300.0);
        assert_eq!(radii.current().tier_for(300.0), Tier::RealTime);
    }

    #[test]
    fn grow_is_limited_to_the_next_band() {
        let mut radii =
            DynamicRadii::new(Direction::Upload, Radii::default(), 3_000, band_config());
        radii.record(Tier::RealTime, 1, 0);
        radii.record(Tier::RealTime, 1, 1_000);
        radii.tick(1_000, &[10.0], &[10.0, 5_000.0], &UpdateRates::default());
        assert!(
            radii.current().realtime <= radii.current().lowfreq,
            "realtime may not jump over the low-frequency band"
        );
    }

    #[test]
    fn observed_usage_is_reported_per_band() {
        let mut radii =
            DynamicRadii::new(Direction::Upload, Radii::default(), 3_000, band_config());
        radii.record(Tier::LowFreq, 250, 0);
        radii.record(Tier::LowFreq, 250, 1_000);
        let adjustments = radii.tick(1_000, &[300.0], &[300.0], &UpdateRates::default());
        let snapshot = radii.snapshot();
        assert!((snapshot[1].used_bps - 500.0).abs() < 1.0);
        assert!((snapshot[1].budget_bps - 1_000.0).abs() < 0.01);
        assert!(adjustments.is_empty() || adjustments.len() <= 3);
    }

    #[test]
    fn disabled_adaptation_only_measures() {
        let mut config = band_config();
        config.enabled = false;
        let mut radii = DynamicRadii::new(Direction::Upload, Radii::default(), 3_000, config);
        radii.record(Tier::RealTime, 2_000, 0);
        radii.record(Tier::RealTime, 1, 1_000);
        radii.tick(
            1_000,
            &[10.0, 20.0, 30.0],
            &[10.0, 20.0, 30.0],
            &UpdateRates::default(),
        );
        assert_eq!(radii.current(), Radii::default());
    }

    #[test]
    fn plan_uses_the_max_of_both_directions() {
        let peers = vec![
            PeerView {
                id: PeerId::from_u64(1),
                distance: 10.0,
                send_tier: Tier::Gossip,
                recv_tier: Tier::RealTime,
            },
            PeerView {
                id: PeerId::from_u64(2),
                distance: 20.0,
                send_tier: Tier::None,
                recv_tier: Tier::Gossip,
            },
            PeerView {
                id: PeerId::from_u64(3),
                distance: 200.0,
                send_tier: Tier::None,
                recv_tier: Tier::None,
            },
        ];
        let plan = plan_connections(&peers, &Radii::default(), &Radii::default(), 4);
        assert_eq!(plan.active, vec![PeerId::from_u64(1), PeerId::from_u64(2)]);
    }
}
