use std::collections::{HashMap, HashSet};

use crate::dht::{self, RoutingTable};
use crate::identity::{fnv1a64, PeerId};
use crate::interest::{
    may_share, plan_connections, select_gossip_targets, BandConfig, BandSnapshot, Direction,
    DynamicRadii, PeerView, Radii, Tier, UpdateRates,
};
use crate::math::Vec3;
use crate::protocol::{Body, Envelope, PeerDescriptor, MAX_RELAY_FRAME};
use crate::transport::{Endpoint, Inbound, Transport};

const HELLO_RETRY_MS: u64 = 1000;
const HELLO_BURST_PER_TICK: usize = 2;
const MAX_GOSSIP_SHARE: usize = 32;
const MAX_GOSSIP_INGEST: usize = 128;
/// After this many unanswered direct hellos, also try reaching a peer through a
/// relay hub (the bootstrap seed).
const RELAY_HELLO_AFTER: u32 = 2;
const RELAY_HELLO_INTERVAL_MS: u64 = 1500;
const MAX_RELIABLE_ATTEMPTS: u32 = 6;
const RETRY_BACKOFF_MS: u64 = 250;
const MAX_RETRY_BACKOFF_MS: u64 = 5_000;
const CANDIDATE_TIMEOUT_MS: u64 = 120_000;
const MAX_CANDIDATES: usize = 4096;
const MAX_RELAYS_PER_TICK: usize = 256;
/// UDP probe cadence per peer.
const FAST_PROBE_INTERVAL_MS: u64 = 5_000;
/// Punch cadence while a fast path is being established.
const FAST_PUNCH_INTERVAL_MS: u64 = 1_000;
/// Keepalive cadence once a UDP fast path is established.
const FAST_KEEPALIVE_MS: u64 = 10_000;
/// Drop a fast path after this long without inbound UDP traffic.
const FAST_PATH_TIMEOUT_MS: u64 = 30_000;
/// Datagrams larger than this fall back to the reliable TCP path.
const FAST_MAX_DATAGRAM: usize = 1_200;
const FAST_BURST_PER_TICK: usize = 8;
/// Location announcements fan out to the closest known peers and are forwarded
/// only towards keys closer to the target.
const LOCATE_FANOUT: usize = 3;
/// Neighbour-cell announcements and every forwarded hop go to one peer only.
const LOCATE_FORWARD_FANOUT: usize = 1;
const LOCATE_TTL: u8 = 4;
/// A `(origin, key)` Locate seen within this window is dropped as a duplicate.
const LOCATE_SEEN_MS: u64 = 20_000;

/// Configuration for a [`Node`].
#[derive(Clone, Debug)]
pub struct NodeConfig {
    /// Derived from the session/map key (see [`crate::identity::session_id`]).
    pub session: u64,
    /// Starting upload radii (what we send).
    pub upload_radii: Radii,
    /// Starting download radii (what we want to receive).
    pub download_radii: Radii,
    pub rates: UpdateRates,
    /// Upload target in bytes/sec; one third is budgeted to each radius.
    pub upload_bps: u32,
    /// Download target in bytes/sec; one third is budgeted to each radius.
    pub download_bps: u32,
    /// Adaptive radius tuning.
    pub band: BandConfig,
    /// Token bucket capacity. Also the largest burst in one tick.
    pub burst_bytes: u32,
    pub max_connections: usize,
    pub gossip_fanout: usize,
    pub gossip_interval_ms: u64,
    pub bootstrap_interval_ms: u64,
    pub bootstrap_seeds: Vec<Endpoint>,
    /// Answer `BootstrapRequest`s. Turn on for the seed node of a swarm.
    pub advertise_as_bootstrap: bool,
    /// Endpoints of relay-capable peers (normally the bootstrap seed). When a
    /// direct connection to a peer cannot be established — typically because
    /// both peers are behind NAT — frames are tunnelled through the first
    /// reachable one of these.
    pub relay_via: Vec<Endpoint>,
    /// Forward [`Body::Relay`] frames between other peers. Enable on the seed.
    pub relay_for_others: bool,
    /// Hide this peer's endpoints and force all peer traffic through a relay hub.
    pub private_mode: bool,
    pub peer_timeout_ms: u64,
}

impl Default for NodeConfig {
    fn default() -> Self {
        Self {
            session: 0,
            upload_radii: Radii::default(),
            download_radii: Radii::default(),
            rates: UpdateRates::default(),
            upload_bps: 96 * 1024,
            download_bps: 384 * 1024,
            band: BandConfig::default(),
            burst_bytes: 32 * 1024,
            max_connections: 32,
            gossip_fanout: 3,
            gossip_interval_ms: 2000,
            bootstrap_interval_ms: 2000,
            bootstrap_seeds: Vec::new(),
            advertise_as_bootstrap: false,
            relay_via: Vec::new(),
            relay_for_others: false,
            private_mode: false,
            peer_timeout_ms: 15_000,
        }
    }
}

impl NodeConfig {
    pub fn new(session: u64) -> Self {
        Self {
            session,
            ..Self::default()
        }
    }
}

/// Accounts accepted for private/relay-only peers. Only the seed needs these.
#[derive(Clone, Default)]
struct HiddenAuth {
    require: bool,
    tokens: std::collections::HashSet<String>,
}

/// Observability snapshot for one known peer.
#[derive(Clone, Debug)]
pub struct PeerSnapshot {
    pub id: PeerId,
    /// TCP endpoint used to dial this peer directly.
    pub endpoint: Endpoint,
    pub position: Vec3,
    pub distance: f32,
    /// Highest of the two directional tiers (for display/back-compat).
    pub tier: Tier,
    pub send_tier: Tier,
    pub recv_tier: Tier,
    pub active: bool,
    pub connected: bool,
    pub relayed: bool,
    /// Hidden peer that is reachable only through the relay hub.
    pub relay_only: bool,
    /// True when a direct UDP fast path is established.
    pub fast: bool,
    /// Observed/self-advertised P2P UDP endpoint, if any.
    pub udp_endpoint: Endpoint,
    pub last_heard_ms: u64,
    pub location_key: Option<u64>,
}

#[derive(Clone, Copy, Debug, Default)]
pub struct NodeStats {
    pub peers_known: usize,
    pub active: usize,
    pub realtime: usize,
    pub lowfreq: usize,
    pub gossip: usize,
    pub candidates: usize,
    /// Peers whose traffic currently travels through a relay hub.
    pub relayed: usize,
    /// Peers using the relay-only private proxy.
    pub hidden: usize,
    /// Established direct UDP fast paths.
    pub fast_paths: usize,
    pub fast_bytes_sent: u64,
    pub fast_messages_sent: u64,
    pub bytes_sent: u64,
    pub messages_sent: u64,
    pub bytes_dropped: u64,
    pub last_utilisation: f32,
    pub bucket_tokens: f32,
}

/// DHT location-routing observability.
#[derive(Clone, Copy, Debug, Default)]
pub struct DhtStats {
    pub location_key: u64,
    pub announcements: u64,
    pub locate_messages: u64,
    pub received: u64,
    pub forwarded: u64,
    pub bootstraps: u64,
    pub duplicates: u64,
    pub last_announce_ms: u64,
    pub buckets: usize,
    pub non_empty_buckets: usize,
    pub contacts: usize,
    pub findnode_sent: u64,
    pub findnode_received: u64,
}

/// Events surfaced to the game/application layer.
#[derive(Clone, Debug, PartialEq)]
pub enum NodeEvent {
    Discovered {
        id: PeerId,
        position: Vec3,
        distance: f32,
    },
    Connected {
        id: PeerId,
    },
    Disconnected {
        id: PeerId,
        reason: &'static str,
    },
    Activated {
        id: PeerId,
        send_tier: Tier,
        recv_tier: Tier,
    },
    Deactivated {
        id: PeerId,
    },
    /// An already-active peer moved from the gossip band into a data band.
    /// Listeners should replay their world snapshot, because spawns/edit
    /// broadcasts sent earlier were intentionally not delivered at gossip tier.
    Promoted {
        id: PeerId,
        from_send: Tier,
        to_send: Tier,
        from_recv: Tier,
        to_recv: Tier,
    },
    /// An already-active peer moved from a data band back to gossip-only. The
    /// listener should remove that peer's vehicles (they will be replayed if it
    /// is promoted again).
    Demoted {
        id: PeerId,
        from_send: Tier,
        to_send: Tier,
        from_recv: Tier,
        to_recv: Tier,
    },
    Moved {
        id: PeerId,
        position: Vec3,
        tier: Tier,
    },
    DhtReceived {
        peer: PeerId,
        key: u64,
        ttl: u8,
        forwarded: usize,
        terminal: bool,
    },
    DhtBootstrap {
        peer: PeerId,
        key: u64,
    },
    FastPathEstablished {
        id: PeerId,
    },
    /// A dynamic radius moved because its bandwidth share was over/under used.
    RadiusChanged {
        direction: Direction,
        tier: Tier,
        from: f32,
        to: f32,
    },
    /// The seed refused a private peer because its proxy token was missing or
    /// revoked.
    AuthRejected {
        id: PeerId,
    },
    FastPathLost {
        id: PeerId,
    },
    StateReceived {
        owner: PeerId,
        position: Vec3,
        payload: Vec<u8>,
    },
    /// A reliable application message from a peer.
    AppReceived {
        owner: PeerId,
        position: Vec3,
        payload: Vec<u8>,
    },
    BootstrapResult {
        peers: usize,
    },
    BandwidthDropped {
        bytes: usize,
        messages: usize,
    },
}

struct PeerState {
    descriptor: PeerDescriptor,
    /// Position in our local frame after any floating-origin conversion.
    position_override: Option<Vec3>,
    /// Location quadtree key after local-frame conversion.
    location_key: Option<u64>,
    distance: f32,
    /// Tier for data we send to this peer.
    send_tier: Tier,
    /// Tier for data we receive from this peer.
    recv_tier: Tier,
    active: bool,
    connected: bool,
    last_heard: u64,
    /// Sequence space of the reliable/main transport.
    last_seq: u64,
    /// Separate sequence space for the lossy UDP fast path, so a fast position
    /// update can never make the receiver drop a newer reliable app packet.
    last_fast_seq: u64,
    /// Bearer token last presented in the handshake (seed-side auth).
    auth_token: String,
    /// The peer's UDP endpoint as observed directly by us; takes precedence over
    /// its self-advertised endpoint (which is often a private LAN address).
    observed_udp: Option<Endpoint>,
    next_update: u64,
    last_state_sent: u64,
}

struct Candidate {
    descriptor: PeerDescriptor,
    last_hello_ms: u64,
    /// Unanswered direct hellos. Once this is high enough we also try the relay.
    direct_hellos: u32,
    last_relay_hello_ms: u64,
    last_refresh_ms: u64,
    /// A cached/bootstrap seed may be dialled even outside the gossip radius.
    bootstrap: bool,
}

/// A peer remembered for the on-disk bootstrap cache.
#[derive(Clone, Debug)]
pub struct KnownPeer {
    pub descriptor: PeerDescriptor,
    /// Node-relative timestamp (milliseconds) of the last contact.
    pub last_seen_ms: u64,
    /// True for a relay/bootstrap seed (dialled even if far away).
    pub bootstrap: bool,
}

struct Outgoing {
    to: Option<PeerId>,
    addr: Endpoint,
    bytes: Vec<u8>,
    priority: Tier,
    /// Reliable messages are retried next tick if the token bucket is empty, and
    /// with backoff if the transport reports a failure.
    reliable: bool,
    /// May use an established UDP fast path if the message is small enough.
    fast_ok: bool,
    /// Which radius's share this message's bytes are charged to.
    account_band: Option<Tier>,
    attempts: u32,
    next_try_ms: u64,
}

const MAX_RELIABLE_BACKLOG: usize = 4096;

struct TokenBucket {
    capacity: f32,
    tokens: f32,
    refill_per_ms: f32,
    last_ms: u64,
}

impl TokenBucket {
    fn new(bps: u32, burst: u32) -> Self {
        let capacity = burst.max(1) as f32;
        Self {
            capacity,
            tokens: capacity,
            refill_per_ms: bps.max(1) as f32 / 1000.0,
            last_ms: 0,
        }
    }

    fn set_rate(&mut self, bps: u32, burst: u32) {
        self.refill_per_ms = bps.max(1) as f32 / 1000.0;
        self.capacity = burst.max(1) as f32;
        self.tokens = self.tokens.min(self.capacity);
    }

    fn refill(&mut self, now: u64) {
        if now > self.last_ms {
            let dt = (now - self.last_ms) as f32;
            self.tokens = (self.tokens + dt * self.refill_per_ms).min(self.capacity);
            self.last_ms = now;
        }
    }

    fn try_take(&mut self, bytes: usize, now: u64) -> bool {
        self.refill(now);
        let need = bytes as f32;
        if self.tokens >= need {
            self.tokens -= need;
            true
        } else if need > self.capacity {
            // A single message larger than the bucket (e.g. a world snapshot)
            // would otherwise never be sendable. Let it through and drain the
            // bucket; the next refills restore the normal rate.
            self.tokens = 0.0;
            true
        } else {
            false
        }
    }
}

#[derive(Clone, Debug)]
struct DhtLookup {
    target: u64,
    queried: std::collections::HashSet<PeerId>,
    started_ms: u64,
}

/// A peer-to-peer node. Every participant runs one of these; there is no
/// authoritative server after bootstrap.
pub struct Node {
    transport: Box<dyn Transport>,
    /// Optional unreliable UDP transport used for direct, hole-punched position
    /// traffic. Reliable state always uses `transport`.
    fast: Option<Box<dyn Transport>>,
    /// The endpoint we advertise for our UDP socket (local until a peer reports
    /// the NAT-observed address).
    fast_public_endpoint: Endpoint,
    /// Peers with an established direct UDP path, and their observed endpoints.
    fast_paths: HashMap<PeerId, Endpoint>,
    fast_last_inbound: HashMap<PeerId, u64>,
    fast_last_probe: HashMap<PeerId, u64>,
    fast_last_keepalive: HashMap<PeerId, u64>,
    fast_last_punch: HashMap<PeerId, u64>,
    config: NodeConfig,
    position: Vec3,
    location_key: u64,
    routing: RoutingTable,
    known_keys: HashMap<PeerId, u64>,
    dht_lookup: Option<DhtLookup>,
    locate_announcements: u64,
    locate_messages: u64,
    locate_received: u64,
    locate_forwarded: u64,
    locate_bootstraps: u64,
    locate_duplicates: u64,
    /// `(origin, key)` -> expiry of recently handled Locate messages.
    locate_seen: HashMap<(PeerId, u64), u64>,
    findnode_sent: u64,
    findnode_received: u64,
    last_locate_announce: u64,
    upload_radii: DynamicRadii,
    download_radii: DynamicRadii,
    peers: HashMap<PeerId, PeerState>,
    candidates: HashMap<PeerId, Candidate>,
    /// Peers we can only reach through a relay hub, and the hub endpoint itself.
    relay_peers: HashMap<PeerId, Endpoint>,
    hub_token: String,
    hidden_auth: HiddenAuth,
    blocked_peers: std::collections::HashSet<PeerId>,
    seed_hello_nonces: std::collections::HashSet<u64>,
    relay_hub_ids: std::collections::HashSet<PeerId>,
    next_private_keepalive: u64,
    /// Relayed frames forwarded during the current tick (abuse guard).
    relays_this_tick: usize,
    bucket: TokenBucket,
    outbox: Vec<Outgoing>,
    seq: u64,
    now: u64,
    last_tick: u64,
    next_gossip: u64,
    next_bootstrap: u64,
    gossip_round: u64,
    game_payload: Vec<u8>,
    game_seq: u64,
    last_util: f32,
    stats: NodeStats,
}

impl Node {
    pub fn new(id: PeerId, config: NodeConfig, transport: Box<dyn Transport>) -> Self {
        debug_assert_eq!(
            id,
            transport.local_id(),
            "transport must already own this peer id"
        );
        let bucket = TokenBucket::new(config.upload_bps, config.burst_bytes);
        let upload_radii = DynamicRadii::new(
            Direction::Upload,
            config.upload_radii,
            config.upload_bps,
            config.band,
        );
        let download_radii = DynamicRadii::new(
            Direction::Download,
            config.download_radii,
            config.download_bps,
            config.band,
        );
        Self {
            transport,
            fast: None,
            fast_public_endpoint: Vec::new(),
            fast_paths: HashMap::new(),
            fast_last_inbound: HashMap::new(),
            fast_last_probe: HashMap::new(),
            fast_last_keepalive: HashMap::new(),
            fast_last_punch: HashMap::new(),
            config,
            position: Vec3::ZERO,
            location_key: 0,
            routing: RoutingTable::new(),
            known_keys: HashMap::new(),
            dht_lookup: None,
            locate_announcements: 0,
            locate_messages: 0,
            locate_received: 0,
            locate_forwarded: 0,
            locate_bootstraps: 0,
            locate_duplicates: 0,
            locate_seen: HashMap::new(),
            findnode_sent: 0,
            findnode_received: 0,
            last_locate_announce: 0,
            upload_radii,
            download_radii,
            peers: HashMap::new(),
            candidates: HashMap::new(),
            relay_peers: HashMap::new(),
            hub_token: String::new(),
            hidden_auth: HiddenAuth::default(),
            blocked_peers: std::collections::HashSet::new(),
            seed_hello_nonces: std::collections::HashSet::new(),
            relay_hub_ids: std::collections::HashSet::new(),
            next_private_keepalive: 0,
            relays_this_tick: 0,
            bucket,
            outbox: Vec::new(),
            seq: 0,
            now: 0,
            last_tick: 0,
            next_gossip: 0,
            next_bootstrap: 0,
            gossip_round: 0,
            game_payload: Vec::new(),
            game_seq: 0,
            last_util: 0.0,
            stats: NodeStats::default(),
        }
    }

    /// Attach the optional UDP fast-path transport. It carries only small,
    /// unreliable messages (positions/controller state); reliable state stays on
    /// the main transport.
    pub fn attach_fast_transport(&mut self, transport: Box<dyn Transport>) {
        if self.config.private_mode {
            // A private peer must not expose a UDP endpoint.
            return;
        }
        self.fast_public_endpoint = transport.local_endpoint();
        self.fast = Some(transport);
    }

    /// Override the advertised UDP endpoint (e.g. with a port-forwared address).
    pub fn set_fast_public_endpoint(&mut self, endpoint: impl Into<Endpoint>) {
        let endpoint = endpoint.into();
        if !endpoint.is_empty() {
            self.fast_public_endpoint = endpoint;
        }
    }

    pub fn fast_enabled(&self) -> bool {
        self.fast.is_some()
    }

    /// Update the endpoint we advertise over TCP (e.g. after port forwarding).
    pub fn set_advertised_endpoint(&mut self, endpoint: impl Into<Endpoint>) {
        let endpoint = endpoint.into();
        if !endpoint.is_empty() {
            self.transport.set_advertised_endpoint(endpoint);
        }
    }

    pub fn fast_path_count(&self) -> usize {
        self.fast_paths.len()
    }

    pub fn fast_public_endpoint(&self) -> &Endpoint {
        &self.fast_public_endpoint
    }

    pub fn local_id(&self) -> PeerId {
        self.transport.local_id()
    }

    pub fn local_endpoint(&self) -> Endpoint {
        self.transport.local_endpoint()
    }

    pub fn position(&self) -> Vec3 {
        self.position
    }

    pub fn set_position(&mut self, position: Vec3) {
        self.position = position;
    }

    /// Override a peer's position for local interest calculations. The wire
    /// descriptor remains untouched; Earth agents use this to convert remote
    /// floating-origin coordinates into their own frame.
    pub fn set_peer_position_override(&mut self, id: PeerId, position: Option<Vec3>) {
        if let Some(peer) = self.peers.get_mut(&id) {
            peer.position_override = position;
        }
    }

    pub fn peer_raw_position(&self, id: PeerId) -> Option<Vec3> {
        self.peers.get(&id).map(|peer| peer.descriptor.position)
    }

    pub fn set_location_key(&mut self, key: u64) {
        self.location_key = key & dht::KEY_MASK;
        self.routing.set_local(self.location_key);
        self.rebuild_routing();
    }

    pub fn set_peer_location_key(&mut self, id: PeerId, key: Option<u64>) {
        if let Some(peer) = self.peers.get_mut(&id) {
            peer.location_key = key;
            match key {
                Some(key) => {
                    self.known_keys.insert(id, key & dht::KEY_MASK);
                    self.routing.upsert(id, key & dht::KEY_MASK, self.now);
                }
                None => {
                    self.known_keys.remove(&id);
                    self.routing.remove(id);
                }
            }
        }
    }

    fn rebuild_routing(&mut self) {
        let local = self.location_key;
        self.routing.set_local(local);
        for peer in self.peers.values() {
            if let Some(key) = peer.location_key {
                self.routing
                    .upsert(peer.descriptor.id, key & dht::KEY_MASK, self.now);
            }
        }
    }

    fn dht_closest(&self, target: u64, count: usize) -> Vec<(u64, PeerDescriptor)> {
        let mut out: Vec<(u64, PeerDescriptor)> = self
            .routing
            .closest(target, dht::K)
            .into_iter()
            .filter_map(|(id, key)| {
                let descriptor =
                    self.peers
                        .get(&id)
                        .map(|peer| &peer.descriptor)
                        .or_else(|| {
                            self.candidates
                                .get(&id)
                                .map(|candidate| &candidate.descriptor)
                        })?;
                if descriptor.endpoint.is_empty() {
                    return None;
                }
                Some((key, descriptor.clone()))
            })
            .collect();
        if out.len() < count {
            for peer in self.peers.values() {
                if let Some(key) = peer.location_key {
                    if !out.iter().any(|(_, d)| d.id == peer.descriptor.id)
                        && !peer.descriptor.endpoint.is_empty()
                    {
                        out.push((key, peer.descriptor.clone()));
                    }
                }
            }
        }
        out.sort_by_key(|(key, _)| key ^ target);
        out.truncate(count);
        out
    }

    fn start_dht_lookup(&mut self, target: u64, now: u64) {
        self.dht_lookup = Some(DhtLookup {
            target,
            queried: std::collections::HashSet::new(),
            started_ms: now,
        });
        self.query_dht(now);
    }

    fn query_dht(&mut self, now: u64) {
        let Some(lookup) = self.dht_lookup.clone() else {
            return;
        };
        if lookup.queried.len() >= dht::MAX_LOOKUP_QUERIES {
            return;
        }
        let target = lookup.target;
        let mut sent = 0usize;
        for (_, descriptor) in self.dht_closest(target, dht::K) {
            if lookup.queried.contains(&descriptor.id) || descriptor.id == self.local_id() {
                continue;
            }
            if sent >= dht::ALPHA {
                break;
            }
            if descriptor.endpoint.is_empty() {
                continue;
            }
            if let Some(lookup) = self.dht_lookup.as_mut() {
                lookup.queried.insert(descriptor.id);
            }
            self.findnode_sent += 1;
            self.queue_control_band(
                Some(descriptor.id),
                descriptor.endpoint,
                Body::FindNode { target },
                Some(Tier::Gossip),
                now,
            );
            sent += 1;
        }
    }

    /// One location key per player we know about (connected peers and
    /// candidates), for sizing the neighbour search.
    pub fn known_location_keys(&self) -> Vec<u64> {
        let mut keys: HashMap<PeerId, u64> = self
            .known_keys
            .iter()
            .filter(|(id, _)| self.peers.contains_key(id) || self.candidates.contains_key(id))
            .map(|(id, key)| (*id, *key))
            .collect();
        for peer in self.peers.values() {
            if let Some(key) = peer.location_key {
                keys.insert(peer.descriptor.id, key & dht::KEY_MASK);
            }
        }
        keys.remove(&self.local_id());
        keys.into_values().collect()
    }

    /// Peers closest to `target` by location key, with their endpoints.
    fn locate_targets(&self, target: u64, count: usize) -> Vec<(u64, PeerId, Endpoint)> {
        let mut targets: Vec<(u64, PeerId, Endpoint)> = self
            .peers
            .values()
            .filter_map(|peer| {
                let peer_key = peer.location_key?;
                let endpoint = peer.descriptor.endpoint.clone();
                if endpoint.is_empty() {
                    return None;
                }
                Some((peer_key ^ target, peer.descriptor.id, endpoint))
            })
            .collect();
        targets.sort_by_key(|(distance, _, _)| *distance);
        targets.truncate(count);
        targets
    }

    /// Announce our location key toward the peers closest to it, and toward
    /// `neighbours` (keys of adjacent quadtree cells, see
    /// [`dht::corner_neighbour_keys`]) so peers just across a cell boundary
    /// are found too. Returns the number of Locate messages sent. No wire
    /// descriptor is changed; this is a routing hint used to bootstrap nearby
    /// peers.
    pub fn announce_location(&mut self, key: u64, neighbours: &[u64]) -> usize {
        self.location_key = key;
        let now = self.now;
        let mut sends: Vec<(u64, PeerId, Endpoint)> = self
            .locate_targets(key, LOCATE_FANOUT)
            .into_iter()
            .map(|(_, id, endpoint)| (key, id, endpoint))
            .collect();
        for &target in neighbours {
            if target == key {
                continue;
            }
            for (_, id, endpoint) in self.locate_targets(target, LOCATE_FORWARD_FANOUT) {
                sends.push((target, id, endpoint));
            }
        }
        if sends.is_empty() {
            return 0;
        }
        let origin = self.local_descriptor(now);
        self.locate_announcements += 1;
        self.last_locate_announce = now;
        self.start_dht_lookup(key, now);
        let count = sends.len();
        for (target, id, endpoint) in sends {
            self.locate_messages += 1;
            self.queue_control_band(
                Some(id),
                endpoint,
                Body::Locate {
                    origin: origin.clone(),
                    key: target,
                    ttl: LOCATE_TTL,
                },
                Some(Tier::Gossip),
                now,
            );
        }
        count
    }

    pub fn dht_stats(&self) -> DhtStats {
        DhtStats {
            location_key: self.location_key,
            announcements: self.locate_announcements,
            locate_messages: self.locate_messages,
            received: self.locate_received,
            forwarded: self.locate_forwarded,
            bootstraps: self.locate_bootstraps,
            duplicates: self.locate_duplicates,
            last_announce_ms: self.last_locate_announce,
            buckets: self.routing.bucket_count(),
            non_empty_buckets: self.routing.non_empty_buckets(),
            contacts: self.routing.len(),
            findnode_sent: self.findnode_sent,
            findnode_received: self.findnode_received,
        }
    }

    fn peer_effective_position(peer: &PeerState) -> Vec3 {
        peer.position_override.unwrap_or(peer.descriptor.position)
    }

    pub fn upload_radii(&self) -> Radii {
        self.upload_radii.current()
    }

    pub fn download_radii(&self) -> Radii {
        self.download_radii.current()
    }

    pub fn bands(&self) -> BandSnapshot {
        BandSnapshot {
            upload: self.upload_radii.snapshot(),
            download: self.download_radii.snapshot(),
        }
    }

    pub fn upload_bps(&self) -> u32 {
        self.config.upload_bps
    }

    pub fn download_bps(&self) -> u32 {
        self.config.download_bps
    }

    pub fn config(&self) -> &NodeConfig {
        &self.config
    }

    pub fn stats(&self) -> NodeStats {
        self.stats
    }

    /// Change the upload target at runtime.
    pub fn set_upload_bps(&mut self, bps: u32) {
        self.config.upload_bps = bps.max(1);
        self.bucket
            .set_rate(self.config.upload_bps, self.config.burst_bytes);
        self.upload_radii.set_total_bps(self.config.upload_bps);
    }

    /// Change the download target at runtime.
    pub fn set_download_bps(&mut self, bps: u32) {
        self.config.download_bps = bps.max(1);
        self.download_radii.set_total_bps(bps);
    }

    /// Bearer token presented in `Hello` when this node is private.
    pub fn set_hub_token(&mut self, token: impl Into<String>) {
        self.hub_token = token.into();
    }

    /// True when this node answers bootstrap requests and relays for others.
    pub fn hosting(&self) -> bool {
        self.config.advertise_as_bootstrap && self.config.relay_for_others
    }

    /// Enable/disable public hosting (bootstrap answers + relay forwarding).
    pub fn set_hosting(&mut self, hosting: bool) {
        self.config.advertise_as_bootstrap = hosting;
        self.config.relay_for_others = hosting;
    }

    /// Add a bootstrap/relay endpoint discovered through the dashboard at
    /// runtime and immediately introduce ourselves to it.
    pub fn add_bootstrap_seed(&mut self, seed: Endpoint) {
        if seed.is_empty() || seed == self.local_endpoint() {
            return;
        }
        if !self
            .config
            .bootstrap_seeds
            .iter()
            .any(|known| known == &seed)
        {
            self.config.bootstrap_seeds.push(seed.clone());
        }
        if !self.config.relay_via.iter().any(|known| known == &seed) {
            self.config.relay_via.push(seed);
        }
        self.next_bootstrap = 0;
        self.maybe_bootstrap(self.now);
    }

    /// Configure the seed's private-proxy account check.
    pub fn set_hidden_auth(&mut self, require: bool, tokens: Vec<String>) {
        self.hidden_auth = HiddenAuth {
            require,
            tokens: tokens.into_iter().collect(),
        };
        if !self.hidden_auth.require {
            self.blocked_peers.clear();
            return;
        }
        let now = self.now;
        let rejected: Vec<PeerId> = self
            .peers
            .iter()
            .filter(|(_, peer)| {
                peer.descriptor.relay_only && !self.hidden_auth.tokens.contains(&peer.auth_token)
            })
            .map(|(id, _)| *id)
            .collect();
        for id in rejected {
            self.peers.remove(&id);
            self.relay_peers.remove(&id);
            self.candidates.remove(&id);
            self.blocked_peers.insert(id);
            // Stop the peer immediately; it will retry its Hello and be checked.
            self.queue_control(Some(id), Vec::new(), Body::Bye { reason: 3 }, now);
        }
    }

    /// Publish the latest game snapshot. It rides along with position updates at
    /// each peer's tier cadence instead of being broadcast to everyone.
    pub fn publish_state(&mut self, payload: Vec<u8>) -> u64 {
        self.game_seq = self.game_seq.wrapping_add(1);
        self.game_payload = payload;
        self.game_seq
    }

    pub fn peers(&self) -> Vec<PeerSnapshot> {
        let mut out: Vec<PeerSnapshot> = self
            .peers
            .values()
            .map(|p| PeerSnapshot {
                id: p.descriptor.id,
                endpoint: p.descriptor.endpoint.clone(),
                position: Self::peer_effective_position(p),
                distance: p.distance,
                tier: p.send_tier.max(p.recv_tier),
                send_tier: p.send_tier,
                recv_tier: p.recv_tier,
                active: p.active,
                connected: p.connected,
                relayed: self.relay_peers.contains_key(&p.descriptor.id),
                relay_only: p.descriptor.relay_only,
                fast: self.fast_paths.contains_key(&p.descriptor.id),
                udp_endpoint: p
                    .observed_udp
                    .clone()
                    .unwrap_or_else(|| p.descriptor.udp_endpoint.clone()),
                last_heard_ms: p.last_heard,
                location_key: p.location_key,
            })
            .collect();
        out.sort_by(|a, b| a.distance.total_cmp(&b.distance));
        out
    }

    pub fn peer_snapshot(&self, id: PeerId) -> Option<PeerSnapshot> {
        self.peers.get(&id).map(|p| PeerSnapshot {
            id,
            endpoint: p.descriptor.endpoint.clone(),
            position: p.descriptor.position,
            distance: p.distance,
            tier: p.send_tier.max(p.recv_tier),
            send_tier: p.send_tier,
            recv_tier: p.recv_tier,
            active: p.active,
            connected: p.connected,
            relayed: self.relay_peers.contains_key(&id),
            relay_only: p.descriptor.relay_only,
            fast: self.fast_paths.contains_key(&id),
            udp_endpoint: p
                .observed_udp
                .clone()
                .unwrap_or_else(|| p.descriptor.udp_endpoint.clone()),
            last_heard_ms: p.last_heard,
            location_key: p.location_key,
        })
    }

    /// Advance the engine. All time is caller-supplied milliseconds, making the
    /// engine deterministic and testable.
    pub fn tick(&mut self, now: u64) -> Vec<NodeEvent> {
        self.now = now;
        self.relays_this_tick = 0;
        let mut events = Vec::new();

        if self.last_tick == 0 {
            self.last_tick = now;
        }
        let dt = now.saturating_sub(self.last_tick).clamp(1, 1000);
        self.last_tick = now;

        let inbox = self.transport.poll();
        for packet in inbox {
            self.handle_inbound(packet, now, &mut events);
        }
        if self.fast.is_some() {
            let fast_inbox: Vec<Inbound> = self
                .fast
                .as_mut()
                .map(|transport| transport.poll())
                .unwrap_or_default();
            for packet in fast_inbox {
                self.handle_fast_inbound(packet, now, &mut events);
            }
        }

        self.expire_peers(now, &mut events);
        self.expire_candidates(now);
        self.adapt_radii(now, &mut events);
        self.recompute(now, &mut events);
        self.maybe_bootstrap(now);
        self.queue_candidate_hellos(now);
        self.maintain_fast_paths(now, &mut events);
        if self.config.private_mode && now >= self.next_private_keepalive {
            self.next_private_keepalive = now + 5_000;
            for hub in self.relay_hubs() {
                let nonce = self.nonce(now, 0x51);
                self.queue_control(None, hub, Body::Ping { nonce }, now);
            }
        }

        if now >= self.next_gossip {
            self.queue_gossip(now);
            self.next_gossip = now + self.config.gossip_interval_ms.max(10);
            self.gossip_round = self.gossip_round.wrapping_add(1);
        }

        self.queue_updates(now);
        self.flush(now, dt, &mut events);

        self.refresh_stats();
        events
    }

    // -----------------------------------------------------------------------
    // Inbound
    // -----------------------------------------------------------------------

    fn handle_inbound(&mut self, packet: Inbound, now: u64, events: &mut Vec<NodeEvent>) {
        let envelope = match Envelope::decode(&packet.data) {
            Ok(env) => env,
            Err(_) => return,
        };
        if self.config.session != envelope.session {
            return;
        }
        // Bind this peer to the socket the frame actually arrived on. For an
        // accepted TCP connection this is the only usable reply path.
        if !packet.reply.is_empty() {
            self.transport.learn(envelope.sender, &packet.reply);
        }
        self.process_envelope(
            envelope,
            packet.data.len(),
            &packet.addr,
            &packet.reply,
            false,
            false,
            now,
            events,
        );
    }

    fn fast_transport_send(&mut self, to: Option<PeerId>, addr: &[u8], data: &[u8]) -> bool {
        let sent = match self.fast.as_mut() {
            Some(fast) => fast.send(to, addr, data).is_ok(),
            None => false,
        };
        if sent {
            self.stats.fast_bytes_sent =
                self.stats.fast_bytes_sent.saturating_add(data.len() as u64);
            self.stats.fast_messages_sent = self.stats.fast_messages_sent.saturating_add(1);
        }
        sent
    }

    fn is_relay_hub_endpoint(&self, endpoint: &[u8]) -> bool {
        !endpoint.is_empty()
            && (self.config.bootstrap_seeds.iter().any(|e| e == endpoint)
                || self.config.relay_via.iter().any(|e| e == endpoint))
    }

    /// Process one datagram from the optional UDP fast path.
    fn handle_fast_inbound(&mut self, packet: Inbound, now: u64, events: &mut Vec<NodeEvent>) {
        let envelope = match Envelope::decode(&packet.data) {
            Ok(envelope) => envelope,
            Err(_) => return,
        };
        if envelope.session != self.config.session || envelope.sender == self.local_id() {
            return;
        }
        let from = envelope.sender;
        if self.blocked_peers.contains(&from) && !matches!(envelope.body, Body::Hello { .. }) {
            return;
        }
        let source: Endpoint = if packet.addr.is_empty() {
            packet.reply.clone()
        } else {
            packet.addr.clone()
        };
        let reply: Endpoint = if packet.reply.is_empty() {
            source.clone()
        } else {
            packet.reply.clone()
        };
        if source.is_empty() {
            return;
        }
        // Any UDP packet from this peer reveals its NAT-observed endpoint. Keep
        // that in preference to the address the peer advertises about itself,
        // which is usually a private LAN address.
        if let Some(peer) = self.peers.get_mut(&from) {
            peer.last_heard = now;
            peer.observed_udp = Some(source.clone());
            peer.descriptor.udp_endpoint = source.clone();
        }
        self.mark_fast_path(from, source.clone(), now, events);

        match &envelope.body {
            Body::UdpProbe { nonce } => {
                let bytes = self.envelope_bytes(
                    now,
                    Body::UdpProbeReply {
                        nonce: *nonce,
                        observed: source,
                    },
                );
                self.fast_transport_send(Some(from), &reply, &bytes);
            }
            Body::UdpProbeReply { observed, .. } => {
                if !observed.is_empty() && *observed != self.fast_public_endpoint {
                    self.fast_public_endpoint = observed.clone();
                }
            }
            Body::Punch { nonce } => {
                let bytes = self.envelope_bytes(now, Body::PunchAck { nonce: *nonce });
                self.fast_transport_send(Some(from), &reply, &bytes);
            }
            Body::PunchAck { .. } => {}
            Body::Relay { .. } => {}
            _ => {
                self.process_envelope(
                    envelope,
                    packet.data.len(),
                    &source,
                    &reply,
                    false,
                    true,
                    now,
                    events,
                );
            }
        }
    }

    fn mark_fast_path(
        &mut self,
        id: PeerId,
        endpoint: Endpoint,
        now: u64,
        events: &mut Vec<NodeEvent>,
    ) {
        self.fast_last_inbound.insert(id, now);
        if self.fast_paths.get(&id) == Some(&endpoint) {
            return;
        }
        let fresh = !self.fast_paths.contains_key(&id);
        self.fast_paths.insert(id, endpoint);
        if fresh {
            events.push(NodeEvent::FastPathEstablished { id });
        }
    }

    /// Probe peers for our observed UDP address and open fast paths to nearby
    /// data peers. Also keeps established paths warm and expires dead ones.
    fn maintain_fast_paths(&mut self, now: u64, events: &mut Vec<NodeEvent>) {
        if self.fast.is_none() {
            return;
        }
        let timeout = FAST_PATH_TIMEOUT_MS;
        let expired: Vec<PeerId> = self
            .fast_paths
            .keys()
            .filter(|id| {
                now.saturating_sub(*self.fast_last_inbound.get(*id).unwrap_or(&0)) > timeout
            })
            .copied()
            .collect();
        for id in expired {
            if self.fast_paths.remove(&id).is_some() {
                self.fast_last_inbound.remove(&id);
                self.fast_last_keepalive.remove(&id);
                events.push(NodeEvent::FastPathLost { id });
            }
        }

        let gossip = self
            .upload_radii
            .current()
            .gossip
            .max(self.download_radii.current().gossip);
        let targets: Vec<(PeerId, Endpoint, bool, bool)> = self
            .peers
            .values()
            .filter_map(|peer| {
                let endpoint = peer.observed_udp.clone().or_else(|| {
                    if peer.descriptor.udp_endpoint.is_empty() {
                        None
                    } else {
                        Some(peer.descriptor.udp_endpoint.clone())
                    }
                })?;
                let hub = self.is_relay_hub_endpoint(&peer.descriptor.endpoint);
                let near = peer.distance <= gossip;
                if !hub && !near {
                    return None;
                }
                let data_peer = peer.active && peer.send_tier.max(peer.recv_tier) >= Tier::LowFreq;
                Some((peer.descriptor.id, endpoint, hub, data_peer))
            })
            .collect();

        let mut acted = 0usize;
        for (id, endpoint, _hub, data_peer) in targets {
            if acted >= FAST_BURST_PER_TICK {
                break;
            }
            if self.fast_paths.contains_key(&id) {
                let due = now.saturating_sub(*self.fast_last_keepalive.get(&id).unwrap_or(&0))
                    >= FAST_KEEPALIVE_MS;
                if due {
                    self.fast_last_keepalive.insert(id, now);
                    let nonce = self.nonce(now, id.0[0] as u64);
                    let bytes = self.envelope_bytes(now, Body::Punch { nonce });
                    self.fast_transport_send(Some(id), &endpoint, &bytes);
                    acted += 1;
                }
                continue;
            }
            let probe_due = now.saturating_sub(*self.fast_last_probe.get(&id).unwrap_or(&0))
                >= FAST_PROBE_INTERVAL_MS;
            if probe_due {
                self.fast_last_probe.insert(id, now);
                let nonce = self.nonce(now, 0x0b5e_u64 ^ id.0[0] as u64);
                let bytes = self.envelope_bytes(now, Body::UdpProbe { nonce });
                self.fast_transport_send(Some(id), &endpoint, &bytes);
                acted += 1;
            }
            if data_peer {
                let punch_due = now.saturating_sub(*self.fast_last_punch.get(&id).unwrap_or(&0))
                    >= FAST_PUNCH_INTERVAL_MS;
                if punch_due {
                    self.fast_last_punch.insert(id, now);
                    let nonce = self.nonce(now, 0x9a11_u64 ^ id.0[0] as u64);
                    let bytes = self.envelope_bytes(now, Body::Punch { nonce });
                    self.fast_transport_send(Some(id), &endpoint, &bytes);
                    acted += 1;
                }
            }
        }
    }

    /// Handle one decoded envelope. `source` is the transport-reported source
    /// address, `reply` the handle to answer on, `relayed` is true when the
    /// frame was tunnelled through a relay hub, and `fast` is true when it came
    /// over the lossy UDP fast path.
    #[allow(clippy::too_many_arguments)]
    fn process_envelope(
        &mut self,
        envelope: Envelope,
        wire_bytes: usize,
        source: &[u8],
        reply: &[u8],
        relayed: bool,
        fast: bool,
        now: u64,
        events: &mut Vec<NodeEvent>,
    ) {
        if envelope.session != self.config.session || envelope.sender == self.local_id() {
            return;
        }
        let from = envelope.sender;
        if self.blocked_peers.contains(&from) && !matches!(envelope.body, Body::Hello { .. }) {
            return;
        }
        let is_relay = matches!(envelope.body, Body::Relay { .. });
        let my_pos = self.position;
        // Fast and reliable traffic use separate sequence spaces. Only lossy
        // traffic is de-duplicated by sequence: a reliable app packet may be
        // retried/backlogged while newer position updates overtake it, and must
        // still be delivered.
        let dedup = match &envelope.body {
            Body::Update { .. } => true,
            Body::App { reliable, .. } => !*reliable,
            _ => false,
        };
        if let Some(peer) = self.peers.get_mut(&from) {
            let last = if fast {
                &mut peer.last_fast_seq
            } else {
                &mut peer.last_seq
            };
            if dedup && envelope.seq != 0 && envelope.seq <= *last {
                return;
            }
            if envelope.seq > *last {
                *last = envelope.seq;
            }
            peer.last_heard = now;
            if !is_relay {
                peer.descriptor.position = envelope.position;
                peer.distance = my_pos.distance(envelope.position);
            }
        }
        let incoming_wants_proxy = match &envelope.body {
            Body::Hello { descriptor, .. }
            | Body::HelloAck { descriptor, .. }
            | Body::Update { descriptor, .. } => {
                descriptor.relay_only || descriptor.endpoint.is_empty()
            }
            _ => false,
        };
        if incoming_wants_proxy
            && self.hidden_auth.require
            && !matches!(envelope.body, Body::Hello { .. })
            && !self
                .peers
                .get(&from)
                .map(|peer| self.hidden_auth.tokens.contains(&peer.auth_token))
                .unwrap_or(false)
        {
            return;
        }
        let download_tier = match &envelope.body {
            Body::Update { .. } | Body::App { .. } => self
                .download_radii
                .current()
                .tier_for(my_pos.distance(envelope.position)),
            Body::Gossip { .. }
            | Body::GossipRequest
            | Body::BootstrapResponse { .. }
            | Body::BootstrapRequest
            | Body::Locate { .. }
            | Body::FindNode { .. }
            | Body::FindNodeResponse { .. } => Tier::Gossip,
            _ => Tier::None,
        };
        if download_tier != Tier::None {
            self.download_radii.record(download_tier, wire_bytes, now);
        }
        // Never replace a peer's advertised TCP endpoint with a relay's or the
        // UDP fast path's source address: the fast path has its own
        // `udp_endpoint` field, and gossip must keep spreading the peer's TCP
        // endpoint (which may still be reachable directly).
        let observed_addr: Endpoint = if relayed || fast {
            Vec::new()
        } else {
            source.to_vec()
        };
        let reply_addr = if !reply.is_empty() {
            reply.to_vec()
        } else if !observed_addr.is_empty() {
            observed_addr.clone()
        } else {
            // TCP transports leave `addr` empty on accepted connections because
            // the ephemeral port is not the peer's listener endpoint. Fall back
            // to the endpoint the peer advertised in its handshake.
            self.peers
                .get(&from)
                .map(|p| p.descriptor.endpoint.clone())
                .unwrap_or_default()
        };

        match envelope.body {
            Body::Relay { to, frame } => {
                self.handle_relay_frame(to, frame, &reply_addr, now, events);
            }
            Body::Hello {
                descriptor,
                nonce,
                token,
            } => {
                let wants_proxy = descriptor.relay_only || descriptor.endpoint.is_empty();
                if wants_proxy
                    && self.hidden_auth.require
                    && !self.hidden_auth.tokens.contains(&token)
                {
                    events.push(NodeEvent::AuthRejected { id: from });
                    self.peers.remove(&from);
                    self.relay_peers.remove(&from);
                    self.blocked_peers.insert(from);
                    self.queue_control(
                        Some(from),
                        reply_addr.clone(),
                        Body::Bye { reason: 3 },
                        now,
                    );
                    return;
                }
                if wants_proxy && self.hidden_auth.require {
                    self.blocked_peers.remove(&from);
                }
                let descriptor = descriptor_at(descriptor, observed_addr, envelope.position);
                let reply = if descriptor.endpoint.is_empty() {
                    reply_addr.clone()
                } else {
                    descriptor.endpoint.clone()
                };
                self.upsert_peer(
                    descriptor,
                    envelope.position,
                    envelope.seq,
                    now,
                    true,
                    events,
                );
                if let Some(peer) = self.peers.get_mut(&from) {
                    peer.auth_token = token;
                }
                let my = self.local_descriptor(now);
                self.queue_control(
                    Some(from),
                    reply,
                    Body::HelloAck {
                        descriptor: my,
                        nonce,
                        accepted: true,
                    },
                    now,
                );
            }
            Body::HelloAck {
                descriptor,
                nonce,
                accepted,
            } => {
                if self.seed_hello_nonces.remove(&nonce) {
                    self.relay_hub_ids.insert(from);
                }
                if accepted {
                    let descriptor =
                        descriptor_at(descriptor, observed_addr.clone(), envelope.position);
                    self.upsert_peer(
                        descriptor,
                        envelope.position,
                        envelope.seq,
                        now,
                        true,
                        events,
                    );
                }
            }
            Body::Update {
                descriptor,
                payload,
            } => {
                let descriptor =
                    descriptor_at(descriptor, observed_addr.clone(), envelope.position);
                self.upsert_peer(
                    descriptor,
                    envelope.position,
                    envelope.seq,
                    now,
                    true,
                    events,
                );
                if let Some(payload) = payload {
                    events.push(NodeEvent::StateReceived {
                        owner: from,
                        position: envelope.position,
                        payload,
                    });
                }
            }
            Body::Gossip { peers } => {
                let mut added = 0;
                for descriptor in peers.into_iter().take(MAX_GOSSIP_INGEST) {
                    if descriptor.id == self.local_id() || descriptor.id == from {
                        continue;
                    }
                    if self.add_candidate(descriptor, now) {
                        added += 1;
                    }
                }
                if added > 0 {
                    self.queue_candidate_hellos(now);
                }
            }
            Body::GossipRequest => {
                let (viewer_pos, viewer_radii) = self.view_of(from, envelope.position);
                let peers = self.discoverable_for(viewer_pos, &viewer_radii, Some(from));
                self.queue_control_band(
                    Some(from),
                    reply_addr,
                    Body::Gossip { peers },
                    Some(Tier::Gossip),
                    now,
                );
            }
            Body::BootstrapRequest => {
                // Every peer can introduce a newcomer to its neighbours. A
                // dedicated seed is still useful, but is no longer required.
                let (viewer_pos, viewer_radii) = self.view_of(from, envelope.position);
                let peers = self.discoverable_for(viewer_pos, &viewer_radii, Some(from));
                self.queue_control_band(
                    Some(from),
                    reply_addr,
                    Body::BootstrapResponse { peers },
                    Some(Tier::Gossip),
                    now,
                );
            }
            Body::BootstrapResponse { peers } => {
                let count = peers.len();
                for descriptor in peers {
                    if descriptor.id != self.local_id() {
                        self.add_candidate(descriptor, now);
                    }
                }
                events.push(NodeEvent::BootstrapResult { peers: count });
                self.queue_candidate_hellos(now);
            }
            Body::Locate { origin, key, ttl } => {
                // The first hop comes from the origin itself. Forwarded hops
                // come from a connected peer and must have spent some ttl.
                let first_hop = origin.id == from;
                if origin.id == self.local_id()
                    || (!first_hop && (ttl >= LOCATE_TTL || !self.peers.contains_key(&from)))
                {
                    return;
                }
                self.locate_seen.retain(|_, expiry| *expiry > now);
                if self.locate_seen.contains_key(&(origin.id, key)) {
                    // Same announcement arriving by another path.
                    self.locate_duplicates += 1;
                    return;
                }
                self.locate_seen
                    .insert((origin.id, key), now + LOCATE_SEEN_MS);
                self.locate_received += 1;
                let my_distance = self.location_key ^ key;
                let mut closer: Vec<(u64, PeerId, Endpoint)> = self
                    .peers
                    .values()
                    .filter_map(|peer| {
                        if peer.descriptor.id == from || peer.descriptor.id == origin.id {
                            return None;
                        }
                        let peer_key = peer.location_key?;
                        let distance = peer_key ^ key;
                        if distance >= my_distance {
                            return None;
                        }
                        let endpoint = peer.descriptor.endpoint.clone();
                        if endpoint.is_empty() {
                            return None;
                        }
                        Some((distance, peer.descriptor.id, endpoint))
                    })
                    .collect();
                closer.sort_by_key(|(distance, _, _)| *distance);
                closer.truncate(LOCATE_FORWARD_FANOUT);
                let mut forwarded_count = 0usize;
                let mut terminal = false;
                if ttl > 1 && !closer.is_empty() {
                    for (_, id, endpoint) in closer {
                        self.locate_forwarded += 1;
                        forwarded_count += 1;
                        self.queue_control_band(
                            Some(id),
                            endpoint,
                            Body::Locate {
                                origin: origin.clone(),
                                key,
                                ttl: ttl - 1,
                            },
                            Some(Tier::Gossip),
                            now,
                        );
                    }
                } else {
                    terminal = true;
                    if self.add_candidate(origin, now) {
                        self.locate_bootstraps += 1;
                        events.push(NodeEvent::DhtBootstrap { peer: from, key });
                        // We are the closest known peer: connect back to the
                        // announcer so the location neighbourhood becomes real.
                        self.queue_candidate_hellos(now);
                    }
                }
                events.push(NodeEvent::DhtReceived {
                    peer: from,
                    key,
                    ttl,
                    forwarded: forwarded_count,
                    terminal,
                });
            }
            Body::FindNode { target } => {
                let peers = self
                    .dht_closest(target, dht::K)
                    .into_iter()
                    .filter(|(_, descriptor)| descriptor.id != from)
                    .collect::<Vec<_>>();
                self.queue_control_band(
                    Some(from),
                    reply_addr,
                    Body::FindNodeResponse { target, peers },
                    Some(Tier::Gossip),
                    now,
                );
            }
            Body::FindNodeResponse { target, peers } => {
                self.findnode_received += 1;
                let active_lookup =
                    self.dht_lookup.as_ref().map(|lookup| lookup.target) == Some(target);
                for (key, descriptor) in peers {
                    if descriptor.id == self.local_id() || descriptor.id == from {
                        continue;
                    }
                    let id = descriptor.id;
                    self.known_keys.insert(id, key & dht::KEY_MASK);
                    self.add_candidate(descriptor.clone(), now);
                    if let Some(peer) = self.peers.get_mut(&id) {
                        peer.location_key = Some(key & dht::KEY_MASK);
                    }
                    self.routing.upsert(id, key & dht::KEY_MASK, now);
                }
                if active_lookup {
                    // Iterative Kademlia step: ask newly returned contacts that
                    // are closer than the current frontier.
                    let mut sent = 0usize;
                    for (_, descriptor) in self.dht_closest(target, dht::K) {
                        if sent >= dht::ALPHA {
                            break;
                        }
                        let already = self
                            .dht_lookup
                            .as_ref()
                            .map(|lookup| lookup.queried.contains(&descriptor.id))
                            .unwrap_or(true);
                        if already || descriptor.id == from || descriptor.endpoint.is_empty() {
                            continue;
                        }
                        if let Some(lookup) = self.dht_lookup.as_mut() {
                            lookup.queried.insert(descriptor.id);
                        }
                        self.findnode_sent += 1;
                        self.queue_control_band(
                            Some(descriptor.id),
                            descriptor.endpoint,
                            Body::FindNode { target },
                            Some(Tier::Gossip),
                            now,
                        );
                        sent += 1;
                    }
                }
                self.queue_candidate_hellos(now);
            }
            Body::Ping { nonce } => {
                self.queue_control(Some(from), reply_addr, Body::Pong { nonce }, now);
            }
            Body::Pong { nonce: _ } => {}
            // Rendezvous / hole-punching bodies are only meaningful on the UDP
            // fast transport and are handled by `handle_fast_inbound`.
            Body::UdpProbe { .. }
            | Body::UdpProbeReply { .. }
            | Body::Punch { .. }
            | Body::PunchAck { .. } => {}
            Body::App { payload, .. } => {
                events.push(NodeEvent::AppReceived {
                    owner: from,
                    position: envelope.position,
                    payload,
                });
            }
            Body::Bye { reason: _ } => {
                if self.peers.remove(&from).is_some() {
                    events.push(NodeEvent::Disconnected {
                        id: from,
                        reason: "peer left",
                    });
                }
                self.candidates.remove(&from);
                self.relay_peers.remove(&from);
            }
        }
    }

    // -----------------------------------------------------------------------
    // Relaying
    // -----------------------------------------------------------------------

    /// The endpoints we may ask to relay for us.
    fn relay_hubs(&self) -> Vec<Endpoint> {
        let my = self.local_endpoint();
        self.config
            .relay_via
            .iter()
            .filter(|endpoint| !endpoint.is_empty() && **endpoint != my)
            .cloned()
            .collect()
    }

    /// Handle a `Relay` body: deliver it locally when we are the target, or
    /// forward it one hop when we are a relay hub.
    fn handle_relay_frame(
        &mut self,
        to: PeerId,
        frame: Vec<u8>,
        hub_reply: &[u8],
        now: u64,
        events: &mut Vec<NodeEvent>,
    ) {
        if to == self.local_id() {
            let inner = match Envelope::decode(&frame) {
                Ok(inner) => inner,
                Err(_) => return,
            };
            if inner.session != self.config.session || inner.sender == self.local_id() {
                return;
            }
            // Never accept a relay inside a relay.
            if matches!(inner.body, Body::Relay { .. }) {
                return;
            }
            // From now on all traffic to this peer goes through the same hub.
            if !hub_reply.is_empty() {
                self.relay_peers.insert(inner.sender, hub_reply.to_vec());
            }
            self.process_envelope(inner, frame.len(), &[], hub_reply, true, false, now, events);
            return;
        }

        if !self.config.relay_for_others || frame.len() > MAX_RELAY_FRAME {
            return;
        }
        // Forward application/control frames reliably, but let high-frequency
        // Update frames be dropped under pressure like any other position data.
        // The per-tick guard only sheds unreliable frames, so a flood of
        // position data can never starve reliable state changes.
        let reliable = !matches!(
            Envelope::decode(&frame).map(|envelope| envelope.body),
            Ok(Body::Update { .. }) | Err(_)
        );
        if !reliable && self.relays_this_tick >= MAX_RELAYS_PER_TICK {
            return;
        }
        // We can only forward one hop, over a live direct connection.
        if self.relay_peers.contains_key(&to) {
            return;
        }
        // A private peer advertises no endpoint; the transport still knows the
        // accepted socket it dialled us on, so `to` is enough to deliver.
        let addr = match self.peers.get(&to) {
            Some(peer) => peer.descriptor.endpoint.clone(),
            None => return,
        };
        self.relays_this_tick += 1;
        let bytes = self.envelope_bytes(now, Body::Relay { to, frame });
        self.outbox.push(Outgoing {
            to: Some(to),
            addr,
            bytes,
            priority: Tier::RealTime,
            reliable,
            fast_ok: false,
            account_band: None,
            attempts: 0,
            next_try_ms: 0,
        });
    }

    /// Queue a control message for a peer through the first configured relay hub.
    fn queue_relayed_control(&mut self, to: PeerId, body: Body, now: u64) {
        let hub = match self.relay_hubs().first() {
            Some(hub) => hub.clone(),
            None => return,
        };
        let inner = self.envelope_bytes(now, body);
        let outer = self.envelope_bytes(now, Body::Relay { to, frame: inner });
        self.outbox.push(Outgoing {
            to: None,
            addr: hub,
            bytes: outer,
            priority: Tier::RealTime,
            reliable: false,
            fast_ok: false,
            account_band: None,
            attempts: 0,
            next_try_ms: 0,
        });
    }

    fn upsert_peer(
        &mut self,
        mut descriptor: PeerDescriptor,
        position: Vec3,
        seq: u64,
        now: u64,
        handshake: bool,
        events: &mut Vec<NodeEvent>,
    ) {
        let id = descriptor.id;
        if id == self.local_id() {
            return;
        }
        descriptor.position = position;
        let relay_only = descriptor.relay_only;
        if relay_only {
            descriptor.endpoint.clear();
            descriptor.udp_endpoint.clear();
        }
        let old_position = self.peers.get(&id).map(|p| p.descriptor.position);
        let old_tier = self
            .peers
            .get(&id)
            .map(|p| p.send_tier.max(p.recv_tier))
            .unwrap_or(Tier::None);
        let applied = self
            .peers
            .get(&id)
            .map(|p| seq >= p.last_seq)
            .unwrap_or(true);

        if let Some(peer) = self.peers.get_mut(&id) {
            peer.last_heard = now;
            if seq >= peer.last_seq {
                peer.last_seq = seq;
                peer.descriptor.position = position;
                peer.descriptor.upload_radii = descriptor.upload_radii;
                peer.descriptor.download_radii = descriptor.download_radii;
                peer.descriptor.relay_only = descriptor.relay_only;
                peer.descriptor.seq = descriptor.seq.max(peer.descriptor.seq);
                peer.descriptor.updated_ms = descriptor.updated_ms;
                if descriptor.relay_only {
                    peer.descriptor.endpoint.clear();
                    peer.descriptor.udp_endpoint.clear();
                } else {
                    if !descriptor.endpoint.is_empty() {
                        peer.descriptor.endpoint = descriptor.endpoint;
                    }
                    if !descriptor.udp_endpoint.is_empty() {
                        peer.descriptor.udp_endpoint = descriptor.udp_endpoint;
                    }
                }
            }
            if handshake && !peer.connected {
                peer.connected = true;
                events.push(NodeEvent::Connected { id });
            }
        } else {
            let peer = PeerState {
                descriptor,
                position_override: None,
                location_key: None,
                distance: self.position.distance(position),
                send_tier: Tier::None,
                recv_tier: Tier::None,
                active: false,
                connected: handshake,
                last_heard: now,
                last_seq: seq,
                last_fast_seq: 0,
                auth_token: String::new(),
                observed_udp: None,
                next_update: 0,
                last_state_sent: 0,
            };
            self.peers.insert(id, peer);
            self.candidates.remove(&id);
            events.push(NodeEvent::Discovered {
                id,
                position,
                distance: self.position.distance(position),
            });
            if handshake {
                events.push(NodeEvent::Connected { id });
            }
        }

        if relay_only {
            if let Some(hub) = self.relay_hubs().first().cloned() {
                self.relay_peers.insert(id, hub);
            }
        }
        if applied {
            if let Some(old) = old_position {
                if old.distance_sq(position) > 0.0001 {
                    events.push(NodeEvent::Moved {
                        id,
                        position,
                        tier: old_tier,
                    });
                }
            }
        }
    }

    fn add_candidate(&mut self, descriptor: PeerDescriptor, now: u64) -> bool {
        self.add_candidate_with(descriptor, now, false)
    }

    /// Insert a cached peer that may be dialled even outside the gossip radius
    /// when it is the bootstrap seed.
    pub fn remember_peer(
        &mut self,
        descriptor: PeerDescriptor,
        last_seen_ms: u64,
        bootstrap: bool,
    ) {
        let id = descriptor.id;
        if id == self.local_id() || self.peers.contains_key(&id) {
            return;
        }
        if let Some(existing) = self.candidates.get_mut(&id) {
            existing.bootstrap |= bootstrap;
            if descriptor.seq >= existing.descriptor.seq {
                existing.descriptor = descriptor;
            }
            return;
        }
        if self.candidates.len() >= MAX_CANDIDATES {
            if let Some(stalest) = self
                .candidates
                .iter()
                .min_by_key(|(_, candidate)| candidate.last_refresh_ms)
                .map(|(id, _)| *id)
            {
                self.candidates.remove(&stalest);
            }
        }
        self.candidates.insert(
            id,
            Candidate {
                descriptor,
                last_hello_ms: 0,
                direct_hellos: 0,
                last_relay_hello_ms: 0,
                // Keep cached peers around long enough for the first gossip or
                // hello round-trip to refresh them.
                last_refresh_ms: last_seen_ms,
                bootstrap,
            },
        );
    }

    /// Snapshot peers and candidates for the persistent cache.
    pub fn export_peers(&self) -> Vec<KnownPeer> {
        let mut out: Vec<KnownPeer> = Vec::new();
        for peer in self.peers.values() {
            let mut descriptor = peer.descriptor.clone();
            if let Some(observed) = &peer.observed_udp {
                descriptor.udp_endpoint = observed.clone();
            }
            out.push(KnownPeer {
                bootstrap: self.is_relay_hub_endpoint(&descriptor.endpoint),
                descriptor,
                last_seen_ms: peer.last_heard,
            });
        }
        for candidate in self.candidates.values() {
            out.push(KnownPeer {
                descriptor: candidate.descriptor.clone(),
                last_seen_ms: candidate.last_refresh_ms,
                bootstrap: candidate.bootstrap,
            });
        }
        out.sort_by(|a, b| b.last_seen_ms.cmp(&a.last_seen_ms));
        out
    }

    fn add_candidate_with(
        &mut self,
        descriptor: PeerDescriptor,
        now: u64,
        bootstrap: bool,
    ) -> bool {
        let id = descriptor.id;
        if id == self.local_id() || self.peers.contains_key(&id) {
            return false;
        }
        if self.candidates.len() >= MAX_CANDIDATES && !self.candidates.contains_key(&id) {
            // Keep the map bounded; drop the stalest candidate.
            if let Some(stalest) = self
                .candidates
                .iter()
                .min_by_key(|(_, c)| c.last_refresh_ms)
                .map(|(id, _)| *id)
            {
                self.candidates.remove(&stalest);
            }
        }
        if let Some(existing) = self.candidates.get_mut(&id) {
            if descriptor.seq >= existing.descriptor.seq {
                existing.descriptor = descriptor;
            }
            existing.last_refresh_ms = now;
            false
        } else {
            self.candidates.insert(
                id,
                Candidate {
                    descriptor,
                    last_hello_ms: 0,
                    direct_hellos: 0,
                    last_relay_hello_ms: 0,
                    last_refresh_ms: now,
                    bootstrap,
                },
            );
            true
        }
    }

    fn expire_candidates(&mut self, now: u64) {
        let timeout = CANDIDATE_TIMEOUT_MS;
        self.candidates
            .retain(|_, candidate| now.saturating_sub(candidate.last_refresh_ms) <= timeout);
    }

    // -----------------------------------------------------------------------
    // Interest and connection policy
    // -----------------------------------------------------------------------

    fn adapt_radii(&mut self, now: u64, events: &mut Vec<NodeEvent>) {
        let my_pos = self.position;
        let upload_connected: Vec<f32> = self
            .peers
            .values()
            .filter(|peer| peer.active)
            .map(|peer| my_pos.distance(Self::peer_effective_position(peer)))
            .collect();
        let download_connected: Vec<f32> = self
            .peers
            .values()
            .map(|peer| my_pos.distance(Self::peer_effective_position(peer)))
            .collect();
        let mut known = download_connected.clone();
        known.extend(
            self.candidates
                .values()
                .map(|candidate| my_pos.distance(candidate.descriptor.position)),
        );

        for adjustment in self
            .upload_radii
            .tick(now, &upload_connected, &known, &self.config.rates)
        {
            events.push(NodeEvent::RadiusChanged {
                direction: adjustment.direction,
                tier: adjustment.tier,
                from: adjustment.from,
                to: adjustment.to,
            });
        }
        for adjustment in
            self.download_radii
                .tick(now, &download_connected, &known, &self.config.rates)
        {
            events.push(NodeEvent::RadiusChanged {
                direction: adjustment.direction,
                tier: adjustment.tier,
                from: adjustment.from,
                to: adjustment.to,
            });
        }
    }

    fn recompute(&mut self, now: u64, events: &mut Vec<NodeEvent>) {
        let upload = self.upload_radii.current();
        let download = self.download_radii.current();
        let my_pos = self.position;
        let mut views: Vec<PeerView> = Vec::with_capacity(self.peers.len());

        for peer in self.peers.values_mut() {
            let distance = my_pos.distance(Self::peer_effective_position(peer));
            peer.distance = distance;

            // What we send is capped by their download consent; what we receive
            // is capped by their upload consent. Both directions are independent.
            let send_tier = upload
                .tier_for(distance)
                .min(peer.descriptor.download_radii.tier_for(distance));
            let recv_tier = download
                .tier_for(distance)
                .min(peer.descriptor.upload_radii.tier_for(distance));

            let previous_send = peer.send_tier;
            let previous_recv = peer.recv_tier;
            if send_tier != previous_send || recv_tier != previous_recv {
                peer.send_tier = send_tier;
                peer.recv_tier = recv_tier;
                peer.next_update = now; // send promptly after a tier change

                let send_up = previous_send < Tier::LowFreq && send_tier >= Tier::LowFreq;
                let recv_up = previous_recv < Tier::LowFreq && recv_tier >= Tier::LowFreq;
                let send_down = previous_send >= Tier::LowFreq && send_tier < Tier::LowFreq;
                let recv_down = previous_recv >= Tier::LowFreq && recv_tier < Tier::LowFreq;
                if peer.active && (send_up || recv_up) {
                    events.push(NodeEvent::Promoted {
                        id: peer.descriptor.id,
                        from_send: previous_send,
                        to_send: send_tier,
                        from_recv: previous_recv,
                        to_recv: recv_tier,
                    });
                } else if peer.active && (send_down || recv_down) {
                    events.push(NodeEvent::Demoted {
                        id: peer.descriptor.id,
                        from_send: previous_send,
                        to_send: send_tier,
                        from_recv: previous_recv,
                        to_recv: recv_tier,
                    });
                }
            }
            views.push(PeerView {
                id: peer.descriptor.id,
                distance,
                send_tier,
                recv_tier,
            });
        }

        let plan = plan_connections(&views, &upload, &download, self.config.max_connections);
        let active: HashSet<PeerId> = plan.active.iter().copied().collect();

        for peer in self.peers.values_mut() {
            let should = active.contains(&peer.descriptor.id);
            if should != peer.active {
                peer.active = should;
                if should {
                    peer.next_update = now;
                    events.push(NodeEvent::Activated {
                        id: peer.descriptor.id,
                        send_tier: peer.send_tier,
                        recv_tier: peer.recv_tier,
                    });
                } else {
                    events.push(NodeEvent::Deactivated {
                        id: peer.descriptor.id,
                    });
                }
            }
        }
    }

    fn expire_peers(&mut self, now: u64, events: &mut Vec<NodeEvent>) {
        let timeout = self.config.peer_timeout_ms;
        let mut expired: Vec<PeerId> = Vec::new();
        for (id, peer) in self.peers.iter() {
            if now.saturating_sub(peer.last_heard) > timeout {
                expired.push(*id);
            }
        }
        for id in expired {
            if let Some(peer) = self.peers.remove(&id) {
                self.relay_peers.remove(&id);
                let within_gossip = self.position.distance(Self::peer_effective_position(&peer))
                    <= self
                        .upload_radii
                        .current()
                        .gossip
                        .max(self.download_radii.current().gossip);
                if within_gossip {
                    self.add_candidate(peer.descriptor, now);
                }
                events.push(NodeEvent::Disconnected {
                    id,
                    reason: "timeout",
                });
            }
        }
    }

    // -----------------------------------------------------------------------
    // Bootstrap and gossip
    // -----------------------------------------------------------------------

    fn maybe_bootstrap(&mut self, now: u64) {
        if self.config.bootstrap_seeds.is_empty() || now < self.next_bootstrap {
            return;
        }
        self.next_bootstrap = now + self.config.bootstrap_interval_ms.max(100);
        let seeds = self.config.bootstrap_seeds.clone();
        let my_endpoint = self.local_endpoint();
        let my = self.local_descriptor(now);
        for seed in seeds {
            if seed.is_empty() || seed == my_endpoint {
                continue;
            }
            let nonce = self.nonce(now, 0x5eed);
            self.seed_hello_nonces.insert(nonce);
            if self.seed_hello_nonces.len() > 64 {
                self.seed_hello_nonces.clear();
                self.seed_hello_nonces.insert(nonce);
            }
            self.queue_control(
                None,
                seed.clone(),
                Body::Hello {
                    descriptor: my.clone(),
                    nonce,
                    token: self.hub_token.clone(),
                },
                now,
            );
            self.queue_control_band(None, seed, Body::BootstrapRequest, Some(Tier::Gossip), now);
        }
    }

    fn queue_candidate_hellos(&mut self, now: u64) {
        let upload = self.upload_radii.current();
        let download = self.download_radii.current();
        let gossip = upload.gossip.max(download.gossip);
        let realtime = upload.realtime.max(download.realtime);
        let my = self.local_descriptor(now);
        let my_pos = self.position;
        let hub_available = !self.relay_hubs().is_empty();
        let mut ordered: Vec<(PeerId, f32)> = self
            .candidates
            .iter()
            .map(|(id, c)| (*id, my_pos.distance(c.descriptor.position)))
            .collect();
        ordered.sort_by(|a, b| a.1.total_cmp(&b.1));

        let mut sent = 0usize;
        for (id, distance) in ordered {
            let bootstrap = self
                .candidates
                .get(&id)
                .map(|candidate| candidate.bootstrap)
                .unwrap_or(false);
            if distance > gossip && !bootstrap {
                continue;
            }
            let mandatory = distance <= realtime;
            if !mandatory && !bootstrap && self.peers.len() >= self.config.max_connections {
                continue;
            }
            // A peer we reach through a hub needs no direct handshake at all.
            if self.relay_peers.contains_key(&id) {
                continue;
            }
            let Some(candidate) = self.candidates.get(&id) else {
                continue;
            };
            let direct_due = !self.config.private_mode
                && !candidate.descriptor.endpoint.is_empty()
                && now.saturating_sub(candidate.last_hello_ms) >= HELLO_RETRY_MS;
            let relay_due = hub_available
                && (self.config.private_mode
                    || candidate.direct_hellos >= RELAY_HELLO_AFTER
                    || candidate.descriptor.endpoint.is_empty())
                && now.saturating_sub(candidate.last_relay_hello_ms) >= RELAY_HELLO_INTERVAL_MS;
            if !direct_due && !relay_due {
                continue;
            }

            let addr = candidate.descriptor.endpoint.clone();
            let nonce = self.nonce(now, id.0[0] as u64);
            if direct_due {
                if let Some(candidate) = self.candidates.get_mut(&id) {
                    candidate.last_hello_ms = now;
                    candidate.direct_hellos = candidate.direct_hellos.saturating_add(1);
                }
                self.queue_control(
                    Some(id),
                    addr,
                    Body::Hello {
                        descriptor: my.clone(),
                        nonce,
                        // Proxy tokens are only for the hub's direct handshake.
                        token: String::new(),
                    },
                    now,
                );
                sent += 1;
            }
            if relay_due && sent < HELLO_BURST_PER_TICK + 2 {
                if let Some(candidate) = self.candidates.get_mut(&id) {
                    candidate.last_relay_hello_ms = now;
                }
                // Tunnelled Hello: the hub forwards the frame to `id`, which
                // answers through the same hub and marks us relay-only.
                self.queue_relayed_control(
                    id,
                    Body::Hello {
                        descriptor: my.clone(),
                        nonce,
                        // Proxy tokens are only for the hub's direct handshake.
                        token: String::new(),
                    },
                    now,
                );
                sent += 1;
            }
            if sent >= HELLO_BURST_PER_TICK + 2 {
                break;
            }
        }
    }

    fn queue_gossip(&mut self, now: u64) {
        let views: Vec<PeerView> = self
            .peers
            .values()
            .filter(|p| {
                p.active
                    && !(self.config.private_mode && self.relay_hub_ids.contains(&p.descriptor.id))
            })
            .map(|p| PeerView {
                id: p.descriptor.id,
                distance: p.distance,
                send_tier: p.send_tier,
                recv_tier: p.recv_tier,
            })
            .collect();
        if views.is_empty() {
            return;
        }
        let targets = select_gossip_targets(&views, self.config.gossip_fanout, self.gossip_round);
        if targets.is_empty() {
            return;
        }
        for id in targets {
            let (addr, viewer_pos, viewer_radii) = match self.peers.get(&id) {
                Some(peer) if !peer.descriptor.endpoint.is_empty() => (
                    peer.descriptor.endpoint.clone(),
                    Self::peer_effective_position(peer),
                    peer.descriptor.download_radii,
                ),
                _ => continue,
            };
            let peers = self.discoverable_for(viewer_pos, &viewer_radii, Some(id));
            if peers.is_empty() {
                continue;
            }
            self.queue_control_band(
                Some(id),
                addr,
                Body::Gossip { peers },
                Some(Tier::Gossip),
                now,
            );
        }
    }

    /// The position and advertised radios of a peer, falling back to the
    /// envelope position and our own radii if we have not seen it yet.
    fn view_of(&self, id: PeerId, fallback_position: Vec3) -> (Vec3, Radii) {
        match self.peers.get(&id) {
            Some(peer) => (
                Self::peer_effective_position(peer),
                peer.descriptor.download_radii,
            ),
            None => (fallback_position, self.download_radii.current()),
        }
    }

    /// Descriptors that `viewer` is allowed to learn about.
    ///
    /// Both consent boundaries are checked *relative to the viewer*, not to us:
    /// the viewer must be inside the descriptor's gossip radius (the descriptor
    /// consents to being discovered by nearby peers) and inside the viewer's own
    /// gossip radius (the viewer is interested in knowing that far). This is
    /// what lets a seed introduce a newcomer to a cluster on the far side of the
    /// map without ever sharing peers that don't want to be found.
    fn discoverable_for(
        &self,
        viewer_pos: Vec3,
        viewer_radii: &Radii,
        exclude: Option<PeerId>,
    ) -> Vec<PeerDescriptor> {
        let mut seen: HashSet<PeerId> = HashSet::new();
        let mut out: Vec<PeerDescriptor> = Vec::new();
        if let Some(id) = exclude {
            seen.insert(id);
        }
        seen.insert(self.local_id());

        let mut consider = |descriptor: &PeerDescriptor| {
            if out.len() >= MAX_GOSSIP_SHARE {
                return;
            }
            let id = descriptor.id;
            if seen.contains(&id) {
                return;
            }
            let distance = viewer_pos.distance(descriptor.position);
            if distance > viewer_radii.gossip {
                return;
            }
            if !may_share(viewer_pos, descriptor) {
                return;
            }
            seen.insert(id);
            let mut share = descriptor.clone();
            if share.relay_only {
                share.endpoint.clear();
                share.udp_endpoint.clear();
            } else if let Some(peer) = self.peers.get(&id) {
                if let Some(observed) = &peer.observed_udp {
                    share.udp_endpoint = observed.clone();
                }
            }
            out.push(share);
        };

        for peer in self.peers.values() {
            consider(&peer.descriptor);
        }
        for candidate in self.candidates.values() {
            consider(&candidate.descriptor);
        }
        out
    }

    // -----------------------------------------------------------------------
    // Outbound
    // -----------------------------------------------------------------------

    fn queue_updates(&mut self, now: u64) {
        let my = self.local_descriptor(now);
        let game_seq = self.game_seq;
        let mut plans: Vec<(PeerId, Endpoint, Tier, bool)> = Vec::new();

        for peer in self.peers.values_mut() {
            if !peer.active {
                continue;
            }
            if self.config.private_mode && self.relay_hub_ids.contains(&peer.descriptor.id) {
                continue;
            }
            let interval = match self.config.rates.for_tier(peer.send_tier) {
                Some(ms) => ms,
                None => continue,
            };
            if peer.next_update != 0 && now < peer.next_update {
                continue;
            }
            // Game payloads only go to peers that consented to at least
            // low-frequency data. Gossip-tier peers only get low-rate position.
            let include_state = peer.send_tier >= Tier::LowFreq && game_seq > peer.last_state_sent;
            plans.push((
                peer.descriptor.id,
                peer.descriptor.endpoint.clone(),
                peer.send_tier,
                include_state,
            ));
            peer.next_update = now + interval + jitter(peer.descriptor.id, now);
            if include_state {
                peer.last_state_sent = game_seq;
            }
        }

        for (id, addr, tier, include_state) in plans {
            let payload = if include_state {
                Some(self.game_payload.clone())
            } else {
                None
            };
            let body = Body::Update {
                descriptor: my.clone(),
                payload,
            };
            let bytes = self.envelope_bytes(now, body);
            self.outbox.push(Outgoing {
                to: Some(id),
                addr,
                bytes,
                priority: tier,
                reliable: false,
                fast_ok: true,
                account_band: Some(tier),
                attempts: 0,
                next_try_ms: 0,
            });
        }
    }

    fn queue_control(&mut self, to: Option<PeerId>, addr: Endpoint, body: Body, now: u64) {
        self.queue_control_band(to, addr, body, None, now);
    }

    fn queue_control_band(
        &mut self,
        to: Option<PeerId>,
        addr: Endpoint,
        body: Body,
        account_band: Option<Tier>,
        now: u64,
    ) {
        if addr.is_empty() && to.is_none() {
            return;
        }
        let bytes = self.envelope_bytes(now, body);
        self.outbox.push(Outgoing {
            to,
            addr,
            bytes,
            priority: Tier::RealTime,
            reliable: true,
            fast_ok: false,
            account_band,
            attempts: 0,
            next_try_ms: 0,
        });
    }

    /// Send a reliable application message to one known peer.
    pub fn send_app(&mut self, to: PeerId, payload: Vec<u8>) -> bool {
        self.send_app_with_reliability(to, payload, true)
    }

    /// Forward an app message while preserving whether it is state (reliable)
    /// or per-tick input/telemetry (unreliable).
    pub fn send_app_with_reliability(
        &mut self,
        to: PeerId,
        payload: Vec<u8>,
        reliable: bool,
    ) -> bool {
        if !self.peers.contains_key(&to) {
            return false;
        }
        let addr = self
            .peers
            .get(&to)
            .map(|peer| peer.descriptor.endpoint.clone())
            .unwrap_or_default();
        let now = self.now;
        let bytes = self.envelope_bytes(now, Body::App { payload, reliable });
        self.outbox.push(Outgoing {
            to: Some(to),
            addr,
            bytes,
            priority: Tier::RealTime,
            reliable: true,
            fast_ok: false,
            account_band: self.peers.get(&to).map(|peer| peer.send_tier),
            attempts: 0,
            next_try_ms: 0,
        });
        true
    }

    /// Send an application message to every active peer at or above `min_tier`.
    ///
    /// `reliable` should be true for state-changing packets (spawn/edit/delete)
    /// and false for per-tick controller state that may be dropped under
    /// bandwidth pressure.
    pub fn broadcast_app(&mut self, payload: Vec<u8>, min_tier: Tier, reliable: bool) -> usize {
        let now = self.now;
        let targets: Vec<(PeerId, Endpoint, Tier)> = self
            .peers
            .values()
            .filter(|p| {
                p.active
                    && p.send_tier >= min_tier
                    && !(self.config.private_mode && self.relay_hub_ids.contains(&p.descriptor.id))
            })
            .map(|p| (p.descriptor.id, p.descriptor.endpoint.clone(), p.send_tier))
            .collect();
        let count = targets.len();
        for (id, addr, tier) in targets {
            let bytes = self.envelope_bytes(
                now,
                Body::App {
                    payload: payload.clone(),
                    reliable,
                },
            );
            self.outbox.push(Outgoing {
                to: Some(id),
                addr,
                bytes,
                priority: tier.max(Tier::LowFreq),
                reliable,
                fast_ok: !reliable,
                account_band: Some(tier),
                attempts: 0,
                next_try_ms: 0,
            });
        }
        count
    }

    fn envelope_bytes(&mut self, now: u64, body: Body) -> Vec<u8> {
        self.seq = self.seq.wrapping_add(1);
        let envelope = Envelope::new(
            self.config.session,
            self.local_id(),
            self.position,
            self.seq,
            now,
            body,
        );
        envelope.encode()
    }

    /// The bytes and destination actually handed to the transport for one
    /// queued message. Relayed peers are wrapped in a `Relay` envelope that is
    /// sent to the hub instead.
    fn wire_for(&mut self, out: &Outgoing) -> (Option<PeerId>, Endpoint, Vec<u8>) {
        if let Some(to) = out.to {
            if self.relay_hub_ids.contains(&to) {
                return (out.to, out.addr.clone(), out.bytes.clone());
            }
            let hub = if let Some(hub) = self.relay_peers.get(&to) {
                Some(hub.clone())
            } else if self.config.private_mode || out.addr.is_empty() {
                self.relay_hubs().first().cloned()
            } else {
                None
            };
            if let Some(hub) = hub {
                // Direct control traffic to the hub itself must stay direct.
                if out.addr != hub {
                    let outer = self.envelope_bytes(
                        self.now,
                        Body::Relay {
                            to,
                            frame: out.bytes.clone(),
                        },
                    );
                    return (None, hub, outer);
                }
            }
        }
        (out.to, out.addr.clone(), out.bytes.clone())
    }

    fn flush(&mut self, now: u64, dt: u64, events: &mut Vec<NodeEvent>) {
        let mut outbox = std::mem::take(&mut self.outbox);
        outbox.sort_by(|a, b| b.priority.cmp(&a.priority));

        let budget = (self.bucket.refill_per_ms * dt as f32).max(1.0);
        let mut wanted = 0f32;
        let mut dropped_bytes = 0usize;
        let mut dropped_msgs = 0usize;
        let mut retained: Vec<Outgoing> = Vec::new();
        let hub_available = !self.relay_hubs().is_empty();

        for mut out in outbox {
            if out.reliable && now < out.next_try_ms {
                retained.push(out);
                continue;
            }
            // Prefer a hole-punched UDP path for small unreliable messages
            // (positions, controller state). Everything reliable and everything
            // larger than a safe datagram stays on the main transport.
            let fast_target =
                if out.fast_ok && !out.reliable && out.bytes.len() <= FAST_MAX_DATAGRAM {
                    out.to.and_then(|to| self.fast_paths.get(&to).cloned())
                } else {
                    None
                };
            let mut charged = false;
            if let Some(endpoint) = fast_target {
                let len = out.bytes.len();
                wanted += len as f32;
                if !self.bucket.try_take(len, now) {
                    if out.reliable {
                        retained.push(out);
                    } else {
                        dropped_bytes += len;
                        dropped_msgs += 1;
                    }
                    continue;
                }
                charged = true;
                if self.fast_transport_send(out.to, &endpoint, &out.bytes) {
                    self.stats.bytes_sent += len as u64;
                    self.stats.messages_sent += 1;
                    if let Some(band) = out.account_band {
                        self.upload_radii.record(band, len, now);
                    }
                    continue;
                }
                // Fall through to the main transport if the UDP send failed.
            }
            let (dest_to, dest_addr, wire) = self.wire_for(&out);
            let len = wire.len();
            wanted += len as f32;
            if !charged && !self.bucket.try_take(len, now) {
                if out.reliable {
                    retained.push(out);
                } else {
                    dropped_bytes += len;
                    dropped_msgs += 1;
                }
                continue;
            }
            match self.transport.send(dest_to, &dest_addr, &wire) {
                Ok(()) => {
                    self.stats.bytes_sent += len as u64;
                    self.stats.messages_sent += 1;
                    if let Some(band) = out.account_band {
                        self.upload_radii.record(band, len, now);
                    }
                }
                Err(_) => {
                    // A failed reliable send may simply mean the peer is behind
                    // NAT. After a couple of attempts let the relay take over.
                    if let Some(to) = out.to {
                        if hub_available && !self.relay_peers.contains_key(&to) && out.attempts >= 1
                        {
                            if let Some(hub) = self.relay_hubs().first().cloned() {
                                self.relay_peers.insert(to, hub);
                            }
                        }
                    }
                    if out.reliable && out.attempts < MAX_RELIABLE_ATTEMPTS {
                        out.attempts = out.attempts.saturating_add(1);
                        let backoff = RETRY_BACKOFF_MS
                            .saturating_mul(1u64 << out.attempts.min(5))
                            .min(MAX_RETRY_BACKOFF_MS);
                        out.next_try_ms = now + backoff;
                        retained.push(out);
                    } else {
                        dropped_bytes += len;
                        dropped_msgs += 1;
                    }
                }
            }
        }

        if retained.len() > MAX_RELIABLE_BACKLOG {
            let overflow = retained.len() - MAX_RELIABLE_BACKLOG;
            for out in retained.drain(..overflow) {
                dropped_bytes += out.bytes.len();
                dropped_msgs += 1;
            }
        }
        self.outbox = retained;

        self.last_util = wanted / budget;
        self.stats.bytes_dropped += dropped_bytes as u64;
        if dropped_msgs > 0 {
            events.push(NodeEvent::BandwidthDropped {
                bytes: dropped_bytes,
                messages: dropped_msgs,
            });
        }
    }

    // -----------------------------------------------------------------------
    // Helpers
    // -----------------------------------------------------------------------

    fn local_descriptor(&self, now: u64) -> PeerDescriptor {
        let private = self.config.private_mode;
        PeerDescriptor {
            id: self.local_id(),
            endpoint: if private {
                Vec::new()
            } else {
                self.local_endpoint()
            },
            udp_endpoint: if private || self.fast.is_none() {
                Vec::new()
            } else {
                self.fast_public_endpoint.clone()
            },
            position: self.position,
            upload_radii: self.upload_radii.current(),
            download_radii: self.download_radii.current(),
            relay_only: private,
            seq: self.seq.wrapping_add(1),
            updated_ms: now,
        }
    }

    fn nonce(&self, now: u64, salt: u64) -> u64 {
        let mut seed = Vec::with_capacity(32);
        seed.extend_from_slice(self.local_id().as_bytes());
        seed.extend_from_slice(&now.to_le_bytes());
        seed.extend_from_slice(&salt.to_le_bytes());
        fnv1a64(&seed, 0x9e37_79b9_7f4a_7c15)
    }

    fn refresh_stats(&mut self) {
        let mut stats = NodeStats {
            peers_known: self.peers.len(),
            candidates: self.candidates.len(),
            last_utilisation: self.last_util,
            bucket_tokens: self.bucket.tokens,
            bytes_sent: self.stats.bytes_sent,
            messages_sent: self.stats.messages_sent,
            bytes_dropped: self.stats.bytes_dropped,
            relayed: self
                .peers
                .keys()
                .filter(|id| self.relay_peers.contains_key(id))
                .count(),
            hidden: self
                .peers
                .values()
                .filter(|peer| peer.descriptor.relay_only)
                .count(),
            fast_paths: self.fast_paths.len(),
            fast_bytes_sent: self.stats.fast_bytes_sent,
            fast_messages_sent: self.stats.fast_messages_sent,
            ..NodeStats::default()
        };
        for peer in self.peers.values() {
            if !peer.active {
                continue;
            }
            stats.active += 1;
            match peer.send_tier.max(peer.recv_tier) {
                Tier::RealTime => stats.realtime += 1,
                Tier::LowFreq => stats.lowfreq += 1,
                Tier::Gossip => stats.gossip += 1,
                Tier::None => {}
            }
        }
        self.stats = stats;
    }
}

fn descriptor_at(mut descriptor: PeerDescriptor, addr: Endpoint, position: Vec3) -> PeerDescriptor {
    descriptor.position = position;
    if descriptor.relay_only {
        // A private peer must never be given an observable endpoint.
        descriptor.endpoint.clear();
        descriptor.udp_endpoint.clear();
    } else if !addr.is_empty() {
        descriptor.endpoint = addr;
    }
    descriptor
}

fn jitter(id: PeerId, salt: u64) -> u64 {
    user_jitter(fnv1a64(id.as_bytes(), salt))
}

fn user_jitter(hash: u64) -> u64 {
    hash % 20
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn token_bucket_refills_and_limits() {
        let mut bucket = TokenBucket::new(1000, 100);
        assert!(bucket.try_take(100, 0));
        assert!(!bucket.try_take(1, 0));
        assert!(bucket.try_take(50, 50)); // 50ms * 1 byte/ms
    }

    #[test]
    fn oversized_messages_are_not_stuck_forever() {
        let mut bucket = TokenBucket::new(1000, 100);
        assert!(
            bucket.try_take(5000, 0),
            "snapshot larger than the burst must go out"
        );
    }
}
