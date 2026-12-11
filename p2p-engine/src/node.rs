use std::collections::{HashMap, HashSet};

use crate::dht::{self, RoutingTable};
use crate::identity::{fnv1a64, PeerId};
use crate::interest::{
    may_share, plan_connections, select_gossip_targets, BandConfig, BandSnapshot, Direction,
    DynamicRadii, PeerView, Radii, Tier, UpdateRates,
};
use crate::math::Vec3;
use crate::protocol::{Body, Envelope, PeerDescriptor, MAX_RELAY_FRAME};
use crate::rudp::{Fragment, RelIn, RelOut};
use crate::transport::{is_public_ip, split_tag, Endpoint, Inbound, Transport};

/// True when `endpoint` is `ip:port` with an internet-routable IP.
fn endpoint_is_public(endpoint: &[u8]) -> bool {
    std::str::from_utf8(endpoint)
        .ok()
        .and_then(|e| e.parse::<std::net::SocketAddr>().ok())
        .map(|addr| is_public_ip(addr.ip()))
        .unwrap_or(false)
}

/// Replace `current` with `observed` unless that would swap a public address
/// for a LAN one. A LAN peer sees our LAN address, which is useless to
/// players elsewhere; once we know our public address we keep advertising it.
fn prefer_public(current: &mut Endpoint, observed: &[u8]) {
    if observed.is_empty() || current.as_slice() == observed {
        return;
    }
    if endpoint_is_public(observed) || !endpoint_is_public(current) {
        *current = observed.to_vec();
    }
}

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
/// Connection reversal: hops a `Connect` request may travel.
const CONNECT_TTL: u8 = 4;
/// Minimum gap between `Connect` requests for one candidate.
const CONNECT_REQUEST_INTERVAL_MS: u64 = 3_000;
/// `Connect` requests per candidate. Two NATed peers can never connect
/// directly, so they must not ask each other forever.
const MAX_CONNECT_REQUESTS: u32 = 5;
/// `Connect` requests handled (answered or forwarded) per tick.
const MAX_CONNECTS_PER_TICK: usize = 16;
/// How long a Locate hop is remembered as the way back to its origin.
const REVERSE_ROUTE_TTL_MS: u64 = 60_000;
const MAX_REVERSE_ROUTES: usize = 4096;
const MAX_CANDIDATES: usize = 4096;
/// When the candidate map is full, drop this many of the farthest at once so
/// the distance scan runs once per batch, not on every insert.
const CANDIDATE_EVICT_BATCH: usize = MAX_CANDIDATES / 8;
/// Plain gossip candidates farther than this multiple of our gossip radius
/// are forgotten: we would never dial them. The margin keeps a candidate
/// alive while the radius breathes or we drive along the edge.
const CANDIDATE_FAR_FACTOR: f32 = 2.0;
const CANDIDATE_PRUNE_INTERVAL_MS: u64 = 1_000;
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
/// Attempts at a Mainline-found UDP address, one every
/// [`TRANSIENT_PUNCH_INTERVAL_MS`]: two minutes, longer than one Mainline
/// lookup cycle (60 s), so the other player finds us while we still punch.
const TRANSIENT_PUNCH_ATTEMPTS: u8 = 60;
const TRANSIENT_PUNCH_INTERVAL_MS: u64 = 2_000;
const MAX_TRANSIENT_PUNCHES: usize = 64;
/// Peers we keep reliable-UDP receive state for.
const MAX_REL_PEERS: usize = 512;
/// Symmetric-NAT (birthday) punching. The symmetric side opens this many
/// sockets toward the peer; the cone side probes random ports on its IP. With
/// 256 open mappings, 1500 random probes hit one with ~99.7% probability.
const SPRAY_SOCKETS: usize = 256;
const SPRAY_INTERVAL_MS: u64 = 2_000;
const HARD_PROBES_PER_TICK: usize = 4;
const HARD_MAX_PROBES: u32 = 1_500;
/// Ports either side of the peer's last known port tried first (many
/// symmetric NATs allocate nearby ports).
const HARD_PREDICT_SPAN: u32 = 16;
const HARD_WINDOW_MS: u64 = 25_000;
const HARD_COOLDOWN_MS: u64 = 60_000;
const HARD_MAX_ROUNDS: u32 = 3;
/// Odd, not divisible by 3 or 7: steps through every port of 1024..=65535.
const HARD_PORT_STEP: u64 = 40_507;
const PORT_SPACE: u64 = 64_512;
const MAX_UDP_OBSERVATIONS: usize = 16;

/// Our UDP NAT's mapping behaviour, learned from how different peers see our
/// fast-path socket.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Default)]
pub enum UdpNat {
    #[default]
    Unknown,
    /// Same public port for every destination: plain hole punching works.
    Cone,
    /// A new public port per destination: needs birthday punching.
    Symmetric,
}

/// One symmetric-NAT punching attempt toward a peer.
struct HardPunch {
    window_start: u64,
    resume_ms: u64,
    rounds: u32,
    last_spray_ms: u64,
    probes: u32,
    perm_offset: u64,
}
/// Location announcements fan out to the closest known peers and are forwarded
/// only towards keys closer to the target.
const LOCATE_FANOUT: usize = 3;
/// Neighbour-cell announcements and every forwarded hop go to one peer only.
const LOCATE_FORWARD_FANOUT: usize = 1;
const LOCATE_TTL: u8 = 4;
/// Exact-key lookup plus up to five cell-hierarchy targets.
const MAX_DHT_LOOKUPS: usize = 6;
/// A `(origin, key)` Locate seen within this window is dropped as a duplicate.
const LOCATE_SEEN_MS: u64 = 20_000;
/// Location keys move with the cars. A key we did not get from the peer's own
/// positions (FindNode answers), or of a peer we are no longer connected to,
/// is dropped this long after we learned it.
const SECONDHAND_KEY_TTL_MS: u64 = 30_000;

/// Location-DHT contacts are kept connected even when they are outside every
/// distance band (no Updates flow): a Ping when they have been silent this
/// long. Without it, far routing contacts time out after `peer_timeout_ms`.
const DHT_KEEPALIVE_MS: u64 = 5_000;
/// At most this many contacts are kept alive that way: the K closest by key
/// plus one per non-empty bucket.
const DHT_KEEPALIVE_MAX: usize = 16;

/// Dial attempts for an address found through Mainline before forgetting it.
const TRANSIENT_SEED_ATTEMPTS: u8 = 3;
const TRANSIENT_SEED_RETRY_MS: u64 = 2_000;
const MAX_TRANSIENT_SEEDS: usize = 64;

/// An address we were told about (Mainline DHT) but do not trust or keep:
/// dialled a few times, then dropped. Never a bootstrap seed or relay.
#[derive(Clone, Copy, Debug)]
struct TransientSeed {
    attempts: u8,
    next_ms: u64,
}

/// A location key and where it came from.
#[derive(Clone, Copy, Debug)]
struct KnownKey {
    key: u64,
    /// When we learned it.
    at: u64,
    /// From the peer's own position updates (vs. a third party's FindNode).
    firsthand: bool,
}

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
    /// Route our own traffic through relays (configured hubs or volunteers)
    /// when a peer cannot be reached directly. Off for `--no-relay`.
    pub use_relays: bool,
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
            // Same as the agent default (`DEFAULT_UPLOAD_BPS`), so library
            // users and simulations see the budget real players run with.
            upload_bps: 384 * 1024,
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
            use_relays: true,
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
    /// Candidates dropped (farthest first) to keep the map under its cap.
    pub candidates_evicted: u64,
    /// Plain gossip candidates forgotten for being far outside our radius.
    pub candidates_pruned_far: u64,
    /// Peers whose traffic currently travels through a relay hub.
    pub relayed: usize,
    /// Peers using the relay-only private proxy.
    pub hidden: usize,
    /// Established direct UDP fast paths.
    pub fast_paths: usize,
    pub fast_bytes_sent: u64,
    pub fast_messages_sent: u64,
    /// Peers whose reliable traffic currently uses the reliable UDP channel.
    pub rel_channels: usize,
    pub rel_messages_sent: u64,
    pub rel_messages_received: u64,
    pub rel_retransmits: u64,
    /// Reliable UDP channels that gave up and fell back to TCP/relay.
    pub rel_failures: u64,
    /// `Relay` frames we forwarded for other peers.
    pub relay_forwarded: u64,
    /// 0 unknown, 1 cone, 2 symmetric (see [`UdpNat`]).
    pub udp_nat: u8,
    /// Birthday-punching rounds sent from our spray sockets.
    pub hard_sprays: u64,
    /// Random-port probes sent toward symmetric-NAT peers.
    pub hard_probes: u64,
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
    /// Location keys dropped as stale (second-hand or disconnected).
    pub expired_keys: u64,
    /// Routing-table rebuilds: full (first key only) and partial (moves).
    pub full_rebuilds: u64,
    pub partial_rebuilds: u64,
    /// Location-DHT contacts kept alive, and keep-alive Pings sent.
    pub keepalive_contacts: usize,
    pub keepalives: u64,
    pub last_announce_ms: u64,
    pub buckets: usize,
    pub non_empty_buckets: usize,
    pub contacts: usize,
    pub findnode_sent: u64,
    pub findnode_received: u64,
    /// Connection reversal: `Connect` requests sent, forwarded for others,
    /// and answered by dialling the requester.
    pub connect_sent: u64,
    pub connect_forwarded: u64,
    pub connect_answered: u64,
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
    /// Found by the location DHT (Locate/FindNode): dialled whatever its
    /// distance, so the DHT can reach the closest players on sparse maps.
    dht: bool,
    /// Connected peer that told us about this candidate. If our direct dials
    /// fail (the candidate cannot accept TCP), a `Connect` request through it
    /// asks the candidate to dial us instead.
    via: Option<PeerId>,
    last_connect_ms: u64,
    connect_requests: u32,
    /// Last Hello sent straight to the candidate's UDP endpoint (hole punch).
    last_udp_hello_ms: u64,
    /// The candidate asked us (via `Connect`) to reach it: punch immediately.
    punch: bool,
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
struct CellLookup {
    /// Our key when the hierarchy started; child cells stay under it.
    root: u64,
    level: u32,
    /// Child levels already queried below this cell.
    steps: u32,
    child_started: bool,
}

#[derive(Clone, Debug)]
struct DhtLookup {
    queried: HashSet<PeerId>,
    /// `Some` for a cell-hierarchy query; `None` for the exact-key lookup.
    cell: Option<CellLookup>,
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
    /// Location keys are Earth lat/lon cells rather than 1 cm map-local
    /// cells; only changes how key distances convert to metres.
    earth_keys: bool,
    next_candidate_prune: u64,
    /// `leave` was called: only the queued Byes go out from now on.
    leaving: bool,
    routing: RoutingTable,
    known_keys: HashMap<PeerId, KnownKey>,
    expired_keys: u64,
    candidates_evicted: u64,
    candidates_pruned_far: u64,
    /// Active FindNode lookups, keyed by target: the exact location key plus
    /// the hierarchical cell targets below it.
    dht_lookups: HashMap<u64, DhtLookup>,
    locate_announcements: u64,
    locate_messages: u64,
    locate_received: u64,
    locate_forwarded: u64,
    locate_bootstraps: u64,
    locate_duplicates: u64,
    /// Locate origin -> (previous hop, expiry): the way back to a peer we may
    /// not be connected to, used to route `Connect` requests.
    reverse_routes: HashMap<PeerId, (PeerId, u64)>,
    connects_this_tick: usize,
    connect_sent: u64,
    connect_forwarded: u64,
    connect_answered: u64,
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
    /// Mainline-found addresses still being tried.
    transient_seeds: HashMap<Endpoint, TransientSeed>,
    /// Hello nonce -> transient address, to recognise the answer.
    transient_nonces: HashMap<u64, Endpoint>,
    /// Peers that answered a transient dial: never written to the peer cache.
    transient_peers: std::collections::HashSet<PeerId>,
    transient_connected: u64,
    transient_dropped: u64,
    /// Last keep-alive Ping per location-DHT contact.
    dht_last_ping: HashMap<PeerId, u64>,
    next_dht_keepalive: u64,
    dht_keepalives: u64,
    dht_keepalive_contacts: usize,
    relay_hub_ids: std::collections::HashSet<PeerId>,
    next_private_keepalive: u64,
    /// Relayed frames forwarded during the current tick (abuse guard).
    relays_this_tick: usize,
    /// Peers that reached us over the main (TCP) transport: a direct path
    /// exists, so their reliable traffic stays there.
    tcp_direct: std::collections::HashSet<PeerId>,
    /// Reliable UDP channels (see [`crate::rudp`]).
    rel_out: HashMap<PeerId, RelOut>,
    rel_in: HashMap<PeerId, RelIn>,
    /// Mainline-found UDP addresses: (attempts so far, next attempt).
    transient_punches: HashMap<Endpoint, (u8, u64)>,
    /// Responder IP -> how it saw our fast-path socket (IP, port).
    udp_observations: HashMap<std::net::IpAddr, (std::net::IpAddr, u16)>,
    udp_nat: UdpNat,
    hard_punches: HashMap<PeerId, HardPunch>,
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
            earth_keys: false,
            next_candidate_prune: 0,
            leaving: false,
            routing: RoutingTable::new(),
            known_keys: HashMap::new(),
            expired_keys: 0,
            candidates_evicted: 0,
            candidates_pruned_far: 0,
            dht_lookups: HashMap::new(),
            locate_announcements: 0,
            locate_messages: 0,
            locate_received: 0,
            locate_forwarded: 0,
            locate_bootstraps: 0,
            locate_duplicates: 0,
            reverse_routes: HashMap::new(),
            connects_this_tick: 0,
            connect_sent: 0,
            connect_forwarded: 0,
            connect_answered: 0,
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
            transient_seeds: HashMap::new(),
            transient_nonces: HashMap::new(),
            transient_peers: std::collections::HashSet::new(),
            transient_connected: 0,
            transient_dropped: 0,
            dht_last_ping: HashMap::new(),
            next_dht_keepalive: 0,
            dht_keepalives: 0,
            dht_keepalive_contacts: 0,
            relay_hub_ids: std::collections::HashSet::new(),
            next_private_keepalive: 0,
            relays_this_tick: 0,
            tcp_direct: std::collections::HashSet::new(),
            rel_out: HashMap::new(),
            rel_in: HashMap::new(),
            transient_punches: HashMap::new(),
            udp_observations: HashMap::new(),
            udp_nat: UdpNat::Unknown,
            hard_punches: HashMap::new(),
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
    /// Replace the main transport (e.g. after moving to another listening
    /// port). Open connections close with the old one; peers that dialled us
    /// reconnect to the endpoint advertised in our next updates.
    pub fn replace_transport(&mut self, transport: Box<dyn Transport>) {
        self.transport = transport;
    }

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

    /// True once a peer on a public address connected to our TCP port, which
    /// proves the port is open (manual forward, DMZ or a public IP).
    pub fn public_inbound_seen(&self) -> bool {
        self.transport.public_inbound_seen()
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

    /// Move our own location key. The routing table re-buckets only what the
    /// move can affect, and does nothing when the key is unchanged. Peers'
    /// keys are kept current by `set_peer_location_key`.
    pub fn set_location_key(&mut self, key: u64) {
        self.location_key = key & dht::KEY_MASK;
        self.routing.set_local(self.location_key);
    }

    /// Whether location keys are Earth lat/lon cells (`true`) or map-local
    /// 1 cm cells. Used to turn key differences into metres when ranking
    /// FindNode answers and candidates by ground distance.
    pub fn set_earth_keys(&mut self, earth: bool) {
        self.earth_keys = earth;
    }

    /// Set a connected peer's key from its own position (first-hand).
    pub fn set_peer_location_key(&mut self, id: PeerId, key: Option<u64>) {
        let now = self.now;
        if let Some(peer) = self.peers.get_mut(&id) {
            let key = key.map(|key| key & dht::KEY_MASK);
            peer.location_key = key;
            match key {
                Some(key) => {
                    self.known_keys.insert(
                        id,
                        KnownKey {
                            key,
                            at: now,
                            firsthand: true,
                        },
                    );
                    self.routing.upsert(id, key, now);
                }
                None => {
                    self.known_keys.remove(&id);
                    self.routing.remove(id);
                }
            }
        }
    }

    /// Record a key a third party told us about (FindNode). Never overrides a
    /// connected peer's own key.
    fn learn_secondhand_key(&mut self, id: PeerId, key: u64, now: u64) {
        if self
            .peers
            .get(&id)
            .is_some_and(|peer| peer.location_key.is_some())
        {
            return;
        }
        let key = key & dht::KEY_MASK;
        self.known_keys.insert(
            id,
            KnownKey {
                key,
                at: now,
                firsthand: false,
            },
        );
        self.routing.upsert(id, key, now);
    }

    /// Drop keys that may no longer say where the player is: second-hand
    /// keys, and keys of peers we are no longer connected to, once older
    /// than `SECONDHAND_KEY_TTL_MS`.
    fn expire_location_keys(&mut self, now: u64) {
        let stale: Vec<PeerId> = self
            .known_keys
            .iter()
            .filter(|(id, known)| {
                let live = known.firsthand
                    && self
                        .peers
                        .get(id)
                        .is_some_and(|peer| peer.location_key.is_some());
                !live && now.saturating_sub(known.at) > SECONDHAND_KEY_TTL_MS
            })
            .map(|(id, _)| *id)
            .collect();
        for id in stale {
            self.known_keys.remove(&id);
            self.routing.remove(id);
            self.expired_keys += 1;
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
        // Always merge connected peers, even when the routing table already
        // returned a full K. A connected child can be missing from the
        // K-capped routing view while still being closer than every routing
        // contact; the query must consider it before truncating to K.
        for peer in self.peers.values() {
            if let Some(key) = peer.location_key {
                if !out.iter().any(|(_, d)| d.id == peer.descriptor.id)
                    && !peer.descriptor.endpoint.is_empty()
                {
                    out.push((key, peer.descriptor.clone()));
                }
            }
        }
        out.sort_by_key(|(key, _)| key ^ target);
        out.truncate(count.min(dht::K));
        out
    }

    /// Our FindNode answer: half the K slots go to the XOR-closest contacts
    /// (so iterative lookups keep Kademlia's prefix-by-prefix progress), the
    /// rest to the contacts closest to `target` on the ground, which finds
    /// neighbours just across a Z-order cell boundary that XOR ranks far
    /// away. Leftover slots fall back to XOR order. `exclude` (the asker)
    /// never takes a slot.
    fn dht_find_node_answer(&self, target: u64, exclude: PeerId) -> Vec<(u64, PeerDescriptor)> {
        let xor: Vec<(u64, PeerDescriptor)> = self
            .dht_closest(target, dht::K)
            .into_iter()
            .filter(|(_, descriptor)| descriptor.id != exclude)
            .collect();
        let xor_slots = dht::K / 2;
        let mut out: Vec<(u64, PeerDescriptor)> = xor.iter().take(xor_slots).cloned().collect();
        // Over-ask: some contacts have a key but no dialable descriptor.
        for (id, key) in self
            .routing
            .closest_geo(target & dht::KEY_MASK, dht::K * 2, self.earth_keys)
        {
            if out.len() >= dht::K {
                break;
            }
            if id == exclude || out.iter().any(|(_, d)| d.id == id) {
                continue;
            }
            let descriptor = self
                .peers
                .get(&id)
                .map(|peer| &peer.descriptor)
                .or_else(|| self.candidates.get(&id).map(|c| &c.descriptor));
            if let Some(descriptor) = descriptor.filter(|d| !d.endpoint.is_empty()) {
                out.push((key, descriptor.clone()));
            }
        }
        for entry in xor.into_iter().skip(xor_slots) {
            if out.len() >= dht::K {
                break;
            }
            if !out.iter().any(|(_, d)| d.id == entry.1.id) {
                out.push(entry);
            }
        }
        out
    }

    fn start_dht_lookup(&mut self, target: u64, now: u64) {
        if !self.dht_lookups.contains_key(&target) && self.dht_lookups.len() >= MAX_DHT_LOOKUPS
        {
            if !self.evict_cell_lookup() {
                return;
            }
        }
        self.dht_lookups.insert(
            target,
            DhtLookup {
                queried: HashSet::new(),
                cell: None,
            },
        );
        self.query_dht(now);
    }

    /// Drop the finest cell lookup when the active-lookup cap is reached.
    fn evict_cell_lookup(&mut self) -> bool {
        let victim = self
            .dht_lookups
            .iter()
            .filter_map(|(target, lookup)| lookup.cell.as_ref().map(|cell| (cell.level, *target)))
            .min_by_key(|(level, _)| *level)
            .map(|(_, target)| target);
        match victim {
            Some(target) => {
                self.dht_lookups.remove(&target);
                true
            }
            None => false,
        }
    }

    fn start_cell_lookup(&mut self, root: u64, level: u32, steps: u32, now: u64) -> bool {
        let level = level.clamp(1, 31);
        let target = dht::cell_center(root, level);
        if self.dht_lookups.contains_key(&target) {
            return false;
        }
        if self.dht_lookups.len() >= MAX_DHT_LOOKUPS && !self.evict_cell_lookup() {
            return false;
        }
        self.dht_lookups.insert(
            target,
            DhtLookup {
                queried: HashSet::new(),
                cell: Some(CellLookup {
                    root,
                    level,
                    steps,
                    child_started: false,
                }),
            },
        );
        self.query_dht(now);
        true
    }

    fn query_dht(&mut self, now: u64) {
        let targets: Vec<u64> = self.dht_lookups.keys().copied().collect();
        for target in targets {
            let remaining = self
                .dht_lookups
                .get(&target)
                .map(|lookup| dht::MAX_LOOKUP_QUERIES.saturating_sub(lookup.queried.len()))
                .unwrap_or(0);
            if remaining == 0 {
                continue;
            }
            let mut sent = 0usize;
            for (_, descriptor) in self.dht_closest(target, dht::K) {
                if sent >= dht::ALPHA {
                    break;
                }
                let already = self
                    .dht_lookups
                    .get(&target)
                    .map(|lookup| lookup.queried.contains(&descriptor.id))
                    .unwrap_or(true);
                if already || descriptor.id == self.local_id() {
                    continue;
                }
                if descriptor.endpoint.is_empty() {
                    continue;
                }
                if let Some(lookup) = self.dht_lookups.get_mut(&target) {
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
    }

    /// One location key per player we know about (connected peers and
    /// candidates), for sizing the neighbour search.
    pub fn known_location_keys(&self) -> Vec<u64> {
        let mut keys: HashMap<PeerId, u64> = self
            .known_keys
            .iter()
            .filter(|(id, _)| self.peers.contains_key(id) || self.candidates.contains_key(id))
            .map(|(id, known)| (*id, known.key))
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
    /// are found too. Also starts the hierarchical cell lookup from
    /// `cell_start_level`: each full (K = 8) response refines into the child
    /// cell containing us until a level returns fewer than K or the size/depth
    /// floor is reached; `0` disables the hierarchy (used by routing tests
    /// that only count Locate traffic). Returns the number of Locate messages
    /// sent. No wire
    /// descriptor is changed; this is a routing hint used to bootstrap nearby
    /// peers.
    pub fn announce_location(
        &mut self,
        key: u64,
        neighbours: &[u64],
        cell_start_level: u32,
    ) -> usize {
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
        // Replace the previous announce's hierarchy; keep the exact-key target
        // (start_dht_lookup overwrites it below).
        self.dht_lookups.retain(|_, lookup| lookup.cell.is_none());
        self.start_dht_lookup(key, now);
        if cell_start_level > 0 {
            self.start_cell_lookup(key, cell_start_level, 0, now);
        }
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
            expired_keys: self.expired_keys,
            full_rebuilds: self.routing.rebuild_counts().0,
            partial_rebuilds: self.routing.rebuild_counts().1,
            keepalive_contacts: self.dht_keepalive_contacts,
            keepalives: self.dht_keepalives,
            last_announce_ms: self.last_locate_announce,
            buckets: self.routing.bucket_count(),
            non_empty_buckets: self.routing.non_empty_buckets(),
            contacts: self.routing.len(),
            findnode_sent: self.findnode_sent,
            findnode_received: self.findnode_received,
            connect_sent: self.connect_sent,
            connect_forwarded: self.connect_forwarded,
            connect_answered: self.connect_answered,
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

    /// Try an address found through the Mainline DHT. Unlike
    /// [`Node::add_bootstrap_seed`] it is not kept: it gets a few Hello +
    /// BootstrapRequest attempts, is forgotten once it answers or gives up,
    /// is never used as a relay, and the peer behind it is never written to
    /// the on-disk peer cache. Once connected it is an ordinary peer.
    pub fn add_transient_seed(&mut self, endpoint: Endpoint) {
        if endpoint.is_empty()
            || endpoint == self.local_endpoint()
            || self.config.bootstrap_seeds.contains(&endpoint)
            || self.transient_seeds.contains_key(&endpoint)
            || self.transient_seeds.len() >= MAX_TRANSIENT_SEEDS
            || self
                .peers
                .values()
                .any(|peer| peer.descriptor.endpoint == endpoint)
        {
            return;
        }
        self.transient_seeds.insert(
            endpoint,
            TransientSeed {
                attempts: 0,
                next_ms: 0,
            },
        );
        self.dial_transient_seeds(self.now);
    }

    /// Mainline-found addresses still being dialled.
    /// Volunteer as a relay: forward `Relay` frames for peers that cannot
    /// reach each other, and advertise that in our descriptor. Turn on only
    /// when our TCP port is reachable from the internet.
    pub fn set_relay_for_others(&mut self, relay: bool) {
        self.config.relay_for_others = relay;
    }

    pub fn relaying_for_others(&self) -> bool {
        self.config.relay_for_others
    }

    /// Try a Mainline-found *UDP* address: for a few seconds send it a punch
    /// and a Hello straight over the fast path. When the other player does
    /// the same (it found our address the same way), both NATs open and the
    /// pair connects with no relay; reliable traffic then uses the reliable
    /// UDP channel.
    pub fn add_transient_punch(&mut self, endpoint: Endpoint) {
        if self.fast.is_none()
            || self.config.private_mode
            || endpoint.is_empty()
            || endpoint == self.fast_public_endpoint
            || self.transient_punches.len() >= MAX_TRANSIENT_PUNCHES
        {
            return;
        }
        if self
            .peers
            .values()
            .any(|peer| peer.observed_udp.as_ref() == Some(&endpoint))
        {
            return;
        }
        self.transient_punches.entry(endpoint).or_insert((0, 0));
    }

    fn punch_transients(&mut self, now: u64) {
        if self.transient_punches.is_empty() {
            return;
        }
        let due: Vec<Endpoint> = self
            .transient_punches
            .iter()
            .filter(|(_, (_, next))| now >= *next)
            .map(|(endpoint, _)| endpoint.clone())
            .collect();
        for endpoint in due {
            let Some(entry) = self.transient_punches.get_mut(&endpoint) else {
                continue;
            };
            if entry.0 >= TRANSIENT_PUNCH_ATTEMPTS {
                self.transient_punches.remove(&endpoint);
                continue;
            }
            entry.0 += 1;
            entry.1 = now + TRANSIENT_PUNCH_INTERVAL_MS;
            self.send_udp_hello(None, &endpoint, now);
        }
    }

    /// Punch + Hello straight to a UDP endpoint. The first datagrams are often
    /// dropped by the other NAT; they still open ours for the other side's.
    fn send_udp_hello(&mut self, to: Option<PeerId>, endpoint: &[u8], now: u64) {
        let nonce = self.nonce(now, 0x0d9_u64 ^ endpoint.len() as u64);
        let punch = self.envelope_bytes(now, Body::Punch { nonce });
        self.fast_transport_send(to, endpoint, &punch);
        let my = self.local_descriptor(now);
        let hello = self.envelope_bytes(
            now,
            Body::Hello {
                descriptor: my,
                nonce,
                token: String::new(),
            },
        );
        self.fast_transport_send(to, endpoint, &hello);
    }

    pub fn transient_punch_count(&self) -> usize {
        self.transient_punches.len()
    }

    pub fn transient_seed_count(&self) -> usize {
        self.transient_seeds.len()
    }

    /// `(answered, dropped)` Mainline-found addresses so far.
    pub fn transient_seed_stats(&self) -> (u64, u64) {
        (self.transient_connected, self.transient_dropped)
    }

    fn dial_transient_seeds(&mut self, now: u64) {
        // Forget answered peers that are gone, so the set stays small.
        let peers = &self.peers;
        let candidates = &self.candidates;
        self.transient_peers
            .retain(|id| peers.contains_key(id) || candidates.contains_key(id));
        if self.transient_seeds.is_empty() {
            return;
        }
        let connected: Vec<Endpoint> = self
            .transient_seeds
            .keys()
            .filter(|ep| self.peers.values().any(|p| &p.descriptor.endpoint == *ep))
            .cloned()
            .collect();
        for ep in connected {
            self.transient_seeds.remove(&ep);
        }
        let mut due: Vec<Endpoint> = Vec::new();
        let mut dropped: Vec<Endpoint> = Vec::new();
        for (ep, seed) in self.transient_seeds.iter_mut() {
            if now < seed.next_ms {
                continue;
            }
            if seed.attempts >= TRANSIENT_SEED_ATTEMPTS {
                dropped.push(ep.clone());
                continue;
            }
            seed.attempts += 1;
            seed.next_ms = now + TRANSIENT_SEED_RETRY_MS;
            due.push(ep.clone());
        }
        for ep in dropped {
            self.transient_seeds.remove(&ep);
            self.transient_nonces.retain(|_, e| *e != ep);
            self.transient_dropped += 1;
        }
        if due.is_empty() {
            return;
        }
        let my = self.local_descriptor(now);
        for ep in due {
            // Distinct per address: several may be dialled in one tick.
            let salt = crate::identity::fnv1a64(&ep, 0x7a5e);
            let nonce = self.nonce(now, salt);
            if self.transient_nonces.len() >= 4 * MAX_TRANSIENT_SEEDS {
                self.transient_nonces.clear();
            }
            self.transient_nonces.insert(nonce, ep.clone());
            self.queue_control(
                None,
                ep.clone(),
                Body::Hello {
                    descriptor: my.clone(),
                    nonce,
                    token: self.hub_token.clone(),
                },
                now,
            );
            self.queue_control_band(None, ep, Body::BootstrapRequest, Some(Tier::Gossip), now);
        }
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

    /// Tell every connected peer we are leaving, so they drop our cars now
    /// instead of after the silence timeout. The Byes go out on the next
    /// `tick`; the caller should tick a few more times before exiting.
    ///
    /// After this the node is finished: anything else still queued is
    /// dropped and later ticks only flush the Byes. A Hello or position
    /// update sent after the Bye would make the peer re-add us (and render
    /// our car again) until the silence timeout. Returns how many peers
    /// were told.
    pub fn leave(&mut self) -> usize {
        let now = self.now;
        self.leaving = true;
        self.outbox.clear();
        let targets: Vec<(PeerId, Endpoint)> = self
            .peers
            .iter()
            .map(|(id, peer)| (*id, peer.descriptor.endpoint.clone()))
            .collect();
        for (id, endpoint) in &targets {
            self.queue_control(Some(*id), endpoint.clone(), Body::Bye { reason: 0 }, now);
        }
        targets.len()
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
        self.connects_this_tick = 0;
        let mut events = Vec::new();

        if self.last_tick == 0 {
            self.last_tick = now;
        }
        let dt = now.saturating_sub(self.last_tick).clamp(1, 1000);
        self.last_tick = now;

        if self.leaving {
            // Read and discard: answering anything would undo the Bye.
            let _ = self.transport.poll();
            if let Some(fast) = self.fast.as_mut() {
                let _ = fast.poll();
            }
            self.flush(now, dt, &mut events);
            return events;
        }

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
            let stun = self
                .fast
                .as_mut()
                .map(|transport| transport.take_stun_results())
                .unwrap_or_default();
            for (server, mapped) in stun {
                self.note_udp_observation(&server, &mapped);
                prefer_public(&mut self.fast_public_endpoint, &mapped);
            }
        }

        self.expire_peers(now, &mut events);
        self.expire_candidates(now);
        self.expire_location_keys(now);
        self.dial_transient_seeds(now);
        self.punch_transients(now);
        self.dht_keepalive(now);
        self.adapt_radii(now, &mut events);
        self.recompute(now, &mut events);
        self.maybe_bootstrap(now);
        self.queue_candidate_hellos(now);
        self.maintain_fast_paths(now, &mut events);
        self.maintain_hard_punches(now);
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
        if envelope.sender != self.local_id() && !matches!(envelope.body, Body::Relay { .. }) {
            self.tcp_direct.insert(envelope.sender);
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
        // A spray socket's packets carry a `#tag`: replies must leave through
        // that socket, but the peer's endpoint itself is the untagged part.
        let (remote, spray_tag) = split_tag(&source);
        let remote = remote.to_vec();
        if let Some(peer) = self.peers.get_mut(&from) {
            peer.last_heard = now;
            // Send to where its packets come from, but tell others its public
            // address (a LAN source is only reachable from this LAN).
            peer.observed_udp = Some(source.clone());
            prefer_public(&mut peer.descriptor.udp_endpoint, &remote);
        }
        self.mark_fast_path(from, source.clone(), now, events);
        self.hard_punches.remove(&from);
        if !self.transient_punches.is_empty() {
            self.transient_punches.remove(&remote);
        }

        match &envelope.body {
            Body::Rel { .. } | Body::RelAck { .. } => {
                self.handle_rel(envelope, &reply, now, events);
            }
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
                // Only the main socket's mapping describes us; a spray socket
                // has its own.
                if spray_tag.is_none() {
                    self.note_udp_observation(&remote, observed);
                    prefer_public(&mut self.fast_public_endpoint, observed);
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

    // -----------------------------------------------------------------------
    // Reliable UDP channel
    // -----------------------------------------------------------------------

    /// Reliable traffic to `to` uses the reliable UDP channel when a punched
    /// path exists and no direct TCP connection does (both peers behind NAT,
    /// or we only reach it through a relay).
    fn rel_eligible(&self, to: PeerId) -> bool {
        self.fast.is_some()
            && !self.config.private_mode
            && self.fast_paths.contains_key(&to)
            && !self.tcp_direct.contains(&to)
            && !self.relay_hub_ids.contains(&to)
    }

    fn rel_enqueue(&mut self, to: PeerId, bytes: Vec<u8>, now: u64) -> bool {
        if !self.rel_out.contains_key(&to) {
            // Wall-clock entropy: node time restarts at 0 with the agent, and
            // a reused epoch would make the receiver drop the new channel.
            let wall = std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map(|d| d.as_nanos() as u64)
                .unwrap_or(0);
            let peer = u64::from_le_bytes(to.0[..8].try_into().unwrap_or([0; 8]));
            let epoch = self.nonce(now, 0x7e1 ^ peer ^ wall);
            self.rel_out.insert(to, RelOut::new(epoch));
        }
        let pushed = self
            .rel_out
            .get_mut(&to)
            .map(|channel| channel.push(bytes))
            .unwrap_or(false);
        if pushed {
            self.stats.rel_messages_sent = self.stats.rel_messages_sent.saturating_add(1);
        }
        pushed
    }

    fn handle_rel(
        &mut self,
        envelope: Envelope,
        reply: &[u8],
        now: u64,
        events: &mut Vec<NodeEvent>,
    ) {
        let from = envelope.sender;
        match envelope.body {
            Body::RelAck { epoch, next, bits } => {
                if let Some(channel) = self.rel_out.get_mut(&from) {
                    channel.on_ack(epoch, next, bits, now);
                }
            }
            Body::Rel {
                epoch,
                seq,
                index,
                count,
                data,
            } => {
                if !self.rel_in.contains_key(&from) && self.rel_in.len() >= MAX_REL_PEERS {
                    return;
                }
                let messages = self.rel_in.entry(from).or_default().on_fragment(
                    epoch,
                    Fragment {
                        seq,
                        index,
                        count,
                        data,
                    },
                );
                for bytes in messages {
                    let Ok(inner) = Envelope::decode(&bytes) else {
                        continue;
                    };
                    // Only the channel's owner may speak on it, and channel or
                    // relay frames never nest.
                    if inner.sender != from
                        || inner.session != self.config.session
                        || matches!(
                            inner.body,
                            Body::Rel { .. } | Body::RelAck { .. } | Body::Relay { .. }
                        )
                    {
                        continue;
                    }
                    self.stats.rel_messages_received =
                        self.stats.rel_messages_received.saturating_add(1);
                    self.process_envelope(inner, bytes.len(), &[], reply, false, false, now, events);
                }
            }
            _ => {}
        }
    }

    /// Send due fragments and acknowledgements on every reliable channel.
    fn pump_rel(&mut self, now: u64, events: &mut Vec<NodeEvent>) {
        let ids: Vec<PeerId> = self.rel_out.keys().copied().collect();
        let mut broken: Vec<PeerId> = Vec::new();
        for id in ids {
            let Some(endpoint) = self.fast_paths.get(&id).cloned() else {
                broken.push(id);
                continue;
            };
            let Some(mut channel) = self.rel_out.remove(&id) else {
                continue;
            };
            let bucket = &mut self.bucket;
            let result = channel.poll(now, &mut |len| bucket.try_take(len + 64, now));
            let epoch = channel.epoch();
            let retransmits = channel.retransmits;
            match result {
                Ok(fragments) => {
                    for fragment in fragments {
                        let bytes = self.envelope_bytes(
                            now,
                            Body::Rel {
                                epoch,
                                seq: fragment.seq,
                                index: fragment.index,
                                count: fragment.count,
                                data: fragment.data,
                            },
                        );
                        self.stats.bytes_sent += bytes.len() as u64;
                        self.stats.messages_sent += 1;
                        self.fast_transport_send(Some(id), &endpoint, &bytes);
                    }
                    channel.retransmits = 0;
                    self.stats.rel_retransmits = self.stats.rel_retransmits.saturating_add(retransmits);
                    // An idle channel is kept: its epoch continues for the
                    // next message so the receiver need not resync.
                    self.rel_out.insert(id, channel);
                }
                Err(_) => {
                    self.rel_out.insert(id, channel);
                    broken.push(id);
                }
            }
        }
        for id in broken {
            // The punched path stopped working: forget it and hand whatever
            // was not acknowledged back to TCP/relay.
            if self.fast_paths.remove(&id).is_some() {
                self.fast_last_inbound.remove(&id);
                self.fast_last_keepalive.remove(&id);
                events.push(NodeEvent::FastPathLost { id });
            }
            self.rel_fallback(id, now);
        }

        let acks: Vec<(PeerId, (u64, u64, u64))> = self
            .rel_in
            .iter_mut()
            .filter_map(|(id, channel)| channel.take_ack().map(|ack| (*id, ack)))
            .collect();
        for (id, (epoch, next, bits)) in acks {
            let Some(endpoint) = self.fast_paths.get(&id).cloned() else {
                continue;
            };
            let bytes = self.envelope_bytes(now, Body::RelAck { epoch, next, bits });
            self.fast_transport_send(Some(id), &endpoint, &bytes);
        }
    }

    /// Close the reliable channel to `id` and re-send its unacknowledged
    /// messages over TCP or a relay.
    fn rel_fallback(&mut self, id: PeerId, now: u64) {
        let Some(channel) = self.rel_out.remove(&id) else {
            return;
        };
        let unacked = channel.into_unacked();
        if unacked.is_empty() {
            return;
        }
        self.stats.rel_failures = self.stats.rel_failures.saturating_add(1);
        let addr = self
            .peers
            .get(&id)
            .map(|peer| peer.descriptor.endpoint.clone())
            .unwrap_or_default();
        for bytes in unacked {
            self.outbox.push(Outgoing {
                to: Some(id),
                addr: addr.clone(),
                bytes,
                priority: Tier::RealTime,
                reliable: true,
                fast_ok: false,
                account_band: None,
                attempts: 0,
                next_try_ms: now,
            });
        }
    }

    // -----------------------------------------------------------------------
    // Symmetric NAT
    // -----------------------------------------------------------------------

    pub fn udp_nat(&self) -> UdpNat {
        self.udp_nat
    }

    /// Ask STUN servers, from the fast-path socket, which public address it
    /// has. Gives our punchable UDP address even when every peer we know is on
    /// our LAN, and with two servers on different IPs also our NAT type.
    pub fn query_fast_stun(&mut self, servers: &[&str]) {
        if self.config.private_mode {
            return;
        }
        if let Some(fast) = self.fast.as_mut() {
            for server in servers {
                fast.stun(server);
            }
        }
    }

    /// Record how `responder` saw our fast-path socket and re-derive our NAT
    /// type. Observations are compared per observed IP, so a LAN peer (which
    /// sees our LAN address and local port) is never compared with an
    /// internet peer (which sees the NAT's public address).
    fn note_udp_observation(&mut self, responder: &[u8], observed: &[u8]) {
        let parse = |e: &[u8]| -> Option<std::net::SocketAddr> {
            std::str::from_utf8(e).ok()?.parse().ok()
        };
        let (Some(responder), Some(observed)) = (parse(responder), parse(observed)) else {
            return;
        };
        if self.udp_observations.len() >= MAX_UDP_OBSERVATIONS
            && !self.udp_observations.contains_key(&responder.ip())
        {
            let Some(any) = self.udp_observations.keys().next().copied() else {
                return;
            };
            self.udp_observations.remove(&any);
        }
        self.udp_observations
            .insert(responder.ip(), (observed.ip(), observed.port()));
        let mut by_ip: HashMap<std::net::IpAddr, Vec<u16>> = HashMap::new();
        for (ip, port) in self.udp_observations.values() {
            by_ip.entry(*ip).or_default().push(*port);
        }
        let mut nat = UdpNat::Unknown;
        for ports in by_ip.values().filter(|ports| ports.len() >= 2) {
            if ports.iter().any(|port| *port != ports[0]) {
                nat = UdpNat::Symmetric;
                break;
            }
            nat = UdpNat::Cone;
        }
        self.udp_nat = nat;
    }

    /// Birthday punching for pairs where exactly one side's NAT is symmetric.
    /// The symmetric side keeps [`SPRAY_SOCKETS`] sockets sending to the cone
    /// side's endpoint (each is a separate mapping on its NAT); the cone side
    /// sends punches to random ports on the symmetric side's IP. When a probe
    /// hits one of those mappings the punch arrives on that spray socket, the
    /// answer goes back out through it, and that becomes the fast path. Two
    /// symmetric NATs cannot be punched this way; they still need a relay.
    fn maintain_hard_punches(&mut self, now: u64) {
        if self.fast.is_none() || self.config.private_mode {
            self.hard_punches.clear();
            return;
        }
        let me_hard = self.udp_nat == UdpNat::Symmetric;
        let mut targets: Vec<(PeerId, Endpoint, bool)> = Vec::new();
        for (id, candidate) in &self.candidates {
            let stuck = candidate.punch
                || candidate.direct_hellos >= RELAY_HELLO_AFTER
                || candidate.descriptor.endpoint.is_empty();
            if stuck
                && !self.fast_paths.contains_key(id)
                && !candidate.descriptor.udp_endpoint.is_empty()
            {
                targets.push((
                    *id,
                    candidate.descriptor.udp_endpoint.clone(),
                    candidate.descriptor.udp_hard,
                ));
            }
        }
        for (id, peer) in &self.peers {
            if !self.fast_paths.contains_key(id)
                && !self.tcp_direct.contains(id)
                && !peer.descriptor.udp_endpoint.is_empty()
            {
                targets.push((*id, peer.descriptor.udp_endpoint.clone(), peer.descriptor.udp_hard));
            }
        }
        let wanted: HashSet<PeerId> = targets.iter().map(|(id, _, _)| *id).collect();
        self.hard_punches.retain(|id, _| wanted.contains(id));
        if targets.is_empty() {
            return;
        }
        let nonce = self.nonce(now, 0x5ba7);
        let punch = self.envelope_bytes(now, Body::Punch { nonce });
        let mut probe_budget = HARD_PROBES_PER_TICK;
        for (id, endpoint, their_hard) in targets {
            let spray = me_hard && !their_hard;
            let probe = !me_hard && their_hard;
            if !spray && !probe {
                continue;
            }
            let endpoint = split_tag(&endpoint).0.to_vec();
            let Some(target) = std::str::from_utf8(&endpoint)
                .ok()
                .and_then(|e| e.parse::<std::net::SocketAddr>().ok())
            else {
                continue;
            };
            let seed = self.nonce(now, u64::from_le_bytes(id.0[..8].try_into().unwrap_or([0; 8])));
            let state = self.hard_punches.entry(id).or_insert(HardPunch {
                window_start: 0,
                resume_ms: 0,
                rounds: 0,
                last_spray_ms: 0,
                probes: 0,
                perm_offset: seed % PORT_SPACE,
            });
            if now < state.resume_ms {
                continue;
            }
            if state.window_start == 0 {
                state.window_start = now.max(1);
            }
            if now.saturating_sub(state.window_start) > HARD_WINDOW_MS {
                state.rounds += 1;
                state.window_start = 0;
                state.probes = 0;
                state.last_spray_ms = 0;
                state.resume_ms = if state.rounds >= HARD_MAX_ROUNDS {
                    u64::MAX
                } else {
                    now + HARD_COOLDOWN_MS
                };
                continue;
            }
            if spray {
                if state.last_spray_ms == 0
                    || now.saturating_sub(state.last_spray_ms) >= SPRAY_INTERVAL_MS
                {
                    state.last_spray_ms = now.max(1);
                    if let Some(fast) = self.fast.as_mut() {
                        fast.spray(&endpoint, SPRAY_SOCKETS, &punch);
                    }
                    self.stats.hard_sprays = self.stats.hard_sprays.saturating_add(1);
                }
                continue;
            }
            let mut ports = Vec::new();
            while probe_budget > 0 && state.probes < HARD_MAX_PROBES {
                let i = state.probes;
                state.probes += 1;
                probe_budget -= 1;
                let port = if i < 2 * HARD_PREDICT_SPAN {
                    let step = (i / 2 + 1) as i64;
                    let delta = if i % 2 == 0 { step } else { -step };
                    let port = target.port() as i64 + delta;
                    if !(1024..=65535).contains(&port) {
                        continue;
                    }
                    port as u16
                } else {
                    let j = (i - 2 * HARD_PREDICT_SPAN) as u64;
                    (1024 + (state.perm_offset + j * HARD_PORT_STEP) % PORT_SPACE) as u16
                };
                ports.push(port);
            }
            for port in ports {
                let addr = std::net::SocketAddr::new(target.ip(), port).to_string().into_bytes();
                self.fast_transport_send(None, &addr, &punch);
                self.stats.hard_probes = self.stats.hard_probes.saturating_add(1);
            }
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
            self.rel_fallback(id, now);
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
                // Without a direct TCP connection the punched path is how we
                // reach this peer at all (or how we stop loading a relay).
                let needs_udp = !self.tcp_direct.contains(&peer.descriptor.id);
                if !hub && !near && !needs_udp {
                    return None;
                }
                let data_peer = needs_udp
                    || (peer.active && peer.send_tier.max(peer.recv_tier) >= Tier::LowFreq);
                Some((peer.descriptor.id, endpoint, hub, data_peer))
            })
            .collect();

        let mut acted = 0usize;
        for (id, endpoint, _hub, data_peer) in targets {
            if acted >= FAST_BURST_PER_TICK {
                break;
            }
            if self.fast_paths.contains_key(&id) {
                let due = self
                    .fast_last_keepalive
                    .get(&id)
                    .map(|last| now.saturating_sub(*last) >= FAST_KEEPALIVE_MS)
                    .unwrap_or(true);
                if due {
                    self.fast_last_keepalive.insert(id, now);
                    // A probe keeps the path open like a punch, and its reply
                    // tells us how this peer sees our socket (NAT detection).
                    let nonce = self.nonce(now, id.0[0] as u64);
                    let bytes = self.envelope_bytes(now, Body::UdpProbe { nonce });
                    self.fast_transport_send(Some(id), &endpoint, &bytes);
                    acted += 1;
                }
                continue;
            }
            let probe_due = self
                .fast_last_probe
                .get(&id)
                .map(|last| now.saturating_sub(*last) >= FAST_PROBE_INTERVAL_MS)
                .unwrap_or(true);
            if probe_due {
                self.fast_last_probe.insert(id, now);
                let nonce = self.nonce(now, 0x0b5e_u64 ^ id.0[0] as u64);
                let bytes = self.envelope_bytes(now, Body::UdpProbe { nonce });
                self.fast_transport_send(Some(id), &endpoint, &bytes);
                acted += 1;
            }
            if data_peer {
                let punch_due = self
                    .fast_last_punch
                    .get(&id)
                    .map(|last| now.saturating_sub(*last) >= FAST_PUNCH_INTERVAL_MS)
                    .unwrap_or(true);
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
                if let Some(endpoint) = self.transient_nonces.remove(&nonce) {
                    // A Mainline-found address answered: hand it over to the
                    // normal peer logic and forget the address.
                    self.transient_seeds.remove(&endpoint);
                    self.transient_nonces.retain(|_, e| *e != endpoint);
                    self.transient_peers.insert(from);
                    self.transient_connected += 1;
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
                    let id = descriptor.id;
                    if self.add_candidate(descriptor, now) {
                        added += 1;
                    }
                    self.set_candidate_via(id, from);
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
                        let id = descriptor.id;
                        self.add_candidate(descriptor, now);
                        self.set_candidate_via(id, from);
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
                if !first_hop {
                    self.learn_reverse_route(origin.id, from, now);
                }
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
                    let origin_id = origin.id;
                    let added = self.add_dht_candidate(origin, now);
                    // If the origin cannot accept our dial, ask it to dial us
                    // back along the path the Locate came by.
                    self.set_candidate_via(origin_id, from);
                    if added {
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
            Body::Connect {
                target,
                requester,
                ttl,
            } => {
                self.handle_connect(from, target, requester, ttl, now);
            }
            Body::FindNode { target } => {
                let peers = self.dht_find_node_answer(target, from);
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
                let lookup = self.dht_lookups.get(&target).cloned();
                let full = peers.len() >= dht::K;
                for (key, descriptor) in peers {
                    if descriptor.id == self.local_id() || descriptor.id == from {
                        continue;
                    }
                    // A cell response can contain peers outside the queried
                    // cell when the responder knows few members. Only keep
                    // children of that cell for a hierarchy lookup.
                    if let Some(cell) = lookup.as_ref().and_then(|lookup| lookup.cell.as_ref()) {
                        if !dht::cell_contains(cell.root, cell.level, key) {
                            continue;
                        }
                    }
                    self.learn_secondhand_key(descriptor.id, key, now);
                    self.add_dht_candidate(descriptor.clone(), now);
                    self.set_candidate_via(descriptor.id, from);
                }
                if let Some(lookup) = lookup {
                    // A full cell answer means the parent may contain more
                    // children than one query can return; refine into the
                    // child containing us.
                    if full {
                        if let Some(cell) = lookup.cell.as_ref() {
                            if !cell.child_started {
                                if let Some(next) =
                                    dht::next_cell_level(cell.level, true, cell.steps)
                                {
                                    if let Some(parent) = self.dht_lookups.get_mut(&target) {
                                        if let Some(parent_cell) = parent.cell.as_mut() {
                                            parent_cell.child_started = true;
                                        }
                                    }
                                    self.start_cell_lookup(
                                        cell.root,
                                        next,
                                        cell.steps + 1,
                                        now,
                                    );
                                }
                            }
                        }
                    }
                    // Iterative Kademlia step: ask newly returned contacts
                    // that are closer than the current frontier.
                    let mut sent = 0usize;
                    for (_, descriptor) in self.dht_closest(target, dht::K) {
                        if sent >= dht::ALPHA {
                            break;
                        }
                        let already = self
                            .dht_lookups
                            .get(&target)
                            .map(|lookup| lookup.queried.contains(&descriptor.id))
                            .unwrap_or(true);
                        if already || descriptor.id == from || descriptor.endpoint.is_empty() {
                            continue;
                        }
                        if let Some(lookup) = self.dht_lookups.get_mut(&target) {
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
            | Body::PunchAck { .. }
            | Body::Rel { .. }
            | Body::RelAck { .. } => {}
            Body::App { payload, .. } => {
                events.push(NodeEvent::AppReceived {
                    owner: from,
                    position: envelope.position,
                    payload,
                });
            }
            Body::Bye { reason: _ } => {
                if let Some(peer) = self.peers.remove(&from) {
                    self.forget_peer_paths(from, &peer.descriptor.endpoint);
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

    /// The relay to use for `target`, best first: the connected peer that
    /// introduced it (it is connected to both of us), a configured hub (the
    /// seed), then any connected peer that volunteers as a relay.
    fn relay_for(&self, target: PeerId) -> Option<Endpoint> {
        if !self.config.use_relays {
            return None;
        }
        let volunteer = |id: &PeerId| -> Option<Endpoint> {
            let peer = self.peers.get(id)?;
            (peer.descriptor.relay
                && *id != target
                && !peer.descriptor.endpoint.is_empty()
                && self.tcp_direct.contains(id))
            .then(|| peer.descriptor.endpoint.clone())
        };
        if let Some(endpoint) = self
            .candidates
            .get(&target)
            .and_then(|candidate| candidate.via)
            .and_then(|via| volunteer(&via))
        {
            return Some(endpoint);
        }
        if let Some(hub) = self.relay_hubs().into_iter().next() {
            return Some(hub);
        }
        self.peers
            .values()
            .filter(|peer| volunteer(&peer.descriptor.id).is_some())
            .min_by(|a, b| a.distance.total_cmp(&b.distance))
            .map(|peer| peer.descriptor.endpoint.clone())
    }

    /// The connected peer listening at `endpoint`, if any.
    fn peer_at(&self, endpoint: &[u8]) -> Option<PeerId> {
        self.peers
            .values()
            .find(|peer| peer.descriptor.endpoint == endpoint)
            .map(|peer| peer.descriptor.id)
    }

    /// A relay went away: stop routing through it.
    fn forget_relay(&mut self, endpoint: &[u8]) {
        if !endpoint.is_empty() {
            self.relay_peers.retain(|_, hub| hub.as_slice() != endpoint);
        }
    }

    /// Drop everything we keep about a peer that is gone.
    fn forget_peer_paths(&mut self, id: PeerId, endpoint: &[u8]) {
        self.relay_peers.remove(&id);
        self.tcp_direct.remove(&id);
        self.rel_out.remove(&id);
        self.rel_in.remove(&id);
        self.hard_punches.remove(&id);
        self.forget_relay(endpoint);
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
        self.stats.relay_forwarded = self.stats.relay_forwarded.saturating_add(1);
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
        let Some(hub) = self.relay_for(to) else {
            return;
        };
        let hub_id = self.peer_at(&hub);
        let inner = self.envelope_bytes(now, body);
        let outer = self.envelope_bytes(now, Body::Relay { to, frame: inner });
        self.outbox.push(Outgoing {
            to: hub_id,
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
                peer.descriptor.relay = descriptor.relay;
                peer.descriptor.udp_hard = descriptor.udp_hard;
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
            if let Some(hub) = self.relay_for(id) {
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
        self.make_candidate_room();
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
                dht: false,
                via: None,
                last_connect_ms: 0,
                connect_requests: 0,
                last_udp_hello_ms: 0,
                punch: false,
            },
        );
    }

    /// Snapshot peers and candidates for the persistent cache.
    pub fn export_peers(&self) -> Vec<KnownPeer> {
        let mut out: Vec<KnownPeer> = Vec::new();
        // Mainline-found peers are never stored: they are rediscovered.
        for peer in self
            .peers
            .values()
            .filter(|peer| !self.transient_peers.contains(&peer.descriptor.id))
        {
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
        for candidate in self
            .candidates
            .values()
            .filter(|c| !self.transient_peers.contains(&c.descriptor.id))
        {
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
        if !self.candidates.contains_key(&id) {
            self.make_candidate_room();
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
                    dht: false,
                    via: None,
                    last_connect_ms: 0,
                    connect_requests: 0,
                    last_udp_hello_ms: 0,
                    punch: false,
                },
            );
            true
        }
    }

    /// Like `add_candidate`, but marks the candidate as a location-DHT find
    /// so it is dialled regardless of distance. Returns true when new.
    fn add_dht_candidate(&mut self, descriptor: PeerDescriptor, now: u64) -> bool {
        let id = descriptor.id;
        let added = self.add_candidate_with(descriptor, now, false);
        if let Some(candidate) = self.candidates.get_mut(&id) {
            candidate.dht = true;
        }
        added
    }

    /// Remember which connected peer introduced a candidate (latest wins).
    fn set_candidate_via(&mut self, id: PeerId, via: PeerId) {
        if let Some(candidate) = self.candidates.get_mut(&id) {
            candidate.via = Some(via);
        }
    }

    fn learn_reverse_route(&mut self, origin: PeerId, hop: PeerId, now: u64) {
        if self.reverse_routes.len() >= MAX_REVERSE_ROUTES {
            self.reverse_routes.retain(|_, (_, expiry)| *expiry > now);
            if self.reverse_routes.len() >= MAX_REVERSE_ROUTES {
                return;
            }
        }
        self.reverse_routes
            .insert(origin, (hop, now + REVERSE_ROUTE_TTL_MS));
    }

    /// Handle a connection-reversal request: dial the requester when we are
    /// the target, otherwise pass it one hop closer to the target.
    fn handle_connect(
        &mut self,
        from: PeerId,
        target: PeerId,
        requester: PeerDescriptor,
        ttl: u8,
        now: u64,
    ) {
        // Only from a peer we are connected to, or from the requester itself
        // over the socket it opened to us. Bounded per tick: an answer is a
        // TCP dial, so this must not become a dial-anything amplifier.
        let direct = from == requester.id;
        if self.config.private_mode
            || requester.id == self.local_id()
            || requester.endpoint.is_empty()
            || self.blocked_peers.contains(&requester.id)
            || (!direct && !self.peers.contains_key(&from))
            || self.connects_this_tick >= MAX_CONNECTS_PER_TICK
        {
            return;
        }
        self.connects_this_tick += 1;
        if target == self.local_id() {
            let id = requester.id;
            if self.peers.contains_key(&id) {
                return;
            }
            self.add_candidate_with(requester, now, false);
            if let Some(candidate) = self.candidates.get_mut(&id) {
                // They asked for this connection, so dial whatever the distance,
                // and right now rather than at the next retry.
                candidate.dht = true;
                candidate.last_hello_ms = 0;
                // If it cannot accept TCP either, meet it over UDP.
                candidate.punch = true;
            }
            self.connect_answered += 1;
            self.queue_candidate_hellos(now);
            return;
        }
        if ttl <= 1 {
            return;
        }
        let next = if self.peers.contains_key(&target) {
            Some(target)
        } else {
            self.reverse_routes
                .get(&target)
                .filter(|(hop, expiry)| *expiry > now && *hop != from && self.peers.contains_key(hop))
                .map(|(hop, _)| *hop)
        };
        let Some(next) = next else {
            return;
        };
        let addr = self
            .peers
            .get(&next)
            .map(|peer| peer.descriptor.endpoint.clone())
            .unwrap_or_default();
        self.connect_forwarded += 1;
        self.queue_control(
            Some(next),
            addr,
            Body::Connect {
                target,
                requester,
                ttl: ttl - 1,
            },
            now,
        );
    }

    /// Connected peers we keep alive for the location DHT.
    fn dht_keepalive_set(&self) -> Vec<PeerId> {
        let Some(local) = self.routing.local_key() else {
            return Vec::new();
        };
        let mut out: Vec<PeerId> = Vec::new();
        let closest = self.routing.closest(local, dht::K).into_iter().map(|(id, _)| id);
        for id in closest.chain(self.routing.bucket_heads()) {
            if out.len() >= DHT_KEEPALIVE_MAX {
                break;
            }
            if self.peers.contains_key(&id) && !out.contains(&id) {
                out.push(id);
            }
        }
        out
    }

    /// Ping silent location-DHT contacts so they do not time out while
    /// outside every distance band. Both sides refresh `last_heard`.
    fn dht_keepalive(&mut self, now: u64) {
        if now < self.next_dht_keepalive {
            return;
        }
        self.next_dht_keepalive = now + 1_000;
        let keep = self.dht_keepalive_set();
        self.dht_keepalive_contacts = keep.len();
        self.dht_last_ping.retain(|id, _| keep.contains(id));
        for id in keep {
            let Some(peer) = self.peers.get(&id) else {
                continue;
            };
            let silent = now.saturating_sub(peer.last_heard) >= DHT_KEEPALIVE_MS;
            let last = self.dht_last_ping.get(&id).copied().unwrap_or(0);
            if !silent || now.saturating_sub(last) < DHT_KEEPALIVE_MS {
                continue;
            }
            let endpoint = peer.descriptor.endpoint.clone();
            let nonce = self.nonce(now, 0xd47 ^ id.0[0] as u64);
            self.dht_last_ping.insert(id, now);
            self.dht_keepalives += 1;
            self.queue_control(Some(id), endpoint, Body::Ping { nonce }, now);
        }
    }

    fn expire_candidates(&mut self, now: u64) {
        let timeout = CANDIDATE_TIMEOUT_MS;
        self.candidates
            .retain(|_, candidate| now.saturating_sub(candidate.last_refresh_ms) <= timeout);
        if now < self.next_candidate_prune {
            return;
        }
        self.next_candidate_prune = now + CANDIDATE_PRUNE_INTERVAL_MS;
        // Ignore distant players: a plain gossip candidate well outside our
        // gossip radius is never dialled (`queue_candidate_hellos`), so
        // holding it only costs memory and gossip scans. Seeds and DHT finds
        // are dialled whatever the distance and stay.
        let gossip = self
            .upload_radii
            .current()
            .gossip
            .max(self.download_radii.current().gossip);
        let limit = gossip * CANDIDATE_FAR_FACTOR;
        let far: Vec<PeerId> = self
            .candidates
            .iter()
            .filter(|(id, candidate)| {
                !candidate.bootstrap
                    && !candidate.dht
                    && self.candidate_distance(id, candidate) > limit
            })
            .map(|(id, _)| *id)
            .collect();
        for id in far {
            self.candidates.remove(&id);
            self.candidates_pruned_far += 1;
        }
    }

    /// Ground distance to a candidate. On Earth a remembered location key
    /// beats the raw descriptor position, which may be in the candidate's
    /// own floating-origin frame; otherwise both are in the map frame.
    fn candidate_distance(&self, id: &PeerId, candidate: &Candidate) -> f32 {
        if self.earth_keys && self.routing.local_key().is_some() {
            if let Some(known) = self.known_keys.get(id) {
                return dht::key_distance_sq_m(self.location_key, known.key, true).sqrt() as f32;
            }
        }
        self.position.distance(candidate.descriptor.position)
    }

    /// Keep the candidate map under `MAX_CANDIDATES` before an insert by
    /// dropping the farthest batch. Distance, not staleness: in a crowd the
    /// stalest entry can be a player beside us while far ones stay fresh.
    /// Bootstrap seeds are evicted last.
    fn make_candidate_room(&mut self) {
        if self.candidates.len() < MAX_CANDIDATES {
            return;
        }
        let mut ranked: Vec<(bool, f32, PeerId)> = self
            .candidates
            .iter()
            .map(|(id, candidate)| {
                (!candidate.bootstrap, self.candidate_distance(id, candidate), *id)
            })
            .collect();
        let evict = (self.candidates.len() + 1 - MAX_CANDIDATES)
            .max(CANDIDATE_EVICT_BATCH)
            .min(ranked.len());
        // Farthest (and non-seed) first.
        let farthest_first = |a: &(bool, f32, PeerId), b: &(bool, f32, PeerId)| {
            b.0.cmp(&a.0)
                .then(b.1.total_cmp(&a.1))
                .then(a.2.cmp(&b.2))
        };
        if evict < ranked.len() {
            ranked.select_nth_unstable_by(evict - 1, farthest_first);
            ranked.truncate(evict);
        }
        for (_, _, id) in ranked {
            self.candidates.remove(&id);
            self.candidates_evicted += 1;
        }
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
                self.forget_peer_paths(id, &peer.descriptor.endpoint);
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
        let mut ordered: Vec<(PeerId, f32)> = self
            .candidates
            .iter()
            .map(|(id, c)| (*id, my_pos.distance(c.descriptor.position)))
            .collect();
        ordered.sort_by(|a, b| a.1.total_cmp(&b.1));

        let mut sent = 0usize;
        for (id, distance) in ordered {
            let (bootstrap, dht) = self
                .candidates
                .get(&id)
                .map(|candidate| (candidate.bootstrap, candidate.dht))
                .unwrap_or((false, false));
            // Location-DHT finds are dialled like seeds: distance does not
            // matter for routing, and the keep-alive budget bounds them.
            if distance > gossip && !bootstrap && !dht {
                continue;
            }
            let mandatory = distance <= realtime;
            if !mandatory && !bootstrap && !dht && self.peers.len() >= self.config.max_connections
            {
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
            let relay_due = (self.config.private_mode
                    || candidate.direct_hellos >= RELAY_HELLO_AFTER
                    || candidate.descriptor.endpoint.is_empty())
                && now.saturating_sub(candidate.last_relay_hello_ms) >= RELAY_HELLO_INTERVAL_MS
                && self.relay_for(id).is_some();
            // Hole punch: our TCP dials are not answered (or it asked us to
            // reach it), so say Hello straight to its UDP endpoint. If it does
            // the same, both NATs open and the reliable UDP channel takes over.
            let udp_due = self.fast.is_some()
                && !self.config.private_mode
                && !candidate.descriptor.udp_endpoint.is_empty()
                && (candidate.punch
                    || candidate.direct_hellos >= RELAY_HELLO_AFTER
                    || candidate.descriptor.endpoint.is_empty())
                && now.saturating_sub(candidate.last_udp_hello_ms) >= FAST_PUNCH_INTERVAL_MS;
            if udp_due {
                // A path found by birthday punching is the only one that works.
                let endpoint = self
                    .fast_paths
                    .get(&id)
                    .cloned()
                    .unwrap_or_else(|| candidate.descriptor.udp_endpoint.clone());
                if let Some(candidate) = self.candidates.get_mut(&id) {
                    candidate.last_udp_hello_ms = now.max(1);
                }
                self.send_udp_hello(Some(id), &endpoint, now);
            }
            let Some(candidate) = self.candidates.get(&id) else {
                continue;
            };
            // Connection reversal: our dials are not answered, so the
            // candidate probably cannot accept TCP. Ask it, through the peer
            // that introduced it, to dial us. `via == id` means it reached us
            // over a socket it opened, which is still a usable path to it.
            let reverse_via = candidate
                .via
                .filter(|via| *via == id || self.peers.contains_key(via));
            let reverse_due = !self.config.private_mode
                && reverse_via.is_some()
                && candidate.connect_requests < MAX_CONNECT_REQUESTS
                && (candidate.direct_hellos >= RELAY_HELLO_AFTER
                    || candidate.descriptor.endpoint.is_empty())
                && now.saturating_sub(candidate.last_connect_ms) >= CONNECT_REQUEST_INTERVAL_MS;
            if reverse_due {
                if let (Some(via), Some(candidate)) = (reverse_via, self.candidates.get_mut(&id)) {
                    candidate.last_connect_ms = now;
                    candidate.connect_requests += 1;
                    let addr = match self.peers.get(&via) {
                        Some(peer) => peer.descriptor.endpoint.clone(),
                        None => candidate.descriptor.endpoint.clone(),
                    };
                    self.connect_sent += 1;
                    self.queue_control(
                        Some(via),
                        addr,
                        Body::Connect {
                            target: id,
                            requester: my.clone(),
                            ttl: CONNECT_TTL,
                        },
                        now,
                    );
                }
            }
            let Some(candidate) = self.candidates.get(&id) else {
                continue;
            };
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
        if let Some(id) = exclude {
            seen.insert(id);
        }
        seen.insert(self.local_id());

        // Every eligible descriptor, then the MAX_GOSSIP_SHARE nearest to the
        // viewer. Taking the first ones in map order would hand a viewer in a
        // crowd a random sample and leave the players right beside it unknown.
        // Connected peers come first so their (fresher) descriptor wins.
        let mut eligible: Vec<(f32, &PeerDescriptor)> = Vec::new();
        let all = self
            .peers
            .values()
            .map(|peer| &peer.descriptor)
            .chain(self.candidates.values().map(|candidate| &candidate.descriptor));
        for descriptor in all {
            if seen.contains(&descriptor.id) {
                continue;
            }
            let distance = viewer_pos.distance(descriptor.position);
            if distance > viewer_radii.gossip || !may_share(viewer_pos, descriptor) {
                continue;
            }
            seen.insert(descriptor.id);
            eligible.push((distance, descriptor));
        }
        let by_distance = |a: &(f32, &PeerDescriptor), b: &(f32, &PeerDescriptor)| {
            a.0.total_cmp(&b.0).then(a.1.id.cmp(&b.1.id))
        };
        if eligible.len() > MAX_GOSSIP_SHARE {
            eligible.select_nth_unstable_by(MAX_GOSSIP_SHARE - 1, by_distance);
            eligible.truncate(MAX_GOSSIP_SHARE);
        }
        eligible.sort_by(by_distance);

        eligible
            .into_iter()
            .map(|(_, descriptor)| {
                let mut share = descriptor.clone();
                if share.relay_only {
                    share.endpoint.clear();
                    share.udp_endpoint.clear();
                } else if let Some(peer) = self.peers.get(&share.id) {
                    if let Some(observed) = &peer.observed_udp {
                        share.udp_endpoint = observed.clone();
                    }
                }
                share
            })
            .collect()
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
                self.relay_for(to)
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
                    // Address the hub by id when we know it, so the transport
                    // can use the connection it already has to it.
                    return (self.peer_at(&hub), hub, outer);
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
            if let Some(to) = out.to.filter(|to| self.rel_eligible(*to)) {
                if !out.reliable {
                    // Lossy data that missed the fast branch (too large or
                    // not marked fast): best effort over the punched path.
                    let endpoint = self.fast_paths.get(&to).cloned().unwrap_or_default();
                    let len = out.bytes.len();
                    if len <= FAST_MAX_DATAGRAM
                        && (charged || self.bucket.try_take(len, now))
                        && self.fast_transport_send(Some(to), &endpoint, &out.bytes)
                    {
                        self.stats.bytes_sent += len as u64;
                        self.stats.messages_sent += 1;
                    } else {
                        dropped_bytes += len;
                        dropped_msgs += 1;
                    }
                    continue;
                }
                let len = out.bytes.len();
                if self.rel_enqueue(to, out.bytes, now) {
                    // Bytes are charged as fragments go out.
                    if let Some(band) = out.account_band {
                        self.upload_radii.record(band, len, now);
                    }
                } else {
                    dropped_bytes += len;
                    dropped_msgs += 1;
                }
                continue;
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
                        if !self.relay_peers.contains_key(&to) && out.attempts >= 1 {
                            if let Some(hub) = self.relay_for(to) {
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
        self.pump_rel(now, events);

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
            relay: self.config.relay_for_others && !private,
            udp_hard: self.udp_nat == UdpNat::Symmetric && !private,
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
            candidates_evicted: self.candidates_evicted,
            candidates_pruned_far: self.candidates_pruned_far,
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
            rel_channels: self.rel_out.len(),
            rel_messages_sent: self.stats.rel_messages_sent,
            rel_messages_received: self.stats.rel_messages_received,
            rel_retransmits: self.stats.rel_retransmits,
            rel_failures: self.stats.rel_failures,
            relay_forwarded: self.stats.relay_forwarded,
            udp_nat: self.udp_nat as u8,
            hard_sprays: self.stats.hard_sprays,
            hard_probes: self.stats.hard_probes,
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

    fn lone_node(name: &str) -> Node {
        let net = crate::InMemoryNetwork::new();
        let session = crate::session_id(name);
        let local = PeerId::from_u64(7);
        let t = net.attach(local, session, b"local".to_vec());
        let mut node = Node::new(local, NodeConfig::new(session), Box::new(t));
        node.set_position(Vec3::ZERO);
        node
    }

    fn descriptor_at(n: u64, x: f32) -> PeerDescriptor {
        PeerDescriptor::new(
            PeerId::from_u64(1000 + n),
            format!("p{n}").into_bytes(),
            Vec3::new(x, 0.0, 0.0),
            Radii::default(),
            Radii::default(),
        )
    }

    #[test]
    fn gossip_shares_the_peers_nearest_the_viewer() {
        let mut node = lone_node("gossip-nearest");
        // 200 candidates, all inside the gossip radius; insertion order is
        // far-to-near so map order cannot pass the test by accident.
        for n in (1..=200u64).rev() {
            node.add_candidate(descriptor_at(n, n as f32 * 5.0), 1);
        }
        let viewer = Vec3::new(1000.0, 0.0, 0.0);
        let shared = node.discoverable_for(viewer, &Radii::default(), None);
        assert_eq!(shared.len(), MAX_GOSSIP_SHARE);
        // Nearest to the viewer at x = 1000: n = 169..=200 (845..1000 m).
        let worst = shared
            .iter()
            .map(|d| viewer.distance(d.position))
            .fold(0.0f32, f32::max);
        assert!(worst <= 31.0 * 5.0 + 0.1, "farthest shared {worst} m");
        // Nearest first.
        assert!(shared
            .windows(2)
            .all(|w| viewer.distance(w[0].position) <= viewer.distance(w[1].position)));
    }

    #[test]
    fn full_candidate_map_drops_the_farthest_not_the_stalest() {
        let mut node = lone_node("evict-farthest");
        // Far candidates are the freshest; near ones the stalest.
        for n in 0..MAX_CANDIDATES as u64 {
            let x = 1.0 + n as f32 * 0.5;
            node.add_candidate(descriptor_at(n, x), 10_000 - n);
        }
        assert_eq!(node.candidates.len(), MAX_CANDIDATES);
        node.add_candidate(descriptor_at(999_999, 0.5), 20_000);
        assert_eq!(node.candidates.len(), MAX_CANDIDATES - CANDIDATE_EVICT_BATCH + 1);
        assert_eq!(node.candidates_evicted, CANDIDATE_EVICT_BATCH as u64);
        // The nearest (and stalest) survive; the farthest batch is gone.
        assert!(node.candidates.contains_key(&PeerId::from_u64(1000)));
        assert!(!node
            .candidates
            .contains_key(&PeerId::from_u64(1000 + MAX_CANDIDATES as u64 - 1)));
        let limit = 1.0 + (MAX_CANDIDATES - CANDIDATE_EVICT_BATCH) as f32 * 0.5;
        assert!(node
            .candidates
            .values()
            .all(|c| c.descriptor.position.x <= limit));
    }

    #[test]
    fn far_plain_candidates_are_forgotten_but_seeds_and_dht_finds_stay() {
        let mut node = lone_node("prune-far");
        let far = Radii::default().gossip * CANDIDATE_FAR_FACTOR + 100.0;
        node.add_candidate(descriptor_at(1, 100.0), 1);
        node.add_candidate(descriptor_at(2, far), 1);
        node.add_dht_candidate(descriptor_at(3, far), 1);
        node.remember_peer(descriptor_at(4, far), 1, true);
        node.expire_candidates(1);
        assert!(node.candidates.contains_key(&PeerId::from_u64(1001)));
        assert!(!node.candidates.contains_key(&PeerId::from_u64(1002)));
        assert!(node.candidates.contains_key(&PeerId::from_u64(1003)));
        assert!(node.candidates.contains_key(&PeerId::from_u64(1004)));
        assert_eq!(node.candidates_pruned_far, 1);
    }

    #[test]
    fn find_node_answer_mixes_xor_and_ground_neighbours() {
        let mut node = lone_node("findnode-mix");
        // We sit just left of the x = 2^31 boundary (the key's top bit).
        let here = dht::join_key((1 << 31) - 1, 1 << 31);
        node.set_location_key(here);
        // 1 cm away across the boundary: XOR-far, so XOR alone omits it.
        let across = descriptor_at(1, 0.0);
        node.add_candidate(across.clone(), 1);
        node.learn_secondhand_key(across.id, dht::join_key(1 << 31, 1 << 31), 1);
        // Same side, metres away: XOR-near.
        for n in 0..dht::K as u64 * 2 {
            let d = descriptor_at(10 + n, 0.0);
            node.add_candidate(d.clone(), 1);
            node.learn_secondhand_key(
                d.id,
                dht::join_key((1 << 31) - 1000 - n as u32, 1 << 31),
                1,
            );
        }
        let asker = PeerId::from_u64(1010);
        assert!(node
            .dht_closest(here, dht::K)
            .iter()
            .all(|(_, d)| d.id != across.id));
        let answer = node.dht_find_node_answer(here, asker);
        assert_eq!(answer.len(), dht::K);
        assert!(answer.iter().any(|(_, d)| d.id == across.id));
        assert!(answer.iter().all(|(_, d)| d.id != asker));
        // The first half is still the XOR-closest, for lookup progress.
        let xor: Vec<PeerId> = node
            .dht_closest(here, dht::K)
            .into_iter()
            .map(|(_, d)| d.id)
            .filter(|id| *id != asker)
            .take(dht::K / 2)
            .collect();
        let head: Vec<PeerId> = answer.iter().take(dht::K / 2).map(|(_, d)| d.id).collect();
        assert_eq!(head, xor);
    }

    fn cell_refine_fixture(
        peers: usize,
    ) -> (Node, u64, u32, u64, Vec<(u64, PeerDescriptor)>) {
        let net = crate::InMemoryNetwork::new();
        let session = crate::session_id("cell-refine-test");
        let local = PeerId::from_u64(7);
        let t = net.attach(local, session, b"local".to_vec());
        let mut node = Node::new(local, NodeConfig::new(session), Box::new(t));
        node.set_position(Vec3::ZERO);

        let root = dht::join_key(0x4000_0000, 0x4000_0000);
        let level = 20u32;
        assert!(node.start_cell_lookup(root, level, 0, 0));
        let target = dht::cell_center(root, level);
        let cell = root >> (2 * level);
        let peers = (1..=peers as u64)
            .map(|n| {
                let key = (cell << (2 * level)) | n;
                (
                    key,
                    PeerDescriptor::new(
                        PeerId::from_u64(100 + n),
                        format!("p{n}").into_bytes(),
                        Vec3::ZERO,
                        Radii::default(),
                        Radii::default(),
                    ),
                )
            })
            .collect();
        (node, session, level, target, peers)
    }

    fn feed_find_node_response(
        node: &mut Node,
        session: u64,
        target: u64,
        peers: Vec<(u64, PeerDescriptor)>,
    ) {
        let from = PeerId::from_u64(99);
        let envelope = Envelope::new(
            session,
            from,
            Vec3::ZERO,
            1,
            0,
            Body::FindNodeResponse { target, peers },
        );
        let packet = Inbound {
            from: Some(from),
            addr: b"peer".to_vec(),
            reply: b"peer".to_vec(),
            data: envelope.encode(),
        };
        let mut events = Vec::new();
        node.handle_inbound(packet, 1, &mut events);
    }

    #[test]
    fn full_cell_response_refines_into_the_child_cell() {
        let (mut node, session, level, target, peers) = cell_refine_fixture(dht::K);
        assert!(peers
            .iter()
            .all(|(key, _)| dht::cell_contains(
                // root recovered from the cell's high bits
                (target >> (2 * level)) << (2 * level),
                level,
                *key
            )));
        feed_find_node_response(&mut node, session, target, peers);

        let parent = node.dht_lookups.get(&target).expect("parent lookup");
        assert!(parent
            .cell
            .as_ref()
            .expect("parent cell")
            .child_started);
        let root = (target >> (2 * level)) << (2 * level);
        let child_target = dht::cell_center(root, level - 1);
        let child = node
            .dht_lookups
            .get(&child_target)
            .expect("child lookup");
        let child_cell = child.cell.as_ref().expect("child cell");
        assert_eq!(child_cell.level, level - 1);
        assert_eq!(child_cell.steps, 1);
        assert_eq!(node.candidates.len(), dht::K);
    }

    #[test]
    fn short_cell_response_does_not_refine() {
        let (mut node, session, level, target, peers) = cell_refine_fixture(dht::K - 1);
        feed_find_node_response(&mut node, session, target, peers);
        let root = (target >> (2 * level)) << (2 * level);
        assert!(node.dht_lookups.get(&target).is_some());
        assert!(!node
            .dht_lookups
            .get(&target)
            .expect("parent")
            .cell
            .as_ref()
            .expect("cell")
            .child_started);
        assert!(!node
            .dht_lookups
            .contains_key(&dht::cell_center(root, level - 1)));
    }

    #[test]
    fn hierarchical_cell_lookup_starts_at_the_cell_centre() {
        let net = crate::InMemoryNetwork::new();
        let session = crate::session_id("cell-lookup-test");
        let id = PeerId::from_u64(7);
        let t = net.attach(id, session, b"A".to_vec());
        let mut node = Node::new(id, NodeConfig::new(session), Box::new(t));
        node.set_position(Vec3::ZERO);

        let root = dht::join_key(0x4000_0000, 0x4000_0000);
        let level = 20u32;
        assert!(node.start_cell_lookup(root, level, 0, 0));
        let target = dht::cell_center(root, level);
        let lookup = node.dht_lookups.get(&target).expect("cell lookup");
        let cell = lookup.cell.as_ref().expect("cell state");
        assert_eq!(cell.level, level);
        assert_eq!(cell.steps, 0);
        assert!(dht::cell_contains(root, level, target));
        // The same cell is never queued twice.
        assert!(!node.start_cell_lookup(root, level, 0, 0));
    }

    #[test]
    fn token_bucket_refills_and_limits() {
        let mut bucket = TokenBucket::new(1000, 100);
        assert!(bucket.try_take(100, 0));
        assert!(!bucket.try_take(1, 0));
        assert!(bucket.try_take(50, 50)); // 50ms * 1 byte/ms
    }

    fn pair() -> (Node, Node) {
        let net = crate::InMemoryNetwork::new();
        let session = crate::session_id("keys-test");
        let make = |n: u64, ep: &[u8], seeds: Vec<Vec<u8>>| {
            let id = PeerId::from_u64(n);
            let mut cfg = NodeConfig::new(session);
            cfg.advertise_as_bootstrap = seeds.is_empty();
            cfg.bootstrap_seeds = seeds;
            let t = net.attach(id, session, ep.to_vec());
            let mut node = Node::new(id, cfg, Box::new(t));
            node.set_position(Vec3::ZERO);
            node
        };
        let mut a = make(1, b"A", vec![]);
        let mut b = make(2, b"B", vec![b"A".to_vec()]);
        for t in (0..2000).step_by(50) {
            a.tick(t);
            b.tick(t);
        }
        assert!(a.peers.contains_key(&b.local_id()), "pair should connect");
        (a, b)
    }

    #[test]
    fn secondhand_keys_never_override_and_expire() {
        let (mut a, mut b) = pair();
        let bid = b.local_id();
        let cid = PeerId::from_u64(3);
        a.set_location_key(0);
        a.set_peer_location_key(bid, Some(0x40));
        // A third party claims B and an unknown C are elsewhere.
        a.learn_secondhand_key(bid, 0xffff, a.now);
        a.learn_secondhand_key(cid, 0x41, a.now);
        assert_eq!(a.peers[&bid].location_key, Some(0x40));
        assert_eq!(a.routing.key_of(&bid), Some(0x40));
        assert_eq!(a.routing.key_of(&cid), Some(0x41));

        // 40 s later: C's second-hand key is gone; connected B's own key stays
        // even though it was not refreshed.
        let start = a.now;
        for t in (start..start + 40_000).step_by(50) {
            a.tick(t);
            b.tick(t);
        }
        assert_eq!(a.routing.key_of(&cid), None);
        assert_eq!(a.routing.key_of(&bid), Some(0x40));
        assert_eq!(a.dht_stats().expired_keys, 1);

        // Unchanged own key: no re-bucketing work.
        let before = a.routing.rebuild_counts();
        a.set_location_key(0);
        assert_eq!(a.routing.rebuild_counts(), before);
        a.set_location_key(1);
        assert_eq!(a.routing.rebuild_counts().1, before.1 + 1);
    }

    #[test]
    fn disconnected_peer_key_expires() {
        let (mut a, b) = pair();
        let bid = b.local_id();
        a.set_location_key(0);
        a.set_peer_location_key(bid, Some(0x40));
        let t0 = a.now;
        // B goes silent: A drops the peer after its timeout, then the key.
        for t in (t0..t0 + 60_000).step_by(50) {
            a.tick(t);
        }
        assert!(!a.peers.contains_key(&bid));
        assert_eq!(a.routing.key_of(&bid), None);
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
