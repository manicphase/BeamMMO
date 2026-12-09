//! Opt-in Mainline DHT (BEP 5) peer discovery, with IPv6 support (BEP 32).
//!
//! Every BeamMMO player on a session announces its P2P TCP endpoint under a
//! deterministic session infohash and looks up the other players announced
//! there. The agent is a full DHT participant: it answers `ping`,
//! `find_node`, `get_peers` and `announce_peer` from other nodes, issues and
//! verifies announce tokens, and stores announced peers for a while. Discovery
//! only: BeamMMO's handshake and location Kademlia remain authoritative.
//!
//! [`Dht`] holds the protocol state and does no I/O, so it is unit-tested
//! directly; [`spawn`] runs it on a background thread with one UDP socket per
//! address family.

use std::collections::hash_map::RandomState;
use std::collections::{BTreeMap, HashMap, HashSet};
use std::hash::{BuildHasher, Hasher};
use std::io::ErrorKind;
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr, ToSocketAddrs, UdpSocket};
use std::sync::atomic::{AtomicBool, AtomicU16, Ordering};
use std::sync::mpsc::{channel, Receiver};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

const BOOTSTRAPS: &[&str] = &[
    "router.bittorrent.com:6881",
    "router.utorrent.com:6881",
    "dht.transmissionbt.com:6881",
    "dht.libtorrent.org:25401",
];
/// Parallel get_peers queries in flight per lookup.
const ALPHA: usize = 3;
/// Bucket size: nodes returned per find_node/get_peers and announce targets.
const K: usize = 8;
/// get_peers budget per lookup cycle.
const MAX_QUERIES: usize = 48;
/// Routing-table cap; when full, the node farthest from the infohash goes.
const MAX_NODES: usize = 512;
/// Peers returned in one get_peers response (keeps it under one UDP packet).
const MAX_VALUES: usize = 50;
const MAX_STORED_HASHES: usize = 256;
const MAX_STORED_PEERS: usize = 100;
const CYCLE_MS: u64 = 60_000;
const QUERY_TIMEOUT_MS: u64 = 4_000;
const MAX_FAILURES: u8 = 2;
const TOKEN_ROTATE_MS: u64 = 5 * 60_000;
const PEER_TTL_MS: u64 = 30 * 60_000;
/// A discovered peer is reported again after this long, in case it rejoined.
const REEMIT_MS: u64 = 10 * 60_000;
const STATS_MS: u64 = 500;
const MAX_DEPTH: usize = 32;

#[derive(Clone, Debug, Default)]
pub struct Stats {
    /// IPv4 routing-table nodes.
    pub nodes: usize,
    /// IPv6 routing-table nodes.
    pub nodes6: usize,
    pub queries: u64,
    pub responses: u64,
    pub timeouts: u64,
    pub tokens: u64,
    pub values: u64,
    pub announces: u64,
    /// Queries other DHT nodes sent to us.
    pub incoming: u64,
    /// Peers other nodes announced to us, still stored.
    pub stored: usize,
    pub cycles: u64,
    pub last_cycle_epoch_ms: u64,
    /// Our address as other nodes see it (BEP 42 `ip` field), if reported.
    pub external_ip: String,
    /// TCP port we announce for the BeamMMO session.
    pub announce_port: u16,
}

/// Running Mainline DHT thread. Dropping the handle stops the thread.
pub struct Handle {
    pub rx: Receiver<SocketAddr>,
    pub stats: Arc<Mutex<Stats>>,
    stop: Arc<AtomicBool>,
    port: Arc<AtomicU16>,
}

impl Handle {
    /// Change the TCP port announced for this session, e.g. after a NAT
    /// mapping gives the P2P listener a different external port.
    pub fn set_announce_port(&self, port: u16) {
        self.port.store(port, Ordering::Relaxed);
    }

    pub fn stop(&self) {
        self.stop.store(true, Ordering::Relaxed);
    }
}

impl Drop for Handle {
    fn drop(&mut self) {
        self.stop();
    }
}

// ---------------------------------------------------------------- bencode

#[derive(Clone, Debug, PartialEq)]
enum BVal {
    Bytes(Vec<u8>),
    Int(i64),
    List(Vec<BVal>),
    Dict(BTreeMap<Vec<u8>, BVal>),
}

fn bend(v: &BVal, out: &mut Vec<u8>) {
    match v {
        BVal::Bytes(b) => {
            out.extend_from_slice(b.len().to_string().as_bytes());
            out.push(b':');
            out.extend_from_slice(b);
        }
        BVal::Int(i) => {
            out.push(b'i');
            out.extend_from_slice(i.to_string().as_bytes());
            out.push(b'e');
        }
        BVal::List(l) => {
            out.push(b'l');
            for x in l {
                bend(x, out);
            }
            out.push(b'e');
        }
        BVal::Dict(d) => {
            out.push(b'd');
            for (k, v) in d {
                out.extend_from_slice(k.len().to_string().as_bytes());
                out.push(b':');
                out.extend_from_slice(k);
                bend(v, out);
            }
            out.push(b'e');
        }
    }
}

fn bdec(buf: &[u8], pos: &mut usize, depth: usize) -> Option<BVal> {
    if depth > MAX_DEPTH {
        return None;
    }
    let c = *buf.get(*pos)?;
    if c == b'i' {
        *pos += 1;
        let st = *pos;
        while *buf.get(*pos)? != b'e' {
            *pos += 1;
        }
        let s = std::str::from_utf8(&buf[st..*pos]).ok()?;
        *pos += 1;
        return Some(BVal::Int(s.parse().ok()?));
    }
    if c == b'l' {
        *pos += 1;
        let mut l = Vec::new();
        while *buf.get(*pos)? != b'e' {
            l.push(bdec(buf, pos, depth + 1)?);
        }
        *pos += 1;
        return Some(BVal::List(l));
    }
    if c == b'd' {
        *pos += 1;
        let mut d = BTreeMap::new();
        while *buf.get(*pos)? != b'e' {
            let BVal::Bytes(k) = bdec(buf, pos, depth + 1)? else {
                return None;
            };
            d.insert(k, bdec(buf, pos, depth + 1)?);
        }
        *pos += 1;
        return Some(BVal::Dict(d));
    }
    let st = *pos;
    while buf.get(*pos)?.is_ascii_digit() {
        *pos += 1;
    }
    let n: usize = std::str::from_utf8(&buf[st..*pos]).ok()?.parse().ok()?;
    if *buf.get(*pos)? != b':' {
        return None;
    }
    *pos += 1;
    let b = buf.get(*pos..pos.checked_add(n)?)?.to_vec();
    *pos += n;
    Some(BVal::Bytes(b))
}

fn decode(buf: &[u8]) -> Option<BTreeMap<Vec<u8>, BVal>> {
    let mut pos = 0;
    match bdec(buf, &mut pos, 0)? {
        BVal::Dict(d) => Some(d),
        _ => None,
    }
}

fn text(s: &str) -> BVal {
    BVal::Bytes(s.as_bytes().to_vec())
}

fn dict(pairs: Vec<(&str, BVal)>) -> BVal {
    BVal::Dict(
        pairs
            .into_iter()
            .map(|(k, v)| (k.as_bytes().to_vec(), v))
            .collect(),
    )
}

fn get<'a>(d: &'a BTreeMap<Vec<u8>, BVal>, k: &str) -> Option<&'a BVal> {
    d.get(k.as_bytes())
}

fn get_bytes<'a>(d: &'a BTreeMap<Vec<u8>, BVal>, k: &str) -> Option<&'a [u8]> {
    match get(d, k)? {
        BVal::Bytes(b) => Some(b),
        _ => None,
    }
}

fn get_id(d: &BTreeMap<Vec<u8>, BVal>, k: &str) -> Option<[u8; 20]> {
    get_bytes(d, k)?.try_into().ok()
}

fn get_int(d: &BTreeMap<Vec<u8>, BVal>, k: &str) -> Option<i64> {
    match get(d, k)? {
        BVal::Int(i) => Some(*i),
        _ => None,
    }
}

// ---------------------------------------------------------------- ids, addrs

/// Deterministic id expansion. The session infohash (salt 0x11) is part of
/// the wire contract: every BeamMMO build must derive the same value.
fn id_for(seed: u64, salt: u8) -> [u8; 20] {
    let mut h = seed ^ ((salt as u64) << 56);
    let mut out = [0u8; 20];
    for b in &mut out {
        h ^= h >> 33;
        h = h.wrapping_mul(0xff51afd7ed558ccd);
        *b = (h >> 32) as u8;
    }
    out
}

/// Infohash every player of `session` announces under.
pub fn session_infohash(session: u64) -> [u8; 20] {
    id_for(session, 0x11)
}

fn random_u64() -> u64 {
    let mut h = RandomState::new().build_hasher();
    h.write_u128(
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_nanos(),
    );
    h.write_u32(std::process::id());
    h.finish()
}

/// Per-process random node id, so players on one session do not collide in
/// the DHT.
fn random_id() -> [u8; 20] {
    let mut out = [0u8; 20];
    for chunk in out.chunks_mut(8) {
        let r = random_u64().to_be_bytes();
        chunk.copy_from_slice(&r[..chunk.len()]);
    }
    out
}

fn xor_dist(a: &[u8; 20], b: &[u8; 20]) -> [u8; 20] {
    let mut d = [0u8; 20];
    for i in 0..20 {
        d[i] = a[i] ^ b[i];
    }
    d
}

/// Undo IPv4-mapped IPv6 addresses from a dual-stack socket.
fn canonical(addr: SocketAddr) -> SocketAddr {
    match addr {
        SocketAddr::V6(v6) => match v6.ip().to_ipv4_mapped() {
            Some(v4) => SocketAddr::from((v4, v6.port())),
            None => addr,
        },
        v4 => v4,
    }
}

fn usable(addr: &SocketAddr) -> bool {
    addr.port() != 0 && !addr.ip().is_unspecified() && !addr.ip().is_multicast()
}

fn compact_addr(addr: &SocketAddr) -> Vec<u8> {
    let mut out = match addr.ip() {
        IpAddr::V4(ip) => ip.octets().to_vec(),
        IpAddr::V6(ip) => ip.octets().to_vec(),
    };
    out.extend_from_slice(&addr.port().to_be_bytes());
    out
}

fn parse_compact_addr(b: &[u8]) -> Option<SocketAddr> {
    match b.len() {
        6 => {
            let ip = Ipv4Addr::new(b[0], b[1], b[2], b[3]);
            Some(SocketAddr::from((ip, u16::from_be_bytes([b[4], b[5]]))))
        }
        18 => {
            let ip: [u8; 16] = b[..16].try_into().ok()?;
            Some(SocketAddr::from((
                Ipv6Addr::from(ip),
                u16::from_be_bytes([b[16], b[17]]),
            )))
        }
        _ => None,
    }
}

/// Parse BEP 5 `nodes` (26-byte entries) or BEP 32 `nodes6` (38-byte).
fn parse_nodes(b: &[u8], v6: bool) -> Vec<(SocketAddr, [u8; 20])> {
    let size = if v6 { 38 } else { 26 };
    b.chunks_exact(size)
        .filter_map(|c| {
            let id: [u8; 20] = c[..20].try_into().ok()?;
            Some((parse_compact_addr(&c[20..])?, id))
        })
        .collect()
}

fn epoch_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
}

// ---------------------------------------------------------------- protocol

/// A datagram to send.
pub(crate) type Out = (Vec<u8>, SocketAddr);

#[derive(Clone, Copy, Debug, PartialEq)]
enum QKind {
    Ping,
    GetPeers,
    Announce,
}

#[derive(Clone, Debug)]
struct Pending {
    addr: SocketAddr,
    sent: u64,
    kind: QKind,
}

#[derive(Clone, Debug)]
struct NodeInfo {
    id: Option<[u8; 20]>,
    failures: u8,
    last_seen: u64,
    bootstrap: bool,
}

#[derive(Clone, Debug, Default)]
struct Lookup {
    queried: HashSet<SocketAddr>,
    queries: usize,
    /// Nodes that answered get_peers, with the token they issued (possibly
    /// empty), for convergence and the announce step.
    responders: HashMap<SocketAddr, Vec<u8>>,
    announced: bool,
}

pub(crate) struct Dht {
    infohash: [u8; 20],
    node_id: [u8; 20],
    hasher: RandomState,
    /// Current and previous token secret.
    secrets: [u64; 2],
    secret_at: u64,
    nodes: HashMap<SocketAddr, NodeInfo>,
    pending: HashMap<[u8; 2], Pending>,
    next_tid: u16,
    lookup: Lookup,
    /// Peers announced to us: infohash -> peer -> expiry (ms).
    store: HashMap<[u8; 20], HashMap<SocketAddr, u64>>,
    emitted: HashMap<SocketAddr, u64>,
    external_ip: Option<IpAddr>,
    announce_port: u16,
    stats: Stats,
}

impl Dht {
    pub(crate) fn new(infohash: [u8; 20], node_id: [u8; 20], announce_port: u16) -> Self {
        Self {
            infohash,
            node_id,
            hasher: RandomState::new(),
            secrets: [random_u64(), random_u64()],
            secret_at: 0,
            nodes: HashMap::new(),
            pending: HashMap::new(),
            next_tid: 0,
            lookup: Lookup::default(),
            store: HashMap::new(),
            emitted: HashMap::new(),
            external_ip: None,
            announce_port,
            stats: Stats::default(),
        }
    }

    pub(crate) fn set_announce_port(&mut self, port: u16) {
        if port != self.announce_port {
            self.announce_port = port;
            // Re-announce the new port to the current lookup's closest nodes.
            self.lookup.announced = false;
        }
    }

    pub(crate) fn stats(&self) -> Stats {
        let mut s = self.stats.clone();
        s.nodes = self.nodes.keys().filter(|a| a.is_ipv4()).count();
        s.nodes6 = self.nodes.len() - s.nodes;
        s.stored = self.store.values().map(|m| m.len()).sum();
        s.external_ip = self.external_ip.map(|ip| ip.to_string()).unwrap_or_default();
        s.announce_port = self.announce_port;
        s
    }

    fn is_self(&self, addr: &SocketAddr) -> bool {
        Some(addr.ip()) == self.external_ip && addr.port() == self.announce_port
    }

    fn distance(&self, addr: &SocketAddr) -> [u8; 20] {
        // Unknown ids (bootstrap routers) sort first so a cold start uses them.
        match self.nodes.get(addr).and_then(|n| n.id) {
            Some(id) => xor_dist(&id, &self.infohash),
            None => [0u8; 20],
        }
    }

    // ------------------------------------------------------------ tokens

    fn token_with(&self, ip: IpAddr, secret: u64) -> Vec<u8> {
        let mut h = self.hasher.build_hasher();
        h.write_u64(secret);
        match ip {
            IpAddr::V4(ip) => h.write(&ip.octets()),
            IpAddr::V6(ip) => h.write(&ip.octets()),
        }
        h.finish().to_be_bytes().to_vec()
    }

    fn token(&self, ip: IpAddr) -> Vec<u8> {
        self.token_with(ip, self.secrets[0])
    }

    fn valid_token(&self, ip: IpAddr, token: &[u8]) -> bool {
        self.secrets
            .iter()
            .any(|s| self.token_with(ip, *s) == token)
    }

    // ------------------------------------------------------------ table

    fn add_node(&mut self, addr: SocketAddr, id: [u8; 20], now: u64) {
        let addr = canonical(addr);
        if !usable(&addr) || id == self.node_id {
            return;
        }
        if let Some(node) = self.nodes.get_mut(&addr) {
            node.id = Some(id);
            return;
        }
        if self.nodes.len() >= MAX_NODES {
            let new_dist = xor_dist(&id, &self.infohash);
            let farthest = self
                .nodes
                .iter()
                .filter(|(_, n)| !n.bootstrap)
                .map(|(a, _)| (self.distance(a), *a))
                .max();
            match farthest {
                Some((dist, victim)) if new_dist < dist => {
                    self.nodes.remove(&victim);
                }
                _ => return,
            }
        }
        self.nodes.insert(
            addr,
            NodeInfo {
                id: Some(id),
                failures: 0,
                last_seen: now,
                bootstrap: false,
            },
        );
    }

    /// Record a node we just heard from directly.
    fn touch(&mut self, addr: SocketAddr, id: [u8; 20], now: u64) {
        self.add_node(addr, id, now);
        if let Some(node) = self.nodes.get_mut(&addr) {
            node.failures = 0;
            node.last_seen = now;
        }
    }

    /// The `n` closest known-good nodes of one address family to `target`.
    fn closest(&self, target: &[u8; 20], v6: bool, n: usize) -> Vec<(SocketAddr, [u8; 20])> {
        let mut out: Vec<([u8; 20], SocketAddr, [u8; 20])> = self
            .nodes
            .iter()
            .filter(|(a, node)| a.is_ipv6() == v6 && node.failures == 0)
            .filter_map(|(a, node)| node.id.map(|id| (xor_dist(&id, target), *a, id)))
            .collect();
        out.sort();
        out.truncate(n);
        out.into_iter().map(|(_, a, id)| (a, id)).collect()
    }

    fn compact_nodes(&self, target: &[u8; 20], v6: bool) -> Vec<u8> {
        let mut out = Vec::new();
        for (addr, id) in self.closest(target, v6, K) {
            out.extend_from_slice(&id);
            out.extend_from_slice(&compact_addr(&addr));
        }
        out
    }

    // ------------------------------------------------------------ messages

    fn query(&mut self, addr: SocketAddr, kind: QKind, name: &str, mut args: Vec<(&str, BVal)>, now: u64) -> Out {
        let tid = self.next_tid.to_be_bytes();
        self.next_tid = self.next_tid.wrapping_add(1);
        self.pending.insert(tid, Pending { addr, sent: now, kind });
        self.stats.queries += 1;
        args.push(("id", BVal::Bytes(self.node_id.to_vec())));
        let msg = dict(vec![
            ("t", BVal::Bytes(tid.to_vec())),
            ("y", text("q")),
            ("q", text(name)),
            ("a", dict(args)),
        ]);
        let mut out = Vec::new();
        bend(&msg, &mut out);
        (out, addr)
    }

    fn reply(&self, t: &[u8], to: SocketAddr, mut r: Vec<(&str, BVal)>) -> Out {
        r.push(("id", BVal::Bytes(self.node_id.to_vec())));
        let msg = dict(vec![
            ("t", BVal::Bytes(t.to_vec())),
            ("y", text("r")),
            ("r", dict(r)),
            // BEP 42: tell the requester how we see its address.
            ("ip", BVal::Bytes(compact_addr(&to))),
        ]);
        let mut out = Vec::new();
        bend(&msg, &mut out);
        (out, to)
    }

    fn error(&self, t: &[u8], to: SocketAddr, code: i64, msg: &str) -> Out {
        let msg = dict(vec![
            ("t", BVal::Bytes(t.to_vec())),
            ("y", text("e")),
            ("e", BVal::List(vec![BVal::Int(code), text(msg)])),
        ]);
        let mut out = Vec::new();
        bend(&msg, &mut out);
        (out, to)
    }

    // ------------------------------------------------------------ lookup

    /// Start a new get_peers/announce lookup from the bootstrap routers.
    pub(crate) fn start_cycle(&mut self, now: u64, bootstraps: &[SocketAddr], epoch: u64) -> Vec<Out> {
        self.lookup = Lookup::default();
        for b in bootstraps {
            let b = canonical(*b);
            if usable(&b) {
                self.nodes.entry(b).or_insert(NodeInfo {
                    id: None,
                    failures: 0,
                    last_seen: now,
                    bootstrap: true,
                });
            }
        }
        // Keep the table fresh: ping a few nodes that have been quiet.
        let mut out = Vec::new();
        let stale: Vec<SocketAddr> = self
            .nodes
            .iter()
            .filter(|(_, n)| !n.bootstrap && now.saturating_sub(n.last_seen) > 15 * 60_000)
            .map(|(a, _)| *a)
            .take(K)
            .collect();
        for addr in stale {
            out.push(self.query(addr, QKind::Ping, "ping", Vec::new(), now));
        }
        self.stats.cycles += 1;
        self.stats.last_cycle_epoch_ms = epoch;
        out.extend(self.step(now));
        out
    }

    /// Expire timeouts and state, then keep the lookup moving.
    pub(crate) fn step(&mut self, now: u64) -> Vec<Out> {
        if now.saturating_sub(self.secret_at) >= TOKEN_ROTATE_MS {
            self.secrets = [random_u64(), self.secrets[0]];
            self.secret_at = now;
        }
        let expired: Vec<[u8; 2]> = self
            .pending
            .iter()
            .filter(|(_, p)| now.saturating_sub(p.sent) >= QUERY_TIMEOUT_MS)
            .map(|(t, _)| *t)
            .collect();
        for t in expired {
            if let Some(p) = self.pending.remove(&t) {
                self.stats.timeouts += 1;
                if let Some(node) = self.nodes.get_mut(&p.addr) {
                    node.failures = node.failures.saturating_add(1);
                    if node.failures >= MAX_FAILURES && !node.bootstrap {
                        self.nodes.remove(&p.addr);
                    }
                }
            }
        }
        for peers in self.store.values_mut() {
            peers.retain(|_, expiry| *expiry > now);
        }
        self.store.retain(|_, peers| !peers.is_empty());
        self.emitted
            .retain(|_, at| now.saturating_sub(*at) < REEMIT_MS);

        let mut out = Vec::new();
        let mut in_flight = self
            .pending
            .values()
            .filter(|p| p.kind == QKind::GetPeers)
            .count();
        // Kademlia termination: once K nodes have answered, stop as soon as
        // no unqueried candidate is closer than the K-th closest answer.
        let kth_answer = {
            let mut d: Vec<[u8; 20]> = self
                .lookup
                .responders
                .keys()
                .map(|a| self.distance(a))
                .collect();
            d.sort();
            d.get(K - 1).copied()
        };
        while in_flight < ALPHA && self.lookup.queries < MAX_QUERIES {
            let next = self
                .nodes
                .iter()
                .filter(|(a, n)| !self.lookup.queried.contains(*a) && n.failures < MAX_FAILURES)
                .map(|(a, _)| (self.distance(a), *a))
                .min();
            let Some((dist, addr)) = next else {
                break;
            };
            if kth_answer.is_some_and(|kth| dist >= kth) {
                break;
            }
            self.lookup.queried.insert(addr);
            self.lookup.queries += 1;
            in_flight += 1;
            let ih = BVal::Bytes(self.infohash.to_vec());
            out.push(self.query(addr, QKind::GetPeers, "get_peers", vec![("info_hash", ih)], now));
        }
        // Converged (or out of budget): announce to the K closest responders.
        if in_flight == 0
            && self.lookup.queries > 0
            && !self.lookup.announced
            && self.announce_port != 0
        {
            let mut targets: Vec<([u8; 20], SocketAddr, Vec<u8>)> = self
                .lookup
                .responders
                .iter()
                .filter(|(_, t)| !t.is_empty())
                .map(|(a, t)| (self.distance(a), *a, t.clone()))
                .collect();
            targets.sort();
            targets.truncate(K);
            for (_, addr, token) in targets {
                let args = vec![
                    ("info_hash", BVal::Bytes(self.infohash.to_vec())),
                    ("port", BVal::Int(self.announce_port as i64)),
                    ("implied_port", BVal::Int(0)),
                    ("token", BVal::Bytes(token)),
                ];
                out.push(self.query(addr, QKind::Announce, "announce_peer", args, now));
                self.stats.announces += 1;
            }
            self.lookup.announced = true;
        }
        out
    }

    fn emit(&mut self, addr: SocketAddr, now: u64, found: &mut Vec<SocketAddr>) {
        let addr = canonical(addr);
        if !usable(&addr) || self.is_self(&addr) || self.emitted.contains_key(&addr) {
            return;
        }
        self.emitted.insert(addr, now);
        self.stats.values += 1;
        found.push(addr);
    }

    // ------------------------------------------------------------ inbound

    /// Handle one datagram. Returns replies to send and newly found
    /// BeamMMO peers (TCP endpoints) for this session.
    pub(crate) fn handle(&mut self, buf: &[u8], from: SocketAddr, now: u64) -> (Vec<Out>, Vec<SocketAddr>) {
        let from = canonical(from);
        let mut out = Vec::new();
        let mut found = Vec::new();
        let Some(d) = decode(buf) else {
            return (out, found);
        };
        let Some(t) = get_bytes(&d, "t").map(|t| t.to_vec()) else {
            return (out, found);
        };
        match get_bytes(&d, "y") {
            Some(b"q") => self.handle_query(&d, &t, from, now, &mut out, &mut found),
            Some(b"r") => self.handle_response(&d, &t, from, now, &mut found),
            Some(b"e") => {
                if let Ok(tid) = <[u8; 2]>::try_from(t.as_slice()) {
                    if self.pending.get(&tid).map(|p| p.addr) == Some(from) {
                        self.pending.remove(&tid);
                    }
                }
            }
            _ => {}
        }
        (out, found)
    }

    fn handle_query(
        &mut self,
        d: &BTreeMap<Vec<u8>, BVal>,
        t: &[u8],
        from: SocketAddr,
        now: u64,
        out: &mut Vec<Out>,
        found: &mut Vec<SocketAddr>,
    ) {
        self.stats.incoming += 1;
        let Some(BVal::Dict(a)) = get(d, "a") else {
            out.push(self.error(t, from, 203, "Protocol Error"));
            return;
        };
        let Some(id) = get_id(a, "id") else {
            out.push(self.error(t, from, 203, "Protocol Error"));
            return;
        };
        self.touch(from, id, now);
        // BEP 32 `want`: which families of nodes to return.
        let (want4, want6) = match get(a, "want") {
            Some(BVal::List(w)) => (
                w.contains(&text("n4")),
                w.contains(&text("n6")),
            ),
            _ => (from.is_ipv4(), from.is_ipv6()),
        };
        let nodes = |dht: &Self, target: &[u8; 20], r: &mut Vec<(&str, BVal)>| {
            if want4 {
                r.push(("nodes", BVal::Bytes(dht.compact_nodes(target, false))));
            }
            if want6 {
                r.push(("nodes6", BVal::Bytes(dht.compact_nodes(target, true))));
            }
        };
        match get_bytes(d, "q").unwrap_or_default() {
            b"ping" => out.push(self.reply(t, from, Vec::new())),
            b"find_node" => {
                let Some(target) = get_id(a, "target") else {
                    out.push(self.error(t, from, 203, "Protocol Error"));
                    return;
                };
                let mut r = Vec::new();
                nodes(self, &target, &mut r);
                out.push(self.reply(t, from, r));
            }
            b"get_peers" => {
                let Some(ih) = get_id(a, "info_hash") else {
                    out.push(self.error(t, from, 203, "Protocol Error"));
                    return;
                };
                let mut values: Vec<BVal> = self
                    .store
                    .get(&ih)
                    .map(|peers| {
                        peers
                            .keys()
                            .filter(|p| p.is_ipv4() == from.is_ipv4())
                            .take(MAX_VALUES)
                            .map(|p| BVal::Bytes(compact_addr(p)))
                            .collect()
                    })
                    .unwrap_or_default();
                // Our own session: include ourselves once we know our address.
                if ih == self.infohash && self.announce_port != 0 {
                    if let Some(ip) = self.external_ip {
                        if ip.is_ipv4() == from.is_ipv4() && values.len() < MAX_VALUES {
                            let me = SocketAddr::new(ip, self.announce_port);
                            let me = BVal::Bytes(compact_addr(&me));
                            if !values.contains(&me) {
                                values.push(me);
                            }
                        }
                    }
                }
                let mut r = vec![("token", BVal::Bytes(self.token(from.ip())))];
                if !values.is_empty() {
                    r.push(("values", BVal::List(values)));
                }
                nodes(self, &ih, &mut r);
                out.push(self.reply(t, from, r));
            }
            b"announce_peer" => {
                let (Some(ih), Some(token)) = (get_id(a, "info_hash"), get_bytes(a, "token")) else {
                    out.push(self.error(t, from, 203, "Protocol Error"));
                    return;
                };
                if !self.valid_token(from.ip(), token) {
                    out.push(self.error(t, from, 203, "Bad token"));
                    return;
                }
                let port = if get_int(a, "implied_port").unwrap_or(0) != 0 {
                    from.port()
                } else {
                    match get_int(a, "port") {
                        Some(p) if (1..=65535).contains(&p) => p as u16,
                        _ => {
                            out.push(self.error(t, from, 203, "Protocol Error"));
                            return;
                        }
                    }
                };
                let peer = SocketAddr::new(from.ip(), port);
                if self.store.contains_key(&ih) || self.store.len() < MAX_STORED_HASHES {
                    let peers = self.store.entry(ih).or_default();
                    if peers.contains_key(&peer) || peers.len() < MAX_STORED_PEERS {
                        peers.insert(peer, now + PEER_TTL_MS);
                    }
                }
                if ih == self.infohash {
                    // Another BeamMMO player announced straight to us.
                    self.emit(peer, now, found);
                }
                out.push(self.reply(t, from, Vec::new()));
            }
            _ => out.push(self.error(t, from, 204, "Method Unknown")),
        }
    }

    fn handle_response(
        &mut self,
        d: &BTreeMap<Vec<u8>, BVal>,
        t: &[u8],
        from: SocketAddr,
        now: u64,
        found: &mut Vec<SocketAddr>,
    ) {
        let Ok(tid) = <[u8; 2]>::try_from(t) else {
            return;
        };
        // Only accept replies to our own queries, from the node we asked.
        match self.pending.get(&tid) {
            Some(p) if p.addr == from => {}
            _ => return,
        }
        let pending = self.pending.remove(&tid).expect("checked above");
        let Some(BVal::Dict(r)) = get(d, "r") else {
            return;
        };
        self.stats.responses += 1;
        if let Some(id) = get_id(r, "id") {
            self.touch(from, id, now);
        }
        if let Some(ip) = get_bytes(d, "ip").and_then(parse_compact_addr) {
            if ip.ip().is_ipv4() == from.is_ipv4() {
                self.external_ip = Some(ip.ip());
            }
        }
        if let Some(b) = get_bytes(r, "nodes") {
            for (addr, id) in parse_nodes(b, false) {
                self.add_node(addr, id, now);
            }
        }
        if let Some(b) = get_bytes(r, "nodes6") {
            for (addr, id) in parse_nodes(b, true) {
                self.add_node(addr, id, now);
            }
        }
        if pending.kind != QKind::GetPeers {
            return;
        }
        let token = get_bytes(r, "token").unwrap_or_default().to_vec();
        if !token.is_empty() {
            self.stats.tokens += 1;
        }
        self.lookup.responders.insert(from, token);
        if let Some(BVal::List(values)) = get(r, "values") {
            for v in values {
                if let BVal::Bytes(b) = v {
                    if let Some(addr) = parse_compact_addr(b) {
                        self.emit(addr, now, found);
                    }
                }
            }
        }
    }
}

// ---------------------------------------------------------------- thread

fn bind(addr: &str) -> Option<UdpSocket> {
    let socket = UdpSocket::bind(addr).ok()?;
    socket.set_nonblocking(true).ok()?;
    Some(socket)
}

fn resolve_bootstraps(v4: bool, v6: bool) -> Vec<SocketAddr> {
    let mut out = Vec::new();
    for host in BOOTSTRAPS {
        let Ok(addrs) = host.to_socket_addrs() else {
            continue;
        };
        let addrs: Vec<SocketAddr> = addrs.collect();
        if v4 {
            out.extend(addrs.iter().find(|a| a.is_ipv4()).copied());
        }
        if v6 {
            out.extend(addrs.iter().find(|a| a.is_ipv6()).copied());
        }
    }
    out
}

pub fn spawn(session: u64, announce_port: u16) -> Handle {
    let (tx, rx) = channel();
    let stats = Arc::new(Mutex::new(Stats::default()));
    let stop = Arc::new(AtomicBool::new(false));
    let port = Arc::new(AtomicU16::new(announce_port));
    let (st, stop_thread, port_thread) = (stats.clone(), stop.clone(), port.clone());
    let _ = thread::Builder::new()
        .name("mainline-dht".into())
        .spawn(move || {
            let v4 = bind("0.0.0.0:0");
            let v6 = bind("[::]:0");
            if v4.is_none() && v6.is_none() {
                return;
            }
            let mut dht = Dht::new(
                session_infohash(session),
                random_id(),
                port_thread.load(Ordering::Relaxed),
            );
            let start = Instant::now();
            let mut next_cycle = 0u64;
            let mut next_stats = 0u64;
            let mut buf = vec![0u8; 8192];
            while !stop_thread.load(Ordering::Relaxed) {
                let now = start.elapsed().as_millis() as u64;
                dht.set_announce_port(port_thread.load(Ordering::Relaxed));
                let mut out = Vec::new();
                if now >= next_cycle {
                    next_cycle = now + CYCLE_MS;
                    let boots = resolve_bootstraps(v4.is_some(), v6.is_some());
                    out.extend(dht.start_cycle(now, &boots, epoch_ms()));
                }
                out.extend(dht.step(now));
                for socket in [&v4, &v6].into_iter().flatten() {
                    for _ in 0..256 {
                        match socket.recv_from(&mut buf) {
                            Ok((n, from)) => {
                                let (replies, found) = dht.handle(&buf[..n], from, now);
                                out.extend(replies);
                                for addr in found {
                                    if tx.send(addr).is_err() {
                                        return; // runtime went away
                                    }
                                }
                            }
                            Err(e) if e.kind() == ErrorKind::WouldBlock => break,
                            // Windows reports ICMP port-unreachable as a
                            // ConnectionReset on the next recv; keep reading.
                            Err(_) => continue,
                        }
                    }
                }
                for (msg, to) in out {
                    let socket = if to.is_ipv4() { &v4 } else { &v6 };
                    if let Some(socket) = socket {
                        let _ = socket.send_to(&msg, to);
                    }
                }
                if now >= next_stats {
                    next_stats = now + STATS_MS;
                    if let Ok(mut s) = st.lock() {
                        *s = dht.stats();
                    }
                }
                thread::sleep(Duration::from_millis(25));
            }
        });
    Handle {
        rx,
        stats,
        stop,
        port,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const IH: [u8; 20] = [0x11; 20];

    fn addr(s: &str) -> SocketAddr {
        s.parse().unwrap()
    }

    fn enc(v: &BVal) -> Vec<u8> {
        let mut out = Vec::new();
        bend(v, &mut out);
        out
    }

    fn q(t: &[u8], name: &str, args: Vec<(&str, BVal)>) -> Vec<u8> {
        enc(&dict(vec![
            ("t", BVal::Bytes(t.to_vec())),
            ("y", text("q")),
            ("q", text(name)),
            ("a", dict(args)),
        ]))
    }

    fn resp(out: &Out) -> BTreeMap<Vec<u8>, BVal> {
        decode(&out.0).unwrap()
    }

    fn r_of(m: &BTreeMap<Vec<u8>, BVal>) -> BTreeMap<Vec<u8>, BVal> {
        match get(m, "r") {
            Some(BVal::Dict(r)) => r.clone(),
            _ => panic!("not a response: {m:?}"),
        }
    }

    #[test]
    fn session_infohash_is_stable() {
        // Wire contract with 0.1.18 and earlier: must never change.
        assert_eq!(session_infohash(42), id_for(42, 0x11));
        assert_ne!(random_id(), random_id());
    }

    #[test]
    fn bencode_round_trip_and_garbage() {
        let v = dict(vec![
            ("a", BVal::List(vec![BVal::Int(-3), text("xy")])),
            ("b", BVal::Bytes(vec![0, 1, 2])),
        ]);
        let mut pos = 0;
        assert_eq!(bdec(&enc(&v), &mut pos, 0), Some(v));
        for bad in [&b"5:ab"[..], b"i12", b"d1:a", b"99999999999999999999:x", b"123"] {
            assert!(decode(bad).is_none());
        }
        let deep = vec![b'l'; 4000];
        assert!(decode(&deep).is_none());
    }

    #[test]
    fn answers_ping_and_find_node() {
        let mut dht = Dht::new(IH, [1; 20], 4000);
        dht.add_node(addr("10.0.0.2:6881"), [0x12; 20], 0);
        dht.add_node(addr("[2001:db8::2]:6881"), [0x13; 20], 0);
        let from = addr("10.0.0.9:7000");
        let (out, _) = dht.handle(&q(b"aa", "ping", vec![("id", BVal::Bytes(vec![9; 20]))]), from, 0);
        let m = resp(&out[0]);
        assert_eq!(get_bytes(&r_of(&m), "id"), Some(&[1u8; 20][..]));
        assert_eq!(get_bytes(&m, "ip"), Some(&compact_addr(&from)[..]));
        // The querier joined our table.
        assert!(dht.nodes.contains_key(&from));

        let args = vec![
            ("id", BVal::Bytes(vec![9; 20])),
            ("target", BVal::Bytes(vec![0x12; 20])),
            ("want", BVal::List(vec![text("n4"), text("n6")])),
        ];
        let (out, _) = dht.handle(&q(b"ab", "find_node", args), from, 0);
        let r = r_of(&resp(&out[0]));
        let n4 = parse_nodes(get_bytes(&r, "nodes").unwrap(), false);
        let n6 = parse_nodes(get_bytes(&r, "nodes6").unwrap(), true);
        assert_eq!(n4[0], (addr("10.0.0.2:6881"), [0x12; 20]));
        assert_eq!(n6, vec![(addr("[2001:db8::2]:6881"), [0x13; 20])]);
    }

    #[test]
    fn unknown_method_and_bad_args_error() {
        let mut dht = Dht::new(IH, [1; 20], 4000);
        let from = addr("10.0.0.9:7000");
        let (out, _) = dht.handle(&q(b"aa", "vote", vec![("id", BVal::Bytes(vec![9; 20]))]), from, 0);
        assert_eq!(get(&resp(&out[0]), "e"), Some(&BVal::List(vec![BVal::Int(204), text("Method Unknown")])));
        let (out, _) = dht.handle(&q(b"aa", "ping", vec![("id", BVal::Bytes(vec![9; 3]))]), from, 0);
        assert_eq!(get_bytes(&resp(&out[0]), "y"), Some(&b"e"[..]));
    }

    #[test]
    fn announce_requires_token_then_stores_and_serves() {
        let mut dht = Dht::new(IH, [1; 20], 4000);
        let alice = addr("10.0.0.9:7000");
        let id = ("id", BVal::Bytes(vec![9; 20]));
        let ih = || ("info_hash", BVal::Bytes(IH.to_vec()));

        let bad = vec![id.clone(), ih(), ("port", BVal::Int(4100)), ("token", BVal::Bytes(vec![0; 8]))];
        let (out, found) = dht.handle(&q(b"aa", "announce_peer", bad), alice, 0);
        assert_eq!(get_bytes(&resp(&out[0]), "y"), Some(&b"e"[..]));
        assert!(found.is_empty());

        let (out, _) = dht.handle(&q(b"ab", "get_peers", vec![id.clone(), ih()]), alice, 0);
        let token = get_bytes(&r_of(&resp(&out[0])), "token").unwrap().to_vec();
        // A token is bound to the requester's IP.
        assert!(!dht.valid_token(addr("10.0.0.10:7000").ip(), &token));

        let good = vec![id.clone(), ih(), ("port", BVal::Int(4100)), ("token", BVal::Bytes(token))];
        let (out, found) = dht.handle(&q(b"ac", "announce_peer", good), alice, 0);
        assert_eq!(get_bytes(&resp(&out[0]), "y"), Some(&b"r"[..]));
        // Same session infohash: reported to the runtime as a BeamMMO peer.
        assert_eq!(found, vec![addr("10.0.0.9:4100")]);

        let bob = addr("10.0.0.20:7000");
        let (out, _) = dht.handle(&q(b"ad", "get_peers", vec![id, ih()]), bob, 0);
        let r = r_of(&resp(&out[0]));
        assert_eq!(get(&r, "values"), Some(&BVal::List(vec![BVal::Bytes(compact_addr(&addr("10.0.0.9:4100")))])));

        // Stored peers expire.
        dht.step(PEER_TTL_MS + 1);
        assert_eq!(dht.stats().stored, 0);
    }

    #[test]
    fn lookup_collects_values_then_announces_to_closest() {
        let mut dht = Dht::new(IH, [1; 20], 4000);
        let boot = addr("1.1.1.1:6881");
        let out = dht.start_cycle(0, &[boot], 0);
        assert_eq!(out.len(), 1);
        let m = decode(&out[0].0).unwrap();
        assert_eq!(get_bytes(&m, "q"), Some(&b"get_peers"[..]));
        let t = get_bytes(&m, "t").unwrap().to_vec();

        // Spoofed reply from another address is ignored.
        let reply = |t: &[u8], values: Vec<BVal>| {
            enc(&dict(vec![
                ("t", BVal::Bytes(t.to_vec())),
                ("y", text("r")),
                ("ip", BVal::Bytes(compact_addr(&addr("203.0.113.5:999")))),
                (
                    "r",
                    dict(vec![
                        ("id", BVal::Bytes(vec![0x11; 20])),
                        ("token", BVal::Bytes(b"tok".to_vec())),
                        ("values", BVal::List(values)),
                    ]),
                ),
            ]))
        };
        let peer = BVal::Bytes(compact_addr(&addr("198.51.100.7:4200")));
        let me = BVal::Bytes(compact_addr(&addr("203.0.113.5:4000")));
        let (_, found) = dht.handle(&reply(&t, vec![peer.clone()]), addr("6.6.6.6:6881"), 10);
        assert!(found.is_empty());

        let (_, found) = dht.handle(&reply(&t, vec![peer.clone(), me]), boot, 10);
        // External IP came from the `ip` field, so our own entry is skipped.
        assert_eq!(found, vec![addr("198.51.100.7:4200")]);
        assert_eq!(dht.stats().external_ip, "203.0.113.5");

        // Nothing left to query: announce to the responder with its token.
        let out = dht.step(20);
        assert_eq!(out.len(), 1);
        let m = decode(&out[0].0).unwrap();
        assert_eq!(get_bytes(&m, "q"), Some(&b"announce_peer"[..]));
        let Some(BVal::Dict(a)) = get(&m, "a") else { panic!() };
        assert_eq!(get_int(a, "port"), Some(4000));
        assert_eq!(get_bytes(a, "token"), Some(&b"tok"[..]));
        assert!(dht.step(30).is_empty());

        // A port change (NAT mapping) re-announces.
        dht.set_announce_port(5000);
        assert_eq!(dht.step(40).len(), 1);
    }

    #[test]
    fn timeouts_drop_dead_nodes() {
        let mut dht = Dht::new(IH, [1; 20], 4000);
        let dead = addr("10.0.0.2:6881");
        dht.add_node(dead, [0x12; 20], 0);
        dht.start_cycle(0, &[], 0);
        dht.step(QUERY_TIMEOUT_MS);
        assert_eq!(dht.nodes[&dead].failures, 1);
        dht.lookup.queried.clear();
        dht.step(QUERY_TIMEOUT_MS + 1);
        dht.step(2 * QUERY_TIMEOUT_MS + 1);
        assert!(!dht.nodes.contains_key(&dead));
        assert_eq!(dht.stats().timeouts, 2);
    }

    /// Live check against the public DHT: `cargo test --lib mainline_live -- --ignored --nocapture`.
    #[test]
    #[ignore]
    fn mainline_live() {
        let h = spawn(0xbeef_0000_0000_0001, 4999);
        let mut s = Stats::default();
        for _ in 0..60 {
            thread::sleep(Duration::from_millis(500));
            s = h.stats.lock().unwrap().clone();
            if s.announces > 0 {
                break;
            }
        }
        println!("{s:?}");
        assert!(s.responses > 0, "no DHT replies: {s:?}");
        assert!(s.nodes + s.nodes6 > K);
        assert!(s.announces > 0);
    }

    #[test]
    fn mapped_ipv6_is_canonicalised() {
        assert_eq!(canonical(addr("[::ffff:10.0.0.1]:5")), addr("10.0.0.1:5"));
    }
}
