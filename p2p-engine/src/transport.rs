use std::collections::{HashMap, HashSet, VecDeque};
use std::io::{self, Read, Write};
use std::net::{SocketAddr, TcpListener, TcpStream, ToSocketAddrs, UdpSocket};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use crate::identity::PeerId;

/// An opaque transport address.
///
/// The engine never interprets this. A UDP transport stores `b"ip:port"`, a TCP
/// transport stores a connection token, and the in-memory bus stores any unique
/// tag.
pub type Endpoint = Vec<u8>;

/// A packet received from the transport.
#[derive(Clone, Debug)]
pub struct Inbound {
    /// Sender id if the transport could identify it (e.g. an established
    /// connection). When `None`, the engine falls back to the address.
    pub from: Option<PeerId>,
    /// Address the packet reported as its source. For a UDP transport this is
    /// the sender's observable address; for TCP it is normally empty.
    pub addr: Endpoint,
    /// Opaque handle that can be passed back to
    /// [`Transport::send`] to answer this exact packet.
    ///
    /// This is what makes NATed peers work: when we accept a TCP connection the
    /// remote's advertised endpoint is usually unreachable, but the accepted
    /// socket is a perfectly good reply path. For UDP this equals `addr`.
    pub reply: Endpoint,
    pub data: Vec<u8>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum TransportError {
    NotConnected,
    Io(String),
}

impl std::fmt::Display for TransportError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            TransportError::NotConnected => f.write_str("peer not connected"),
            TransportError::Io(msg) => write!(f, "transport io error: {msg}"),
        }
    }
}

impl std::error::Error for TransportError {}

/// The transport abstraction.
///
/// Implementations may be TCP, UDP, WebRTC, a serial link or an in-memory bus.
/// The engine only ever calls `send`/`poll` and treats endpoints as opaque, so
/// connections are completely interchangeable.
pub trait Transport: Send {
    fn local_id(&self) -> PeerId;
    fn local_endpoint(&self) -> Endpoint;

    /// Send `data` to a peer. If `to` is `Some`, the transport may use an
    /// established connection; otherwise it routes by `addr`.
    fn send(&mut self, to: Option<PeerId>, addr: &[u8], data: &[u8]) -> Result<(), TransportError>;

    /// Change the endpoint advertised to other peers (e.g. after UPnP/NAT-PMP
    /// opened a port). Does not change where the transport listens.
    fn set_advertised_endpoint(&mut self, endpoint: Endpoint) {
        let _ = endpoint;
    }

    /// Remember that `peer` can be reached through `reply` (the handle returned
    /// in [`Inbound::reply`]). Transports that multiplex plain addresses do not
    /// need this; TCP uses it so replies to an accepted connection travel back
    /// over that socket instead of the peer's (possibly NATed) endpoint.
    fn learn(&mut self, peer: PeerId, reply: &[u8]) {
        let _ = (peer, reply);
    }

    /// Drain all packets received since the last call. Never blocks.
    fn poll(&mut self) -> Vec<Inbound>;

    /// True once a peer on a public (non-LAN) address has connected to us.
    /// That proves our listening port is reachable from the internet, e.g.
    /// through a manual port forward that UPnP/NAT-PMP cannot report.
    fn public_inbound_seen(&self) -> bool {
        false
    }

    /// Birthday hole punching toward a peer behind a cone NAT, used when *our*
    /// NAT is symmetric. Opens extra sockets until `count` are open for `to`,
    /// then sends `payload` from every one of them. Each socket gets its own
    /// mapping on our NAT, so the peer only has to hit one of `count` ports
    /// with its random probes. A packet that arrives on such a socket is
    /// reported with `addr`/`reply` = `<source>#<tag>` (see [`split_tag`]);
    /// sending to that address uses the same socket. Sockets with no traffic
    /// close after a while. Returns how many sockets are open for `to`;
    /// transports without the feature return 0.
    fn spray(&mut self, to: &[u8], count: usize, payload: &[u8]) -> usize {
        let _ = (to, count, payload);
        0
    }

    /// Send a STUN binding request to `server` (`host:port`) from this
    /// socket. The answer says which public address *this socket* has, which
    /// is what peers must punch toward.
    fn stun(&mut self, server: &str) {
        let _ = server;
    }

    /// STUN answers received since the last call: (server, our public address).
    fn take_stun_results(&mut self) -> Vec<(Endpoint, Endpoint)> {
        Vec::new()
    }
}

const STUN_COOKIE: u32 = 0x2112_A442;

/// A STUN binding request (RFC 5389) with the given transaction id.
pub fn stun_request(transaction: [u8; 12]) -> [u8; 20] {
    let mut request = [0u8; 20];
    request[0..2].copy_from_slice(&0x0001u16.to_be_bytes());
    request[4..8].copy_from_slice(&STUN_COOKIE.to_be_bytes());
    request[8..20].copy_from_slice(&transaction);
    request
}

/// The mapped address in a STUN binding success response, if `packet` is one.
/// Our own protocol frames start with `BMP2`, so they never match.
pub fn parse_stun_mapped(packet: &[u8]) -> Option<SocketAddr> {
    if packet.len() < 20
        || packet[0..2] != [0x01, 0x01]
        || packet[4..8] != STUN_COOKIE.to_be_bytes()
    {
        return None;
    }
    let mut offset = 20;
    let mut plain = None;
    while offset + 4 <= packet.len() {
        let kind = u16::from_be_bytes([packet[offset], packet[offset + 1]]);
        let length = u16::from_be_bytes([packet[offset + 2], packet[offset + 3]]) as usize;
        offset += 4;
        if offset + length > packet.len() {
            break;
        }
        let value = &packet[offset..offset + length];
        if (kind == 0x0020 || kind == 0x0001) && length >= 8 && value[1] == 0x01 {
            let mut port = u16::from_be_bytes([value[2], value[3]]);
            let mut ip = u32::from_be_bytes([value[4], value[5], value[6], value[7]]);
            if kind == 0x0020 {
                port ^= (STUN_COOKIE >> 16) as u16;
                ip ^= STUN_COOKIE;
                return Some(SocketAddr::from((std::net::Ipv4Addr::from(ip), port)));
            }
            plain = Some(SocketAddr::from((std::net::Ipv4Addr::from(ip), port)));
        }
        offset += (length + 3) & !3;
    }
    plain
}

/// Split a fast-path address into the remote endpoint and the spray socket
/// tag, if any: `b"1.2.3.4:5#7"` -> `(b"1.2.3.4:5", Some(7))`.
pub fn split_tag(addr: &[u8]) -> (&[u8], Option<u32>) {
    if let Some(pos) = addr.iter().rposition(|b| *b == b'#') {
        if let Some(tag) = std::str::from_utf8(&addr[pos + 1..])
            .ok()
            .and_then(|t| t.parse::<u32>().ok())
        {
            return (&addr[..pos], Some(tag));
        }
    }
    (addr, None)
}

fn tagged(addr: &str, tag: u32) -> Endpoint {
    format!("{addr}#{tag}").into_bytes()
}

/// Spray sockets close this long after their last send or receive.
const SPRAY_IDLE: Duration = Duration::from_secs(30);
/// Upper bound on spray sockets per transport (file descriptors).
const MAX_SPRAY_SOCKETS: usize = 512;

// ---------------------------------------------------------------------------
// In-memory network (used by tests and the swarm demo)
// ---------------------------------------------------------------------------

#[derive(Default)]
struct NetState {
    peers: HashMap<PeerId, PeerEntry>,
    addr_index: HashMap<Endpoint, PeerId>,
    /// `(nat_peer, remote)`: the NATed peer has opened a connection to
    /// `remote`, so `remote` may now send back to it.
    opened: HashSet<(PeerId, PeerId)>,
    /// Datagram semantics (UDP): an outbound packet opens the sender's NAT
    /// even when the other NAT drops it, and drops are silent.
    datagram: bool,
    /// Drop every n-th delivered packet (0 = none), to test loss recovery.
    drop_every: usize,
    sent: usize,
}

struct PeerEntry {
    endpoint: Endpoint,
    session: u64,
    inbox: VecDeque<Inbound>,
    /// When set, this peer can only send to these endpoints. Used to simulate a
    /// peer behind NAT that can only reach its bootstrap seed.
    allowed: Option<HashSet<Endpoint>>,
    /// Behind NAT: accepts traffic only from peers it has sent to first, like
    /// a TCP listener whose port is not forwarded.
    nat: bool,
}

/// A simulated, fully-connected network. Every attached peer can send to any
/// other attached peer by id or address. It exists so the networking logic can
/// be tested without sockets and with deterministic time.
#[derive(Clone, Default)]
pub struct InMemoryNetwork {
    state: Arc<Mutex<NetState>>,
}

impl InMemoryNetwork {
    pub fn new() -> Self {
        Self::default()
    }

    /// A network with UDP semantics, for fast-path transports: sending opens
    /// the sender's NAT for replies from that peer even if the receiver's NAT
    /// drops the packet (this is what makes hole punching work), and a
    /// dropped datagram is lost silently instead of failing the send.
    pub fn new_datagram() -> Self {
        let net = Self::default();
        net.state.lock().unwrap().datagram = true;
        net
    }

    /// Drop every `n`-th packet sent on this network (0 disables).
    pub fn set_drop_every(&self, n: usize) {
        self.state.lock().unwrap().drop_every = n;
    }

    /// Attach a peer and get a transport handle for it.
    pub fn attach(&self, id: PeerId, session: u64, endpoint: impl Into<Endpoint>) -> MemTransport {
        let endpoint = endpoint.into();
        {
            let mut state = self.state.lock().unwrap();
            state.addr_index.insert(endpoint.clone(), id);
            state.peers.insert(
                id,
                PeerEntry {
                    endpoint: endpoint.clone(),
                    session,
                    inbox: VecDeque::new(),
                    allowed: None,
                    nat: false,
                },
            );
        }
        MemTransport {
            net: self.clone(),
            id,
            endpoint,
            session,
            learned: HashMap::new(),
        }
    }

    /// Attach a peer that can only send to `allowed` endpoints, simulating NAT.
    /// `learn` still lets other peers reply over an established connection.
    pub fn attach_restricted(
        &self,
        id: PeerId,
        session: u64,
        endpoint: impl Into<Endpoint>,
        allowed: Vec<Endpoint>,
    ) -> MemTransport {
        let transport = self.attach(id, session, endpoint);
        {
            let mut state = self.state.lock().unwrap();
            if let Some(entry) = state.peers.get_mut(&id) {
                entry.allowed = Some(allowed.into_iter().collect());
            }
        }
        transport
    }

    /// Attach a peer behind NAT: it can send anywhere, but only peers it has
    /// already sent to can reach it (no inbound connections).
    pub fn attach_nat(&self, id: PeerId, session: u64, endpoint: impl Into<Endpoint>) -> MemTransport {
        let transport = self.attach(id, session, endpoint);
        {
            let mut state = self.state.lock().unwrap();
            if let Some(entry) = state.peers.get_mut(&id) {
                entry.nat = true;
            }
        }
        transport
    }

    /// Remove a peer (simulates a disconnect).
    pub fn detach(&self, id: PeerId) {
        let mut state = self.state.lock().unwrap();
        if let Some(entry) = state.peers.remove(&id) {
            if state.addr_index.get(&entry.endpoint) == Some(&id) {
                state.addr_index.remove(&entry.endpoint);
            }
        }
        state.opened.retain(|(a, b)| *a != id && *b != id);
    }

    pub fn is_attached(&self, id: PeerId) -> bool {
        self.state.lock().unwrap().peers.contains_key(&id)
    }

    pub fn endpoint_of(&self, id: PeerId) -> Option<Endpoint> {
        self.state
            .lock()
            .unwrap()
            .peers
            .get(&id)
            .map(|e| e.endpoint.clone())
    }

    pub fn session_of(&self, id: PeerId) -> Option<u64> {
        self.state.lock().unwrap().peers.get(&id).map(|e| e.session)
    }

    pub fn attached_peers(&self) -> Vec<PeerId> {
        self.state.lock().unwrap().peers.keys().copied().collect()
    }

    fn deliver(&self, to: PeerId, packet: Inbound) -> Result<(), TransportError> {
        let mut state = self.state.lock().unwrap();
        match state.peers.get_mut(&to) {
            Some(entry) => {
                entry.inbox.push_back(packet);
                Ok(())
            }
            None => Err(TransportError::NotConnected),
        }
    }

    fn resolve(&self, to: Option<PeerId>, addr: &[u8]) -> Option<PeerId> {
        let state = self.state.lock().unwrap();
        if let Some(id) = to {
            if state.peers.contains_key(&id) {
                return Some(id);
            }
        }
        state.addr_index.get(addr).copied()
    }
}

/// A handle to one peer on an [`InMemoryNetwork`].
pub struct MemTransport {
    net: InMemoryNetwork,
    id: PeerId,
    endpoint: Endpoint,
    #[allow(dead_code)]
    session: u64,
    learned: HashMap<PeerId, Endpoint>,
}

impl Transport for MemTransport {
    fn local_id(&self) -> PeerId {
        self.id
    }

    fn local_endpoint(&self) -> Endpoint {
        self.endpoint.clone()
    }

    fn send(&mut self, to: Option<PeerId>, addr: &[u8], data: &[u8]) -> Result<(), TransportError> {
        let target = self
            .net
            .resolve(to, addr)
            .ok_or(TransportError::NotConnected)?;
        {
            let state = self.net.state.lock().unwrap();
            if let Some(entry) = state.peers.get(&self.id) {
                if let Some(allowed) = &entry.allowed {
                    let reachable = state
                        .peers
                        .get(&target)
                        .map(|peer| allowed.contains(&peer.endpoint))
                        .unwrap_or(false)
                        || self
                            .learned
                            .get(&target)
                            .map(|reply| allowed.contains(reply))
                            .unwrap_or(false);
                    if !reachable {
                        return Err(TransportError::NotConnected);
                    }
                }
            }
        }
        {
            let mut state = self.net.state.lock().unwrap();
            let sender_nat = state.peers.get(&self.id).map(|e| e.nat).unwrap_or(false);
            if state.datagram && sender_nat {
                state.opened.insert((self.id, target));
            }
            let target_nat = state.peers.get(&target).map(|e| e.nat).unwrap_or(false);
            if target_nat && !state.opened.contains(&(target, self.id)) {
                return if state.datagram {
                    Ok(())
                } else {
                    Err(TransportError::NotConnected)
                };
            }
            if sender_nat {
                state.opened.insert((self.id, target));
            }
            if state.drop_every > 0 {
                state.sent += 1;
                if state.sent % state.drop_every == 0 {
                    return Ok(());
                }
            }
        }
        let packet = Inbound {
            from: Some(self.id),
            addr: self.endpoint.clone(),
            reply: self.endpoint.clone(),
            data: data.to_vec(),
        };
        self.net.deliver(target, packet)
    }

    fn learn(&mut self, peer: PeerId, reply: &[u8]) {
        if !reply.is_empty() {
            self.learned.insert(peer, reply.to_vec());
        }
    }

    fn poll(&mut self) -> Vec<Inbound> {
        let mut state = self.net.state.lock().unwrap();
        match state.peers.get_mut(&self.id) {
            Some(entry) => entry.inbox.drain(..).collect(),
            None => Vec::new(),
        }
    }
}

// ---------------------------------------------------------------------------
// Simulated UDP internet with NATs (tests)
// ---------------------------------------------------------------------------

/// NAT behaviour of a simulated host.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SimNat {
    /// Public address, no NAT.
    Open,
    /// Endpoint-independent mapping, address-and-port-dependent filtering
    /// ("port-restricted cone"): one public port per socket, inbound only from
    /// endpoints the socket has sent to. The usual home router.
    Cone,
    /// A new random public port per destination, same filtering (carrier-grade
    /// and many mobile NATs).
    Symmetric,
}

#[derive(Default)]
struct SimHost {
    nat: Option<SimNat>,
    /// Local port -> queued (source, data).
    inboxes: HashMap<u16, VecDeque<(std::net::SocketAddrV4, Vec<u8>)>>,
    /// (local port, destination for symmetric NAT) -> public port.
    mappings: HashMap<(u16, Option<std::net::SocketAddrV4>), u16>,
    /// Public port -> local port.
    reverse: HashMap<u16, u16>,
    /// (public port, remote) pairs allowed in.
    allowed: HashSet<(u16, std::net::SocketAddrV4)>,
    next_local: u16,
}

#[derive(Default)]
struct UdpSimState {
    hosts: HashMap<std::net::Ipv4Addr, SimHost>,
    next_host: u8,
    rng: u64,
    drop_every: usize,
    sent: usize,
}

impl UdpSimState {
    fn random_port(&mut self) -> u16 {
        // xorshift64*: deterministic, so tests are repeatable.
        self.rng ^= self.rng << 13;
        self.rng ^= self.rng >> 7;
        self.rng ^= self.rng << 17;
        1024 + (self.rng.wrapping_mul(0x2545_f491_4f6c_dd1d) >> 33) as u16 % 64_000
    }

    fn send(
        &mut self,
        ip: std::net::Ipv4Addr,
        local: u16,
        dest: std::net::SocketAddrV4,
        data: &[u8],
    ) {
        let nat = self.hosts.get(&ip).and_then(|h| h.nat).unwrap_or(SimNat::Open);
        let public = match nat {
            SimNat::Open => local,
            SimNat::Cone | SimNat::Symmetric => {
                let key = (local, (nat == SimNat::Symmetric).then_some(dest));
                let existing = self.hosts.get(&ip).and_then(|h| h.mappings.get(&key)).copied();
                let port = match existing {
                    Some(port) => port,
                    None => loop {
                        let port = self.random_port();
                        if !self.hosts[&ip].reverse.contains_key(&port) {
                            break port;
                        }
                    },
                };
                let host = self.hosts.get_mut(&ip).expect("sending host exists");
                host.mappings.insert(key, port);
                host.reverse.insert(port, local);
                host.allowed.insert((port, dest));
                port
            }
        };
        if self.drop_every > 0 {
            self.sent += 1;
            if self.sent % self.drop_every == 0 {
                return;
            }
        }
        let source = std::net::SocketAddrV4::new(ip, public);
        let Some(target) = self.hosts.get_mut(dest.ip()) else {
            return;
        };
        let local = match target.nat.unwrap_or(SimNat::Open) {
            SimNat::Open => dest.port(),
            _ => {
                if !target.allowed.contains(&(dest.port(), source)) {
                    return;
                }
                match target.reverse.get(&dest.port()) {
                    Some(local) => *local,
                    None => return,
                }
            }
        };
        if let Some(inbox) = target.inboxes.get_mut(&local) {
            inbox.push_back((source, data.to_vec()));
        }
    }
}

/// A simulated UDP internet: hosts with public IPv4 addresses behind
/// configurable NATs. Unlike [`InMemoryNetwork`] it models ports and NAT
/// mappings, so hole punching and symmetric-NAT traversal can be tested.
#[derive(Clone, Default)]
pub struct UdpSim {
    state: Arc<Mutex<UdpSimState>>,
}

impl UdpSim {
    pub fn new() -> Self {
        let sim = Self::default();
        sim.state.lock().unwrap().rng = 0x9e37_79b9_7f4a_7c15;
        sim
    }

    /// Drop every `n`-th datagram (0 disables).
    pub fn set_drop_every(&self, n: usize) {
        self.state.lock().unwrap().drop_every = n;
    }

    /// Add a host and return its public address.
    pub fn add_host(&self, nat: SimNat) -> std::net::Ipv4Addr {
        let mut state = self.state.lock().unwrap();
        state.next_host += 1;
        let ip = std::net::Ipv4Addr::new(203, 0, 113, state.next_host);
        state.hosts.insert(
            ip,
            SimHost {
                nat: Some(nat),
                next_local: 50_000,
                ..SimHost::default()
            },
        );
        ip
    }

    /// Bind a UDP socket on `ip`'s local `port`.
    pub fn bind(&self, ip: std::net::Ipv4Addr, port: u16, id: PeerId) -> SimUdpTransport {
        self.state
            .lock()
            .unwrap()
            .hosts
            .get_mut(&ip)
            .expect("host added")
            .inboxes
            .insert(port, VecDeque::new());
        SimUdpTransport {
            sim: self.clone(),
            ip,
            port,
            id,
            spray: HashMap::new(),
            next_tag: 1,
        }
    }
}

/// One host's UDP socket on a [`UdpSim`], with spray support.
pub struct SimUdpTransport {
    sim: UdpSim,
    ip: std::net::Ipv4Addr,
    port: u16,
    id: PeerId,
    /// tag -> (local port, target)
    spray: HashMap<u32, (u16, std::net::SocketAddrV4)>,
    next_tag: u32,
}

impl SimUdpTransport {
    /// The socket's address on its host (the public address only if the host
    /// is [`SimNat::Open`]).
    pub fn local_addr(&self) -> std::net::SocketAddrV4 {
        std::net::SocketAddrV4::new(self.ip, self.port)
    }
}

fn parse_v4(addr: &[u8]) -> Option<std::net::SocketAddrV4> {
    std::str::from_utf8(addr).ok()?.parse().ok()
}

impl Transport for SimUdpTransport {
    fn local_id(&self) -> PeerId {
        self.id
    }

    fn local_endpoint(&self) -> Endpoint {
        self.local_addr().to_string().into_bytes()
    }

    fn send(&mut self, _to: Option<PeerId>, addr: &[u8], data: &[u8]) -> Result<(), TransportError> {
        let (addr, tag) = split_tag(addr);
        let dest = parse_v4(addr).ok_or(TransportError::NotConnected)?;
        let local = tag
            .and_then(|tag| self.spray.get(&tag))
            .map(|(port, _)| *port)
            .unwrap_or(self.port);
        self.sim.state.lock().unwrap().send(self.ip, local, dest, data);
        Ok(())
    }

    fn poll(&mut self) -> Vec<Inbound> {
        let mut state = self.sim.state.lock().unwrap();
        let host = state.hosts.get_mut(&self.ip).expect("host exists");
        let mut out = Vec::new();
        let mut drain = |port: u16, tag: Option<u32>| {
            if let Some(inbox) = host.inboxes.get_mut(&port) {
                for (source, data) in inbox.drain(..) {
                    let endpoint = match tag {
                        Some(tag) => tagged(&source.to_string(), tag),
                        None => source.to_string().into_bytes(),
                    };
                    out.push(Inbound {
                        from: None,
                        addr: endpoint.clone(),
                        reply: endpoint,
                        data,
                    });
                }
            }
        };
        drain(self.port, None);
        for (tag, (port, _)) in &self.spray {
            drain(*port, Some(*tag));
        }
        out
    }

    fn spray(&mut self, to: &[u8], count: usize, payload: &[u8]) -> usize {
        let Some(target) = parse_v4(to) else {
            return 0;
        };
        let mut open = self.spray.values().filter(|(_, t)| *t == target).count();
        let mut state = self.sim.state.lock().unwrap();
        while open < count && self.spray.len() < MAX_SPRAY_SOCKETS {
            let host = state.hosts.get_mut(&self.ip).expect("host exists");
            host.next_local = host.next_local.wrapping_add(1).max(1024);
            let port = host.next_local;
            host.inboxes.insert(port, VecDeque::new());
            self.spray.insert(self.next_tag, (port, target));
            self.next_tag += 1;
            open += 1;
        }
        let ports: Vec<u16> = self
            .spray
            .values()
            .filter(|(_, t)| *t == target)
            .map(|(port, _)| *port)
            .collect();
        for port in ports {
            state.send(self.ip, port, target, payload);
        }
        open
    }
}

// ---------------------------------------------------------------------------
// Real UDP transport (one datagram per protocol message)
// ---------------------------------------------------------------------------

/// A real, non-blocking UDP transport.
///
/// This is intentionally thin: it shows that a concrete wire transport can be
/// dropped in behind [`Transport`] with no engine changes. Every datagram is one
/// [`crate::protocol::Envelope`]. For game states larger than a path MTU you
/// would add fragmentation/reassembly on top; that is transport policy, not
/// netcode policy.
///
/// Advertised endpoints must be reachable by other peers, so when binding to
/// `0.0.0.0` you should set the public address explicitly with
/// [`UdpTransport::set_public_endpoint`].
pub struct UdpTransport {
    socket: UdpSocket,
    id: PeerId,
    endpoint: Endpoint,
    /// Birthday-punching sockets: tag -> (socket, target, last activity).
    spray: HashMap<u32, (UdpSocket, SocketAddr, Instant)>,
    next_tag: u32,
    stun_results: Vec<(Endpoint, Endpoint)>,
}

impl UdpTransport {
    pub fn bind(addr: &str, id: PeerId) -> io::Result<Self> {
        let socket = UdpSocket::bind(addr)?;
        socket.set_nonblocking(true)?;
        let endpoint = socket.local_addr()?.to_string().into_bytes();
        Ok(Self {
            socket,
            id,
            endpoint,
            spray: HashMap::new(),
            next_tag: 1,
            stun_results: Vec::new(),
        })
    }

    pub fn bind_auto(id: PeerId) -> io::Result<Self> {
        Self::bind("0.0.0.0:0", id)
    }

    /// Override the address advertised to other peers (e.g. your public IP).
    pub fn set_public_endpoint(&mut self, endpoint: impl Into<Endpoint>) {
        self.endpoint = endpoint.into();
    }

    pub fn local_addr(&self) -> io::Result<SocketAddr> {
        self.socket.local_addr()
    }
}

impl Transport for UdpTransport {
    fn set_advertised_endpoint(&mut self, endpoint: Endpoint) {
        if !endpoint.is_empty() {
            self.endpoint = endpoint;
        }
    }

    fn local_id(&self) -> PeerId {
        self.id
    }

    fn local_endpoint(&self) -> Endpoint {
        self.endpoint.clone()
    }

    fn send(
        &mut self,
        _to: Option<PeerId>,
        addr: &[u8],
        data: &[u8],
    ) -> Result<(), TransportError> {
        if addr.is_empty() {
            return Err(TransportError::NotConnected);
        }
        let (addr, tag) = split_tag(addr);
        let target = std::str::from_utf8(addr).map_err(|e| TransportError::Io(e.to_string()))?;
        let socket = match tag.and_then(|tag| self.spray.get_mut(&tag)) {
            Some((socket, _, last)) => {
                *last = Instant::now();
                &*socket
            }
            None => &self.socket,
        };
        socket
            .send_to(data, target)
            .map(|_| ())
            .map_err(|e| TransportError::Io(e.to_string()))
    }

    fn poll(&mut self) -> Vec<Inbound> {
        let mut out = Vec::new();
        let mut buf = vec![0u8; 65_535];
        loop {
            match self.socket.recv_from(&mut buf) {
                Ok((n, addr)) => {
                    let endpoint = addr.to_string().into_bytes();
                    if let Some(mapped) = parse_stun_mapped(&buf[..n]) {
                        self.stun_results
                            .push((endpoint, mapped.to_string().into_bytes()));
                        continue;
                    }
                    out.push(Inbound {
                        from: None,
                        addr: endpoint.clone(),
                        reply: endpoint,
                        data: buf[..n].to_vec(),
                    })
                }
                Err(ref e) if e.kind() == io::ErrorKind::WouldBlock => break,
                // Windows reports ICMP port-unreachable as ConnectionReset on
                // the next receive; that must not stop the drain.
                Err(ref e) if e.kind() == io::ErrorKind::ConnectionReset => continue,
                Err(_) => break,
            }
        }
        let now = Instant::now();
        for (tag, (socket, _, last)) in self.spray.iter_mut() {
            while let Ok((n, addr)) = socket.recv_from(&mut buf) {
                *last = now;
                let endpoint = tagged(&addr.to_string(), *tag);
                out.push(Inbound {
                    from: None,
                    addr: endpoint.clone(),
                    reply: endpoint,
                    data: buf[..n].to_vec(),
                });
            }
        }
        self.spray
            .retain(|_, (_, _, last)| now.duration_since(*last) < SPRAY_IDLE);
        out
    }

    fn stun(&mut self, server: &str) {
        // IPv4 only: the fast-path socket is bound to 0.0.0.0.
        let Some(address) = server
            .to_socket_addrs()
            .ok()
            .and_then(|mut addrs| addrs.find(|a| a.is_ipv4()))
        else {
            return;
        };
        let nanos = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_nanos())
            .unwrap_or(0);
        let mut transaction = [0u8; 12];
        transaction.copy_from_slice(&nanos.to_be_bytes()[4..16]);
        let _ = self.socket.send_to(&stun_request(transaction), address);
    }

    fn take_stun_results(&mut self) -> Vec<(Endpoint, Endpoint)> {
        std::mem::take(&mut self.stun_results)
    }

    fn spray(&mut self, to: &[u8], count: usize, payload: &[u8]) -> usize {
        let Some(target) = std::str::from_utf8(to)
            .ok()
            .and_then(|t| t.parse::<SocketAddr>().ok())
        else {
            return 0;
        };
        let bind = if target.is_ipv6() { "[::]:0" } else { "0.0.0.0:0" };
        let mut open = self.spray.values().filter(|(_, t, _)| *t == target).count();
        while open < count && self.spray.len() < MAX_SPRAY_SOCKETS {
            let Ok(socket) = UdpSocket::bind(bind) else {
                break;
            };
            if socket.set_nonblocking(true).is_err() {
                break;
            }
            let tag = self.next_tag;
            self.next_tag = self.next_tag.wrapping_add(1).max(1);
            self.spray.insert(tag, (socket, target, Instant::now()));
            open += 1;
        }
        let now = Instant::now();
        for (socket, t, last) in self.spray.values_mut() {
            if *t == target {
                let _ = socket.send_to(payload, target);
                *last = now;
            }
        }
        open
    }
}

// ---------------------------------------------------------------------------
// Real TCP transport (length-prefixed frames, on-demand dialing)
// ---------------------------------------------------------------------------

/// A real TCP mesh transport.
///
/// TCP gives the agent reliable, ordered delivery of control messages (vehicle
/// spawns, edits, deletes) while the netcode engine still decides *which* peers
/// receive them and at what cadence. Positions can be coalesced into the latest
/// [`crate::protocol::Body::Update`] payload so reliable delivery does not turn
/// into a backlog.
///
/// Each frame is `[u32 little-endian length][payload]`.
pub struct TcpTransport {
    listener: TcpListener,
    id: PeerId,
    endpoint: Endpoint,
    conns: HashMap<Endpoint, TcpConn>,
    /// Peer -> connection key learned from received traffic. Replies to a peer
    /// that dialled us travel back over the accepted socket.
    peer_conns: HashMap<PeerId, Endpoint>,
    failed_until: HashMap<Endpoint, Instant>,
    accept_counter: u64,
    public_inbound: bool,
}

struct TcpConn {
    stream: TcpStream,
    read_buf: Vec<u8>,
    /// Frames are appended here and flushed opportunistically; never block the
    /// engine tick on a slow peer.
    write_buf: Vec<u8>,
}

/// A connection that cannot drain this much pending data is considered dead.
const MAX_TCP_WRITE_BUFFER: usize = 16 * 1024 * 1024;

impl TcpTransport {
    pub fn bind(addr: &str, id: PeerId) -> io::Result<Self> {
        let listener = TcpListener::bind(addr)?;
        listener.set_nonblocking(true)?;
        let endpoint = listener.local_addr()?.to_string().into_bytes();
        Ok(Self {
            listener,
            id,
            endpoint,
            conns: HashMap::new(),
            peer_conns: HashMap::new(),
            failed_until: HashMap::new(),
            accept_counter: 0,
            public_inbound: false,
        })
    }

    pub fn bind_auto(id: PeerId) -> io::Result<Self> {
        Self::bind("0.0.0.0:0", id)
    }

    /// Override the address advertised to other peers (e.g. your LAN/public IP).
    pub fn set_public_endpoint(&mut self, endpoint: impl Into<Endpoint>) {
        self.endpoint = endpoint.into();
    }

    pub fn local_addr(&self) -> io::Result<SocketAddr> {
        self.listener.local_addr()
    }

    fn dial(&mut self, addr: &[u8]) -> Result<(), TransportError> {
        if self.conns.contains_key(addr) {
            return Ok(());
        }
        if let Some(until) = self.failed_until.get(addr) {
            if Instant::now() < *until {
                return Err(TransportError::NotConnected);
            }
            self.failed_until.remove(addr);
        }
        let text = std::str::from_utf8(addr).map_err(|e| TransportError::Io(e.to_string()))?;
        let sockaddr: SocketAddr = match text.parse() {
            Ok(addr) => addr,
            Err(_) => text
                .to_socket_addrs()
                .map_err(|e| TransportError::Io(format!("invalid TCP endpoint '{}': {}", text, e)))?
                .next()
                .ok_or_else(|| {
                    TransportError::Io(format!("endpoint '{}' resolved to nothing", text))
                })?,
        };
        // Keep this short: dialling happens from the netcode tick, so an
        // unreachable NATed peer must not stall the game bridge for long.
        let stream = match TcpStream::connect_timeout(&sockaddr, Duration::from_millis(150)) {
            Ok(stream) => stream,
            Err(e) => {
                // Don't let an unreachable peer stall the tick loop every frame.
                self.failed_until
                    .insert(addr.to_vec(), Instant::now() + Duration::from_secs(10));
                return Err(TransportError::Io(e.to_string()));
            }
        };
        stream.set_nodelay(true).ok();
        stream
            .set_nonblocking(true)
            .map_err(|e| TransportError::Io(e.to_string()))?;
        self.conns.insert(
            addr.to_vec(),
            TcpConn {
                stream,
                read_buf: Vec::new(),
                write_buf: Vec::new(),
            },
        );
        Ok(())
    }
}

/// Try to drain a connection's write buffer without blocking.
///
/// `WouldBlock` is not an error: unsent bytes stay buffered and the next tick
/// tries again. Any other error means the socket is unusable.
fn flush_conn(conn: &mut TcpConn) -> io::Result<()> {
    let mut sent = 0usize;
    while sent < conn.write_buf.len() {
        match conn.stream.write(&conn.write_buf[sent..]) {
            Ok(0) => {
                return Err(io::Error::new(
                    io::ErrorKind::WriteZero,
                    "tcp write returned 0",
                ))
            }
            Ok(n) => sent += n,
            Err(ref e) if e.kind() == io::ErrorKind::WouldBlock => break,
            Err(ref e) if e.kind() == io::ErrorKind::Interrupted => continue,
            Err(e) => return Err(e),
        }
    }
    if sent > 0 {
        conn.write_buf.drain(..sent);
    }
    Ok(())
}

impl Transport for TcpTransport {
    fn set_advertised_endpoint(&mut self, endpoint: Endpoint) {
        if !endpoint.is_empty() {
            self.endpoint = endpoint;
        }
    }

    fn local_id(&self) -> PeerId {
        self.id
    }

    fn local_endpoint(&self) -> Endpoint {
        self.endpoint.clone()
    }

    fn send(&mut self, to: Option<PeerId>, addr: &[u8], data: &[u8]) -> Result<(), TransportError> {
        // Prefer a live connection learned from inbound traffic. This is the
        // NAT path: the peer's advertised endpoint may be a private address but
        // the accepted socket is reachable.
        let learned = to
            .and_then(|id| self.peer_conns.get(&id))
            .filter(|key| self.conns.contains_key(*key))
            .cloned();
        let key = match learned {
            Some(key) => key,
            None => {
                if addr.is_empty() {
                    return Err(TransportError::NotConnected);
                }
                self.dial(addr)?;
                addr.to_vec()
            }
        };
        let conn = self
            .conns
            .get_mut(&key)
            .ok_or(TransportError::NotConnected)?;
        if conn.write_buf.len() + data.len() + 4 > MAX_TCP_WRITE_BUFFER {
            // The peer has stopped reading; drop the connection rather than
            // growing memory without bound. Reliable app state is re-sent via
            // snapshots when the peer reconnects.
            self.conns.remove(&key);
            if let Some(id) = to {
                if self.peer_conns.get(&id) == Some(&key) {
                    self.peer_conns.remove(&id);
                }
            }
            return Err(TransportError::NotConnected);
        }
        let mut frame = Vec::with_capacity(4 + data.len());
        frame.extend_from_slice(&(data.len() as u32).to_le_bytes());
        frame.extend_from_slice(data);
        conn.write_buf.extend_from_slice(&frame);
        match flush_conn(conn) {
            Ok(()) => Ok(()),
            Err(e) => {
                // The socket is unusable; drop it so the next attempt redials.
                self.conns.remove(&key);
                if let Some(id) = to {
                    if self.peer_conns.get(&id) == Some(&key) {
                        self.peer_conns.remove(&id);
                    }
                }
                Err(TransportError::Io(e.to_string()))
            }
        }
    }

    fn learn(&mut self, peer: PeerId, reply: &[u8]) {
        if reply.is_empty() || !self.conns.contains_key(reply) {
            return;
        }
        self.peer_conns.insert(peer, reply.to_vec());
    }

    fn poll(&mut self) -> Vec<Inbound> {
        // Accept new inbound connections.
        loop {
            match self.listener.accept() {
                Ok((stream, peer)) => {
                    if is_public_ip(peer.ip()) {
                        self.public_inbound = true;
                    }
                    stream.set_nodelay(true).ok();
                    if stream.set_nonblocking(true).is_err() {
                        continue;
                    }
                    self.accept_counter = self.accept_counter.wrapping_add(1);
                    let key = format!("in:{}:{}", peer, self.accept_counter).into_bytes();
                    self.conns.insert(
                        key,
                        TcpConn {
                            stream,
                            read_buf: Vec::new(),
                            write_buf: Vec::new(),
                        },
                    );
                }
                Err(ref e) if e.kind() == io::ErrorKind::WouldBlock => break,
                Err(_) => break,
            }
        }

        let mut out = Vec::new();
        let mut closed: Vec<Endpoint> = Vec::new();
        let mut chunk = [0u8; 8192];

        for (key, conn) in self.conns.iter_mut() {
            if flush_conn(conn).is_err() {
                closed.push(key.clone());
                continue;
            }
            loop {
                match conn.stream.read(&mut chunk) {
                    Ok(0) => {
                        closed.push(key.clone());
                        break;
                    }
                    Ok(n) => conn.read_buf.extend_from_slice(&chunk[..n]),
                    Err(ref e) if e.kind() == io::ErrorKind::WouldBlock => break,
                    Err(_) => {
                        closed.push(key.clone());
                        break;
                    }
                }
            }

            loop {
                if conn.read_buf.len() < 4 {
                    break;
                }
                let len = u32::from_le_bytes([
                    conn.read_buf[0],
                    conn.read_buf[1],
                    conn.read_buf[2],
                    conn.read_buf[3],
                ]) as usize;
                if len > 32 * 1024 * 1024 {
                    closed.push(key.clone());
                    break;
                }
                if conn.read_buf.len() < 4 + len {
                    break;
                }
                let data = conn.read_buf[4..4 + len].to_vec();
                // `Inbound.addr` is intentionally empty: an accepted TCP socket's
                // remote address is an ephemeral port, not the peer's advertised
                // listener endpoint. `reply` is the connection key, which the
                // engine feeds back through `learn`, and the engine keeps the
                // advertised endpoint from Hello for gossip.
                out.push(Inbound {
                    from: None,
                    addr: Vec::new(),
                    reply: key.clone(),
                    data,
                });
                conn.read_buf.drain(..4 + len);
            }
        }

        for key in closed {
            self.conns.remove(&key);
            self.peer_conns.retain(|_, conn_key| conn_key != &key);
        }
        out
    }

    fn public_inbound_seen(&self) -> bool {
        self.public_inbound
    }
}

/// A globally routable address: not loopback, LAN, link-local, CGNAT or
/// documentation space. A connection from one proves our port is open.
pub fn is_public_ip(ip: std::net::IpAddr) -> bool {
    match ip {
        std::net::IpAddr::V4(v4) => {
            let o = v4.octets();
            !(v4.is_private()
                || v4.is_loopback()
                || v4.is_link_local()
                || v4.is_unspecified()
                || v4.is_broadcast()
                || v4.is_documentation()
                || (o[0] == 100 && (o[1] & 0xc0) == 64))
        }
        std::net::IpAddr::V6(v6) => {
            if let Some(v4) = v6.to_ipv4_mapped() {
                return is_public_ip(std::net::IpAddr::V4(v4));
            }
            let seg = v6.segments();
            !(v6.is_loopback()
                || v6.is_unspecified()
                || (seg[0] & 0xfe00) == 0xfc00
                || (seg[0] & 0xffc0) == 0xfe80)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn nat_peer_is_reachable_only_after_it_dials_out() {
        let net = InMemoryNetwork::new();
        let open = PeerId::from_u64(1);
        let natted = PeerId::from_u64(2);
        let mut to = net.attach(open, 7, b"open".to_vec());
        let mut tn = net.attach_nat(natted, 7, b"nat".to_vec());
        assert!(to.send(Some(natted), b"nat", b"hello").is_err());
        tn.send(Some(open), b"open", b"dial").unwrap();
        to.send(Some(natted), b"nat", b"reply").unwrap();
        assert_eq!(tn.poll().len(), 1);
    }

    #[test]
    fn udp_spray_sockets_send_and_answer_through_their_own_socket() {
        let mut hard = UdpTransport::bind("127.0.0.1:0", PeerId::from_u64(1)).unwrap();
        let mut easy = UdpTransport::bind("127.0.0.1:0", PeerId::from_u64(2)).unwrap();
        let easy_addr = easy.local_addr().unwrap().to_string();
        assert_eq!(hard.spray(easy_addr.as_bytes(), 8, b"punch"), 8);
        // Spraying again reuses the open sockets.
        assert_eq!(hard.spray(easy_addr.as_bytes(), 8, b"punch"), 8);
        std::thread::sleep(Duration::from_millis(50));
        let got = easy.poll();
        assert_eq!(got.len(), 16);
        let sources: HashSet<Endpoint> = got.iter().map(|p| p.addr.clone()).collect();
        assert_eq!(sources.len(), 8, "eight distinct source ports");
        // Answer one spray socket: the reply is reported with its tag, and
        // sending to that tagged address leaves through the same socket.
        let one = got[0].reply.clone();
        easy.send(None, &one, b"ack").unwrap();
        std::thread::sleep(Duration::from_millis(50));
        let replies = hard.poll();
        assert_eq!(replies.len(), 1);
        let (remote, tag) = split_tag(&replies[0].addr);
        assert_eq!(remote, easy_addr.as_bytes());
        assert!(tag.is_some());
        hard.send(None, &replies[0].reply, b"again").unwrap();
        std::thread::sleep(Duration::from_millis(50));
        let again = easy.poll();
        assert_eq!(again.len(), 1);
        assert_eq!(again[0].addr, one, "same spray socket");
    }

    #[test]
    fn split_tag_parses_spray_addresses() {
        assert_eq!(split_tag(b"1.2.3.4:5#7"), (&b"1.2.3.4:5"[..], Some(7)));
        assert_eq!(split_tag(b"1.2.3.4:5"), (&b"1.2.3.4:5"[..], None));
        assert_eq!(split_tag(b"A-udp"), (&b"A-udp"[..], None));
    }

    #[test]
    fn public_ip_classification() {
        let public = |s: &str| is_public_ip(s.parse().unwrap());
        assert!(public("81.99.245.203"));
        assert!(public("2a00:1450::1"));
        for private in [
            "127.0.0.1", "10.1.2.3", "172.16.0.1", "192.168.0.15", "169.254.1.1",
            "100.64.0.1", "0.0.0.0", "::1", "fd00::1", "fe80::1", "::ffff:192.168.0.1",
        ] {
            assert!(!public(private), "{private} is not public");
        }
    }

    #[test]
    fn in_memory_routing_by_id_and_address() {
        let net = InMemoryNetwork::new();
        let a = PeerId::from_u64(1);
        let b = PeerId::from_u64(2);
        let mut ta = net.attach(a, 7, b"A".to_vec());
        let mut tb = net.attach(b, 7, b"B".to_vec());

        ta.send(Some(b), b"", b"by-id").unwrap();
        ta.send(None, b"B", b"by-addr").unwrap();

        let inbox = tb.poll();
        assert_eq!(inbox.len(), 2);
        assert_eq!(inbox[0].from, Some(a));
        assert_eq!(inbox[0].data, b"by-id");
        assert_eq!(inbox[1].data, b"by-addr");
        assert!(ta.poll().is_empty());
    }

    #[test]
    fn sending_to_unknown_peer_fails() {
        let net = InMemoryNetwork::new();
        let mut ta = net.attach(PeerId::from_u64(1), 1, b"A".to_vec());
        assert_eq!(
            ta.send(Some(PeerId::from_u64(9)), b"", b"x"),
            Err(TransportError::NotConnected)
        );
    }

    #[test]
    fn detached_peer_stops_receiving() {
        let net = InMemoryNetwork::new();
        let a = PeerId::from_u64(1);
        let b = PeerId::from_u64(2);
        let mut ta = net.attach(a, 1, b"A".to_vec());
        let _tb = net.attach(b, 1, b"B".to_vec());
        net.detach(b);
        assert_eq!(
            ta.send(Some(b), b"B", b"x"),
            Err(TransportError::NotConnected)
        );
    }
}
