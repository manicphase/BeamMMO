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
}

// ---------------------------------------------------------------------------
// In-memory network (used by tests and the swarm demo)
// ---------------------------------------------------------------------------

#[derive(Default)]
struct NetState {
    peers: HashMap<PeerId, PeerEntry>,
    addr_index: HashMap<Endpoint, PeerId>,
}

struct PeerEntry {
    endpoint: Endpoint,
    session: u64,
    inbox: VecDeque<Inbound>,
    /// When set, this peer can only send to these endpoints. Used to simulate a
    /// peer behind NAT that can only reach its bootstrap seed.
    allowed: Option<HashSet<Endpoint>>,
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

    /// Remove a peer (simulates a disconnect).
    pub fn detach(&self, id: PeerId) {
        let mut state = self.state.lock().unwrap();
        if let Some(entry) = state.peers.remove(&id) {
            if state.addr_index.get(&entry.endpoint) == Some(&id) {
                state.addr_index.remove(&entry.endpoint);
            }
        }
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
        let target = std::str::from_utf8(addr).map_err(|e| TransportError::Io(e.to_string()))?;
        self.socket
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
                    out.push(Inbound {
                        from: None,
                        addr: endpoint.clone(),
                        reply: endpoint,
                        data: buf[..n].to_vec(),
                    })
                }
                Err(ref e) if e.kind() == io::ErrorKind::WouldBlock => break,
                Err(_) => break,
            }
        }
        out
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
}

#[cfg(test)]
mod tests {
    use super::*;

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
