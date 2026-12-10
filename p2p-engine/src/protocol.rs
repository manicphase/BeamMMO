use std::fmt;

use crate::identity::PeerId;
use crate::interest::Radii;
use crate::math::Vec3;
use crate::transport::Endpoint;

pub const MAGIC: [u8; 4] = *b"BMP2";
/// Bumped when the wire format changes. Version 4 advertises separate upload and
/// download radii on [`PeerDescriptor`] (version 3 added the UDP endpoint and
/// hole-punching bodies). Version 6 added `Connect`, the descriptor's
/// `relay` flag and the reliable UDP channel (`Rel`/`RelAck`).
pub const VERSION: u16 = 6;

const MAX_ENDPOINT_LEN: usize = 1024;
/// Largest payload of one [`Body::Rel`] fragment.
pub const MAX_REL_CHUNK: usize = 4096;
const MAX_TOKEN_LEN: usize = 256;
const MAX_PEERS: usize = 512;
const MAX_PAYLOAD: usize = 32 * 1024 * 1024;
/// A relayed frame is an already-encoded [`Envelope`]; keep it within a sane
/// bound so a malicious peer cannot make us buffer arbitrary amounts.
pub const MAX_RELAY_FRAME: usize = 8 * 1024 * 1024;

/// A peer as described over the wire. This is what gossip and bootstrap spread
/// around so that peers can find and classify each other.
#[derive(Clone, Debug, PartialEq)]
pub struct PeerDescriptor {
    pub id: PeerId,
    /// Opaque transport address. For UDP this is `"ip:port"` bytes; for the
    /// in-memory bus it is any unique tag.
    pub endpoint: Endpoint,
    /// Address of this peer's P2P UDP socket, as observed by a rendezvous peer.
    /// Empty when the peer has no UDP fast path. Peers use it to hole-punch
    /// direct position traffic.
    pub udp_endpoint: Endpoint,
    pub position: Vec3,
    /// What this peer is willing to send to us, by distance.
    pub upload_radii: Radii,
    /// What this peer wants to receive from us, by distance.
    pub download_radii: Radii,
    /// Reachable only through a relay hub; its endpoints are intentionally empty.
    pub relay_only: bool,
    /// Reachable from the internet and willing to forward `Relay` frames for
    /// peers that cannot reach each other directly.
    pub relay: bool,
    /// Our UDP NAT is symmetric (a new public port per destination), so plain
    /// hole punching cannot reach us; peers use birthday punching instead.
    pub udp_hard: bool,
    /// Last sequence number this peer announced.
    pub seq: u64,
    /// Sender-local timestamp, informational only.
    pub updated_ms: u64,
}

impl PeerDescriptor {
    pub fn new(
        id: PeerId,
        endpoint: Endpoint,
        position: Vec3,
        upload_radii: Radii,
        download_radii: Radii,
    ) -> Self {
        Self {
            id,
            endpoint,
            udp_endpoint: Vec::new(),
            position,
            upload_radii,
            download_radii,
            relay_only: false,
            relay: false,
            udp_hard: false,
            seq: 0,
            updated_ms: 0,
        }
    }

    pub fn with_udp_endpoint(mut self, endpoint: impl Into<Endpoint>) -> Self {
        self.udp_endpoint = endpoint.into();
        self
    }
}

/// The body of a protocol message.
///
/// Every [`Envelope`] also carries the sender's position and session, so even a
/// ping or a gossip message tells the receiver where its owner is.
#[derive(Clone, Debug, PartialEq)]
pub enum Body {
    Hello {
        descriptor: PeerDescriptor,
        nonce: u64,
        /// Plain bearer token for private/relay-only peers. Empty for normal peers.
        token: String,
    },
    HelloAck {
        descriptor: PeerDescriptor,
        nonce: u64,
        accepted: bool,
    },
    /// Position/interest update, optionally carrying the latest game snapshot.
    Update {
        descriptor: PeerDescriptor,
        payload: Option<Vec<u8>>,
    },
    /// A list of peers the sender knows about.
    Gossip {
        peers: Vec<PeerDescriptor>,
    },
    GossipRequest,
    /// Ask a bootstrap/seed peer for peers in the same session.
    BootstrapRequest,
    BootstrapResponse {
        peers: Vec<PeerDescriptor>,
    },
    Ping {
        nonce: u64,
    },
    Pong {
        nonce: u64,
    },
    Bye {
        reason: u8,
    },
    /// An application-level message. The engine routes it to interested peers
    /// but does not interpret it. BeamMP packets live here.
    ///
    /// `reliable` is a delivery hint mirrored from the sender: state-changing
    /// messages (spawns, deletes, chat) are reliable and must never be discarded
    /// as a stale duplicate, while per-tick controller state is lossy.
    App {
        payload: Vec<u8>,
        reliable: bool,
    },
    /// Ask a relay-capable peer (normally the bootstrap seed) to forward `frame`
    /// to `to`.
    ///
    /// `frame` is a complete encoded [`Envelope`] whose sender is the original
    /// origin peer. This lets two peers behind NAT talk even though neither can
    /// accept an inbound connection: both dial the seed, and the seed forwards
    /// the already-encoded frames. Relayed frames are never relayed twice.
    Relay {
        to: PeerId,
        frame: Vec<u8>,
    },
    /// Ask a peer to report the address it observed this UDP packet coming from.
    /// Periodic probes let the rendezvous seed learn public UDP endpoints and
    /// gossip them so peers can punch directly.
    UdpProbe {
        nonce: u64,
    },
    UdpProbeReply {
        nonce: u64,
        observed: Endpoint,
    },
    /// Open (or refresh) a direct UDP path to a peer.
    Punch {
        nonce: u64,
    },
    PunchAck {
        nonce: u64,
    },
    /// Location announcement routed toward the peers whose quadtree keys are
    /// closest to the announcer's location. The terminal peers add `origin` as
    /// a candidate and bootstrap directly to it.
    Locate {
        origin: PeerDescriptor,
        key: u64,
        ttl: u8,
    },
    /// Kademlia lookup for peers close to `target`.
    FindNode {
        target: u64,
    },
    /// Closest contacts known by the responder, with their location keys.
    FindNodeResponse {
        target: u64,
        peers: Vec<(u64, PeerDescriptor)>,
    },
    /// Connection reversal: `requester` could not dial `target` (normally
    /// because `target` is behind NAT and cannot accept TCP), so it asks the
    /// peer that introduced `target` to pass this on. `target` then dials
    /// `requester`, whose port is open, and the pair connects over that
    /// outbound socket. Forwarded at most `ttl` hops.
    Connect {
        target: PeerId,
        requester: PeerDescriptor,
        ttl: u8,
    },
    /// One fragment of a message on the reliable UDP channel. `seq` numbers
    /// fragments within channel `epoch`; a message is `count` consecutive
    /// fragments, `index` 0..count. Delivered in order, acknowledged by
    /// [`Body::RelAck`], retransmitted until then.
    Rel {
        epoch: u64,
        seq: u64,
        index: u16,
        count: u16,
        data: Vec<u8>,
    },
    /// Acknowledges every fragment below `next` in `epoch`, plus fragment
    /// `next + 1 + i` for each set bit `i` of `bits`.
    RelAck { epoch: u64, next: u64, bits: u64 },
}

/// The unit of transport. Every message carries its owner's positional data.
#[derive(Clone, Debug, PartialEq)]
pub struct Envelope {
    pub session: u64,
    pub sender: PeerId,
    pub position: Vec3,
    pub seq: u64,
    pub sent_ms: u64,
    pub body: Body,
}

impl Envelope {
    pub fn new(
        session: u64,
        sender: PeerId,
        position: Vec3,
        seq: u64,
        sent_ms: u64,
        body: Body,
    ) -> Self {
        Self {
            session,
            sender,
            position,
            seq,
            sent_ms,
            body,
        }
    }

    pub fn encode(&self) -> Vec<u8> {
        let mut w = Writer::new();
        w.fixed(&MAGIC);
        w.u16(VERSION);
        w.u64(self.session);
        w.fixed(self.sender.as_bytes());
        w.vec3(self.position);
        w.u64(self.seq);
        w.u64(self.sent_ms);
        encode_body(&mut w, &self.body);
        w.buf
    }

    pub fn decode(bytes: &[u8]) -> Result<Envelope, DecodeError> {
        let mut r = Reader::new(bytes);
        let magic = r.take(4)?;
        if magic != MAGIC {
            return Err(DecodeError("bad magic".into()));
        }
        let version = r.u16()?;
        if version != VERSION {
            return Err(DecodeError(format!("unsupported version {version}")));
        }
        let session = r.u64()?;
        let sender = r.peer_id()?;
        let position = r.vec3()?;
        let seq = r.u64()?;
        let sent_ms = r.u64()?;
        let body = decode_body(&mut r)?;
        Ok(Envelope {
            session,
            sender,
            position,
            seq,
            sent_ms,
            body,
        })
    }
}

fn encode_body(w: &mut Writer, body: &Body) {
    match body {
        Body::Hello {
            descriptor,
            nonce,
            token,
        } => {
            w.u8(1);
            encode_descriptor(w, descriptor);
            w.u64(*nonce);
            w.bytes(token.as_bytes());
        }
        Body::HelloAck {
            descriptor,
            nonce,
            accepted,
        } => {
            w.u8(2);
            encode_descriptor(w, descriptor);
            w.u64(*nonce);
            w.u8(u8::from(*accepted));
        }
        Body::Update {
            descriptor,
            payload,
        } => {
            w.u8(3);
            encode_descriptor(w, descriptor);
            match payload {
                Some(bytes) => {
                    w.u8(1);
                    w.bytes(bytes);
                }
                None => w.u8(0),
            }
        }
        Body::Gossip { peers } => {
            w.u8(4);
            encode_descriptors(w, peers);
        }
        Body::GossipRequest => w.u8(5),
        Body::BootstrapRequest => w.u8(6),
        Body::BootstrapResponse { peers } => {
            w.u8(7);
            encode_descriptors(w, peers);
        }
        Body::Ping { nonce } => {
            w.u8(8);
            w.u64(*nonce);
        }
        Body::Pong { nonce } => {
            w.u8(9);
            w.u64(*nonce);
        }
        Body::Bye { reason } => {
            w.u8(10);
            w.u8(*reason);
        }
        Body::App { payload, reliable } => {
            w.u8(11);
            w.u8(u8::from(*reliable));
            w.bytes(payload);
        }
        Body::Relay { to, frame } => {
            w.u8(12);
            w.fixed(to.as_bytes());
            let n = frame.len().min(MAX_RELAY_FRAME);
            w.u32(n as u32);
            w.fixed(&frame[..n]);
        }
        Body::Locate { origin, key, ttl } => {
            w.u8(17);
            encode_descriptor(w, origin);
            w.u64(*key);
            w.u8(*ttl);
        }
        Body::FindNode { target } => {
            w.u8(18);
            w.u64(*target);
        }
        Body::FindNodeResponse { target, peers } => {
            w.u8(19);
            w.u64(*target);
            w.u16(peers.len().min(32) as u16);
            for (key, descriptor) in peers.iter().take(32) {
                w.u64(*key);
                encode_descriptor(w, descriptor);
            }
        }
        Body::Connect {
            target,
            requester,
            ttl,
        } => {
            w.u8(20);
            w.fixed(target.as_bytes());
            encode_descriptor(w, requester);
            w.u8(*ttl);
        }
        Body::Rel {
            epoch,
            seq,
            index,
            count,
            data,
        } => {
            w.u8(21);
            w.u64(*epoch);
            w.u64(*seq);
            w.u16(*index);
            w.u16(*count);
            w.bytes(data);
        }
        Body::RelAck { epoch, next, bits } => {
            w.u8(22);
            w.u64(*epoch);
            w.u64(*next);
            w.u64(*bits);
        }
        Body::UdpProbe { nonce } => {
            w.u8(13);
            w.u64(*nonce);
        }
        Body::UdpProbeReply { nonce, observed } => {
            w.u8(14);
            w.u64(*nonce);
            w.bytes(observed);
        }
        Body::Punch { nonce } => {
            w.u8(15);
            w.u64(*nonce);
        }
        Body::PunchAck { nonce } => {
            w.u8(16);
            w.u64(*nonce);
        }
    }
}

fn decode_body(r: &mut Reader<'_>) -> Result<Body, DecodeError> {
    match r.u8()? {
        1 => {
            let descriptor = decode_descriptor(r)?;
            let nonce = r.u64()?;
            let token = String::from_utf8(r.bytes_limited(MAX_TOKEN_LEN)?)
                .map_err(|_| DecodeError("hello token is not UTF-8".into()))?;
            Ok(Body::Hello {
                descriptor,
                nonce,
                token,
            })
        }
        2 => {
            let descriptor = decode_descriptor(r)?;
            let nonce = r.u64()?;
            let accepted = r.u8()? != 0;
            Ok(Body::HelloAck {
                descriptor,
                nonce,
                accepted,
            })
        }
        3 => {
            let descriptor = decode_descriptor(r)?;
            let has_payload = r.u8()? != 0;
            let payload = if has_payload { Some(r.bytes()?) } else { None };
            Ok(Body::Update {
                descriptor,
                payload,
            })
        }
        4 => Ok(Body::Gossip {
            peers: decode_descriptors(r)?,
        }),
        5 => Ok(Body::GossipRequest),
        6 => Ok(Body::BootstrapRequest),
        7 => Ok(Body::BootstrapResponse {
            peers: decode_descriptors(r)?,
        }),
        8 => Ok(Body::Ping { nonce: r.u64()? }),
        9 => Ok(Body::Pong { nonce: r.u64()? }),
        10 => Ok(Body::Bye { reason: r.u8()? }),
        11 => Ok(Body::App {
            reliable: r.u8()? != 0,
            payload: r.bytes()?,
        }),
        12 => {
            let to = r.peer_id()?;
            let n = r.u32()? as usize;
            if n > MAX_RELAY_FRAME {
                return Err(DecodeError(format!("relay frame too long: {n}")));
            }
            let frame = r.take(n)?.to_vec();
            Ok(Body::Relay { to, frame })
        }
        13 => Ok(Body::UdpProbe { nonce: r.u64()? }),
        14 => Ok(Body::UdpProbeReply {
            nonce: r.u64()?,
            observed: r.bytes_limited(MAX_ENDPOINT_LEN)?,
        }),
        15 => Ok(Body::Punch { nonce: r.u64()? }),
        16 => Ok(Body::PunchAck { nonce: r.u64()? }),
        17 => Ok(Body::Locate {
            origin: decode_descriptor(r)?,
            key: r.u64()?,
            ttl: r.u8()?,
        }),
        18 => Ok(Body::FindNode { target: r.u64()? }),
        19 => {
            let target = r.u64()?;
            let count = r.u16()? as usize;
            if count > 32 {
                return Err(DecodeError("too many FindNode peers".into()));
            }
            let mut peers = Vec::with_capacity(count);
            for _ in 0..count {
                peers.push((r.u64()?, decode_descriptor(r)?));
            }
            Ok(Body::FindNodeResponse { target, peers })
        }
        20 => Ok(Body::Connect {
            target: r.peer_id()?,
            requester: decode_descriptor(r)?,
            ttl: r.u8()?,
        }),
        21 => Ok(Body::Rel {
            epoch: r.u64()?,
            seq: r.u64()?,
            index: r.u16()?,
            count: r.u16()?,
            data: r.bytes_limited(MAX_REL_CHUNK)?,
        }),
        22 => Ok(Body::RelAck {
            epoch: r.u64()?,
            next: r.u64()?,
            bits: r.u64()?,
        }),
        tag => Err(DecodeError(format!("unknown body tag {tag}"))),
    }
}

fn encode_descriptor(w: &mut Writer, d: &PeerDescriptor) {
    w.fixed(d.id.as_bytes());
    w.bytes(&d.endpoint);
    w.bytes(&d.udp_endpoint);
    w.vec3(d.position);
    w.f32(d.upload_radii.realtime);
    w.f32(d.upload_radii.lowfreq);
    w.f32(d.upload_radii.gossip);
    w.f32(d.download_radii.realtime);
    w.f32(d.download_radii.lowfreq);
    w.f32(d.download_radii.gossip);
    w.u8(u8::from(d.relay_only) | (u8::from(d.relay) << 1) | (u8::from(d.udp_hard) << 2));
    w.u64(d.seq);
    w.u64(d.updated_ms);
}

fn decode_descriptor(r: &mut Reader<'_>) -> Result<PeerDescriptor, DecodeError> {
    let id = r.peer_id()?;
    let endpoint = r.bytes_limited(MAX_ENDPOINT_LEN)?;
    let udp_endpoint = r.bytes_limited(MAX_ENDPOINT_LEN)?;
    let position = r.vec3()?;
    let upload_radii = Radii::new(r.f32()?, r.f32()?, r.f32()?);
    let download_radii = Radii::new(r.f32()?, r.f32()?, r.f32()?);
    let flags = r.u8()?;
    let relay_only = flags & 1 != 0;
    let relay = flags & 2 != 0;
    let udp_hard = flags & 4 != 0;
    let seq = r.u64()?;
    let updated_ms = r.u64()?;
    Ok(PeerDescriptor {
        id,
        endpoint,
        udp_endpoint,
        position,
        upload_radii,
        download_radii,
        relay_only,
        relay,
        udp_hard,
        seq,
        updated_ms,
    })
}

fn encode_descriptors(w: &mut Writer, peers: &[PeerDescriptor]) {
    let n = peers.len().min(MAX_PEERS);
    w.u32(n as u32);
    for d in &peers[..n] {
        encode_descriptor(w, d);
    }
}

fn decode_descriptors(r: &mut Reader<'_>) -> Result<Vec<PeerDescriptor>, DecodeError> {
    let n = r.u32()? as usize;
    if n > MAX_PEERS {
        return Err(DecodeError(format!("too many peers: {n}")));
    }
    let mut out = Vec::with_capacity(n);
    for _ in 0..n {
        out.push(decode_descriptor(r)?);
    }
    Ok(out)
}

// ---------------------------------------------------------------------------
// Binary helpers
// ---------------------------------------------------------------------------

struct Writer {
    buf: Vec<u8>,
}

impl Writer {
    fn new() -> Self {
        Self {
            buf: Vec::with_capacity(128),
        }
    }
    fn u8(&mut self, v: u8) {
        self.buf.push(v);
    }
    fn u16(&mut self, v: u16) {
        self.buf.extend_from_slice(&v.to_le_bytes());
    }
    fn u32(&mut self, v: u32) {
        self.buf.extend_from_slice(&v.to_le_bytes());
    }
    fn u64(&mut self, v: u64) {
        self.buf.extend_from_slice(&v.to_le_bytes());
    }
    fn f32(&mut self, v: f32) {
        self.buf.extend_from_slice(&v.to_le_bytes());
    }
    fn fixed(&mut self, bytes: &[u8]) {
        self.buf.extend_from_slice(bytes);
    }
    fn bytes(&mut self, bytes: &[u8]) {
        // Callers are trusted; still avoid emitting an undecodable frame.
        let n = bytes.len().min(u32::MAX as usize);
        self.u32(n as u32);
        self.buf.extend_from_slice(&bytes[..n]);
    }
    fn vec3(&mut self, v: Vec3) {
        self.f32(v.x);
        self.f32(v.y);
        self.f32(v.z);
    }
}

struct Reader<'a> {
    buf: &'a [u8],
    pos: usize,
}

impl<'a> Reader<'a> {
    fn new(buf: &'a [u8]) -> Self {
        Self { buf, pos: 0 }
    }
    fn take(&mut self, n: usize) -> Result<&'a [u8], DecodeError> {
        let end = self
            .pos
            .checked_add(n)
            .ok_or_else(|| DecodeError("length overflow".into()))?;
        if end > self.buf.len() {
            return Err(DecodeError("unexpected end of packet".into()));
        }
        let slice = &self.buf[self.pos..end];
        self.pos = end;
        Ok(slice)
    }
    fn u8(&mut self) -> Result<u8, DecodeError> {
        Ok(self.take(1)?[0])
    }
    fn u16(&mut self) -> Result<u16, DecodeError> {
        let b = self.take(2)?;
        Ok(u16::from_le_bytes([b[0], b[1]]))
    }
    fn u32(&mut self) -> Result<u32, DecodeError> {
        let b = self.take(4)?;
        Ok(u32::from_le_bytes([b[0], b[1], b[2], b[3]]))
    }
    fn u64(&mut self) -> Result<u64, DecodeError> {
        let b = self.take(8)?;
        let mut arr = [0u8; 8];
        arr.copy_from_slice(b);
        Ok(u64::from_le_bytes(arr))
    }
    fn f32(&mut self) -> Result<f32, DecodeError> {
        let b = self.take(4)?;
        Ok(f32::from_le_bytes([b[0], b[1], b[2], b[3]]))
    }
    fn vec3(&mut self) -> Result<Vec3, DecodeError> {
        Ok(Vec3::new(self.f32()?, self.f32()?, self.f32()?))
    }
    fn peer_id(&mut self) -> Result<PeerId, DecodeError> {
        let b = self.take(16)?;
        let mut id = [0u8; 16];
        id.copy_from_slice(b);
        Ok(PeerId::from_bytes(id))
    }
    fn bytes(&mut self) -> Result<Vec<u8>, DecodeError> {
        self.bytes_limited(MAX_PAYLOAD)
    }
    fn bytes_limited(&mut self, limit: usize) -> Result<Vec<u8>, DecodeError> {
        let n = self.u32()? as usize;
        if n > limit {
            return Err(DecodeError(format!("field too long: {n} > {limit}")));
        }
        Ok(self.take(n)?.to_vec())
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DecodeError(pub String);

impl fmt::Display for DecodeError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for DecodeError {}

#[cfg(test)]
mod tests {
    use super::*;

    fn descriptor() -> PeerDescriptor {
        PeerDescriptor {
            id: PeerId::from_u64(42),
            endpoint: b"127.0.0.1:9000".to_vec(),
            udp_endpoint: b"127.0.0.1:9001".to_vec(),
            position: Vec3::new(1.5, -2.0, 3.25),
            upload_radii: Radii::new(100.0, 500.0, 1200.0),
            download_radii: Radii::new(80.0, 400.0, 1000.0),
            relay_only: true,
            relay: true,
            udp_hard: true,
            seq: 7,
            updated_ms: 1234,
        }
    }

    fn roundtrip(body: Body) {
        let env = Envelope::new(
            99,
            PeerId::from_u64(1),
            Vec3::new(4.0, 5.0, 6.0),
            3,
            77,
            body,
        );
        let bytes = env.encode();
        let decoded = Envelope::decode(&bytes).expect("decode");
        assert_eq!(env, decoded);
    }

    #[test]
    fn all_bodies_roundtrip() {
        roundtrip(Body::Hello {
            descriptor: descriptor(),
            nonce: 5,
            token: "secret-token".to_string(),
        });
        roundtrip(Body::HelloAck {
            descriptor: descriptor(),
            nonce: 5,
            accepted: true,
        });
        roundtrip(Body::Update {
            descriptor: descriptor(),
            payload: Some(vec![1, 2, 3, 4]),
        });
        roundtrip(Body::Update {
            descriptor: descriptor(),
            payload: None,
        });
        roundtrip(Body::Gossip {
            peers: vec![descriptor(), descriptor()],
        });
        roundtrip(Body::GossipRequest);
        roundtrip(Body::BootstrapRequest);
        roundtrip(Body::BootstrapResponse {
            peers: vec![descriptor()],
        });
        roundtrip(Body::Ping { nonce: 88 });
        roundtrip(Body::Pong { nonce: 88 });
        roundtrip(Body::Bye { reason: 3 });
        roundtrip(Body::App {
            payload: b"game packet".to_vec(),
            reliable: true,
        });
        roundtrip(Body::App {
            payload: b"lossy state".to_vec(),
            reliable: false,
        });
        roundtrip(Body::Relay {
            to: PeerId::from_u64(77),
            frame: Envelope::new(
                99,
                PeerId::from_u64(1),
                Vec3::new(1.0, 2.0, 3.0),
                9,
                88,
                Body::App {
                    payload: b"inside".to_vec(),
                    reliable: true,
                },
            )
            .encode(),
        });
        roundtrip(Body::Locate {
            origin: descriptor(),
            key: 0x1234_5678_9abc,
            ttl: 4,
        });
        roundtrip(Body::FindNode {
            target: 0x1234_5678_9abc,
        });
        roundtrip(Body::FindNodeResponse {
            target: 0x1234_5678_9abc,
            peers: vec![(0x42, descriptor())],
        });
        roundtrip(Body::Connect {
            target: PeerId::from_u64(9),
            requester: descriptor(),
            ttl: 3,
        });
        roundtrip(Body::UdpProbe { nonce: 5 });
        roundtrip(Body::UdpProbeReply {
            nonce: 5,
            observed: b"203.0.113.7:5000".to_vec(),
        });
        roundtrip(Body::Punch { nonce: 6 });
        roundtrip(Body::PunchAck { nonce: 6 });
        roundtrip(Body::Rel {
            epoch: 0xfeed,
            seq: 12,
            index: 1,
            count: 3,
            data: vec![7; 900],
        });
        roundtrip(Body::RelAck {
            epoch: 0xfeed,
            next: 13,
            bits: 0b101,
        });
    }

    #[test]
    fn rejects_garbage() {
        assert!(Envelope::decode(&[]).is_err());
        assert!(Envelope::decode(b"nope").is_err());
        let mut bytes = Envelope::new(
            1,
            PeerId::from_u64(1),
            Vec3::ZERO,
            0,
            0,
            Body::Ping { nonce: 1 },
        )
        .encode();
        bytes.truncate(bytes.len() - 2);
        assert!(Envelope::decode(&bytes).is_err());
    }

    #[test]
    fn oversized_length_is_rejected_before_allocation() {
        // magic + version + session + id + pos + seq + ms + tag + descriptor id
        let mut bytes = Envelope::new(
            1,
            PeerId::from_u64(1),
            Vec3::ZERO,
            0,
            0,
            Body::BootstrapRequest,
        )
        .encode();
        let tag_pos = bytes.len() - 1;
        bytes[tag_pos] = 4; // pretend it's Gossip
        bytes.extend_from_slice(&(u32::MAX).to_le_bytes());
        // descriptor decode will ask for endpoint length == u32::MAX and must bail.
        assert!(Envelope::decode(&bytes).is_err());
    }
}
