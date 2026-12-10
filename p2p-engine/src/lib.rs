//! `p2p-netcode` — a distance- and bandwidth-aware peer-to-peer netcode engine
//! for BeamNG, inspired by BeamMP-Server.
//!
//! # Model
//!
//! * Every peer is a server. After bootstrap there is no central authority.
//! * Interest in another peer is expressed with **two independent radius sets**:
//!   the upload radii (what we send) and the download radii (what we want to
//!   receive). Each set has [`Radii::realtime`], [`Radii::lowfreq`] and
//!   [`Radii::gossip`], mapping distances to a [`Tier`].
//! * Every wire message is an [`Envelope`] carrying its owner's [`Vec3`]
//!   position, so a receiver can classify a connection on its own.
//! * Each direction's target bandwidth is split equally between its three
//!   radii. [`DynamicRadii`] measures the traffic per band and shrinks a radius
//!   to move one peer outward when the band is over its share, or grows it to
//!   include the nearest outside peer when the band is well under its share.
//! * A peer always respects the radii other peers advertise:
//!   `send_tier = min(our upload, their download)` and
//!   `recv_tier = min(our download, their upload)`.
//! * Transports are abstracted behind [`transport::Transport`]; the built-in
//!   implementations are an in-memory bus for tests, a non-blocking
//!   [`transport::UdpTransport`] and a length-prefixed [`transport::TcpTransport`].
//!   The TCP transport learns which socket a peer actually reached us on, so a
//!   peer behind NAT can still be answered on the accepted connection.
//! * Peers that cannot accept a direct connection (typically both behind NAT)
//!   tunnel [`Body::Relay`] frames through their bootstrap seed. The seed only
//!   forwards one hop, and every peer still applies its own distance/bandwidth
//!   policy to relayed traffic.
//! * Bootstrapping needs a single seed address plus a session key
//!   ([`session_id`]); the key only separates sessions/maps and is never sent.
//!
//! # Example
//!
//! ```
//! use p2p_netcode::{session_id, InMemoryNetwork, Node, NodeConfig, PeerId, Vec3};
//!
//! let net = InMemoryNetwork::new();
//! let session = session_id("my-map");
//! let id = PeerId::from_u64(1);
//! let transport = net.attach(id, session, b"addr-1".to_vec());
//! let mut node = Node::new(id, NodeConfig::new(session), Box::new(transport));
//! node.set_position(Vec3::new(0.0, 0.0, 0.0));
//! let events = node.tick(0);
//! assert!(events.is_empty());
//! ```
//!
//! The engine is deterministic: all time is supplied by the caller as
//! milliseconds, which makes it easy to test and replay. The only dependency is
//! `flate2`, used by the BeamMP bridge to unwrap the launcher's `ABG:` zlib
//! frames.

pub mod agent;
pub mod dht;
pub mod hub;
pub mod identity;
pub mod interest;
pub mod mainline;
pub mod math;
pub mod node;
pub mod protocol;
pub mod rudp;
pub mod transport;

pub use identity::{session_id, PeerId};
pub use interest::{
    BandConfig, BandInfo, BandSnapshot, Direction, DynamicRadii, PeerView, Radii, RadiusAdjustment,
    Tier, UpdateRates,
};
pub use math::Vec3;
pub use node::{Node, NodeConfig, NodeEvent, NodeStats};
pub use protocol::{Body, Envelope, PeerDescriptor};
pub use transport::{
    split_tag, Endpoint, InMemoryNetwork, Inbound, MemTransport, SimNat, SimUdpTransport,
    TcpTransport, Transport, TransportError, UdpSim, UdpTransport,
};
