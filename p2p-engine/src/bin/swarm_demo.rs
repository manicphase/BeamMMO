//! Deterministic swarm demo.
//!
//! Runs one bootstrap seed plus 16 driving peers on a simulated in-memory
//! network. Two vehicle clusters converge over time, so you can watch peers
//! discover each other through gossip and promote connections from gossip to
//! low-frequency to real-time as their distance changes.
//!
//! Usage: `cargo run --release --bin swarm-demo`

use p2p_netcode::{session_id, InMemoryNetwork, Node, NodeConfig, NodeEvent, PeerId, Vec3};

const STEP_MS: u64 = 50;
const DURATION_MS: u64 = 20_000;
const CLUSTER_SIZE: u64 = 4;

struct SimPeer {
    name: String,
    cluster: usize,
    phase: f32,
    dir: f32,
    node: Node,
}

impl SimPeer {
    fn position(&self, t: u64) -> Vec3 {
        if self.cluster == usize::MAX {
            return Vec3::ZERO; // seed
        }
        let progress = (t as f32 / DURATION_MS as f32).min(1.0);
        // Cluster 2 drives from x=1600 down to x=250, joining cluster 1.
        let center_x = match self.cluster {
            0 => 0.0,
            1 => 260.0,
            2 => 1600.0 - 1300.0 * progress,
            _ => 3400.0,
        };
        let center_z = match self.cluster {
            0 => 0.0,
            1 => 120.0,
            2 => -120.0,
            _ => 0.0,
        };
        let angle = self.phase + t as f32 * 0.00035 * self.dir;
        let radius = 45.0 + 20.0 * self.dir.abs();
        Vec3::new(
            center_x + radius * angle.cos(),
            0.0,
            center_z + radius * angle.sin(),
        )
    }
}

#[allow(clippy::too_many_arguments)]
fn spawn_peer(
    net: &InMemoryNetwork,
    session: u64,
    id: u64,
    name: String,
    cluster: usize,
    phase: f32,
    dir: f32,
    seeds: Vec<Vec<u8>>,
    bootstrap: bool,
    mut config: NodeConfig,
) -> SimPeer {
    let pid = PeerId::from_u64(id);
    config.session = session;
    config.bootstrap_seeds = seeds;
    config.advertise_as_bootstrap = bootstrap;
    let transport = net.attach(pid, session, name.as_bytes().to_vec());
    let mut node = Node::new(pid, config, Box::new(transport));
    node.set_position(Vec3::ZERO);
    SimPeer {
        name,
        cluster,
        phase,
        dir,
        node,
    }
}

fn main() {
    let net = InMemoryNetwork::new();
    let session = session_id("beamng-demo-map");

    let mut seed_config = NodeConfig::new(session);
    seed_config.advertise_as_bootstrap = true;
    seed_config.max_connections = 64;

    let mut peers: Vec<SimPeer> = Vec::new();
    peers.push(spawn_peer(
        &net,
        session,
        1_000_000,
        "SEED".to_string(),
        usize::MAX,
        0.0,
        1.0,
        Vec::new(),
        true,
        seed_config,
    ));

    let seed_endpoint = b"SEED".to_vec();
    let mut next_id = 1u64;
    for cluster in 0..4usize {
        for _ in 0..CLUSTER_SIZE {
            let mut config = NodeConfig::new(session);
            config.max_connections = 10;
            config.gossip_fanout = 3;
            config.upload_bps = 128 * 1024;
            config.download_bps = 512 * 1024;
            let name = format!("P{next_id:02}");
            let phase = next_id as f32 * 1.7;
            let dir = if next_id % 2 == 0 { 1.0 } else { -1.0 };
            peers.push(spawn_peer(
                &net,
                session,
                next_id,
                name,
                cluster,
                phase,
                dir,
                vec![seed_endpoint.clone()],
                false,
                config,
            ));
            next_id += 1;
        }
    }

    println!(
        "BeamMMO P2P netcode demo — {} peers + 1 bootstrap seed, session {:#x}",
        peers.len() - 1,
        session
    );
    println!(
        "Two clusters converge over {}s so discovery and tier promotion are visible.\n",
        DURATION_MS / 1000
    );

    let mut state_events = 0u64;
    let mut t = 0u64;
    while t <= DURATION_MS {
        for peer in peers.iter_mut() {
            let pos = peer.position(t);
            peer.node.set_position(pos);
            if t % 500 == 0 {
                let payload = format!("{}@{}", peer.name, t).into_bytes();
                peer.node.publish_state(payload);
            }
        }

        for peer in peers.iter_mut() {
            for event in peer.node.tick(t) {
                if matches!(event, NodeEvent::StateReceived { .. }) {
                    state_events += 1;
                }
            }
        }

        if t % 5000 == 0 {
            report(&peers, t, state_events);
        }
        t += STEP_MS;
    }

    println!("\nFinal connections for P01:");
    if let Some(p) = peers.iter().find(|p| p.name == "P01") {
        for snapshot in p.node.peers() {
            let id = peers
                .iter()
                .find(|q| q.node.local_id() == snapshot.id)
                .map(|q| q.name.as_str())
                .unwrap_or("?");
            println!(
                "  {id:<5} dist={:>7.1}m tier={:<8} active={} connected={}",
                snapshot.distance,
                snapshot.tier.as_str(),
                snapshot.active,
                snapshot.connected
            );
        }
    }
}

fn report(peers: &[SimPeer], t: u64, state_events: u64) {
    let mut known = 0;
    let mut active = 0;
    let mut realtime = 0;
    let mut lowfreq = 0;
    let mut gossip = 0;
    let mut sent = 0u64;
    let mut dropped = 0u64;
    let mut upload_rt = 0.0f32;
    let mut download_rt = 0.0f32;
    let mut movers = 0;
    for peer in peers.iter().filter(|p| p.cluster != usize::MAX) {
        let stats = peer.node.stats();
        known += stats.peers_known;
        active += stats.active;
        realtime += stats.realtime;
        lowfreq += stats.lowfreq;
        gossip += stats.gossip;
        sent += stats.bytes_sent;
        dropped += stats.bytes_dropped;
        upload_rt += peer.node.upload_radii().realtime;
        download_rt += peer.node.download_radii().realtime;
        movers += 1;
    }
    println!(
        "t={:>5}ms | known={:<3} active={:<3} rt={:<3} lf={:<3} gossip={:<3} | up-rt={:.0}m down-rt={:.0}m sent={:.1}KiB dropped={:.1}KiB states={}",
        t,
        known,
        active,
        realtime,
        lowfreq,
        gossip,
        upload_rt / movers.max(1) as f32,
        download_rt / movers.max(1) as f32,
        sent as f32 / 1024.0,
        dropped as f32 / 1024.0,
        state_events
    );
}
