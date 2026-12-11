//! Tiny embedded web dashboard.
//!
//! A hand-rolled HTTP/1.1 server (no extra dependencies) exposes a live JSON
//! snapshot and a single-page UI under `/`. It binds to localhost by default;
//! there is no authentication, so only expose it on other interfaces on a
//! trusted network.

use std::collections::VecDeque;
use std::io::{Read, Write};
use std::net::{Shutdown, SocketAddr, TcpListener, TcpStream};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::Duration;

use crate::agent::nat::NatReport;
use crate::interest::{BandSnapshot, Radii};
use crate::node::NodeStats;

pub type Logs = Arc<Mutex<VecDeque<String>>>;
const MAX_LOGS: usize = 250;

/// Actions requested from the dashboard and applied by the agent tick loop.
#[derive(Clone, Debug)]
pub enum DashboardAction {
    AddBootstrap(String),
    OpenInternet,
    SetBandwidth {
        upload_bps: u32,
        download_bps: u32,
    },
    SwitchSession {
        key: String,
        map: String,
    },
    SetName(String),
    SetNetworkPorts {
        p2p_port: u16,
        p2p_udp_port: u16,
    },
    LaunchBeamMp,
    SetMaxRenderCars(u32),
    RefreshMaps,
    SetRenderAuto {
        enabled: bool,
        target_ups: u32,
        target_fps: u32,
    },
    SetSimplifyRemote(bool),
    /// Say goodbye to peers and exit the agent.
    Quit,
}

pub type Actions = Arc<Mutex<VecDeque<DashboardAction>>>;

pub fn new_actions() -> Actions {
    Arc::new(Mutex::new(VecDeque::new()))
}

#[derive(Clone, Debug, Default)]
pub struct BootstrapInfo {
    pub tcp: String,
    pub udp: String,
    pub seed: String,
    pub command: String,
    pub key: String,
    pub map: String,
    pub hosting: bool,
    pub private: bool,
    pub internet: bool,
    pub note: String,
}

pub fn new_logs() -> Logs {
    Arc::new(Mutex::new(VecDeque::new()))
}

pub fn push_log(logs: &Logs, message: impl Into<String>) {
    let mut guard = match logs.lock() {
        Ok(guard) => guard,
        Err(_) => return,
    };
    guard.push_back(message.into());
    while guard.len() > MAX_LOGS {
        guard.pop_front();
    }
}

pub fn recent_logs(logs: &Logs) -> Vec<String> {
    logs.lock()
        .map(|guard| guard.iter().cloned().collect())
        .unwrap_or_default()
}

#[derive(Clone, Debug, Default)]
pub struct PeerRow {
    pub id: String,
    pub short: String,
    pub name: String,
    pub pid: Option<u8>,
    pub distance: f32,
    pub tier: String,
    pub send_tier: String,
    pub recv_tier: String,
    pub active: bool,
    pub connected: bool,
    pub relayed: bool,
    pub relay_only: bool,
    pub fast: bool,
    pub last_heard_age_s: u64,
    pub position: [f32; 3],
    pub udp_endpoint: String,
    pub location_key: String,
}

#[derive(Clone, Debug, Default)]
pub struct VehicleRow {
    pub vid: u16,
    pub position: Option<[f32; 3]>,
    pub spawned: bool,
}

#[derive(Clone, Debug, Default)]
pub struct RemoteRow {
    pub id: String,
    pub short: String,
    pub name: String,
    pub pid: u8,
    pub visible: bool,
    pub vehicles: usize,
    pub rendered: u32,
}

#[derive(Clone, Debug, Default)]
pub struct DhtInfo {
    pub location_key: String,
    pub announcements: u64,
    pub locate_messages: u64,
    pub received: u64,
    pub forwarded: u64,
    pub bootstraps: u64,
    pub duplicates: u64,
    pub expired_keys: u64,
    pub full_rebuilds: u64,
    pub partial_rebuilds: u64,
    pub keepalive_contacts: usize,
    pub keepalives: u64,
    pub last_announce_age_ms: u64,
    pub buckets: usize,
    pub non_empty_buckets: usize,
    pub contacts: usize,
    pub findnode_sent: u64,
    pub findnode_received: u64,
    pub connect_sent: u64,
    pub connect_forwarded: u64,
    pub connect_answered: u64,
    pub mainline_nodes: usize,
    pub mainline_queries: u64,
    pub mainline_responses: u64,
    pub mainline_tokens: u64,
    pub mainline_values: u64,
    pub mainline_announces: u64,
    pub mainline_cycles: u64,
    pub mainline_last_cycle_age_ms: u64,
    pub mainline_nodes6: usize,
    pub mainline_timeouts: u64,
    pub mainline_incoming: u64,
    pub mainline_stored: usize,
    pub mainline_external_ip: String,
    pub mainline_announce_port: u16,
    pub mainline_pending: usize,
    pub mainline_answered: u64,
    pub mainline_dropped: u64,
}

/// One map row in the public-player browser.
#[derive(Clone, Debug, Default)]
pub struct MapRow {
    pub id: String,
    pub label: String,
    /// Public swarm key, e.g. `italy_public`.
    pub key: String,
    /// Players announced for the public swarm; `None` until known.
    pub players: Option<u32>,
    /// Announced `ip:port` addresses behind `players` (dashboard tooltip).
    pub addresses: Vec<String>,
    /// True when this is the map the running game reports.
    pub current: bool,
}

/// Public Mainline DHT census for the map browser.
#[derive(Clone, Debug, Default)]
pub struct MapsInfo {
    /// False when Mainline DHT is disabled (or private mode is active).
    pub enabled: bool,
    pub running: bool,
    /// Age of the last completed scan; 0 before the first scan.
    pub updated_age_ms: u64,
    pub nodes: usize,
    pub queries: u64,
    pub responses: u64,
    /// Sum of the known per-map counts.
    pub total: u32,
    pub note: String,
    pub rows: Vec<MapRow>,
}

impl MapsInfo {
    pub fn to_json(&self) -> String {
        let mut out = String::with_capacity(1024);
        out.push_str(&format!(
            "{{\"enabled\":{},\"running\":{},\"updated_age_ms\":{},\"nodes\":{},\"queries\":{},\"responses\":{},\"total\":{},\"note\":\"{}\",\"rows\":[",
            self.enabled,
            self.running,
            self.updated_age_ms,
            self.nodes,
            self.queries,
            self.responses,
            self.total,
            escape_json(&self.note)
        ));
        for (index, row) in self.rows.iter().enumerate() {
            if index > 0 {
                out.push(',');
            }
            let players = match row.players {
                Some(players) => players.to_string(),
                None => "null".to_string(),
            };
            let addresses = row
                .addresses
                .iter()
                .map(|address| format!("\"{}\"", escape_json(address)))
                .collect::<Vec<_>>()
                .join(",");
            out.push_str(&format!(
                "{{\"id\":\"{}\",\"label\":\"{}\",\"key\":\"{}\",\"players\":{},\"addresses\":[{}],\"current\":{}}}",
                escape_json(&row.id),
                escape_json(&row.label),
                escape_json(&row.key),
                players,
                addresses,
                row.current
            ));
        }
        out.push_str("]}");
        out
    }
}

#[derive(Clone, Debug, Default)]
pub struct Dashboard {
    pub version: String,
    pub name: String,
    pub mode: String,
    pub peer_id: String,
    pub session: String,
    pub server_key: String,
    pub key: String,
    pub map: String,
    pub game_port: u16,
    pub p2p_port: u16,
    pub p2p_udp_port: u16,
    pub config_path: String,
    pub p2p_endpoint: String,
    pub p2p_udp_endpoint: String,
    /// Non-empty when the host firewall (Linux ufw) drops our P2P ports.
    pub firewall_warning: String,
    /// The exact `sudo ufw allow ...` command to copy when the warning is set.
    pub ufw_command: String,
    pub web_url: String,
    pub beammp_launcher: String,
    pub beammp_state: String,
    pub max_render_cars: u32,
    pub rendered_cars: u32,
    pub auto_render: bool,
    pub bt_dht: bool,
    pub render_target_ups: u32,
    pub render_target_fps: u32,
    pub simplify_remote_vehicles: bool,
    pub fps: Option<f32>,
    pub fps_age_s: u64,
    pub traffic_cars: u32,
    pub traffic_record_path: String,
    pub game_feed_age_ms: u64,
    pub game_feed_rate: f32,
    pub game_feed_rate_5s: f32,
    pub peer_max_age_s: u64,
    pub public_endpoint: String,
    pub uptime_ms: u64,
    pub cache_path: String,
    pub cache_loaded: usize,
    pub relay_hubs: Vec<String>,
    pub bootstrap: BootstrapInfo,
    pub nat: NatReport,
    pub stats: NodeStats,
    /// We forward `Relay` frames for other players (host, seed, or a
    /// reachable player volunteering).
    pub relaying: bool,
    pub upload_radii: Radii,
    pub download_radii: Radii,
    pub upload_bps: u32,
    pub download_bps: u32,
    pub bands: BandSnapshot,
    pub dht: DhtInfo,
    pub maps: MapsInfo,
    pub peers: Vec<PeerRow>,
    pub locals: Vec<VehicleRow>,
    pub remotes: Vec<RemoteRow>,
    pub logs: Vec<String>,
}

fn escape_json(text: &str) -> String {
    let mut out = String::with_capacity(text.len() + 8);
    for ch in text.chars() {
        match ch {
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            c if (c as u32) < 0x20 => out.push_str(&format!("\\u{:04x}", c as u32)),
            c => out.push(c),
        }
    }
    out
}

fn num(value: f32) -> String {
    if value.is_finite() {
        format!("{value:.2}")
    } else {
        "0".to_string()
    }
}

impl Dashboard {
    pub fn to_json(&self) -> String {
        let mut out = String::with_capacity(6_144);
        out.push('{');
        out.push_str(&format!("\"version\":\"{}\",", escape_json(&self.version)));
        out.push_str(&format!("\"name\":\"{}\",", escape_json(&self.name)));
        out.push_str(&format!("\"mode\":\"{}\",", escape_json(&self.mode)));
        out.push_str(&format!("\"peer_id\":\"{}\",", escape_json(&self.peer_id)));
        out.push_str(&format!("\"session\":\"{}\",", escape_json(&self.session)));
        out.push_str(&format!(
            "\"server_key\":\"{}\",",
            escape_json(&self.server_key)
        ));
        out.push_str(&format!("\"key\":\"{}\",", escape_json(&self.key)));
        out.push_str(&format!("\"map\":\"{}\",", escape_json(&self.map)));
        out.push_str(&format!("\"game_port\":{},", self.game_port));
        out.push_str(&format!(
            "\"p2p_port\":{},\"p2p_udp_port\":{},\"config_path\":\"{}\",",
            self.p2p_port,
            self.p2p_udp_port,
            escape_json(&self.config_path)
        ));
        out.push_str(&format!(
            "\"p2p_endpoint\":\"{}\",",
            escape_json(&self.p2p_endpoint)
        ));
        out.push_str(&format!(
            "\"p2p_udp_endpoint\":\"{}\",\"firewall_warning\":\"{}\",\"ufw_command\":\"{}\",",
            escape_json(&self.p2p_udp_endpoint),
            escape_json(&self.firewall_warning),
            escape_json(&self.ufw_command)
        ));
        out.push_str(&format!("\"web_url\":\"{}\",", escape_json(&self.web_url)));
        out.push_str(&format!(
            "\"beammp_launcher\":\"{}\",\"beammp_state\":\"{}\",",
            escape_json(&self.beammp_launcher),
            escape_json(&self.beammp_state)
        ));
        out.push_str(&format!(
            "\"max_render_cars\":{},\"rendered_cars\":{},\"auto_render\":{},\"bt_dht\":{},\"render_target_ups\":{},\"render_target_fps\":{},\"traffic_cars\":{},\"traffic_record_path\":\"{}\",\"simplify_remote_vehicles\":{},",
            self.max_render_cars, self.rendered_cars, self.auto_render, self.bt_dht, self.render_target_ups,
            self.render_target_fps, self.traffic_cars,
            escape_json(&self.traffic_record_path), self.simplify_remote_vehicles
        ));
        match self.fps {
            Some(fps) => out.push_str(&format!(
                "\"fps\":{},\"fps_age_s\":{},",
                num(fps),
                self.fps_age_s
            )),
            None => out.push_str("\"fps\":null,\"fps_age_s\":0,"),
        }
        out.push_str(&format!(
            "\"game_feed_age_ms\":{},\"game_feed_rate\":{},\"game_feed_rate_5s\":{},\"peer_max_age_s\":{},",
            self.game_feed_age_ms,
            num(self.game_feed_rate),
            num(self.game_feed_rate_5s),
            self.peer_max_age_s
        ));
        out.push_str(&format!(
            "\"public_endpoint\":\"{}\",",
            escape_json(&self.public_endpoint)
        ));
        let boot = &self.bootstrap;
        out.push_str(&format!(
            "\"bootstrap\":{{\"tcp\":\"{}\",\"udp\":\"{}\",\"seed\":\"{}\",\"command\":\"{}\",\"key\":\"{}\",\"map\":\"{}\",\"hosting\":{},\"private\":{},\"internet\":{},\"note\":\"{}\"}},",
            escape_json(&boot.tcp),
            escape_json(&boot.udp),
            escape_json(&boot.seed),
            escape_json(&boot.command),
            escape_json(&boot.key),
            escape_json(&boot.map),
            boot.hosting,
            boot.private,
            boot.internet,
            escape_json(&boot.note)
        ));
        out.push_str(&format!("\"uptime_ms\":{},", self.uptime_ms));
        out.push_str(&format!(
            "\"cache_path\":\"{}\",\"cache_loaded\":{},",
            escape_json(&self.cache_path),
            self.cache_loaded
        ));
        let dht = &self.dht;
        out.push_str(&format!(
            "\"dht\":{{\"location_key\":\"{}\",\"announcements\":{},\"locate_messages\":{},\"received\":{},\"forwarded\":{},\"bootstraps\":{},\"duplicates\":{},\"expired_keys\":{},\"full_rebuilds\":{},\"partial_rebuilds\":{},\"keepalive_contacts\":{},\"keepalives\":{},\"last_announce_age_ms\":{},\"buckets\":{},\"non_empty_buckets\":{},\"contacts\":{},\"findnode_sent\":{},\"findnode_received\":{},\"connect_sent\":{},\"connect_forwarded\":{},\"connect_answered\":{},\"mainline_nodes\":{},\"mainline_queries\":{},\"mainline_responses\":{},\"mainline_tokens\":{},\"mainline_values\":{},\"mainline_announces\":{},\"mainline_cycles\":{},\"mainline_last_cycle_age_ms\":{},\"mainline_nodes6\":{},\"mainline_timeouts\":{},\"mainline_incoming\":{},\"mainline_stored\":{},\"mainline_external_ip\":\"{}\",\"mainline_announce_port\":{},\"mainline_pending\":{},\"mainline_answered\":{},\"mainline_dropped\":{}}},",
            escape_json(&dht.location_key),
            dht.announcements,
            dht.locate_messages,
            dht.received,
            dht.forwarded,
            dht.bootstraps,
            dht.duplicates,
            dht.expired_keys,
            dht.full_rebuilds,
            dht.partial_rebuilds,
            dht.keepalive_contacts,
            dht.keepalives,
            dht.last_announce_age_ms,
            dht.buckets,
            dht.non_empty_buckets,
            dht.contacts,
            dht.findnode_sent,
            dht.findnode_received,
            dht.connect_sent,
            dht.connect_forwarded,
            dht.connect_answered,
            dht.mainline_nodes,
            dht.mainline_queries,
            dht.mainline_responses,
            dht.mainline_tokens,
            dht.mainline_values,
            dht.mainline_announces,
            dht.mainline_cycles,
            dht.mainline_last_cycle_age_ms,
            dht.mainline_nodes6,
            dht.mainline_timeouts,
            dht.mainline_incoming,
            dht.mainline_stored,
            escape_json(&dht.mainline_external_ip),
            dht.mainline_announce_port,
            dht.mainline_pending,
            dht.mainline_answered,
            dht.mainline_dropped
        ));
        out.push_str(&format!("\"maps\":{},", self.maps.to_json()));
        out.push_str("\"relay_hubs\":[");
        for (index, hub) in self.relay_hubs.iter().enumerate() {
            if index > 0 {
                out.push(',');
            }
            out.push_str(&format!("\"{}\"", escape_json(hub)));
        }
        out.push_str("],");
        out.push_str(&format!(
            "\"nat\":{{\"attempted\":{},\"method\":\"{}\",\"external_ip\":{},\"tcp_external_port\":{},\"udp_external_port\":{},\"detail\":\"{}\"}},",
            self.nat.attempted,
            escape_json(&self.nat.method),
            self.nat
                .external_ip
                .as_ref()
                .map(|ip| format!("\"{}\"", escape_json(ip)))
                .unwrap_or_else(|| "null".to_string()),
            self.nat
                .tcp_external_port
                .map(|port| port.to_string())
                .unwrap_or_else(|| "null".to_string()),
            self.nat
                .udp_external_port
                .map(|port| port.to_string())
                .unwrap_or_else(|| "null".to_string()),
            escape_json(&self.nat.detail)
        ));
        let stats = &self.stats;
        out.push_str(&format!(
            "\"stats\":{{\"peers_known\":{},\"active\":{},\"realtime\":{},\"lowfreq\":{},\"gossip\":{},\"candidates\":{},\"relayed\":{},\"fast_paths\":{},\"bytes_sent\":{},\"messages_sent\":{},\"bytes_dropped\":{},\"fast_bytes_sent\":{},\"fast_messages_sent\":{},\"last_utilisation\":{},\"bucket_tokens\":{},\"rel_channels\":{},\"rel_messages_sent\":{},\"rel_messages_received\":{},\"rel_retransmits\":{},\"rel_failures\":{},\"relay_forwarded\":{},\"relaying\":{},\"udp_nat\":\"{}\",\"hard_sprays\":{},\"hard_probes\":{}}},",
            stats.peers_known,
            stats.active,
            stats.realtime,
            stats.lowfreq,
            stats.gossip,
            stats.candidates,
            stats.relayed,
            stats.fast_paths,
            stats.bytes_sent,
            stats.messages_sent,
            stats.bytes_dropped,
            stats.fast_bytes_sent,
            stats.fast_messages_sent,
            num(stats.last_utilisation),
            num(stats.bucket_tokens),
            stats.rel_channels,
            stats.rel_messages_sent,
            stats.rel_messages_received,
            stats.rel_retransmits,
            stats.rel_failures,
            stats.relay_forwarded,
            self.relaying,
            match stats.udp_nat {
                1 => "cone",
                2 => "symmetric",
                _ => "unknown",
            },
            stats.hard_sprays,
            stats.hard_probes
        ));
        out.push_str(&format!(
            "\"upload_radii\":{{\"realtime\":{},\"lowfreq\":{},\"gossip\":{}}},\"download_radii\":{{\"realtime\":{},\"lowfreq\":{},\"gossip\":{}}},\"upload_bps\":{},\"download_bps\":{},",
            num(self.upload_radii.realtime),
            num(self.upload_radii.lowfreq),
            num(self.upload_radii.gossip),
            num(self.download_radii.realtime),
            num(self.download_radii.lowfreq),
            num(self.download_radii.gossip),
            self.upload_bps,
            self.download_bps
        ));
        out.push_str("\"bands\":{");
        for (direction, bands) in [
            ("upload", &self.bands.upload),
            ("download", &self.bands.download),
        ] {
            out.push_str(&format!("\"{direction}\":["));
            for (index, band) in bands.iter().enumerate() {
                if index > 0 {
                    out.push(',');
                }
                out.push_str(&format!(
                    "{{\"tier\":\"{}\",\"radius\":{},\"used_bps\":{},\"budget_bps\":{},\"tracked\":{}}}",
                    escape_json(band.tier.as_str()),
                    num(band.radius),
                    num(band.used_bps),
                    num(band.budget_bps),
                    band.tracked
                ));
            }
            out.push(']');
            if direction == "upload" {
                out.push(',');
            }
        }
        out.push_str("},");
        out.push_str("\"peers\":[");
        for (index, peer) in self.peers.iter().enumerate() {
            if index > 0 {
                out.push(',');
            }
            out.push_str(&format!(
                "{{\"id\":\"{}\",\"short\":\"{}\",\"name\":\"{}\",\"pid\":{},\"distance\":{},\"tier\":\"{}\",\"send_tier\":\"{}\",\"recv_tier\":\"{}\",\"active\":{},\"connected\":{},\"relayed\":{},\"relay_only\":{},\"fast\":{},\"last_heard_age_s\":{},\"position\":[{},{},{}],\"udp_endpoint\":\"{}\",\"location_key\":\"{}\"}}",
                escape_json(&peer.id),
                escape_json(&peer.short),
                escape_json(&peer.name),
                peer.pid
                    .map(|pid| pid.to_string())
                    .unwrap_or_else(|| "null".to_string()),
                num(peer.distance),
                escape_json(&peer.tier),
                escape_json(&peer.send_tier),
                escape_json(&peer.recv_tier),
                peer.active,
                peer.connected,
                peer.relayed,
                peer.relay_only,
                peer.fast,
                peer.last_heard_age_s,
                num(peer.position[0]),
                num(peer.position[1]),
                num(peer.position[2]),
                escape_json(&peer.udp_endpoint),
                escape_json(&peer.location_key)
            ));
        }
        out.push(']');
        out.push_str(",\"locals\":[");
        for (index, vehicle) in self.locals.iter().enumerate() {
            if index > 0 {
                out.push(',');
            }
            out.push_str(&format!(
                "{{\"vid\":{},\"spawned\":{},\"position\":{}}}",
                vehicle.vid,
                vehicle.spawned,
                vehicle
                    .position
                    .map(|position| format!(
                        "[{},{},{}]",
                        num(position[0]),
                        num(position[1]),
                        num(position[2])
                    ))
                    .unwrap_or_else(|| "null".to_string())
            ));
        }
        out.push(']');
        out.push_str(",\"remotes\":[");
        for (index, remote) in self.remotes.iter().enumerate() {
            if index > 0 {
                out.push(',');
            }
            out.push_str(&format!(
                "{{\"id\":\"{}\",\"short\":\"{}\",\"name\":\"{}\",\"pid\":{},\"visible\":{},\"vehicles\":{},\"rendered\":{}}}",
                escape_json(&remote.id),
                escape_json(&remote.short),
                escape_json(&remote.name),
                remote.pid,
                remote.visible,
                remote.vehicles,
                remote.rendered
            ));
        }
        out.push(']');
        out.push_str(",\"logs\":[");
        for (index, line) in self.logs.iter().enumerate() {
            if index > 0 {
                out.push(',');
            }
            out.push('"');
            out.push_str(&escape_json(line));
            out.push('"');
        }
        out.push(']');
        out.push('}');
        out
    }
}

/// Start the dashboard server. Returns the bound address, or `None` if the
/// port could not be bound (the agent keeps running either way).
pub fn start(
    bind: &str,
    port: u16,
    dashboard: Arc<Mutex<Dashboard>>,
    actions: Actions,
) -> Option<SocketAddr> {
    let listener = match TcpListener::bind((bind, port)) {
        Ok(listener) => listener,
        Err(error) => {
            eprintln!("[web] dashboard disabled: could not bind {bind}:{port}: {error}");
            return None;
        }
    };
    let address = listener.local_addr().ok()?;
    thread::spawn(move || {
        let inflight = Arc::new(AtomicUsize::new(0));
        for stream in listener.incoming() {
            let Ok(stream) = stream else {
                continue;
            };
            if inflight.load(Ordering::Relaxed) >= 16 {
                let _ = stream.shutdown(Shutdown::Both);
                continue;
            }
            inflight.fetch_add(1, Ordering::Relaxed);
            let dashboard = dashboard.clone();
            let actions = actions.clone();
            let inflight = inflight.clone();
            thread::spawn(move || {
                let _ = handle_client(stream, dashboard, actions);
                inflight.fetch_sub(1, Ordering::Relaxed);
            });
        }
    });
    Some(address)
}

/// The request came from this computer: over loopback, or to one of our own
/// addresses from that same address (the dashboard is opened at the LAN IP
/// when it listens on every interface).
fn same_machine(stream: &TcpStream) -> bool {
    match (stream.peer_addr(), stream.local_addr()) {
        (Ok(peer), Ok(local)) => peer.ip().is_loopback() || peer.ip() == local.ip(),
        _ => false,
    }
}

fn handle_client(
    mut stream: TcpStream,
    dashboard: Arc<Mutex<Dashboard>>,
    actions: Actions,
) -> std::io::Result<()> {
    let _ = stream.set_read_timeout(Some(Duration::from_secs(3)));
    let _ = stream.set_write_timeout(Some(Duration::from_secs(3)));
    let _ = stream.set_nodelay(true);

    let mut request = Vec::with_capacity(4096);
    let mut buffer = [0u8; 4096];
    let header_end = loop {
        if let Some(index) = request.windows(4).position(|window| window == b"\r\n\r\n") {
            break index;
        }
        if request.len() > 16 * 1024 {
            return Ok(());
        }
        match stream.read(&mut buffer) {
            Ok(0) => return Ok(()),
            Ok(n) => request.extend_from_slice(&buffer[..n]),
            Err(ref error)
                if matches!(
                    error.kind(),
                    std::io::ErrorKind::WouldBlock | std::io::ErrorKind::TimedOut
                ) =>
            {
                return Ok(())
            }
            Err(_) => return Ok(()),
        }
    };
    let header = String::from_utf8_lossy(&request[..header_end]).to_string();
    let mut lines = header.lines();
    let mut parts = lines.next().unwrap_or_default().split_whitespace();
    let method = parts.next().unwrap_or_default().to_string();
    let path = parts
        .next()
        .unwrap_or("/")
        .split('?')
        .next()
        .unwrap_or("/")
        .to_string();
    let mut content_length = 0usize;
    for line in lines {
        if let Some((name, value)) = line.split_once(':') {
            if name.trim().eq_ignore_ascii_case("content-length") {
                content_length = value.trim().parse().unwrap_or(0).min(4096);
            }
        }
    }
    let mut body = request[header_end + 4..].to_vec();
    while body.len() < content_length {
        match stream.read(&mut buffer) {
            Ok(0) => break,
            Ok(n) => body.extend_from_slice(&buffer[..n]),
            Err(_) => break,
        }
    }
    body.truncate(content_length);
    let head_only = method == "HEAD";

    match (method.as_str(), path.as_str()) {
        ("GET" | "HEAD", "/") | ("GET" | "HEAD", "/index.html") => respond(
            &mut stream,
            "200 OK",
            "text/html; charset=utf-8",
            PAGE.as_bytes(),
            head_only,
        ),
        ("GET" | "HEAD", "/api/status") => {
            let body = dashboard
                .lock()
                .map(|dashboard| dashboard.to_json())
                .unwrap_or_else(|_| "{}".to_string());
            respond(
                &mut stream,
                "200 OK",
                "application/json; charset=utf-8",
                body.as_bytes(),
                head_only,
            )
        }
        ("GET" | "HEAD", "/api/maps") => {
            let body = dashboard
                .lock()
                .map(|dashboard| dashboard.maps.to_json())
                .unwrap_or_else(|_| "{}".to_string());
            respond(
                &mut stream,
                "200 OK",
                "application/json; charset=utf-8",
                body.as_bytes(),
                head_only,
            )
        }
        ("GET" | "HEAD", "/healthz") => respond(
            &mut stream,
            "200 OK",
            "text/plain; charset=utf-8",
            b"ok\n",
            head_only,
        ),
        ("POST", "/api/bootstrap") => {
            let address =
                json_string(&body, "address").and_then(|address| clean_bootstrap_address(&address));
            let is_private = dashboard
                .lock()
                .map(|dashboard| dashboard.bootstrap.private)
                .unwrap_or(false);
            let Some(address) = address else {
                return respond(
                    &mut stream,
                    "400 Bad Request",
                    "application/json; charset=utf-8",
                    br#"{"error":"expected {\"address\":\"host:port\"}"}"#,
                    head_only,
                );
            };
            if is_private {
                return respond(
                    &mut stream,
                    "409 Conflict",
                    "application/json; charset=utf-8",
                    br#"{"error":"private mode cannot dial arbitrary bootstraps; use the hub"}"#,
                    head_only,
                );
            }
            if let Ok(mut queue) = actions.lock() {
                queue.push_back(DashboardAction::AddBootstrap(address.clone()));
            }
            respond(
                &mut stream,
                "202 Accepted",
                "application/json; charset=utf-8",
                br#"{"ok":true}"#,
                head_only,
            )
        }
        ("POST", "/api/host/open") => {
            let is_private = dashboard
                .lock()
                .map(|dashboard| dashboard.bootstrap.private)
                .unwrap_or(false);
            if is_private {
                return respond(
                    &mut stream,
                    "409 Conflict",
                    "application/json; charset=utf-8",
                    br#"{"error":"private mode has no public endpoint"}"#,
                    head_only,
                );
            }
            if let Ok(mut queue) = actions.lock() {
                queue.push_back(DashboardAction::OpenInternet);
            }
            respond(
                &mut stream,
                "202 Accepted",
                "application/json; charset=utf-8",
                br#"{"ok":true}"#,
                head_only,
            )
        }
        ("POST", "/api/bandwidth") => {
            let upload = json_u64(&body, "upload_bps");
            let download = json_u64(&body, "download_bps");
            let Some(upload) = upload
                .and_then(|v| u32::try_from(v).ok())
                .filter(|v| *v > 0)
            else {
                return respond(
                    &mut stream,
                    "400 Bad Request",
                    "application/json; charset=utf-8",
                    br#"{"error":"expected positive integer upload_bps"}"#,
                    head_only,
                );
            };
            let Some(download) = download
                .and_then(|v| u32::try_from(v).ok())
                .filter(|v| *v > 0)
            else {
                return respond(
                    &mut stream,
                    "400 Bad Request",
                    "application/json; charset=utf-8",
                    br#"{"error":"expected positive integer download_bps"}"#,
                    head_only,
                );
            };
            if let Ok(mut queue) = actions.lock() {
                queue.push_back(DashboardAction::SetBandwidth {
                    upload_bps: upload,
                    download_bps: download,
                });
            }
            respond(
                &mut stream,
                "202 Accepted",
                "application/json; charset=utf-8",
                br#"{"ok":true}"#,
                head_only,
            )
        }
        ("POST", "/api/name") => {
            let name = json_string(&body, "name")
                .map(|value| crate::agent::beam::sanitize_name(&value))
                .unwrap_or_default();
            if name.is_empty() || name.len() > 32 {
                return respond(
                    &mut stream,
                    "400 Bad Request",
                    "application/json; charset=utf-8",
                    br#"{"error":"expected name (1-32 chars)"}"#,
                    head_only,
                );
            }
            if let Ok(mut queue) = actions.lock() {
                queue.push_back(DashboardAction::SetName(name));
            }
            respond(
                &mut stream,
                "202 Accepted",
                "application/json; charset=utf-8",
                br#"{"ok":true}"#,
                head_only,
            )
        }
        ("POST", "/api/simplify") => {
            let enabled = std::str::from_utf8(&body)
                .map(|text| text.replace(' ', "").contains("\"enabled\":true"))
                .unwrap_or(false);
            if let Ok(mut queue) = actions.lock() {
                queue.push_back(DashboardAction::SetSimplifyRemote(enabled));
            }
            respond(
                &mut stream,
                "202 Accepted",
                "application/json; charset=utf-8",
                br#"{"ok":true}"#,
                head_only,
            )
        }
        ("POST", "/api/network") => {
            let tcp = json_u64(&body, "tcp_port")
                .or_else(|| json_u64(&body, "p2p_port"))
                .and_then(|value| u16::try_from(value).ok());
            let udp = json_u64(&body, "udp_port")
                .or_else(|| json_u64(&body, "p2p_udp_port"))
                .and_then(|value| u16::try_from(value).ok());
            let (Some(tcp), Some(udp)) = (tcp, udp) else {
                return respond(
                    &mut stream,
                    "400 Bad Request",
                    "application/json; charset=utf-8",
                    br#"{"error":"expected tcp_port and udp_port between 1 and 65535"}"#,
                    head_only,
                );
            };
            if tcp == 0 || udp == 0 || tcp == udp {
                return respond(
                    &mut stream,
                    "400 Bad Request",
                    "application/json; charset=utf-8",
                    br#"{"error":"TCP and UDP ports must be different and between 1 and 65535"}"#,
                    head_only,
                );
            }
            if let Ok(mut queue) = actions.lock() {
                queue.push_back(DashboardAction::SetNetworkPorts {
                    p2p_port: tcp,
                    p2p_udp_port: udp,
                });
            }
            respond(
                &mut stream,
                "202 Accepted",
                "application/json; charset=utf-8",
                br#"{"ok":true}"#,
                head_only,
            )
        }
        ("POST", "/api/render/auto") => {
            let enabled = std::str::from_utf8(&body)
                .map(|text| text.replace(' ', "").contains("\"enabled\":true"))
                .unwrap_or(false);
            let target = json_u64(&body, "target_ups")
                .and_then(|value| u32::try_from(value).ok())
                .filter(|value| (1..=240).contains(value));
            let target_fps = json_u64(&body, "target_fps")
                .and_then(|value| u32::try_from(value).ok())
                .filter(|value| (1..=240).contains(value));
            let (Some(target), Some(target_fps)) = (target, target_fps) else {
                return respond(
                    &mut stream,
                    "400 Bad Request",
                    "application/json; charset=utf-8",
                    br#"{"error":"expected target_ups and target_fps between 1 and 240"}"#,
                    head_only,
                );
            };
            if let Ok(mut queue) = actions.lock() {
                queue.push_back(DashboardAction::SetRenderAuto {
                    enabled,
                    target_ups: target,
                    target_fps,
                });
            }
            respond(
                &mut stream,
                "202 Accepted",
                "application/json; charset=utf-8",
                br#"{"ok":true}"#,
                head_only,
            )
        }
        ("GET" | "HEAD", "/api/quit") => {
            // Lets the page show its Quit button only where it would work.
            let body = if same_machine(&stream) {
                &br#"{"allowed":true}"#[..]
            } else {
                &br#"{"allowed":false}"#[..]
            };
            respond(
                &mut stream,
                "200 OK",
                "application/json; charset=utf-8",
                body,
                head_only,
            )
        }
        ("POST", "/api/quit") => {
            // Stopping the agent is for the person at this machine only: not
            // other LAN hosts (the dashboard listens on every interface), and
            // not a web page's blind cross-site POST, which cannot add a
            // custom header without a CORS preflight we never answer.
            let local = same_machine(&stream);
            let header_ok = header.lines().any(|line| {
                line.split_once(':').is_some_and(|(name, value)| {
                    name.trim().eq_ignore_ascii_case("x-beammmo") && value.trim() == "quit"
                })
            });
            if !local || !header_ok {
                return respond(
                    &mut stream,
                    "403 Forbidden",
                    "application/json; charset=utf-8",
                    br#"{"error":"quit is only accepted from this computer's own dashboard"}"#,
                    head_only,
                );
            }
            if let Ok(mut queue) = actions.lock() {
                queue.push_back(DashboardAction::Quit);
            }
            respond(
                &mut stream,
                "202 Accepted",
                "application/json; charset=utf-8",
                br#"{"ok":true}"#,
                head_only,
            )
        }
        ("POST", "/api/maps/refresh") => {
            if let Ok(mut queue) = actions.lock() {
                queue.push_back(DashboardAction::RefreshMaps);
            }
            respond(
                &mut stream,
                "202 Accepted",
                "application/json; charset=utf-8",
                br#"{"ok":true}"#,
                head_only,
            )
        }
        ("POST", "/api/render") => {
            let Some(max_cars) = json_u64(&body, "max_cars")
                .and_then(|value| u32::try_from(value).ok())
                .filter(|value| *value <= 512)
            else {
                return respond(
                    &mut stream,
                    "400 Bad Request",
                    "application/json; charset=utf-8",
                    br#"{"error":"expected max_cars between 0 and 512"}"#,
                    head_only,
                );
            };
            if let Ok(mut queue) = actions.lock() {
                queue.push_back(DashboardAction::SetMaxRenderCars(max_cars));
            }
            respond(
                &mut stream,
                "202 Accepted",
                "application/json; charset=utf-8",
                br#"{"ok":true}"#,
                head_only,
            )
        }
        ("POST", "/api/launch/beammp") => {
            let path = dashboard
                .lock()
                .map(|dashboard| dashboard.beammp_launcher.clone())
                .unwrap_or_default();
            if path.is_empty() {
                return respond(
                    &mut stream,
                    "409 Conflict",
                    "application/json; charset=utf-8",
                    br#"{"error":"BeamNG not found; set the launcher path"}"#,
                    head_only,
                );
            }
            if let Ok(mut queue) = actions.lock() {
                queue.push_back(DashboardAction::LaunchBeamMp);
            }
            respond(
                &mut stream,
                "202 Accepted",
                "application/json; charset=utf-8",
                br#"{"ok":true}"#,
                head_only,
            )
        }
        ("POST", "/api/session") => {
            let key = json_string(&body, "key")
                .unwrap_or_default()
                .trim()
                .to_string();
            let map = json_string(&body, "map")
                .unwrap_or_default()
                .trim()
                .to_string();
            let key_ok = !key.is_empty() && key.len() <= 64 && key.chars().all(|c| !c.is_control());
            let map_ok = map.starts_with("/levels/")
                && map.ends_with("/info.json")
                && !map.contains("..")
                && map.len() <= 200;
            if !key_ok || !map_ok {
                return respond(
                    &mut stream,
                    "400 Bad Request",
                    "application/json; charset=utf-8",
                    br#"{"error":"expected key (<=64 chars) and map /levels/<level>/info.json"}"#,
                    head_only,
                );
            }
            if let Ok(mut queue) = actions.lock() {
                queue.push_back(DashboardAction::SwitchSession { key, map });
            }
            respond(
                &mut stream,
                "202 Accepted",
                "application/json; charset=utf-8",
                br#"{"ok":true}"#,
                head_only,
            )
        }
        ("GET" | "HEAD", _) => respond(
            &mut stream,
            "404 Not Found",
            "text/plain; charset=utf-8",
            b"not found\n",
            head_only,
        ),
        _ => respond(
            &mut stream,
            "405 Method Not Allowed",
            "text/plain; charset=utf-8",
            b"method not allowed\n",
            head_only,
        ),
    }
}

fn clean_bootstrap_address(raw: &str) -> Option<String> {
    let raw = raw.trim();
    let raw = raw.strip_prefix("--seed").unwrap_or(raw).trim();
    let address = raw.split_whitespace().next()?;
    if address.is_empty() || !address.contains(':') || address.chars().any(char::is_whitespace) {
        return None;
    }
    Some(address.to_string())
}

fn json_u64(body: &[u8], key: &str) -> Option<u64> {
    let text = std::str::from_utf8(body).ok()?;
    let needle = format!("\"{key}\"");
    let start = text.find(&needle)? + needle.len();
    let rest = &text[start..];
    let colon = rest.find(':')?;
    let value = rest[colon + 1..].trim_start();
    let digits: String = value.chars().take_while(|c| c.is_ascii_digit()).collect();
    if digits.is_empty() {
        None
    } else {
        digits.parse().ok()
    }
}

fn json_string(body: &[u8], key: &str) -> Option<String> {
    let text = std::str::from_utf8(body).ok()?;
    let needle = format!("\"{key}\"");
    let start = text.find(&needle)? + needle.len();
    let rest = text[start..].trim_start().strip_prefix(':')?.trim_start();
    let rest = rest.strip_prefix('"')?;
    let mut out = String::new();
    let mut chars = rest.chars();
    while let Some(ch) = chars.next() {
        match ch {
            '"' => return Some(out),
            '\\' => match chars.next()? {
                '"' => out.push('"'),
                '\\' => out.push('\\'),
                'n' => out.push('\n'),
                't' => out.push('\t'),
                other => out.push(other),
            },
            other => out.push(other),
        }
    }
    None
}

fn respond(
    stream: &mut TcpStream,
    status: &str,
    content_type: &str,
    body: &[u8],
    head_only: bool,
) -> std::io::Result<()> {
    let header = format!(
        "HTTP/1.1 {status}\r\nContent-Type: {content_type}\r\nContent-Length: {}\r\nCache-Control: no-store\r\nConnection: close\r\nX-Content-Type-Options: nosniff\r\n\r\n",
        body.len()
    );
    stream.write_all(header.as_bytes())?;
    if !head_only {
        stream.write_all(body)?;
    }
    stream.flush()
}

const PAGE: &str = r#"<!doctype html>
<html lang="en">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>BeamMMO</title>
<style>
:root{--bg:#0d1117;--panel:#161b22;--line:#30363d;--text:#e6edf3;--dim:#8b949e;--green:#3fb950;--blue:#58a6ff;--orange:#d29922;--red:#f85149}
*{box-sizing:border-box}
body{margin:0;background:var(--bg);color:var(--text);font:14px/1.45 ui-monospace,SFMono-Regular,Menlo,Consolas,monospace}
header{padding:18px 22px;border-bottom:1px solid var(--line);display:flex;flex-wrap:wrap;gap:14px;align-items:baseline}
h1{font-size:19px;margin:0;letter-spacing:.4px}
.addrs{cursor:help;text-decoration:underline dotted}
.quit{margin-left:auto;background:transparent;color:var(--red);border:1px solid var(--red);border-radius:6px;padding:4px 12px;font:inherit;font-size:12px;cursor:pointer}
.quit:hover{background:var(--red);color:var(--bg)}
.quit:disabled{opacity:.5;cursor:default}
h2{font-size:13px;text-transform:uppercase;letter-spacing:1px;color:var(--dim);margin:0 0 10px}
.badge{border:1px solid var(--line);border-radius:999px;padding:2px 9px;color:var(--dim);font-size:12px}
.dot{display:inline-block;width:8px;height:8px;border-radius:50%;background:var(--green);margin-right:6px}
.dot.stale{background:var(--red)}
main{padding:18px 22px;display:grid;gap:18px}
.cards{display:grid;grid-template-columns:repeat(auto-fill,minmax(155px,1fr));gap:12px}
.card{background:var(--panel);border:1px solid var(--line);border-radius:8px;padding:11px 13px}
.card .k{color:var(--dim);font-size:11px;text-transform:uppercase;letter-spacing:.8px}
.card .v{font-size:18px;margin-top:4px;word-break:break-all}
.card .s{color:var(--dim);font-size:11px;margin-top:2px}
.panel{background:var(--panel);border:1px solid var(--line);border-radius:8px;padding:13px 14px;overflow:auto}
table{width:100%;border-collapse:collapse;font-size:12.5px;min-width:720px}
th,td{text-align:left;padding:6px 9px;border-bottom:1px solid var(--line);white-space:nowrap}
th{color:var(--dim);font-weight:500;text-transform:uppercase;font-size:10.5px;letter-spacing:.7px}
tr:last-child td{border-bottom:0}
.ok{color:var(--green)}.no{color:var(--dim)}.warn{color:var(--orange)}.bad{color:var(--red)}.blue{color:var(--blue)}
.tag{border-radius:4px;padding:1px 6px;font-size:11px;border:1px solid var(--line)}
.log{white-space:pre-wrap;word-break:break-word;max-height:260px;overflow:auto;color:#c9d1d9;font-size:12px;line-height:1.5}
.grid2{display:grid;grid-template-columns:1.25fr .75fr;gap:18px}
@media(max-width:900px){.grid2{grid-template-columns:1fr}}
.sub{color:var(--dim);font-size:12px;margin-top:4px}
.bandtitle{display:flex;justify-content:space-between;align-items:baseline;margin:2px 0 8px;font-size:12px;color:var(--dim);text-transform:uppercase;letter-spacing:.8px}
.bandtitle b{color:var(--text);font-weight:600;text-transform:none;letter-spacing:0}
.bar{height:5px;border-radius:3px;background:var(--line);overflow:hidden;min-width:90px}
.bar > i{display:block;height:100%;background:var(--green)}
.bar > i.over{background:var(--orange)}
.panel .k{font-size:11px;text-transform:uppercase;letter-spacing:.7px;color:var(--dim);margin:4px 0 6px}
#bootMsg{min-height:18px}
.row{display:flex;gap:8px;align-items:center;flex-wrap:wrap;margin:7px 0}
input,select,button{background:#0d1117;color:var(--text);border:1px solid var(--line);border-radius:6px;padding:6px 8px;font:inherit}
button{cursor:pointer}
button:hover{border-color:var(--blue)}
input:disabled{opacity:.45}
select{min-width:250px}
.muted{color:var(--dim)}
#sessionMsg,#bwMsg{min-height:17px}
.bwrow .k{display:inline;margin:0}
a{color:var(--blue)}
.table-scroll{max-height:360px;overflow:auto;border:1px solid var(--line);border-radius:6px}
.table-scroll table{min-width:760px}
#mapsPanel .table-scroll{max-height:280px}
#maps{min-width:460px}
#maps th,#maps td{padding:3px 8px;font-size:12px}
#maps th:last-child,#maps td:last-child{text-align:right;width:105px}
#maps .tag{font-size:10px;padding:0 4px}
</style>
</head>
<body>
<header>
  <h1>BeamMMO</h1>
  <span class="badge" id="name">…</span>
  <span class="badge" id="mode">…</span>
  <span class="badge" id="uptime">…</span>
  <span class="badge"><span class="dot" id="live"></span><span id="liveText">connecting</span></span>
  <button class="quit" id="quitBtn" onclick="quitAgent()" title="Disconnect from peers and stop the BeamMMO agent">Quit BeamMMO</button>
</header>
<main>
  <section class="cards" id="cards"></section>
  <section class="panel" id="sessionPanel">
    <h2>Session and server key</h2>
    <div class="row">
      <span class="k">Running map</span>
      <input id="runningMap" readonly placeholder="waiting for game">
      <span id="publicKey" class="sub"></span>
    </div>
    <div class="row">
      <span class="k">Player name</span>
      <input id="playerName" placeholder="Player" oninput="nameDirty=true">
      <button onclick="applyName()">Save name</button>
      <span id="nameMsg" class="sub"></span>
    </div>
    <div class="row">
      <span class="k">Server key</span>
      <input id="serverKey" placeholder="public" oninput="updateSessionLabels()">
      <button id="sessionApply" onclick="applySession()">Save key</button>
      <span id="sessionMsg" class="sub"></span>
    </div>
    <small class="muted">Swarm key template is <code>&lt;map&gt;_&lt;key&gt;</code>, e.g. <code>italy_public</code>. The map comes from the running game; changing the key recreates the session and reconnects the native client.</small>
  </section>
  <section class="panel" id="mapsPanel">
    <h2>Maps &amp; public players</h2>
    <div class="row">
      <span class="sub muted" id="mapsNote">waiting for the first scan</span>
      <button id="mapsRefresh" onclick="refreshMaps()">Refresh counts</button>
      <span id="mapsMsg" class="sub"></span>
    </div>
    <div class="table-scroll"><table id="maps"></table></div>
    <small class="muted">Counts are distinct P2P endpoints announcing <code>&lt;map&gt;_public</code> on the public Mainline BitTorrent DHT (BEP 5), scanned every 5 minutes. Announcements can remain visible for about 30 minutes after a player leaves. Mainline is always on; it is off only with <code>--no-bt-dht</code> or in private mode.</small>
  </section>
  <section class="panel" id="networkPanel">
    <h2>Network ports</h2>
    <div class="row bwrow">
      <span class="k">P2P TCP port</span><input id="p2pPort" type="number" min="1" max="65535" step="1" style="width:100px" oninput="portsDirty=true">
      <span class="k">P2P UDP port</span><input id="p2pUdpPort" type="number" min="1" max="65535" step="1" style="width:100px" oninput="portsDirty=true">
      <button onclick="applyPorts()">Save &amp; restart</button>
      <span id="portsMsg" class="sub"></span>
    </div>
    <small class="muted">Saved to <code id="configPath">…</code>. TCP and UDP must differ. Changing ports restarts the agent and reconnects peers to the new seed port.</small>
    <div id="ufwBox" style="display:none;margin-top:12px">
      <label class="k" for="ufwCmd">Linux firewall rule (ufw)</label>
      <div class="row">
        <input id="ufwCmd" readonly spellcheck="false" autocomplete="off" style="flex:1;min-width:220px">
        <button onclick="copyUfw()">Copy</button>
      </div>
      <small class="muted">Run this once in a terminal to allow the BeamMMO P2P port range through ufw. <span id="ufwMsg" class="sub"></span></small>
    </div>
  </section>
  <section class="panel" id="bootstrapPanel">
    <h2>Bootstrap &amp; internet</h2>
    <div class="grid2">
      <div>
        <div class="k">Your bootstrap address</div>
        <div class="row"><input id="bootAddr" readonly placeholder="not available"><button onclick="copyBootstrap()">Copy</button></div>
        <small id="bootNote" class="muted"></small>
      </div>
      <div>
        <div class="k">Connect to another bootstrap</div>
        <div class="row"><input id="bootInput" placeholder="host:port"><button onclick="addBootstrap()">Connect</button></div>
        <small class="muted">Paste the P2P seed address another player shared with you.</small>
        <div class="k" style="margin-top:14px">Internet access</div>
        <div class="row"><button id="openBtn" onclick="openInternet()">Make server public</button><span id="hostState" class="muted"></span></div>
        <small class="muted">Makes your P2P endpoint reachable from the internet and asks your router (UPnP/NAT-PMP) to forward the port.</small>
        <small class="muted">Players on the same map are found through the public Mainline (BitTorrent) DHT. Addresses found there are only tried, never stored.</small>
        <div class="row" style="margin-top:10px"><span class="k">Mainline BitTorrent DHT</span><span id="btDhtState" class="muted"></span></div>
        <small class="muted">Finds other players on this map through the public BEP 5 DHT. Always on; peers found this way are never saved.</small>
        <div id="bootMsg" class="sub"></div>
      </div>
    </div>
  </section>
  <section class="panel" id="dhtPanel">
    <h2>DHT location routing</h2>
    <div class="cards" id="dhtCards"></div>
    <div class="sub muted" style="margin-top:8px">64-bit quadtree key · 12-char Base64 · Locate TTL 4</div>
  </section>
  <section class="grid2">
    <div class="panel"><h2>Peers</h2><div class="table-scroll"><table id="peers"></table></div></div>
    <div class="panel"><h2>Session</h2><div id="session" class="sub"></div><h2 style="margin-top:14px">Vehicles</h2><div id="vehicles" class="sub"></div></div>
  </section>
  <section class="panel"><h2>Dynamic radii &amp; bandwidth</h2>
    <div class="row bwrow">
      <span class="k">Upload target</span><input id="upBps" type="number" min="1" step="16" style="width:110px" oninput="bwDirty=true"> KiB/s
      <span class="k">Download target</span><input id="downBps" type="number" min="1" step="16" style="width:110px" oninput="bwDirty=true"> KiB/s
      <button onclick="applyBandwidth()">Apply targets</button>
      <span id="bwMsg" class="sub"></span>
    </div>
    <div class="row bwrow">
      <label><input id="autoRender" type="checkbox" checked onchange="applyRenderAuto()"> Auto-adjust rendered cars</label>
    </div>
    <div class="row bwrow">
      <span class="k">Target updates/s</span><input id="renderTarget" type="number" min="1" max="240" step="1" style="width:80px" value="50" oninput="renderDirty=true">
      <button onclick="applyRenderAuto()">Apply</button>
      <span id="autoRenderMsg" class="sub"></span>
    </div>
    <div class="row bwrow">
      <span class="k">Target framerate</span><input id="renderTargetFps" type="number" min="1" max="240" step="1" style="width:80px" value="60" oninput="renderDirty=true"> FPS
      <button onclick="applyRenderAuto()">Apply target FPS</button>
    </div>
    <div class="row bwrow">
      <span class="k">Max cars to render</span><input id="maxCars" type="number" min="0" max="512" step="1" style="width:90px" oninput="renderDirty=true"> <span class="muted">(0 = all)</span>
      <button onclick="applyMaxCars()">Apply</button>
      <span id="maxCarsMsg" class="sub"></span>
      <span id="renderedCars" class="sub"></span>
    </div>
    <div class="row bwrow">
      <label><input id="simplifyRemote" type="checkbox" onchange="applySimplify()"> Simplify remote vehicle physics</label>
      <span id="simplifyMsg" class="sub"></span>
    </div>
    <div id="bands"></div></section>
  <section class="grid2">
    <div class="panel"><h2>Player roster</h2><div class="table-scroll"><table id="remotes"></table></div></div>
    <div class="panel"><h2>Router / NAT</h2><div id="nat" class="sub"></div></div>
  </section>
  <section class="panel"><h2>Recent events</h2><div id="log" class="log"></div></section>
</main>
<script>
const $ = id => document.getElementById(id);
const esc = s => String(s ?? '').replace(/[&<>"']/g, c => ({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;'}[c]));
const fmtBytes = n => { n=Number(n)||0; if(n<1024) return n+' B'; if(n<1048576) return (n/1024).toFixed(1)+' KiB'; return (n/1048576).toFixed(1)+' MiB'; };
const fmtDur = ms => { ms=Number(ms)||0; const s=Math.floor(ms/1000); const h=Math.floor(s/3600), m=Math.floor((s%3600)/60), sec=s%60; return (h?h+'h ':'')+(h||m?m+'m ':'')+sec+'s'; };
const fmtPct = v => (Number(v||0)*100).toFixed(0)+'%';
const cls = (ok, yes='ok', no='no') => ok ? yes : no;
let lastLogLength = 0;
let mapsSignature = '';

function card(k, v, s='') { return `<div class="card"><div class="k">${esc(k)}</div><div class="v">${v}</div><div class="s">${esc(s)}</div></div>`; }

let sessionInitialized = false;
let currentMap = '';
let portsDirty = false;
let nameDirty = false;
let bwDirty = false;
let renderDirty = false;

function levelIdFromMap(map) {
  const match = String(map || '').match(/^\/levels\/([^/]+)\//);
  return match ? match[1] : '';
}

async function copyText(text, label, messageId = 'bootMsg') {
  try {
    await navigator.clipboard.writeText(text);
    $(messageId).textContent = label + ' copied.';
  } catch (error) {
    window.prompt('Copy ' + label + ':', text);
  }
  setTimeout(() => { $(messageId).textContent = ''; }, 2500);
}

function copyBootstrap() {
  const address = $('bootAddr').value;
  if (address) copyText(address, 'Bootstrap address');
}

function copyUfw() {
  const command = $('ufwCmd').value;
  if (command) copyText(command, 'ufw command', 'ufwMsg');
}

function initSession(d) {
  currentMap = levelIdFromMap(d.map);
  $('runningMap').value = currentMap || 'waiting for game';
  $('serverKey').value = d.key || 'public';
  updateSessionLabels();
  if (!nameDirty && document.activeElement !== $('playerName')) $('playerName').value = d.name || 'Player';
}

function updateSessionLabels() {
  const level = currentMap;
  const key = $('serverKey').value.trim() || 'public';
  $('publicKey').textContent = level ? 'Swarm key: ' + level + '_' + key : 'Waiting for the running game to report its map';
}

function renderMaps(d) {
  const maps = d.maps || {};
  const rows = maps.rows || [];
  const enabled = !!maps.enabled;
  const running = !!maps.running;
  const known = rows.some(r => r.players !== null && r.players !== undefined);
  const age = Number(maps.updated_age_ms || 0);
  let note;
  if (!enabled) note = 'Mainline DHT is off (started with --no-bt-dht, or private mode), so public players cannot be counted.';
  else if (running) note = 'Scanning the public Mainline DHT…';
  else if (!known) note = 'Waiting for the first public DHT scan…';
  else if (maps.note) note = maps.note;
  else note = `Updated ${fmtDur(age)} ago · ${Number(maps.nodes || 0)} DHT nodes · ${Number(maps.responses || 0)}/${Number(maps.queries || 0)} replies`;
  $('mapsNote').textContent = note;
  $('mapsNote').className = enabled && !maps.note ? 'sub muted' : 'sub warn';
  $('mapsRefresh').disabled = !enabled || running;
  // Rebuild the table only when a count or the running map changes; the
  // status poll runs every second but DHT scans are minutes apart.
  const signature = enabled + '|' + rows.map(r => `${r.id}:${r.players === null || r.players === undefined ? '?' : r.players}:${r.current ? 1 : 0}:${(r.addresses || []).join(';')}`).join(',');
  if ($('maps').innerHTML === '' || signature !== mapsSignature) {
    mapsSignature = signature;
    const head = '<tr><th>Map</th><th>Public swarm key</th><th>Public players</th></tr>';
    $('maps').innerHTML = head + rows.map(r => {
      const unknown = r.players === null || r.players === undefined;
      const value = unknown ? (enabled ? '…' : '—') : Number(r.players);
      const cls = unknown ? 'muted' : (Number(r.players) > 0 ? 'ok' : 'muted');
      const tag = r.current ? ' <span class="tag blue">running</span>' : '';
      // Hover: the announced addresses behind the count (capped for size).
      const addresses = r.addresses || [];
      const shown = addresses.slice(0, 40);
      const more = addresses.length > shown.length ? `\n… and ${addresses.length - shown.length} more` : '';
      const tip = addresses.length
        ? `Announcing ${r.key} on the public Mainline DHT:\n${shown.join('\n')}${more}`
        : `Peers announcing ${r.key} on the public Mainline DHT`;
      return `<tr><td title="${esc(r.id)}">${esc(r.label)}${tag}</td><td><code>${esc(r.key)}</code></td><td class="${cls}${addresses.length ? ' addrs' : ''}" title="${esc(tip)}">${value}</td></tr>`;
    }).join('');
  }
  return {enabled, known, total: Number(maps.total || 0)};
}

let agentStopped = false;
// Quit is accepted from this computer only; viewing another machine's
// dashboard over the LAN (e.g. http://192.168.0.15:8430/) hides the button.
$('quitBtn').hidden = true;
fetch('/api/quit', {cache: 'no-store'})
  .then(response => response.json())
  .then(info => { $('quitBtn').hidden = !info.allowed; })
  .catch(() => {});
async function quitAgent() {
  if (!confirm('Stop BeamMMO? Other players will see your car leave.')) return;
  const button = $('quitBtn');
  button.disabled = true;
  try {
    const response = await fetch('/api/quit', {method: 'POST', headers: {'X-BeamMMO': 'quit'}});
    if (!response.ok) {
      const body = await response.json().catch(() => ({}));
      throw new Error(body.error || response.statusText);
    }
    agentStopped = true;
    button.textContent = 'Stopped';
    $('liveText').textContent = 'stopped · you can close this tab';
    $('live').classList.add('stale');
  } catch (error) {
    button.disabled = false;
    alert('Could not stop BeamMMO: ' + error.message);
  }
}

async function refreshMaps() {
  const msg = $('mapsMsg');
  msg.textContent = 'Requesting a new DHT scan…';
  try {
    const response = await fetch('/api/maps/refresh', {method: 'POST'});
    if (!response.ok) throw new Error(await response.text());
    msg.textContent = 'Scan requested; counts update when it finishes.';
  } catch (error) {
    msg.textContent = 'Could not refresh: ' + error.message;
  }
  setTimeout(() => { msg.textContent = ''; }, 10000);
}

function renderName(d) {
  if (!nameDirty && document.activeElement !== $('playerName')) $('playerName').value = d.name || 'Player';
}

async function applyName() {
  const name = ($('playerName').value || '').trim();
  if (!name || name.length > 32) { $('nameMsg').textContent = 'Enter a name (1-32 chars).'; return; }
  $('nameMsg').textContent = 'Saving and restarting…';
  try {
    const response = await fetch('/api/name', {method: 'POST', headers: {'Content-Type': 'application/json'}, body: JSON.stringify({name})});
    if (!response.ok) throw new Error(await response.text());
    nameDirty = false;
    $('nameMsg').textContent = 'Saved. Agent restarting; reconnect…';
    setTimeout(() => location.reload(), 4000);
  } catch (error) {
    $('nameMsg').textContent = 'Could not save: ' + error.message;
  }
}

async function applySession() {
  const level = currentMap;
  const map = '/levels/' + level + '/info.json';
  const key = $('serverKey').value.trim() || 'public';
  if (!level) { $('sessionMsg').textContent = 'Load a map in BeamNG first; BeamMMO creates the server automatically.'; return; }
  $('sessionApply').disabled = true;
  $('sessionMsg').textContent = 'Saving ' + level + '_' + key + '…';
  try {
    const response = await fetch('/api/session', {method: 'POST', headers: {'Content-Type': 'application/json'}, body: JSON.stringify({key, map})});
    if (!response.ok) throw new Error(await response.text());
    $('sessionMsg').textContent = 'Restarting agent; native client will reconnect to ' + level + '_' + key + '.';
    setTimeout(() => location.reload(), 3500);
  } catch (error) {
    $('sessionApply').disabled = false;
    $('sessionMsg').textContent = 'Could not save: ' + error.message;
  }
}

function renderSimplify(d) {
  $('simplifyRemote').checked = !!d.simplify_remote_vehicles;
}

async function applySimplify() {
  const enabled = $('simplifyRemote').checked;
  $('simplifyMsg').textContent = 'Applying…';
  try {
    const response = await fetch('/api/simplify', {method: 'POST', headers: {'Content-Type': 'application/json'}, body: JSON.stringify({enabled})});
    if (!response.ok) throw new Error(await response.text());
    $('simplifyMsg').textContent = enabled ? 'Simple remote physics enabled (next spawn).' : 'Full remote physics enabled (next spawn).';
    setTimeout(refresh, 400);
  } catch (error) {
    $('simplifyMsg').textContent = 'Could not apply: ' + error.message;
  }
}

async function applyRenderAuto() {
  const enabled = $('autoRender').checked;
  const target = Math.max(1, Math.min(240, Math.round(Number($('renderTarget').value) || 50)));
  const targetFps = Math.max(1, Math.min(240, Math.round(Number($('renderTargetFps').value) || 60)));
  $('autoRenderMsg').textContent = 'Applying…';
  try {
    const response = await fetch('/api/render/auto', {method: 'POST', headers: {'Content-Type': 'application/json'}, body: JSON.stringify({enabled, target_ups: target, target_fps: targetFps})});
    if (!response.ok) throw new Error(await response.text());
    renderDirty = false;
    $('autoRenderMsg').textContent = enabled ? `Auto target ${target} updates/s · ${targetFps} FPS.` : 'Auto adjustment off.';
    setTimeout(refresh, 400);
  } catch (error) {
    $('autoRenderMsg').textContent = 'Could not apply: ' + error.message;
  }
}

async function applyMaxCars() {
  const cars = Math.max(0, Math.min(512, Math.round(Number($('maxCars').value) || 0)));
  $('maxCarsMsg').textContent = 'Applying…';
  try {
    const response = await fetch('/api/render', {method: 'POST', headers: {'Content-Type': 'application/json'}, body: JSON.stringify({max_cars: cars})});
    if (!response.ok) throw new Error(await response.text());
    renderDirty = false;
    $('maxCarsMsg').textContent = cars === 0 ? 'Rendering all cars.' : `Rendering at most ${cars} car(s).`;
    setTimeout(refresh, 400);
  } catch (error) {
    $('maxCarsMsg').textContent = 'Could not apply: ' + error.message;
  }
}

async function applyBandwidth() {
  const up = Math.round(Number($('upBps').value) * 1024);
  const down = Math.round(Number($('downBps').value) * 1024);
  if (!(up > 0) || !(down > 0)) { $('bwMsg').textContent = 'Enter positive KiB/s values.'; return; }
  $('bwMsg').textContent = 'Applying…';
  try {
    const response = await fetch('/api/bandwidth', {method: 'POST', headers: {'Content-Type': 'application/json'}, body: JSON.stringify({upload_bps: up, download_bps: down})});
    if (!response.ok) throw new Error(await response.text());
    bwDirty = false;
    $('bwMsg').textContent = 'Targets applied.';
    setTimeout(refresh, 400);
  } catch (error) {
    $('bwMsg').textContent = 'Could not apply: ' + error.message;
  }
}

async function addBootstrap() {
  const input = $('bootInput');
  const msg = $('bootMsg');
  const address = (input.value || '').trim();
  if (!address) {
    msg.textContent = 'Enter a bootstrap address (host:port).';
    msg.style.color = 'var(--orange)';
    return;
  }
  msg.textContent = 'Sending bootstrap…';
  msg.style.color = 'var(--dim)';
  try {
    const response = await fetch('/api/bootstrap', {
      method: 'POST',
      headers: {'Content-Type': 'application/json'},
      body: JSON.stringify({address})
    });
    const data = await response.json().catch(() => ({}));
    if (!response.ok) throw new Error(data.error || ('HTTP ' + response.status));
    msg.textContent = 'Bootstrap saved: ' + address + ' — waiting for peer handshake…';
    msg.style.color = 'var(--green)';
    input.value = '';
    setTimeout(refresh, 800);
  } catch (error) {
    msg.textContent = 'Bootstrap failed: ' + error.message;
    msg.style.color = 'var(--red)';
  }
}

async function openInternet() {
  const msg = $('bootMsg');
  const state = $('hostState');
  msg.textContent = 'Requesting public endpoint…';
  msg.style.color = 'var(--dim)';
  state.textContent = 'requesting…';
  try {
    const response = await fetch('/api/host/open', {method: 'POST'});
    const data = await response.json().catch(() => ({}));
    if (!response.ok) throw new Error(data.error || ('HTTP ' + response.status));
    msg.textContent = 'Public endpoint requested. Check “Your bootstrap address” and the host state.';
    msg.style.color = 'var(--green)';
    setTimeout(refresh, 1000);
  } catch (error) {
    msg.textContent = 'Could not open internet: ' + error.message;
    msg.style.color = 'var(--red)';
    state.textContent = 'not hosting';
  }
}

function renderPorts(d) {
  const tcp = $('p2pPort'), udp = $('p2pUdpPort');
  if (!portsDirty && document.activeElement !== tcp) tcp.value = Number(d.p2p_port || 0);
  if (!portsDirty && document.activeElement !== udp) udp.value = Number(d.p2p_udp_port || 0);
  $('configPath').textContent = d.config_path || 'config file';
  const ufw = String(d.ufw_command || '');
  $('ufwBox').style.display = ufw ? '' : 'none';
  $('ufwCmd').value = ufw;
}

async function applyPorts() {
  const tcp = Math.round(Number($('p2pPort').value));
  const udp = Math.round(Number($('p2pUdpPort').value));
  if (!(tcp >= 1 && tcp <= 65535) || !(udp >= 1 && udp <= 65535) || tcp === udp) {
    $('portsMsg').textContent = 'Enter two different ports between 1 and 65535.';
    return;
  }
  $('portsMsg').textContent = 'Saving and restarting…';
  try {
    const response = await fetch('/api/network', {method: 'POST', headers: {'Content-Type': 'application/json'}, body: JSON.stringify({tcp_port: tcp, udp_port: udp})});
    if (!response.ok) throw new Error(await response.text());
    portsDirty = false;
    $('portsMsg').textContent = 'Saved. Agent restarting; reconnecting peers…';
    setTimeout(() => location.reload(), 4000);
  } catch (error) {
    $('portsMsg').textContent = 'Could not save: ' + error.message;
  }
}

function renderBandwidth(d) {
  if (!bwDirty && document.activeElement !== $('upBps')) $('upBps').value = Math.round(Number(d.upload_bps || 0) / 1024);
  if (!bwDirty && document.activeElement !== $('downBps')) $('downBps').value = Math.round(Number(d.download_bps || 0) / 1024);
  $('autoRender').checked = !!d.auto_render;
  if (!renderDirty && document.activeElement !== $('renderTarget')) $('renderTarget').value = Number(d.render_target_ups || 50);
  if (!renderDirty && document.activeElement !== $('renderTargetFps')) $('renderTargetFps').value = Number(d.render_target_fps || 60);
  if (!renderDirty && document.activeElement !== $('maxCars')) $('maxCars').value = Number(d.max_render_cars || 0);
  $('renderedCars').textContent = 'rendered: ' + Number(d.rendered_cars || 0);
}

function render(d) {
  $('name').textContent = d.name;
  if (!sessionInitialized && d.map) { initSession(d); sessionInitialized = true; }
  const liveMap = levelIdFromMap(d.map);
  if (liveMap && liveMap !== currentMap) {
    currentMap = liveMap;
    $('runningMap').value = liveMap;
    updateSessionLabels();
  } else if (!liveMap) {
    $('runningMap').value = 'waiting for game';
  }
  renderBandwidth(d);
  renderPorts(d);
  renderMaps(d);
  renderName(d);
  renderSimplify(d);
  $('mode').textContent = d.mode;
  $('uptime').textContent = 'up ' + fmtDur(d.uptime_ms);
  const st = d.stats;
  const inWorld = (d.locals||[]).length > 0;
  const gameConnected = d.beammp_state === 'game connected';
  const feedAge = Number(d.game_feed_age_ms || 0);
  const feedRate = Number(d.game_feed_rate_5s || d.game_feed_rate || 0);
  const peerAge = Number(d.peer_max_age_s || 0);
  const remoteCount = (d.remotes || []).length;
  const peerCount = (d.peers || []).length;
  let lagValue = 'idle';
  let lagDetail = 'game not in a level';
  const fpsLive = d.fps !== null && d.fps !== undefined && Number(d.fps_age_s) === 0;
  if (gameConnected && inWorld && remoteCount === 0 && peerCount === 0) {
    lagValue = 'SOLO';
    lagDetail = 'single-player / intro: no remote peers to sync';
  } else if (gameConnected && inWorld) {
    if (feedAge > 1500) {
      if (fpsLive) {
        lagValue = 'SYNCING';
        lagDetail = `game is rendering; waiting for vehicle updates (${feedAge} ms)`;
      } else {
        lagValue = 'GAME STALL';
        lagDetail = `no game packets for ${feedAge} ms`;
      }
    }
    else if (feedRate < 8) { lagValue = 'LOW UPDATES'; lagDetail = `${feedRate.toFixed(1)} packets/s (5s avg)`; }
    else if (peerAge > 3) { lagValue = 'PEER LAG'; lagDetail = `oldest peer ${peerAge}s`; }
    else { lagValue = 'OK'; lagDetail = `feed ${feedAge} ms · ${feedRate.toFixed(1)}/s 5s avg · oldest peer ${peerAge}s`; }
  } else if (gameConnected) {
    lagValue = 'WAITING';
    lagDetail = `map loaded; no local vehicle yet · oldest peer ${peerAge}s`;
  }
  const lagClass = lagValue === 'OK' ? 'ok' : (['idle','SYNCING','WAITING','SOLO'].includes(lagValue) ? 'no' : 'bad');
  const maps = d.maps || {};
  const mapRows = maps.rows || [];
  const mapKnown = mapRows.some(r => r.players !== null && r.players !== undefined);
  const publicPlayers = maps.enabled ? (mapKnown ? Number(maps.total || 0) : '…') : '—';
  $('cards').innerHTML = [
    card('Lag', `<span class="${lagClass}">${esc(lagValue)}</span>`, lagDetail),
    card('Version', esc(d.version || '?'), 'agent build'),
    card('Peers', st.peers_known, `${st.active} active · ${st.candidates} candidates`),
    card('Public players', publicPlayers, maps.enabled ? 'on public map swarms' : 'Mainline DHT off'),
    card('Realtime', st.realtime, `low ${st.lowfreq} · gossip ${st.gossip}`),
    card('Relayed', st.relayed, 'peers reached through a relay'),
    card('Relaying for others', st.relaying ? `<span class="ok">yes</span>` : 'no', `${Number(st.relay_forwarded || 0)} frames forwarded`),
    card('UDP fast paths', st.fast_paths, `${st.fast_messages_sent} datagrams sent`),
    card('UDP NAT', esc(st.udp_nat || 'unknown'), st.udp_nat === 'symmetric' ? `birthday punching: ${Number(st.hard_sprays || 0)} sprays` : (st.udp_nat === 'cone' ? `hole punching works · ${Number(st.hard_probes || 0)} probes sent` : 'needs two internet peers to tell')),
    card('Reliable UDP', Number(st.rel_channels || 0), `${Number(st.rel_messages_sent || 0)} sent · ${Number(st.rel_messages_received || 0)} received · ${Number(st.rel_retransmits || 0)} resent`),
    card('FPS', d.fps ? Number(d.fps).toFixed(1) : '—', d.fps ? (Number(d.fps_age_s)>0 ? `last log ${d.fps_age_s}s ago` : 'live') : 'not detected'),
    card('AI traffic', Number(d.traffic_cars || 0), d.traffic_record_path ? 'recording' : 'not recording'),
    card('Upload target', fmtBytes(d.upload_bps)+'/s', 'one third per radius'),
    card('Download target', fmtBytes(d.download_bps)+'/s', 'one third per radius'),
    card('Uplink', fmtPct(st.last_utilisation), `${fmtBytes(st.bytes_sent)} sent`),
    card('Dropped', fmtBytes(st.bytes_dropped), 'under bandwidth pressure'),
  ].join('');

  $('session').innerHTML = [
    ['Player', d.name], ['Peer id', d.peer_id], ['Session', d.session], ['Map', d.map],
    ['Mode', d.public_endpoint ? 'direct' : 'private via ' + ((d.relay_hubs||[])[0] || 'hub')],
    ['Game port', d.game_port], ['P2P TCP', d.p2p_endpoint], ['P2P UDP', d.p2p_udp_endpoint || 'disabled'],
    ['Public', d.public_endpoint], ['Relay hubs', (d.relay_hubs||[]).join(', ') || 'direct only'],
    ['Upload radii', `${Math.round(d.upload_radii.realtime)} / ${Math.round(d.upload_radii.lowfreq)} / ${Math.round(d.upload_radii.gossip)} m`],
    ['Download radii', `${Math.round(d.download_radii.realtime)} / ${Math.round(d.download_radii.lowfreq)} / ${Math.round(d.download_radii.gossip)} m`],
    ['Cache', d.cache_path ? `${d.cache_path} (${d.cache_loaded} loaded)` : 'disabled'],
  ].map(([k,v]) => `<div><span style="color:var(--dim)">${esc(k)}:</span> ${esc(v)}</div>`).join('');

  const bandTable = (label, bands, radii) => `<div class="bandtitle"><span>${label}</span><b>${Math.round(radii.realtime)} / ${Math.round(radii.lowfreq)} / ${Math.round(radii.gossip)} m</b></div>
    <table style="min-width:600px"><tr><th>Radius</th><th>Tracked players</th><th>Limit</th><th>Used</th><th>Utilisation</th></tr>` +
    (bands||[]).map(b => { const pct = b.budget_bps>0 ? Math.min(100, (b.used_bps/b.budget_bps)*100) : 0; return `<tr>
      <td><span class="tag">${esc(b.tier)}</span> ${Number(b.radius).toFixed(0)} m</td>
      <td>${Number(b.tracked || 0)}</td>
      <td>${(Number(b.budget_bps)/1024).toFixed(1)} KiB/s</td>
      <td>${(Number(b.used_bps)/1024).toFixed(1)} KiB/s</td>
      <td><div class="bar"><i class="${b.used_bps>b.budget_bps?'over':''}" style="width:${pct}%"></i></div></td>
    </tr>`; }).join('') + `</table>`;
  $('bands').innerHTML = bandTable('Upload', d.bands.upload, d.upload_radii) + '<div style="height:12px"></div>' + bandTable('Download', d.bands.download, d.download_radii);

  const boot = d.bootstrap || {};
  $('bootAddr').value = boot.seed || '';
  $('bootAddr').placeholder = boot.private ? 'private via hub' : 'not available';
  $('bootNote').textContent = boot.note || '';
  $('bootNote').className = boot.internet ? 'sub ok' : 'sub muted';
  $('hostState').textContent = boot.private
    ? 'private via relay'
    : (boot.internet ? 'public and reachable' : (boot.hosting ? 'LAN only — not public yet' : 'offline / not hosting'));
  $('openBtn').disabled = !!boot.private || !!boot.internet;
  $('openBtn').textContent = boot.private
    ? 'Public access unavailable'
    : (boot.internet ? 'Public access enabled' : (boot.hosting ? 'Retry public port mapping' : 'Make server public'));
  $('openBtn').title = boot.private
    ? 'Private mode uses the relay hub instead of a direct public endpoint'
    : (boot.internet ? 'A public P2P endpoint is available' : 'Ask the router to open a public P2P endpoint');

  $('vehicles').innerHTML = (d.locals||[]).length
    ? d.locals.map(v => `<div>vid ${esc(v.vid)} ${v.spawned?'<span class="ok">(spawned)</span>':'<span class="warn">(position only)</span>'} ${v.position?'@ '+v.position.map(x=>Number(x).toFixed(1)).join(', '):''}</div>`).join('')
    : '<div class="no">No local vehicles yet</div>';

  const dht = d.dht || {};
  $('btDhtState').innerHTML = d.bt_dht
    ? `<span class="ok">on</span> · ${esc(dht.mainline_nodes || 0)} nodes, ${esc(dht.mainline_values || 0)} peers found`
    : '<span class="warn">off</span> (--no-bt-dht or private mode)';
  $('dhtCards').innerHTML = [
    card('Location key', `<code>${esc(dht.location_key || '?')}</code>`, 'base64'),
    card('Announcements', esc(dht.announcements || 0), 'Locate bursts'),
    card('Locate msgs sent', esc(dht.locate_messages || 0), 'queued'),
    card('Received / forwarded', `${esc(dht.received || 0)} / ${esc(dht.forwarded || 0)}`, `${esc(dht.duplicates || 0)} duplicates dropped`),
    card('Bootstrap dials', esc(dht.bootstraps || 0), 'terminal hops'),
    card('Kademlia buckets', `${esc(dht.non_empty_buckets || 0)} / ${esc(dht.buckets || 0)}`, 'non-empty / total'),
    card('Routing contacts', esc(dht.contacts || 0), `stored peers; ${esc(dht.expired_keys || 0)} stale keys expired`),
    card('Re-bucketing', `${esc(dht.partial_rebuilds || 0)} / ${esc(dht.full_rebuilds || 0)}`, 'partial / full'),
    card('DHT contacts kept', esc(dht.keepalive_contacts || 0), `${esc(dht.keepalives || 0)} keep-alive pings`),
    card('FindNode', `${esc(dht.findnode_sent || 0)} / ${esc(dht.findnode_received || 0)}`, 'sent / received'),
    card('Dial-back requests', `${esc(dht.connect_sent || 0)} / ${esc(dht.connect_answered || 0)}`, `sent / answered, ${esc(dht.connect_forwarded || 0)} passed on`),
    card('Mainline nodes', `${esc(dht.mainline_nodes || 0)} / ${esc(dht.mainline_nodes6 || 0)}`, `IPv4 / IPv6; ${esc(dht.mainline_queries || 0)} queries / ${esc(dht.mainline_responses || 0)} replies / ${esc(dht.mainline_timeouts || 0)} timeouts`),
    card('Mainline values', esc(dht.mainline_values || 0), `${esc(dht.mainline_tokens || 0)} tokens`),
    card('Mainline dials', `${esc(dht.mainline_answered || 0)} / ${esc(dht.mainline_dropped || 0)}`, `answered / gave up; ${esc(dht.mainline_pending || 0)} pending`),
    card('Mainline announces', esc(dht.mainline_announces || 0), `port ${esc(dht.mainline_announce_port || 0)}; ${esc(dht.mainline_cycles || 0)} cycles`),
    card('Mainline serving', esc(dht.mainline_incoming || 0), `queries answered; ${esc(dht.mainline_stored || 0)} peers stored`),
    card('Mainline external IP', esc(dht.mainline_external_ip || '?'), 'as DHT nodes see us'),
    card('Last announce', `${esc(dht.last_announce_age_ms || 0)} ms ago`),
  ].join('');

  $('peers').innerHTML = `<tr><th>Peer</th><th>Dist</th><th>Send</th><th>Recv</th><th>Active</th><th>Path</th><th>Age</th><th>DHT key</th><th>Position</th></tr>` +
    ((d.peers||[]).length ? d.peers.map(p => `<tr>
      <td title="${esc(p.id)}">${esc(p.name || p.short)}${p.pid!==null?` <span class="no">pid ${esc(p.pid)}</span>`:''}</td>
      <td>${Number(p.distance).toFixed(1)} m</td>
      <td><span class="tag ${p.send_tier==='realtime'?'blue':''}">${esc(p.send_tier)}</span></td>
      <td><span class="tag ${p.recv_tier==='realtime'?'blue':''}">${esc(p.recv_tier)}</span></td>
      <td class="${cls(p.active)}">${p.active?'yes':'no'}</td>
      <td>${p.relay_only?'<span class="warn">hidden</span>':(p.fast?'<span class="ok">udp</span>':(p.relayed?'<span class="warn">relay</span>':'<span class="no">tcp</span>'))}</td>
      <td>${esc(p.last_heard_age_s)}s</td>
      <td><code>${esc(p.location_key || '—')}</code></td>
      <td>${p.position.map(x=>Number(x).toFixed(1)).join(', ')}</td>
    </tr>`).join('') : `<tr><td colspan="7" class="no">No peers yet</td></tr>`);

  $('remotes').innerHTML = `<tr><th>Player</th><th>pid</th><th>Vehicles</th><th>Rendered</th><th>Visible</th></tr>` +
    ((d.remotes||[]).length ? d.remotes.map(r => `<tr><td title="${esc(r.id)}">${esc(r.name)}</td><td>${esc(r.pid)}</td><td>${esc(r.vehicles)}</td><td class="${r.rendered>0?'ok':'no'}">${esc(r.rendered)}</td><td class="${cls(r.visible)}">${r.visible?'yes':'no'}</td></tr>`).join('') : `<tr><td colspan="5" class="no">No remote players</td></tr>`);

  const nat = d.nat || {};
  const ext = nat.external_ip ? `${nat.external_ip}${nat.tcp_external_port?':'+nat.tcp_external_port:''}` : 'not discovered';
  $('nat').innerHTML = [
    ['Method', nat.method || 'none'],
    ['External', ext],
    ['TCP mapping', nat.tcp_external_port ? `<span class="ok">port ${nat.tcp_external_port}</span>` : '<span class="no">none</span>'],
    ['UDP mapping', nat.udp_external_port ? `<span class="ok">port ${nat.udp_external_port}</span>` : '<span class="no">none</span>'],
    ['Detail', nat.detail || ''],
    ['Firewall', d.firewall_warning ? `<span class="warn">${esc(d.firewall_warning)}</span>` : '<span class="ok">no blocking rule detected</span>'],
    ['Web UI', d.web_url],
  ].map(([k,v]) => `<div><span style="color:var(--dim)">${esc(k)}:</span> ${v}</div>`).join('');

  const log = $('log');
  const atBottom = log.scrollTop + log.clientHeight >= log.scrollHeight - 4;
  log.textContent = (d.logs||[]).slice(-200).join('\n');
  if (atBottom || (d.logs||[]).length !== lastLogLength) log.scrollTop = log.scrollHeight;
  lastLogLength = (d.logs||[]).length;

  $('live').className = 'dot';
  $('liveText').textContent = 'live · ' + new Date().toLocaleTimeString();
}

async function refresh() {
  if (agentStopped) return;
  try {
    const response = await fetch('/api/status', {cache: 'no-store'});
    if (!response.ok) throw new Error(response.status);
    render(await response.json());
  } catch (error) {
    $('live').className = 'dot stale';
    $('liveText').textContent = 'disconnected';
  }
}
refresh();
setInterval(refresh, 1000);
</script>
</body>
</html>
"#;

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn map_rows_carry_their_announced_addresses() {
        let info = MapsInfo {
            rows: vec![MapRow {
                id: "italy".into(),
                label: "Italy".into(),
                key: "italy_public".into(),
                players: Some(2),
                addresses: vec!["203.0.113.10:4100".into(), "[2001:db8::1]:51413".into()],
                current: false,
            }],
            ..MapsInfo::default()
        };
        let json = info.to_json();
        assert!(json.contains(
            r#""players":2,"addresses":["203.0.113.10:4100","[2001:db8::1]:51413"]"#
        ));
        assert!(serde_json::from_str::<serde_json::Value>(&json).is_ok());
    }

    #[test]
    fn json_escaping_is_safe() {
        let dashboard = Dashboard {
            name: "a\"b\\c\n".into(),
            ..Dashboard::default()
        };
        let json = dashboard.to_json();
        assert!(json.contains(r#""name":"a\"b\\c\n""#));
        assert!(!json.contains('\n'));
    }

    #[test]
    fn ufw_rule_is_rendered_with_a_copy_control() {
        let dashboard = Dashboard {
            ufw_command: "sudo ufw allow 41200:41299/tcp".into(),
            ..Dashboard::default()
        };
        assert!(dashboard
            .to_json()
            .contains("\"ufw_command\":\"sudo ufw allow 41200:41299/tcp\""));
        for needle in ["id=\"ufwBox\"", "id=\"ufwCmd\"", "copyUfw()", "d.ufw_command"] {
            assert!(PAGE.contains(needle), "missing {needle}");
        }
    }

    #[test]
    fn json_u64_parses_bandwidth_numbers() {
        assert_eq!(
            json_u64(br#"{"upload_bps": 131072}"#, "upload_bps"),
            Some(131072)
        );
        assert_eq!(
            json_u64(br#"{"download_bps": 1048576}"#, "download_bps"),
            Some(1048576)
        );
        assert_eq!(json_u64(br#"{"upload_bps": 0}"#, "upload_bps"), Some(0));
        assert_eq!(json_u64(br#"{"upload_bps": nope}"#, "upload_bps"), None);
    }

    #[test]
    fn maps_info_json_handles_unknown_counts() {
        let info = MapsInfo {
            enabled: true,
            running: false,
            total: 3,
            rows: vec![
                MapRow {
                    id: "italy".into(),
                    label: "Italy".into(),
                    key: "italy_public".into(),
                    players: Some(3),
                    addresses: Vec::new(),
                    current: true,
                },
                MapRow {
                    id: "utah".into(),
                    label: "Utah".into(),
                    key: "utah_public".into(),
                    players: None,
                    addresses: Vec::new(),
                    current: false,
                },
            ],
            ..MapsInfo::default()
        };
        let json = info.to_json();
        assert!(json.contains("\"players\":3"), "{json}");
        assert!(json.contains("\"players\":null"), "{json}");
        assert!(json.contains("\"current\":true"), "{json}");
        let parsed: serde_json::Value = serde_json::from_str(&json).expect("valid JSON");
        assert_eq!(parsed["rows"].as_array().map(Vec::len), Some(2));
    }

    #[test]
    fn dashboard_json_contains_key_sections() {
        let dashboard = Dashboard {
            name: "Alice".into(),
            mode: "host".into(),
            stats: NodeStats {
                peers_known: 3,
                active: 2,
                ..NodeStats::default()
            },
            ..Dashboard::default()
        };
        let json = dashboard.to_json();
        for key in [
            "\"name\":\"Alice\"",
            "\"peers_known\":3",
            "\"maps\":{",
            "\"peers\":[",
            "\"logs\":[",
        ] {
            assert!(json.contains(key), "missing {key} in {json}");
        }
        assert!(json.contains("\"ufw_command\":\"\""), "{json}");
    }
}
