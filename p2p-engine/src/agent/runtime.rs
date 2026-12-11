//! BeamMP bridge runtime.
//!
//! The BeamMP Launcher thinks it is talking to a normal BeamMP server on
//! `127.0.0.1:<game_port>`. This runtime implements that handshake and then
//! translates the game's local player/vehicle ids into P2P application messages
//! exchanged with other agents.

use std::collections::{HashMap, HashSet, VecDeque};
use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream, UdpSocket};
use std::path::PathBuf;
use std::process::{Child, Command, Stdio};
use std::sync::atomic::{AtomicU32, AtomicU64, Ordering};
use std::sync::mpsc::{self, Receiver, Sender};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use crate::agent::app::{AppMsg, EntityId, PositionState, VehicleSpawn};
use crate::agent::beam;
use crate::agent::config::{AgentConfig, P2P_TCP_RANGE, P2P_UDP_RANGE};
use crate::agent::geodesy;
use crate::agent::nat::{self, ForwardRequest, NatReport};
use crate::agent::peers;
use crate::agent::web::{self, Dashboard, PeerRow, RemoteRow, VehicleRow};
use crate::identity::{session_id, PeerId};
use crate::interest::Tier;
use crate::math::Vec3;
use crate::node::{Node, NodeConfig, NodeEvent};
use crate::protocol::PeerDescriptor;
use crate::transport::{TcpTransport, UdpTransport};

/// STUN servers asked from the fast-path UDP socket (different IPs, so their
/// answers also reveal a symmetric NAT).
const FAST_STUN_SERVERS: &[&str] = &["stun.l.google.com:19302", "stun.cloudflare.com:3478"];
const LOCAL_PID: u8 = 0;
/// Do not inject a new remote car within this distance of the local player.
const SPAWN_EXCLUSION_M: f32 = 5.0;
/// A position jump this large is treated as a teleport/resync event.
const REMOTE_TELEPORT_M: f32 = 300.0;
static MAGIC_COUNTER: AtomicU64 = AtomicU64::new(0);

pub fn run(cfg: AgentConfig) -> Result<(), String> {
    Agent::start(cfg)?.run()
}

struct Shared {
    cfg: AgentConfig,
    /// The active launcher connection: a monotonically increasing id plus the
    /// socket. The id prevents a stale connection thread from clearing a newer
    /// launcher's writer when it finally exits.
    writer: Mutex<Option<(u64, TcpStream)>>,
    magic: Mutex<Option<Vec<u8>>>,
    next_connection: AtomicU64,
    /// Player count for the launcher's server-info reply.
    players: AtomicU32,
    /// Latest automatic port-forwarding result (for the web UI).
    nat: Mutex<NatReport>,
    tx: Sender<GameEvent>,
}

enum GameEvent {
    HandshakeDone(u64),
    Packet(Vec<u8>),
    LauncherGone(u64),
}

struct RemoteVehicle {
    entity: EntityId,
    vid: u16,
    car: Option<String>,
    position: Option<String>,
    last_seq: u64,
    injected: bool,
}

struct RemotePlayer {
    pid: u8,
    name: String,
    role: String,
    visible: bool,
    announced: bool,
    last_spawn_at: u64,
    anchor: Option<(f64, f64)>,
    vehicles: HashMap<EntityId, RemoteVehicle>,
}

fn traffic_position_valid(pos: &[f32; 3]) -> bool {
    pos.iter().all(|v| v.is_finite())
        && pos[0].abs() <= 5_000.0
        && pos[1].abs() <= 5_000.0
        && pos[2] >= 0.0
        && pos[2] <= 1_000.0
}

fn traffic_json_position_valid(data: &str) -> bool {
    beam::extract_pos(data)
        .map(|pos| traffic_position_valid(&pos))
        .unwrap_or(false)
}

struct TrafficRelay {
    child: Child,
    tcp: TcpStream,
    next_vid: u16,
    ids: HashMap<u64, u16>,
    owner_name: String,
}

impl Drop for TrafficRelay {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

impl TrafficRelay {
    fn start(cfg: &AgentConfig) -> Result<Self, String> {
        let exe = std::env::current_exe().map_err(|e| e.to_string())?;
        let port = if cfg.game_port <= 64_535 {
            cfg.game_port + 1000
        } else {
            32_500
        };
        let name = beam::sanitize_name(&format!("{} (AI)", cfg.name));
        let seed = if cfg.host {
            format!("127.0.0.1:{}", cfg.p2p_port)
        } else {
            cfg.seed
                .clone()
                .unwrap_or_else(|| format!("127.0.0.1:{}", cfg.p2p_port))
        };
        let child = Command::new(exe)
            .args([
                "--name",
                &name,
                "--key",
                &cfg.key,
                "--map",
                &cfg.map,
                "--port",
                &port.to_string(),
                "--p2p-port",
                "0",
                "--p2p-udp-port",
                "0",
                "--seed",
                &seed,
                "--no-ai-traffic",
                "--no-web",
                "--no-open-dashboard",
                "--no-port-forward",
                "--no-peer-cache",
                "--no-config",
                "--upload-bps",
                "262144",
                "--download-bps",
                "1048576",
            ])
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .map_err(|e| format!("ai traffic child: {e}"))?;

        let mut stream = None;
        for _ in 0..50 {
            match TcpStream::connect(("127.0.0.1", port)) {
                Ok(s) => {
                    stream = Some(s);
                    break;
                }
                Err(_) => std::thread::sleep(std::time::Duration::from_millis(100)),
            }
        }
        let mut tcp = stream.ok_or_else(|| "ai traffic game port did not open".to_string())?;
        tcp.set_read_timeout(Some(std::time::Duration::from_secs(5)))
            .ok();
        tcp.set_write_timeout(Some(std::time::Duration::from_secs(5)))
            .ok();

        fn send_frame(stream: &mut TcpStream, data: &[u8]) -> Result<(), String> {
            stream
                .write_all(&(data.len() as u32).to_le_bytes())
                .map_err(|e| e.to_string())?;
            stream.write_all(data).map_err(|e| e.to_string())
        }
        fn read_exact(stream: &mut TcpStream, n: usize) -> Result<Vec<u8>, String> {
            let mut b = vec![0u8; n];
            stream.read_exact(&mut b).map_err(|e| e.to_string())?;
            Ok(b)
        }
        fn read_frame(stream: &mut TcpStream) -> Result<Vec<u8>, String> {
            let h = read_exact(stream, 4)?;
            let n = u32::from_le_bytes([h[0], h[1], h[2], h[3]]) as usize;
            if n > 8 * 1024 * 1024 {
                return Err("ai traffic frame too large".into());
            }
            read_exact(stream, n)
        }

        stream_handshake(&mut tcp, send_frame, read_frame)?;
        Ok(Self {
            child,
            tcp,
            next_vid: 1,
            ids: HashMap::new(),
            owner_name: cfg.name.clone(),
        })
    }

    fn push_local_car(&mut self, vid: u16, car: &str) -> Result<(), String> {
        let value: serde_json::Value = serde_json::from_str(car).map_err(|e| e.to_string())?;
        self.ids.insert(vid as u64, vid);
        let frame = serde_json::json!([{
            "id": vid,
            "model": value.get("jbm").cloned().unwrap_or(serde_json::json!("simple_traffic")),
            "pos": value.get("pos").cloned().unwrap_or(serde_json::json!([0,0,0])),
            "rot": value.get("rot").cloned().unwrap_or(serde_json::json!([0,0,1,0])),
            "vcf": value.get("vcf").cloned().unwrap_or(serde_json::json!({})),
        }]);
        self.push(&frame)
    }

    fn push_delete(&mut self, vid: u16) -> Result<(), String> {
        ai_write_frame(&mut self.tcp, format!("Od:0-{vid}").as_bytes())
    }

    fn push_position(&mut self, vid: u16, data: &str) -> Result<(), String> {
        if !traffic_json_position_valid(data) {
            return Ok(());
        }
        ai_write_frame(&mut self.tcp, format!("Zp:0-{vid}:{data}").as_bytes())
    }

    fn push(&mut self, frame: &serde_json::Value) -> Result<(), String> {
        let Some(cars) = frame.as_array() else {
            return Ok(());
        };
        for car in cars {
            let Some(id) = car.get("id").and_then(|v| v.as_u64()) else {
                continue;
            };
            let valid_position = car
                .get("pos")
                .and_then(|p| p.as_array())
                .and_then(|p| {
                    Some([
                        p.first()?.as_f64()? as f32,
                        p.get(1)?.as_f64()? as f32,
                        p.get(2)?.as_f64()? as f32,
                    ])
                })
                .map(|p| traffic_position_valid(&p))
                .unwrap_or(false);
            if !valid_position {
                continue;
            }
            let vid = if let Some(vid) = self.ids.get(&id) {
                *vid
            } else {
                let vid = self.next_vid;
                self.next_vid = self.next_vid.wrapping_add(1).max(1);
                self.ids.insert(id, vid);
                let mut c = car.clone();
                if let Some(obj) = c.as_object_mut() {
                    obj.insert("pid".into(), serde_json::json!(0));
                    obj.insert("vid".into(), serde_json::json!(vid));
                    obj.insert(
                        "jbm".into(),
                        car.get("model")
                            .cloned()
                            .unwrap_or(serde_json::json!("simple_traffic")),
                    );
                    obj.insert(
                        "ai_owned_by".into(),
                        serde_json::json!(format!("AI_owned_by_{}_{:02}", self.owner_name, vid)),
                    );
                }
                let msg = format!("Os:0:{}", c);
                ai_write_frame(&mut self.tcp, msg.as_bytes())?;
                vid
            };
            if let Some(pos) = car.get("pos") {
                let pos_json = serde_json::json!({
                    "tim": 0.0,
                    "pos": pos,
                    "rot": car.get("rot").cloned().unwrap_or(serde_json::json!([0,0,1,0])),
                    "vel": [0,0,0],
                    "rvel": [0,0,0],
                    "ping": 0.01
                });
                let msg = format!("Zp:0-{}:{}", vid, pos_json);
                ai_write_frame(&mut self.tcp, msg.as_bytes())?;
            }
        }
        Ok(())
    }
}

fn stream_handshake<F, G>(tcp: &mut TcpStream, send: F, read: G) -> Result<(), String>
where
    F: Fn(&mut TcpStream, &[u8]) -> Result<(), String>,
    G: Fn(&mut TcpStream) -> Result<Vec<u8>, String>,
{
    tcp.write_all(b"C").map_err(|e| e.to_string())?;
    send(tcp, b"VC2.3.0")?;
    if read(tcp)? != b"A" {
        return Err("unexpected ai handshake A".into());
    }
    send(tcp, b"offline-key")?;
    let _pid = read(tcp)?;
    send(tcp, b"SR")?;
    let _ = read(tcp)?;
    send(tcp, b"Done")?;
    let _u = read(tcp)?;
    let _m = read(tcp)?;
    send(tcp, b"H")?;
    Ok(())
}

fn ai_write_frame(tcp: &mut TcpStream, data: &[u8]) -> Result<(), String> {
    tcp.write_all(&(data.len() as u32).to_le_bytes())
        .map_err(|e| e.to_string())?;
    tcp.write_all(data).map_err(|e| e.to_string())
}

struct Agent {
    cfg: AgentConfig,
    shared: Arc<Shared>,
    rx: Receiver<GameEvent>,
    node: Node,
    local_spawns: HashMap<u16, String>,
    local_player_spawned: bool,
    local_player_vid: Option<u16>,
    local_positions: HashMap<u16, String>,
    local_position_seq: HashMap<u16, u64>,
    local_anchor: Option<(f64, f64)>,
    local_entities: HashMap<u16, EntityId>,
    next_entity: u64,
    next_position_seq: u64,
    remotes: HashMap<PeerId, RemotePlayer>,
    pending_positions: HashMap<(PeerId, EntityId), String>,
    last_snapshot_request: HashMap<PeerId, u64>,
    next_pid: u8,
    next_vid: u16,
    ready: bool,
    /// Id of the currently active launcher connection, if any.
    connection: Option<u64>,
    /// Remaining port-forwarding reports from the background thread.
    nat_rx: Receiver<NatReport>,
    /// Mainline DHT discovery thread; dropping it stops the thread.
    bt_dht: Option<crate::mainline::Handle>,
    /// Second Mainline announce, of the UDP fast-path port: NATed players
    /// punch toward the addresses found there.
    bt_dht_udp: Option<crate::mainline::Handle>,
    /// Last relay-volunteer state written to the log.
    relay_volunteer_logged: bool,
    /// Next STUN query from the fast-path socket.
    next_fast_stun: u64,
    /// Public map player census; dropping it stops the thread.
    map_census: Option<crate::mainline::CensusHandle>,
    /// Request another public port-mapping attempt.
    nat_cmd_tx: mpsc::Sender<ForwardRequest>,
    nat_pending: bool,
    nat_reported: bool,
    /// Where to persist the known-peer cache, if enabled.
    cache_path: Option<PathBuf>,
    last_cache_save: u64,
    cache_loaded: usize,
    dashboard: Arc<Mutex<Dashboard>>,
    actions: web::Actions,
    logs: web::Logs,
    public_endpoint: String,
    /// `<external ip>:<p2p port>` once an internet peer has reached our TCP
    /// port without a UPnP/NAT-PMP mapping (a manual port forward).
    forwarded_endpoint: Option<String>,
    /// Linux ufw is dropping our P2P ports (see `agent::firewall`).
    firewall_warning: Option<String>,
    firewall_warning_logged: Option<String>,
    /// Local port moves after the router reported our port as taken.
    nat_port_moves: u32,
    lan_ip: String,
    p2p_port: u16,
    fast_udp_port: u16,
    explicit_public: bool,
    now: u64,
    pending_restart: Option<(String, String)>,
    /// Set by the dashboard's Quit button; the main loop then says goodbye
    /// to peers and returns, which ends the process.
    quit_requested: bool,
    beammp_launcher: String,
    beammp_state: String,
    beammp_proc: Option<std::process::Child>,
    max_render_cars: u32,
    next_render_rebalance: u64,
    next_world_resync: u64,
    /// True while we have asked the game to re-announce (`Oa:`) a local car
    /// that sends positions but whose `Os` the agent never received.
    announce_requested: bool,
    next_position_keyframe: u64,
    next_anchor_broadcast: u64,
    next_location_announce: u64,
    /// Quarter-cell we last sent Locate for; re-announce when it changes.
    locate_quadrant: Option<(u32, u64)>,
    next_locate_refresh: u64,
    last_game_packet_ms: u64,
    game_packets: u32,
    game_packet_window_ms: u64,
    game_feed_rate: f32,
    game_feed_rate_5s: f32,
    game_fps: Option<f32>,
    game_fps_at_ms: u64,
    traffic_frame: Option<serde_json::Value>,
    traffic_count: usize,
    traffic_record_path: String,
    traffic_relay: Option<TrafficRelay>,
    traffic_vids: HashSet<u16>,
    remote_world_enabled: bool,
    historic_peers: Vec<crate::transport::Endpoint>,
    game_feed_samples: VecDeque<f32>,
    last_render_adjust_ms: u64,
}

impl Agent {
    fn start(cfg: AgentConfig) -> Result<Self, String> {
        if cfg.start_delay_ms > 0 {
            thread::sleep(Duration::from_millis(cfg.start_delay_ms.min(5_000)));
        }
        // A seed-only agent exists purely to bootstrap/relay for other players;
        // it does not need (and should not occupy) a game-facing port.
        let game = if cfg.seed_only {
            None
        } else {
            let listener = TcpListener::bind(("127.0.0.1", cfg.game_port))
                .map_err(|e| format!("failed to bind game TCP port {}: {e}", cfg.game_port))?;
            let game_port = listener.local_addr().map_err(|e| e.to_string())?.port();
            let udp = UdpSocket::bind(("127.0.0.1", game_port))
                .map_err(|e| format!("failed to bind game UDP port {game_port}: {e}"))?;
            Some((listener, udp, game_port))
        };
        let game_port = game
            .as_ref()
            .map(|(_, _, port)| *port)
            .unwrap_or(cfg.game_port);

        let peer_id = if cfg.instance_id.trim().is_empty() {
            let nonce = SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap_or_default()
                .as_nanos();
            PeerId::from_seed(format!("{}|{}|{}", cfg.name, game_port, nonce).as_bytes())
        } else {
            PeerId::from_seed(format!("beammo-instance|{}", cfg.instance_id).as_bytes())
        };
        // Private peers never accept direct connections; the only socket
        // they need is the outbound one to the hub.
        let p2p_bind_host = if cfg.private_mode { "127.0.0.1" } else { "0.0.0.0" };
        let mut transport = bind_in_range(cfg.p2p_port, P2P_TCP_RANGE, |port| {
            TcpTransport::bind(&format!("{p2p_bind_host}:{port}"), peer_id)
        })
        .map_err(|e| format!("failed to bind P2P TCP port {}: {e}", cfg.p2p_port))?;
        let p2p_port = transport.local_addr().map_err(|e| e.to_string())?.port();
        let lan_ip = guess_local_ip();
        let public_endpoint = if cfg.private_mode {
            String::new()
        } else {
            match cfg.public_p2p_endpoint.clone() {
                Some(endpoint) if endpoint.ends_with(":0") => {
                    format!("{}:{}", &endpoint[..endpoint.len() - 2], p2p_port)
                }
                Some(endpoint) => endpoint,
                None => format!("{lan_ip}:{p2p_port}"),
            }
        };
        transport.set_public_endpoint(public_endpoint.clone().into_bytes());

        let full_key = cfg.server_key();
        let session = session_id(&full_key);
        let bt_dht = if cfg.bt_dht && !cfg.private_mode {
            Some(crate::mainline::spawn(
                session,
                Self::endpoint_port(&public_endpoint).unwrap_or(p2p_port),
            ))
        } else {
            None
        };
        // The map browser counts players on every public map swarm. It is
        // read-only (get_peers) but still talks to the public DHT, so it
        // follows the same opt-in as discovery.
        let map_census = if cfg.bt_dht && !cfg.private_mode && !cfg.no_web {
            Some(crate::mainline::spawn_census(
                crate::agent::maps::census_targets(),
            ))
        } else {
            None
        };
        let mut node_config = NodeConfig::new(session);
        node_config.upload_radii = cfg.upload_radii();
        node_config.download_radii = cfg.download_radii();
        node_config.upload_bps = cfg.effective_upload_bps();
        node_config.download_bps = cfg.download_bps;
        node_config.band = cfg.band_config();
        node_config.max_connections = cfg.max_connections;
        node_config.advertise_as_bootstrap = cfg.host || cfg.seed_only;
        node_config.bootstrap_seeds = cfg
            .seed
            .clone()
            .map(|s| s.into_bytes())
            .into_iter()
            .collect();
        // A host forwards relayed frames for NATed joiners. Every non-host uses
        // its seed (plus any --relay endpoints) as its relay path.
        node_config.relay_for_others = cfg.host || cfg.seed_only;
        node_config.use_relays = !cfg.no_relay;
        node_config.relay_via = cfg
            .relay_endpoints()
            .into_iter()
            .map(|s| s.into_bytes())
            .collect();
        node_config.private_mode = cfg.private_mode;

        let mut node = Node::new(peer_id, node_config, Box::new(transport));
        node.set_position(Vec3::ZERO);
        if let Some(token) = &cfg.hub_token {
            node.set_hub_token(token.clone());
        }

        let mut fast_udp_port = 0u16;
        if cfg.punch && !cfg.private_mode {
            match bind_in_range(cfg.p2p_udp_port, P2P_UDP_RANGE, |port| {
                UdpTransport::bind(&format!("0.0.0.0:{port}"), peer_id)
            }) {
                Ok(mut udp) => {
                    fast_udp_port = udp.local_addr().map(|a| a.port()).unwrap_or(0);
                    // Bind to all interfaces but advertise a reachable address;
                    // the seed later replaces this with the NAT-observed one.
                    let advertised = format!("{lan_ip}:{fast_udp_port}");
                    udp.set_public_endpoint(advertised.clone().into_bytes());
                    node.attach_fast_transport(Box::new(udp));
                    println!("P2P_UDP_ENDPOINT={advertised}");
                }
                Err(error) => {
                    eprintln!(
                        "[p2p] UDP fast path disabled (port {}): {error}",
                        cfg.p2p_udp_port
                    );
                }
            }
        }

        let mut cache_path: Option<PathBuf> = None;
        let mut cache_loaded = 0usize;
        if cfg.peer_cache {
            let path = cfg
                .peer_cache_path
                .clone()
                .map(PathBuf::from)
                .unwrap_or_else(|| peers::default_path(session));
            let entries = peers::load(&path, session);
            for entry in &entries {
                node.remember_peer(entry.descriptor.clone(), 0, entry.bootstrap);
            }
            cache_loaded = entries.len();
            println!(
                "PEER_CACHE={} ({cache_loaded} remembered peer(s))",
                path.display()
            );
            cache_path = Some(path);
        }

        let logs = web::new_logs();
        let mode = if cfg.seed_only {
            "seed-only".to_string()
        } else if cfg.host {
            "bootstrap host".to_string()
        } else if cfg.private_mode {
            "private proxy".to_string()
        } else if cfg.seed.is_some() {
            "joiner".to_string()
        } else {
            "standalone".to_string()
        };
        let dashboard = Arc::new(Mutex::new(Dashboard {
            name: beam::sanitize_name(&cfg.name),
            mode: mode.clone(),
            peer_id: peer_hex(peer_id),
            session: format!("{session:#x}"),
            map: cfg.map.clone(),
            game_port: if cfg.seed_only { 0 } else { game_port },
            p2p_endpoint: public_endpoint.clone(),
            p2p_udp_endpoint: if fast_udp_port > 0 {
                format!("{lan_ip}:{fast_udp_port}")
            } else {
                String::new()
            },
            public_endpoint: public_endpoint.clone(),
            cache_path: cache_path
                .as_ref()
                .map(|path| path.display().to_string())
                .unwrap_or_default(),
            cache_loaded,
            relay_hubs: cfg.relay_endpoints(),
            upload_radii: cfg.upload_radii(),
            download_radii: cfg.download_radii(),
            upload_bps: cfg.effective_upload_bps(),
            download_bps: cfg.download_bps,
            ..Dashboard::default()
        }));

        let (tx, rx) = mpsc::channel();
        let shared = Arc::new(Shared {
            cfg: cfg.clone(),
            writer: Mutex::new(None),
            magic: Mutex::new(None),
            next_connection: AtomicU64::new(0),
            players: AtomicU32::new(1),
            nat: Mutex::new(NatReport::default()),
            tx,
        });

        let actions = web::new_actions();
        let mut web_url = String::new();
        if !cfg.no_web {
            if let Some(address) = web::start(
                &cfg.web_bind,
                cfg.web_port,
                dashboard.clone(),
                actions.clone(),
            ) {
                let host = if address.ip().is_unspecified() {
                    lan_ip.clone()
                } else {
                    address.ip().to_string()
                };
                web_url = format!("http://{host}:{}/", address.port());
            }
        }
        if let Ok(mut dashboard) = dashboard.lock() {
            dashboard.web_url = web_url.clone();
        }
        println!("WEB_URL={web_url}");
        if !web_url.is_empty() {
            println!("  dashboard     : {web_url}");
            if cfg.open_dashboard {
                open_dashboard(&web_url);
            }
        }

        let (nat_tx, nat_rx) = mpsc::channel();
        let (nat_cmd_tx, nat_cmd_rx) = mpsc::channel::<ForwardRequest>();
        let nat_attempted =
            !cfg.private_mode && !cfg.no_port_forward && cfg.public_p2p_endpoint.is_none();
        if cfg.private_mode {
            let report = NatReport {
                attempted: false,
                method: "private".to_string(),
                detail: format!(
                    "relay-only via {} (no public endpoint)",
                    cfg.seed.as_deref().unwrap_or("?")
                ),
                ..NatReport::default()
            };
            if let Ok(mut nat) = shared.nat.lock() {
                *nat = report.clone();
            }
            if let Ok(mut dashboard) = dashboard.lock() {
                dashboard.nat = report;
            }
        }
        if nat_attempted {
            let probing = NatReport {
                attempted: true,
                method: "probing".to_string(),
                detail: "UPnP/NAT-PMP discovery in progress".to_string(),
                ..NatReport::default()
            };
            if let Ok(mut nat) = shared.nat.lock() {
                *nat = probing.clone();
            }
            if let Ok(mut dashboard) = dashboard.lock() {
                dashboard.nat = probing;
            }
        }
        let mut nat_pending = false;
        if nat_attempted {
            if let Ok(lan_ipv4) = lan_ip.parse() {
                let request = ForwardRequest {
                    lan_ip: lan_ipv4,
                    tcp_port: p2p_port,
                    udp_port: if fast_udp_port > 0 {
                        Some(fast_udp_port)
                    } else {
                        None
                    },
                    upnp: cfg.upnp,
                    natpmp: cfg.natpmp,
                    stun: cfg.stun,
                };
                if nat_cmd_tx.send(request).is_ok() {
                    nat_pending = true;
                }
            }
        }
        let tx = nat_tx.clone();
        thread::spawn(move || {
            let Ok(mut request) = nat_cmd_rx.recv() else {
                return;
            };
            loop {
                let report = nat::forward(&request);
                let healthy = report.external_ip.is_some()
                    || report.tcp_external_port.is_some()
                    || report.udp_external_port.is_some();
                if tx.send(report).is_err() {
                    return;
                }
                // NAT-PMP leases are short; renew well within the 2h lease.
                match nat_cmd_rx.recv_timeout(Duration::from_secs(if healthy { 1_800 } else { 60 }))
                {
                    Ok(next) => request = next,
                    Err(mpsc::RecvTimeoutError::Timeout) => continue,
                    Err(mpsc::RecvTimeoutError::Disconnected) => return,
                }
            }
        });
        drop(nat_tx);

        if let Some((listener, udp, _)) = game {
            let game_shared = shared.clone();
            thread::spawn(move || game_tcp_main(listener, game_shared));
            let udp_shared = shared.clone();
            thread::spawn(move || game_udp_main(udp, udp_shared));
        }

        // Machine-readable lines for scripts and integration tests.
        if cfg.seed_only {
            println!("GAME_PORT=0");
        } else {
            println!("GAME_PORT={game_port}");
        }
        println!("P2P_ENDPOINT={public_endpoint}");
        if cfg.private_mode {
            println!("P2P_UDP_ENDPOINT=");
            println!(
                "PRIVATE_VIA={}",
                cfg.seed.as_deref().unwrap_or("(missing hub)")
            );
        }
        println!("BeamMMO P2P agent");
        println!(
            "  player        : {} ({})",
            beam::sanitize_name(&cfg.name),
            cfg.role
        );
        println!("  map           : {}", cfg.map);
        println!(
            "  session       : {} (id {:#x})",
            full_key,
            session_id(&full_key)
        );
        if cfg.seed_only {
            println!("  game port     : (none — seed-only mode)");
        } else {
            println!("  game port     : {game_port}  <- BeamMP Direct Connect address");
        }
        if cfg.private_mode {
            println!(
                "  p2p endpoint  : private via {} (no public socket)",
                cfg.seed.as_deref().unwrap_or("?")
            );
            if cfg.hub_token.is_none() {
                println!(
                    "  NOTE          : no BEAM_HUB_TOKEN/--hub-token; the hub rejects if accounts are required"
                );
            }
        } else {
            println!("  p2p endpoint  : {public_endpoint} (bound 0.0.0.0:{p2p_port})");
        }
        if cfg.seed_only {
            println!("  mode          : SEED ONLY (relays NATed peers, no local game)");
        } else if cfg.host {
            println!("  mode          : BOOTSTRAP HOST (relays NATed peers)");
        } else if cfg.private_mode {
            println!("  mode          : PRIVATE (all peer traffic relayed through the hub)");
        } else if let Some(seed) = &cfg.seed {
            println!("  seed          : {seed}");
        } else {
            println!("  seed          : (none — this agent will only see itself)");
        }
        if cfg.no_relay {
            println!("  relay         : disabled");
        } else if !cfg.relay_endpoints().is_empty() {
            println!("  relay         : {}", cfg.relay_endpoints().join(", "));
        }
        if cfg.punch {
            println!("  p2p udp       : {lan_ip}:{fast_udp_port} (hole punching)");
        }
        if !nat_attempted {
            if cfg.public_p2p_endpoint.is_some() {
                println!("  port forward  : skipped (manual --public-endpoint)");
            } else {
                println!("  port forward  : disabled");
            }
        } else {
            println!("  port forward  : probing UPnP/NAT-PMP in the background");
        }
        println!(
            "  upload        : {} B/s target ({} per radius)",
            cfg.effective_upload_bps(),
            cfg.effective_upload_bps() / 3
        );
        println!(
            "  download      : {} B/s target ({} per radius)",
            cfg.download_bps,
            cfg.download_bps / 3
        );
        println!(
            "  radii         : up {}/{}/{} m · down {}/{}/{} m",
            cfg.upload_realtime,
            cfg.upload_lowfreq,
            cfg.upload_gossip,
            cfg.download_realtime,
            cfg.download_lowfreq,
            cfg.download_gossip
        );
        if cfg.host {
            let advertised = public_endpoint
                .rsplit_once(':')
                .map(|(host, _)| host)
                .unwrap_or("");
            if advertised == "127.0.0.1" || is_private_ip(advertised) {
                println!("  NOTE          : host advertises {public_endpoint}");
                println!("                  LAN players can use this address as-is.");
                println!(
                    "                  Internet players need TCP {p2p_port} port-forwarded and"
                );
                println!("                  --public-endpoint <public-ip>:{p2p_port}.");
                println!(
                    "                  Without a forward, host a reachable seed instead; NATed"
                );
                println!("                  joiners are relayed through it once they can connect.");
            }
        }
        if !cfg.seed_only {
            println!("  HOW TO PLAY   :");
            println!("    1. Start the BeamMP Launcher, then BeamNG.drive.");
            println!("    2. BeamMP -> Direct Connect -> 127.0.0.1:{game_port}");
            if !cfg.host {
                if let Some(seed) = &cfg.seed {
                    println!("    3. The agent joins the swarm through {seed}.");
                } else {
                    println!("    3. No --seed given: you are alone in this session.");
                }
            }
        } else {
            println!("  Share this P2P endpoint as --seed with every player.");
        }
        web::push_log(&logs, format!("agent started as {mode}"));
        if let Some(seed) = &cfg.seed {
            web::push_log(&logs, format!("seed {seed}"));
        }
        if cache_path.is_some() {
            web::push_log(&logs, format!("peer cache: {cache_loaded} loaded"));
        }
        println!();

        let explicit_public = cfg.public_p2p_endpoint.is_some();
        let max_render_cars = cfg.max_render_cars;
        let beammp_launcher = find_beammp_launcher(cfg.beammp_launcher.as_deref());
        let beammp_state = if beammp_launcher.is_empty() {
            "not found".to_string()
        } else {
            "ready".to_string()
        };
        if let Ok(mut dashboard) = dashboard.lock() {
            dashboard.beammp_launcher = beammp_launcher.clone();
            dashboard.beammp_state = beammp_state.clone();
        }
        if let Some(user_path) = beamng_user_path() {
            match install_native_mod(&user_path) {
                Ok(true) => {
                    println!("  BeamMMO client : native mod installed");
                    web::push_log(&logs, "BeamMMO native mod installed");
                }
                Ok(false) => {}
                Err(error) => {
                    println!("  BeamMMO client : not installed: {error}");
                    web::push_log(&logs, format!("BeamMMO native mod not installed: {error}"));
                }
            }
        }

        Ok(Self {
            cfg,
            shared,
            rx,
            node,
            local_spawns: HashMap::new(),
            local_player_spawned: false,
            local_player_vid: None,
            local_positions: HashMap::new(),
            local_position_seq: HashMap::new(),
            local_anchor: None,
            local_entities: HashMap::new(),
            next_entity: 0,
            next_position_seq: 0,
            remotes: HashMap::new(),
            pending_positions: HashMap::new(),
            last_snapshot_request: HashMap::new(),
            next_pid: 1,
            next_vid: 0,
            ready: false,
            connection: None,
            nat_rx,
            bt_dht,
            bt_dht_udp: None,
            relay_volunteer_logged: false,
            next_fast_stun: 0,
            map_census,
            nat_cmd_tx,
            nat_pending,
            nat_reported: false,
            cache_path,
            last_cache_save: 0,
            cache_loaded,
            dashboard,
            actions,
            logs,
            public_endpoint,
            forwarded_endpoint: None,
            firewall_warning: None,
            firewall_warning_logged: None,
            nat_port_moves: 0,
            lan_ip,
            p2p_port,
            fast_udp_port,
            explicit_public,
            now: 0,
            pending_restart: None,
            quit_requested: false,
            beammp_launcher,
            beammp_state,
            beammp_proc: None,
            max_render_cars,
            next_render_rebalance: 0,
            next_world_resync: 0,
            announce_requested: false,
            next_position_keyframe: 0,
            next_anchor_broadcast: 0,
            next_location_announce: 0,
            locate_quadrant: None,
            next_locate_refresh: 0,
            last_game_packet_ms: 0,
            game_packets: 0,
            game_packet_window_ms: 0,
            game_feed_rate: 0.0,
            game_feed_rate_5s: 0.0,
            game_fps: None,
            game_fps_at_ms: 0,
            traffic_frame: None,
            traffic_count: 0,
            traffic_record_path: String::new(),
            traffic_relay: None,
            traffic_vids: HashSet::new(),
            remote_world_enabled: true,
            historic_peers: Vec::new(),
            game_feed_samples: VecDeque::new(),
            last_render_adjust_ms: 0,
        })
    }

    fn log(&self, message: impl Into<String>) {
        web::push_log(&self.logs, message);
    }

    /// Public player census for the dashboard map browser.
    fn maps_info(&self) -> web::MapsInfo {
        let current = self.cfg.map_name();
        let mut info = web::MapsInfo {
            enabled: self.map_census.is_some(),
            ..web::MapsInfo::default()
        };
        for map in crate::agent::maps::MAPS {
            info.rows.push(web::MapRow {
                id: map.id.to_string(),
                label: map.label.to_string(),
                key: crate::agent::maps::public_key(map.id),
                players: None,
                addresses: Vec::new(),
                current: map.id == current,
            });
        }
        if let Some(handle) = &self.map_census {
            if let Ok(snapshot) = handle.snapshot.lock() {
                info.running = snapshot.running;
                info.nodes = snapshot.nodes;
                info.queries = snapshot.queries;
                info.responses = snapshot.responses;
                info.note = snapshot.note.clone();
                if snapshot.finished_epoch_ms > 0 {
                    let now = SystemTime::now()
                        .duration_since(UNIX_EPOCH)
                        .unwrap_or_default()
                        .as_millis() as u64;
                    info.updated_age_ms = now.saturating_sub(snapshot.finished_epoch_ms);
                }
                let mut total = 0u32;
                for (index, (row, count)) in
                    info.rows.iter_mut().zip(snapshot.counts.iter()).enumerate()
                {
                    row.players = count.map(|count| count as u32);
                    if let Some(peers) = snapshot.peers.get(index) {
                        row.addresses = peers.iter().map(|addr| addr.to_string()).collect();
                    }
                    total = total.saturating_add(row.players.unwrap_or(0));
                }
                info.total = total;
            }
        } else if self.cfg.private_mode {
            info.note = "private mode: public map counts are unavailable".to_string();
        } else if !self.cfg.bt_dht {
            info.note = "Mainline DHT is off".to_string();
        }
        info
    }

    fn refresh_dashboard(&self) {
        let mut dashboard = match self.dashboard.lock() {
            Ok(dashboard) => dashboard,
            Err(_) => return,
        };
        dashboard.version = env!("CARGO_PKG_VERSION").to_string();
        dashboard.uptime_ms = self.now;
        dashboard.stats = self.node.stats();
        dashboard.relaying = self.node.relaying_for_others();
        dashboard.upload_radii = self.node.upload_radii();
        dashboard.download_radii = self.node.download_radii();
        dashboard.upload_bps = self.node.upload_bps();
        dashboard.download_bps = self.node.download_bps();
        dashboard.bands = self.node.bands();
        dashboard.p2p_port = self.p2p_port;
        dashboard.p2p_udp_port = self.fast_udp_port;
        dashboard.config_path = AgentConfig::config_path().display().to_string();
        dashboard.key = self.cfg.key.clone();
        dashboard.server_key = self.cfg.server_key();
        dashboard.beammp_launcher = self.beammp_launcher.clone();
        dashboard.max_render_cars = self.max_render_cars;
        dashboard.rendered_cars = self.rendered_cars() as u32;
        dashboard.auto_render = self.cfg.auto_render;
        dashboard.bt_dht = self.bt_dht.is_some();
        dashboard.render_target_ups = self.cfg.render_target_ups;
        dashboard.render_target_fps = self.cfg.render_target_fps;
        dashboard.simplify_remote_vehicles = self.cfg.simplify_remote_vehicles;
        dashboard.traffic_cars = self.traffic_count as u32;
        dashboard.traffic_record_path = self.traffic_record_path.clone();
        dashboard.game_feed_age_ms = if self.connection.is_some() {
            self.now.saturating_sub(self.last_game_packet_ms)
        } else {
            0
        };
        dashboard.game_feed_rate = self.game_feed_rate;
        dashboard.game_feed_rate_5s = self.game_feed_rate_5s;
        dashboard.peer_max_age_s = dashboard
            .peers
            .iter()
            .map(|peer| peer.last_heard_age_s)
            .max()
            .unwrap_or(0);
        // Prefer the live FPS reported by the game itself. Fall back to the
        // BeamNG log line when the native client has not sent one recently.
        if let Some(fps) = self.game_fps {
            let age_ms = self.now.saturating_sub(self.game_fps_at_ms);
            if age_ms <= 3_000 {
                dashboard.fps = Some(fps);
                dashboard.fps_age_s = 0;
            } else {
                match read_beamng_fps() {
                    Some((fps, age_s)) => {
                        dashboard.fps = Some(fps);
                        dashboard.fps_age_s = age_s;
                    }
                    None => {
                        dashboard.fps = None;
                        dashboard.fps_age_s = 0;
                    }
                }
            }
        } else {
            match read_beamng_fps() {
                Some((fps, age_s)) => {
                    dashboard.fps = Some(fps);
                    dashboard.fps_age_s = age_s;
                }
                None => {
                    dashboard.fps = None;
                    dashboard.fps_age_s = 0;
                }
            }
        }
        dashboard.beammp_state = if self.connection.is_some() {
            "game connected".to_string()
        } else {
            self.beammp_state.clone()
        };
        dashboard.public_endpoint = self.public_endpoint.clone();
        // The advertised TCP address changes after UPnP/NAT-PMP, a detected
        // manual forward or a swarm swap; show the one peers are given.
        if !self.public_endpoint.is_empty() {
            dashboard.p2p_endpoint = self.public_endpoint.clone();
        }
        let warning = if self.node.public_inbound_seen() {
            // Someone on the internet reached us: the firewall lets it through.
            String::new()
        } else {
            self.firewall_warning.clone().unwrap_or_default()
        };
        dashboard.ufw_command =
            crate::agent::firewall::command_from_warning(&warning).to_string();
        dashboard.firewall_warning = warning;
        dashboard.p2p_udp_endpoint =
            String::from_utf8_lossy(self.node.fast_public_endpoint()).to_string();
        let nat = self
            .shared
            .nat
            .lock()
            .map(|nat| nat.clone())
            .unwrap_or_default();
        dashboard.nat = nat.clone();
        let private = self.cfg.private_mode;
        let tcp = if private {
            String::new()
        } else {
            self.public_endpoint.clone()
        };
        let udp = String::from_utf8_lossy(self.node.fast_public_endpoint()).to_string();
        let hosting = self.node.hosting();
        let internet = !private
            && (self.explicit_public
                || nat.tcp_external_port.is_some()
                || self.forwarded_endpoint.is_some()
                || self.node.public_inbound_seen());
        let seed = tcp.clone();
        let command = if private || seed.is_empty() {
            String::new()
        } else {
            format!(
                "--seed {} --key {} --map {}",
                seed, self.cfg.key, self.cfg.map
            )
        };
        let note = if private {
            "Private mode: no public bootstrap address. Other players reach you through the hub."
                .to_string()
        } else if internet {
            "Public bootstrap address — give this to another player.".to_string()
        } else if nat.method == "probing" || self.nat_pending {
            "Requesting a public port mapping from the router…".to_string()
        } else if hosting {
            "Hosting on the LAN; this address is not internet-reachable yet.".to_string()
        } else {
            "Not public yet. Open to internet or use a VPS hub.".to_string()
        };
        dashboard.bootstrap = web::BootstrapInfo {
            tcp,
            udp,
            seed,
            command,
            key: self.cfg.server_key(),
            map: self.cfg.map.clone(),
            hosting,
            private,
            internet,
            note,
        };
        dashboard.logs = web::recent_logs(&self.logs);
        let dht_stats = self.node.dht_stats();
        let mainline = self
            .bt_dht
            .as_ref()
            .and_then(|h| h.stats.lock().ok().map(|stats| stats.clone()))
            .unwrap_or_default();
        let dht_key = if dht_stats.location_key == 0 {
            String::new()
        } else {
            Self::location_key_base64(dht_stats.location_key)
        };
        dashboard.dht = web::DhtInfo {
            location_key: dht_key,
            announcements: dht_stats.announcements,
            locate_messages: dht_stats.locate_messages,
            received: dht_stats.received,
            forwarded: dht_stats.forwarded,
            bootstraps: dht_stats.bootstraps,
            duplicates: dht_stats.duplicates,
            expired_keys: dht_stats.expired_keys,
            full_rebuilds: dht_stats.full_rebuilds,
            partial_rebuilds: dht_stats.partial_rebuilds,
            keepalive_contacts: dht_stats.keepalive_contacts,
            keepalives: dht_stats.keepalives,
            last_announce_age_ms: if dht_stats.last_announce_ms == 0 {
                0
            } else {
                self.now.saturating_sub(dht_stats.last_announce_ms)
            },
            buckets: dht_stats.buckets,
            non_empty_buckets: dht_stats.non_empty_buckets,
            contacts: dht_stats.contacts,
            findnode_sent: dht_stats.findnode_sent,
            findnode_received: dht_stats.findnode_received,
            connect_sent: dht_stats.connect_sent,
            connect_forwarded: dht_stats.connect_forwarded,
            connect_answered: dht_stats.connect_answered,
            mainline_nodes: mainline.nodes,
            mainline_queries: mainline.queries,
            mainline_responses: mainline.responses,
            mainline_tokens: mainline.tokens,
            mainline_values: mainline.values,
            mainline_announces: mainline.announces,
            mainline_cycles: mainline.cycles,
            mainline_nodes6: mainline.nodes6,
            mainline_timeouts: mainline.timeouts,
            mainline_incoming: mainline.incoming,
            mainline_stored: mainline.stored,
            mainline_external_ip: mainline.external_ip.clone(),
            mainline_announce_port: mainline.announce_port,
            mainline_pending: self.node.transient_seed_count(),
            mainline_answered: self.node.transient_seed_stats().0,
            mainline_dropped: self.node.transient_seed_stats().1,
            mainline_last_cycle_age_ms: if mainline.last_cycle_epoch_ms == 0 {
                0
            } else {
                let now = std::time::SystemTime::now()
                    .duration_since(std::time::UNIX_EPOCH)
                    .unwrap_or_default()
                    .as_millis() as u64;
                now.saturating_sub(mainline.last_cycle_epoch_ms)
            },
        };
        dashboard.maps = self.maps_info();
        let local_position = self.local_game_position();
        dashboard.peers = self
            .node
            .peers()
            .into_iter()
            .map(|peer| {
                let remote = self.remotes.get(&peer.id);
                let id = peer_hex(peer.id);
                // P2P node positions and vehicle positions are in different
                // floating-origin frames on BeamNG.Earth. Prefer the nearest
                // anchor-transformed vehicle, then fall back to the P2P node.
                let nearest_vehicle = remote.and_then(|player| {
                    player
                        .vehicles
                        .values()
                        .filter_map(|vehicle| {
                            let position =
                                self.remote_vehicle_local_position(vehicle, player.anchor)?;
                            Some((local_position.distance(position), position))
                        })
                        .min_by(|a, b| a.0.total_cmp(&b.0))
                });
                PeerRow {
                    short: short_peer(&id),
                    id,
                    name: remote.map(|player| player.name.clone()).unwrap_or_default(),
                    pid: remote.map(|player| player.pid),
                    distance: nearest_vehicle.map(|(d, _)| d).unwrap_or(peer.distance),
                    tier: peer.tier.as_str().to_string(),
                    send_tier: peer.send_tier.as_str().to_string(),
                    recv_tier: peer.recv_tier.as_str().to_string(),
                    active: peer.active,
                    connected: peer.connected,
                    relayed: peer.relayed,
                    relay_only: peer.relay_only,
                    fast: peer.fast,
                    last_heard_age_s: self.now.saturating_sub(peer.last_heard_ms) / 1000,
                    position: nearest_vehicle.map(|(_, p)| [p.x, p.y, p.z]).unwrap_or([
                        peer.position.x,
                        peer.position.y,
                        peer.position.z,
                    ]),
                    udp_endpoint: String::from_utf8_lossy(&peer.udp_endpoint).to_string(),
                    location_key: peer
                        .location_key
                        .map(Self::location_key_base64)
                        .unwrap_or_default(),
                }
            })
            .collect();
        let mut locals: Vec<VehicleRow> = self
            .local_positions
            .iter()
            .map(|(vid, json)| VehicleRow {
                vid: *vid,
                position: beam::extract_pos(json),
                spawned: self.local_spawns.contains_key(vid),
            })
            .collect();
        locals.sort_by_key(|vehicle| vehicle.vid);
        dashboard.locals = locals;
        let mut remotes: Vec<RemoteRow> = self
            .remotes
            .iter()
            .map(|(id, player)| {
                let id = peer_hex(*id);
                RemoteRow {
                    short: short_peer(&id),
                    id,
                    name: player.name.clone(),
                    pid: player.pid,
                    visible: player.visible,
                    vehicles: player.vehicles.len(),
                    rendered: player
                        .vehicles
                        .values()
                        .filter(|vehicle| vehicle.injected)
                        .count() as u32,
                }
            })
            .collect();
        remotes.sort_by_key(|remote| remote.pid);
        dashboard.remotes = remotes;
        dashboard.cache_loaded = self.cache_loaded;
    }

    /// Clean exit: Bye to every peer (they drop our cars at once instead of
    /// waiting out the silence timeout), a few ticks to flush it, and a last
    /// peer-cache save. Returning from `run` ends the process with status 0.
    fn shutdown(&mut self, start: Instant) -> Result<(), String> {
        let told = self.node.leave();
        for _ in 0..10 {
            thread::sleep(Duration::from_millis(20));
            self.now = start.elapsed().as_millis() as u64;
            let _ = self.node.tick(self.now);
        }
        if self.cache_path.is_some() {
            self.save_peer_cache();
        }
        self.log(format!("stopped: said goodbye to {told} peer(s)"));
        println!("BeamMMO stopped.");
        Ok(())
    }

    fn run(mut self) -> Result<(), String> {
        let start = Instant::now();
        let mut next_status = 10_000u64;
        let mut next_dashboard = 0u64;
        let mut next_stats = 0u64;
        self.refresh_dashboard();
        loop {
            thread::sleep(Duration::from_millis(20));
            self.now = start.elapsed().as_millis() as u64;

            while let Ok(event) = self.rx.try_recv() {
                self.handle_game_event(event);
            }
            while let Ok(report) = self.nat_rx.try_recv() {
                self.apply_nat_report(report);
            }
            self.handle_dashboard_actions();
            if self.quit_requested {
                return self.shutdown(start);
            }
            let found: Vec<std::net::SocketAddr> = self
                .bt_dht
                .as_ref()
                .map(|h| h.rx.try_iter().collect())
                .unwrap_or_default();
            for addr in found {
                // Temporary: a few dial attempts, never stored or used as relay.
                self.log(format!("Mainline DHT peer {addr}"));
                self.node.add_transient_seed(addr.to_string().into_bytes());
            }
            let found_udp: Vec<std::net::SocketAddr> = self
                .bt_dht_udp
                .as_ref()
                .map(|h| h.rx.try_iter().collect())
                .unwrap_or_default();
            for addr in found_udp {
                // Both NATed: punch a UDP path for a few seconds.
                self.log(format!("Mainline DHT UDP peer {addr}"));
                self.node.add_transient_punch(addr.to_string().into_bytes());
            }
            self.poll_beammp();
            if self.cfg.ai_traffic
                && !self.cfg.seed_only
                && !self.cfg.map.is_empty()
                && self.traffic_relay.is_none()
            {
                match TrafficRelay::start(&self.cfg) {
                    Ok(relay) => {
                        self.traffic_relay = Some(relay);
                        self.log("AI traffic group started");
                    }
                    Err(error) => {
                        self.log(format!("AI traffic group unavailable: {error}"));
                    }
                }
            }
            if self.now >= self.next_render_rebalance {
                self.next_render_rebalance = self.now + 2_000;
                self.auto_adjust_render();
                self.enforce_render_cap();
            }
            if self.now >= self.next_anchor_broadcast {
                self.next_anchor_broadcast = self.now + 5_000;
                if let Some((lat, lon)) = self.local_anchor {
                    self.node.broadcast_app(
                        AppMsg::Anchor { lat, lon }.encode(),
                        Tier::LowFreq,
                        true,
                    );
                }
            }
            if self.now >= self.next_location_announce {
                self.next_location_announce = self.now + 5_000;
                self.refresh_all_peer_node_positions();
                if let Some(key) = self.local_location_key() {
                    self.node.set_earth_keys(self.local_anchor.is_some());
                    self.node.set_location_key(key);
                    let b64 = Self::location_key_base64(key);
                    // Locate is a flood-limited routing hint: send it only
                    // when we enter another quarter-cell (the neighbour set
                    // changes), plus a slow refresh for late joiners.
                    // Search scale: smallest area holding at least
                    // max(max cars to render, 8) known players. A render cap
                    // of 0 (unlimited) uses the minimum.
                    let known = self.node.known_location_keys();
                    let target = (self.max_render_cars as usize)
                        .max(crate::dht::MIN_NEIGHBOUR_TARGET);
                    let level = crate::dht::neighbour_level(key, &known, target);
                    // A cell hierarchy only makes sense once a cell is
                    // crowded enough to hit the K = 8 response cap; it starts
                    // at the smallest cell holding 8 known players, not at the
                    // (possibly larger) render target. Sparse swarms rely on
                    // the exact-key lookup and Locate.
                    let cell_want = crate::dht::MIN_NEIGHBOUR_TARGET;
                    let cell_level = if known.len() >= cell_want {
                        crate::dht::cell_level(key, &known, cell_want)
                    } else {
                        0
                    };
                    let quadrant = (level, crate::dht::cell_quadrant(key, level));
                    if self.locate_quadrant != Some(quadrant) || self.now >= self.next_locate_refresh {
                        let neighbours = crate::dht::corner_neighbour_keys(key, level);
                        let sent =
                            self.node
                                .announce_location(key, &neighbours, cell_level);
                        if sent > 0 {
                            self.locate_quadrant = Some(quadrant);
                            self.next_locate_refresh = self.now + 30_000;
                            let (cx, cy) =
                                crate::dht::base_cell_m(key, self.local_anchor.is_some());
                            let scale = (1u64 << level) as f64;
                            self.log(format!(
                                "DHT announce {b64} level={level} query={cell_level} (cell {:.2}x{:.2} m, target {target} of {} known player(s)) -> {sent} Locate(s), {} neighbour cell(s)",
                                cx * scale,
                                cy * scale,
                                known.len(),
                                neighbours.len()
                            ));
                        }
                    }
                    send_game_text(&self.shared, &format!("E:onBeamMMOSetLocation:{b64}"));
                }
            }
            if self.now >= self.next_world_resync {
                self.next_world_resync = self.now + 5_000;
                self.request_missing_local_spawns();
                self.detect_forwarded_port();
                self.check_host_firewall();
                self.update_relay_volunteer();
                self.ensure_udp_dht();
                if self.cfg.stun
                    && self.cfg.punch
                    && !self.cfg.private_mode
                    && self.now >= self.next_fast_stun
                {
                    // Two servers on different IPs: our public UDP address and
                    // whether our NAT is cone or symmetric.
                    self.next_fast_stun = self.now + 60_000;
                    self.node.query_fast_stun(FAST_STUN_SERVERS);
                }
                if !self.local_spawns.is_empty() {
                    let peers: Vec<PeerId> = self
                        .node
                        .peers()
                        .into_iter()
                        .filter(|peer| peer.active)
                        .map(|peer| peer.id)
                        .collect();
                    for peer in peers {
                        let snapshot = self.build_snapshot();
                        self.node.send_app(peer, snapshot);
                    }
                }
            }
            if let Some((key, map)) = self.pending_restart.take() {
                self.restart_with_session(&key, &map);
            }

            let events = self.node.tick(self.now);
            for event in events {
                self.handle_node_event(event);
            }

            if self.cache_path.is_some() && self.now.saturating_sub(self.last_cache_save) >= 5_000 {
                self.last_cache_save = self.now;
                self.save_peer_cache();
            }

            if self.now >= next_stats {
                next_stats = self.now + 1_000;
                if self.connection.is_some() {
                    self.send_local_stats();
                }
            }

            if self.now >= next_dashboard {
                next_dashboard = self.now + 500;
                self.refresh_dashboard();
            }

            if self.cfg.verbose && self.now >= next_status {
                next_status = self.now + 10_000;
                let stats = self.node.stats();
                println!(
                    "[p2p] peers={} active={} rt={} lf={} gossip={} relayed={} fast={} cached={} up={}KiB/s down={}KiB/s sent={}KiB dropped={}KiB",
                    stats.peers_known,
                    stats.active,
                    stats.realtime,
                    stats.lowfreq,
                    stats.gossip,
                    stats.relayed,
                    stats.fast_paths,
                    self.cache_loaded,
                    self.node.bands().upload.iter().map(|b| b.used_bps as u64).sum::<u64>() / 1024,
                    self.node.bands().download.iter().map(|b| b.used_bps as u64).sum::<u64>() / 1024,
                    stats.bytes_sent / 1024,
                    stats.bytes_dropped / 1024
                );
            }
        }
    }

    fn save_peer_cache(&self) {
        let Some(path) = &self.cache_path else {
            return;
        };
        let entries: Vec<(PeerDescriptor, u64, bool)> = self
            .node
            .export_peers()
            .into_iter()
            .map(|known| (known.descriptor, known.last_seen_ms, known.bootstrap))
            .collect();
        if let Err(error) = peers::save(path, self.node.config().session, self.now, &entries) {
            if self.cfg.verbose {
                eprintln!("[cache] could not save {}: {error}", path.display());
            }
            self.log(format!("cache save failed: {error}"));
        }
    }

    fn handle_dashboard_actions(&mut self) {
        let actions: Vec<web::DashboardAction> = self
            .actions
            .lock()
            .map(|mut queue| queue.drain(..).collect())
            .unwrap_or_default();
        for action in actions {
            match action {
                web::DashboardAction::AddBootstrap(raw) => {
                    if self.cfg.private_mode {
                        self.log("private mode cannot dial a bootstrap directly; use the hub");
                        continue;
                    }
                    let raw = raw.trim();
                    let address = raw
                        .strip_prefix("--seed")
                        .unwrap_or(raw)
                        .split_whitespace()
                        .next()
                        .unwrap_or("");
                    if address.is_empty() || !address.contains(':') {
                        self.log(format!("invalid bootstrap address: {raw}"));
                        continue;
                    }
                    self.node.add_bootstrap_seed(address.as_bytes().to_vec());
                    self.cfg.seed = Some(address.to_string());
                    match self.cfg.save() {
                        Ok(()) => self.log(format!("bootstrap saved for future starts: {address}")),
                        Err(error) => {
                            self.log(format!("bootstrap active but could not save: {error}"))
                        }
                    }
                }
                web::DashboardAction::OpenInternet => {
                    if self.cfg.private_mode {
                        self.log("private mode cannot open a public endpoint");
                        continue;
                    }
                    let Some(lan_ip) = self.lan_ip.parse::<std::net::Ipv4Addr>().ok() else {
                        self.log("cannot open to internet: no usable LAN IPv4 address");
                        continue;
                    };
                    self.node.set_hosting(true);
                    let request = ForwardRequest {
                        lan_ip,
                        tcp_port: self.p2p_port,
                        udp_port: if self.fast_udp_port > 0 {
                            Some(self.fast_udp_port)
                        } else {
                            None
                        },
                        upnp: true,
                        natpmp: true,
                        stun: true,
                    };
                    let probing = NatReport {
                        attempted: true,
                        method: "probing".to_string(),
                        detail: "public port mapping requested".to_string(),
                        ..NatReport::default()
                    };
                    if let Ok(mut nat) = self.shared.nat.lock() {
                        *nat = probing.clone();
                    }
                    if let Ok(mut dashboard) = self.dashboard.lock() {
                        dashboard.nat = probing;
                    }
                    if self.nat_cmd_tx.send(request).is_ok() {
                        self.nat_pending = true;
                        self.log("opening public hosting: requesting port mapping");
                    } else {
                        self.log("opening public hosting failed: NAT worker is not running");
                    }
                }
                web::DashboardAction::SetBandwidth {
                    upload_bps,
                    download_bps,
                } => {
                    self.cfg.upload_bps = upload_bps;
                    self.cfg.download_bps = download_bps;
                    self.node.set_upload_bps(upload_bps);
                    self.node.set_download_bps(download_bps);
                    if let Err(error) = self.cfg.save() {
                        self.log(format!("could not save config: {error}"));
                    }
                    self.log(format!(
                        "bandwidth targets set: upload {} KiB/s, download {} KiB/s",
                        upload_bps / 1024,
                        download_bps / 1024
                    ));
                }
                web::DashboardAction::SwitchSession { key, map } => {
                    self.log(format!("switching session to key '{key}' on {map}"));
                    self.cfg.key = key.clone();
                    self.cfg.map = map.clone();
                    if let Err(error) = self.cfg.save() {
                        self.log(format!("could not save config: {error}"));
                    }
                    self.pending_restart = Some((key, map));
                }
                web::DashboardAction::SetNetworkPorts {
                    p2p_port,
                    p2p_udp_port,
                } => {
                    self.cfg.p2p_port = p2p_port;
                    self.cfg.p2p_udp_port = p2p_udp_port;
                    if let Err(error) = self.cfg.save() {
                        self.log(format!("could not save config: {error}"));
                    }
                    self.log(format!(
                        "network ports: TCP {p2p_port}, UDP {p2p_udp_port}; restarting"
                    ));
                    self.pending_restart = Some((self.cfg.key.clone(), self.cfg.map.clone()));
                }
                web::DashboardAction::SetName(name) => {
                    self.cfg.name = name.clone();
                    if let Err(error) = self.cfg.save() {
                        self.log(format!("could not save config: {error}"));
                    }
                    self.log(format!("player name: {name}; restarting"));
                    self.pending_restart = Some((self.cfg.key.clone(), self.cfg.map.clone()));
                }
                web::DashboardAction::Quit => {
                    self.log("quit requested from the dashboard");
                    self.quit_requested = true;
                }
                web::DashboardAction::LaunchBeamMp => {
                    self.launch_beammp();
                }
                web::DashboardAction::RefreshMaps => {
                    if let Some(handle) = &self.map_census {
                        handle.request_refresh();
                        self.log("map census: refresh requested");
                    } else {
                        self.log("map census unavailable (Mainline DHT disabled)");
                    }
                }
                web::DashboardAction::SetMaxRenderCars(max_cars) => {
                    self.cfg.auto_render = false;
                    self.cfg.max_render_cars = max_cars;
                    self.max_render_cars = max_cars;
                    if let Err(error) = self.cfg.save() {
                        self.log(format!("could not save config: {error}"));
                    }
                    self.enforce_render_cap();
                    self.log(if max_cars == 0 {
                        "manual render cap: all remote cars".to_string()
                    } else {
                        format!("manual render cap: {max_cars} car(s)")
                    });
                }
                web::DashboardAction::SetSimplifyRemote(enabled) => {
                    self.cfg.simplify_remote_vehicles = enabled;
                    if let Err(error) = self.cfg.save() {
                        self.log(format!("could not save config: {error}"));
                    }
                    send_game_text(
                        &self.shared,
                        &format!("BMMConfig:simplify={}", u8::from(enabled)),
                    );
                    self.log(if enabled {
                        "remote vehicles: simplified physics (next spawn)"
                    } else {
                        "remote vehicles: full physics (next spawn)"
                    });
                }
                web::DashboardAction::SetRenderAuto {
                    enabled,
                    target_ups,
                    target_fps,
                } => {
                    self.cfg.auto_render = enabled;
                    self.cfg.render_target_ups = target_ups.max(1);
                    self.cfg.render_target_fps = target_fps.max(1);
                    self.log(if enabled {
                        format!("auto render enabled: target {target_ups} updates/s")
                    } else {
                        "auto render disabled".to_string()
                    });
                    self.auto_adjust_render();
                    self.enforce_render_cap();
                }
            }
        }
    }

    fn poll_beammp(&mut self) {
        // BeamNG may have been closed by Steam, the OS, or the user. The agent
        // does not always own a child handle (for example after an agent
        // restart), so detect the process globally too.
        if matches!(self.beammp_state.as_str(), "running" | "launched") && !beamng_is_running() {
            self.beammp_proc = None;
            self.beammp_state = "not running".to_string();
            self.log("BeamNG closed; agent is no longer attached to a game");
            return;
        }
        let outcome = match self.beammp_proc.as_mut() {
            Some(child) => child.try_wait(),
            None => return,
        };
        match outcome {
            Ok(Some(status)) => {
                self.beammp_proc = None;
                self.beammp_state = if status.success() {
                    "exited".to_string()
                } else {
                    format!("exited ({status})")
                };
            }
            Ok(None) => {
                if self.beammp_state == "launched" {
                    self.beammp_state = "running".to_string();
                }
            }
            Err(error) => {
                self.beammp_proc = None;
                self.beammp_state = format!("error: {error}");
            }
        }
    }

    fn launch_beammp(&mut self) {
        self.launch_beamng();
    }

    fn launch_beamng(&mut self) {
        if beamng_is_running() {
            self.beammp_state = "running".to_string();
            self.log("BeamNG is already running; refusing to launch a second instance");
            return;
        }
        // BeamNG's mod manager may prune the mounted zip after loading it. Put
        // it back before every launch so the native client is always present.
        if let Some(user_path) = beamng_user_path() {
            if let Err(error) = install_native_mod(&user_path) {
                self.log(format!(
                    "could not refresh native mod before launch: {error}"
                ));
            }
            clear_beamng_cef_lock(&user_path);
        }
        let Some(game) = find_beamng_game() else {
            self.beammp_state = "error: BeamNG not found".to_string();
            self.log("could not find BeamNG.drive; launch it from Steam");
            return;
        };
        let mut command = std::process::Command::new(&game);
        command
            .stdin(std::process::Stdio::null())
            .stdout(std::process::Stdio::null())
            .stderr(std::process::Stdio::null());
        #[cfg(windows)]
        {
            use std::os::windows::process::CommandExt;
            command.creation_flags(0x0000_0008 | 0x0000_0200);
        }
        match command.spawn() {
            Ok(child) => {
                self.beammp_proc = Some(child);
                self.beammp_state = "launched".to_string();
                self.log(format!("launched BeamNG.drive: {}", game.display()));
            }
            Err(error) => {
                self.beammp_state = format!("error: {error}");
                self.log(format!("failed to launch BeamNG.drive: {error}"));
            }
        }
    }

    fn restart_with_session(&self, key: &str, map: &str) -> ! {
        // Give the HTTP handler a moment to flush the 202 response.
        thread::sleep(Duration::from_millis(250));
        let mut original: Vec<String> = std::env::args().skip(1).collect();
        let mut args = Vec::with_capacity(original.len() + 10);
        let mut i = 0;
        while i < original.len() {
            let arg = &original[i];
            let skip = matches!(
                arg.as_str(),
                "--name"
                    | "--key"
                    | "--map"
                    | "--p2p-port"
                    | "--p2p-udp-port"
                    | "--upload-bps"
                    | "--bandwidth"
                    | "--download-bps"
                    | "--start-delay-ms"
                    | "--no-open-dashboard"
                    | "--open-dashboard"
            );
            if skip {
                i += 2;
                continue;
            }
            if arg.starts_with("--key=")
                || arg.starts_with("--map=")
                || arg.starts_with("--upload-bps=")
                || arg.starts_with("--bandwidth=")
                || arg.starts_with("--download-bps=")
                || arg.starts_with("--start-delay-ms=")
                || arg.starts_with("--no-open-dashboard=")
                || arg.starts_with("--open-dashboard=")
            {
                i += 1;
                continue;
            }
            args.push(arg.clone());
            i += 1;
        }
        args.push("--name".to_string());
        args.push(self.cfg.name.clone());
        args.push("--key".to_string());
        args.push(key.to_string());
        args.push("--map".to_string());
        args.push(map.to_string());
        args.push("--p2p-port".to_string());
        args.push(self.cfg.p2p_port.to_string());
        args.push("--p2p-udp-port".to_string());
        args.push(self.cfg.p2p_udp_port.to_string());
        args.push("--upload-bps".to_string());
        args.push(self.cfg.upload_bps.to_string());
        args.push("--download-bps".to_string());
        args.push(self.cfg.download_bps.to_string());
        // The dashboard is already open in the user's browser; don't spawn a
        // second tab for a session switch.
        args.push("--no-open-dashboard".to_string());
        #[cfg(windows)]
        {
            args.push("--start-delay-ms".to_string());
            args.push("700".to_string());
        }
        original.clear();
        // A rebuilt binary replaces the inode while the agent is running:
        // current_exe() then points at "... (deleted)" and exec fails. Prefer
        // argv[0] when it resolves to a live file (the rebuilt binary), and
        // fall back to current_exe only when argv[0] is unusable.
        let candidate = std::env::args_os()
            .next()
            .map(std::path::PathBuf::from)
            .map(|path| {
                if path.is_absolute() {
                    path
                } else {
                    std::env::current_dir().unwrap_or_default().join(path)
                }
            })
            .filter(|path| path.is_file());
        let exe = candidate
            .or_else(|| std::env::current_exe().ok())
            .unwrap_or_else(|| std::path::PathBuf::from("beam-p2p-agent"));
        #[cfg(unix)]
        {
            use std::os::unix::process::CommandExt;
            let error = std::process::Command::new(exe).args(&args).exec();
            eprintln!("[agent] restart failed: {error}");
            std::process::exit(1);
        }
        #[cfg(not(unix))]
        {
            match std::process::Command::new(exe).args(&args).spawn() {
                Ok(_) => std::process::exit(0),
                Err(error) => {
                    eprintln!("[agent] restart failed: {error}");
                    std::process::exit(1);
                }
            }
        }
    }

    fn apply_nat_report(&mut self, report: NatReport) {
        self.nat_pending = false;
        if (report.tcp_conflict || report.udp_conflict)
            && self.move_conflicting_ports(report.tcp_conflict, report.udp_conflict)
        {
            // Map the new ports (external = internal) before using the report.
            self.request_port_mapping_after_swap();
            return;
        }
        let summary = match (report.external_tcp(), report.external_udp()) {
            (Some(tcp), Some(udp)) => format!("TCP {tcp}, UDP {udp} via {}", report.method),
            (Some(tcp), None) => format!("TCP {tcp} via {}", report.method),
            (None, Some(udp)) => format!("UDP {udp} via {}", report.method),
            (None, None) => match &report.external_ip {
                Some(ip) => format!("external IP {ip}, no port mapping ({})", report.method),
                None => format!("no mapping ({})", report.detail),
            },
        };
        if let Some(tcp) = report.external_tcp() {
            self.node.set_advertised_endpoint(tcp.clone());
            self.public_endpoint = tcp;
            if let Some(h) = &self.bt_dht {
                h.set_announce_port(self.mainline_port());
            }
        }
        if let Some(udp) = report.external_udp() {
            self.node.set_fast_public_endpoint(udp);
        }
        if !self.nat_reported || report.external_ip.is_some() {
            println!("[nat] {summary}");
            self.log(format!("nat: {summary}"));
            self.nat_reported = true;
        }
        *self.shared.nat.lock().unwrap() = report;
    }

    // -----------------------------------------------------------------------
    // Game-facing events
    // -----------------------------------------------------------------------

    fn handle_game_event(&mut self, event: GameEvent) {
        if matches!(event, GameEvent::Packet(_)) {
            self.last_game_packet_ms = self.now;
            self.game_packets = self.game_packets.saturating_add(1);
            if self.game_packet_window_ms == 0 {
                self.game_packet_window_ms = self.now;
            }
            let window = self.now.saturating_sub(self.game_packet_window_ms);
            if window >= 1000 {
                self.game_feed_rate = self.game_packets as f32 * 1000.0 / window as f32;
                self.game_feed_samples.push_back(self.game_feed_rate);
                while self.game_feed_samples.len() > 5 {
                    self.game_feed_samples.pop_front();
                }
                self.game_feed_rate_5s = if self.game_feed_samples.is_empty() {
                    0.0
                } else {
                    self.game_feed_samples.iter().sum::<f32>() / self.game_feed_samples.len() as f32
                };
                self.game_packets = 0;
                self.game_packet_window_ms = self.now;
            }
        }
        match event {
            GameEvent::HandshakeDone(connection) => {
                // Ignore a late handshake from an older socket if a newer
                // launcher connection has already taken over.
                if self
                    .connection
                    .map_or(true, |current| connection >= current)
                {
                    self.connection = Some(connection);
                    self.reset_game_session();
                    send_game_text(
                        &self.shared,
                        &format!(
                            "BMMConfig:simplify={}",
                            u8::from(self.cfg.simplify_remote_vehicles)
                        ),
                    );
                    println!("[game] launcher connected and authenticated");
                }
            }
            GameEvent::LauncherGone(connection) => {
                if self.connection != Some(connection) {
                    // A stale launcher socket closed after a newer one took
                    // over; do not tear down the live game's world.
                    return;
                }
                self.connection = None;
                println!("[game] launcher disconnected");
                self.log("launcher disconnected");
                self.ready = false;
                let entities: Vec<(EntityId, u16)> = self
                    .local_entities
                    .iter()
                    .map(|(vid, entity)| (*entity, *vid))
                    .collect();
                for (entity, vid) in entities {
                    let msg = AppMsg::Delete { entity, vid }.encode();
                    self.node.broadcast_app(msg, Tier::LowFreq, true);
                }
                // Keep the local world across a launcher reconnect. The native
                // client reconnects without necessarily resending its spawn,
                // and dropping it here makes the agent look disconnected even
                // though game packets are still flowing.
                let name = beam::sanitize_name(&self.cfg.name);
                let left = AppMsg::Left {
                    target: self.node.local_id(),
                    name,
                }
                .encode();
                self.node.broadcast_app(left, Tier::Gossip, true);
                self.reset_game_session();
            }
            GameEvent::Packet(packet) => self.handle_game_packet(&packet),
        }
    }

    fn handle_game_packet(&mut self, raw: &[u8]) {
        if raw.is_empty() {
            return;
        }
        // The time-sync packet is binary (`t` + 8-byte client time + 2-byte
        // self-ping) and is frequently not valid UTF-8, so handle it before any
        // text decoding.
        if raw[0] == b't' {
            let response = beam::format_time_response(raw, self.now);
            send_game_bytes(&self.shared, &response);
            return;
        }
        let text = match std::str::from_utf8(raw) {
            Ok(s) => s,
            Err(_) => return,
        };
        if let Some(json) = text.strip_prefix("BMMTraffic:") {
            self.ingest_traffic(json);
            return;
        }
        if let Some(json) = text.strip_prefix("BMMAnchor:") {
            if self.cfg.verbose {
                println!("[game] BMMAnchor packet: {json}");
            }
            if let Ok(value) = serde_json::from_str::<serde_json::Value>(json) {
                let lat = value.get("lat").and_then(|v| v.as_f64());
                let lon = value.get("lon").and_then(|v| v.as_f64());
                if let (Some(lat), Some(lon)) = (lat, lon) {
                    if (-90.0..=90.0).contains(&lat) && (-180.0..=180.0).contains(&lon) {
                        let changed = self.local_anchor != Some((lat, lon));
                        self.local_anchor = Some((lat, lon));
                        self.refresh_all_peer_node_positions();
                        if changed {
                            self.node.broadcast_app(
                                AppMsg::Anchor { lat, lon }.encode(),
                                Tier::LowFreq,
                                true,
                            );
                        }
                        // Always refresh the local Earth handler: the game may
                        // have reloaded since the anchor was first received.
                        self.send_earth_anchors();
                        let owners: Vec<PeerId> = self.remotes.keys().copied().collect();
                        for owner in owners {
                            self.retry_remote_spawns(owner);
                        }
                    }
                }
            }
            return;
        }
        if let Some(fps) = text.strip_prefix("BMMFPS:") {
            if let Ok(fps) = fps.trim().parse::<f32>() {
                if fps.is_finite() && fps > 0.0 && fps <= 1000.0 {
                    self.game_fps = Some(fps);
                    self.game_fps_at_ms = self.now;
                }
            }
            return;
        }
        if let Some(map) = text.strip_prefix("BMMap:") {
            let map = map.trim();
            if !map.is_empty() && map.len() <= 200 && self.cfg.map != map {
                let old_name = self.cfg.map_name();
                let old_key = self.cfg.server_key();
                self.cfg.map = map.to_string();
                if let Err(error) = self.cfg.save() {
                    web::push_log(&self.logs, format!("could not save live map: {error}"));
                }
                if let Ok(mut dashboard) = self.dashboard.lock() {
                    dashboard.map = map.to_string();
                }
                let new_name = self.cfg.map_name();
                if new_name != old_name {
                    web::push_log(
                        &self.logs,
                        format!(
                            "live game map: {map}; switching {} -> {}",
                            old_key,
                            self.cfg.server_key()
                        ),
                    );
                    // No peer or vehicle from the previous map belongs to the
                    // new swarm. Reset the remote world before reconnecting.
                    self.traffic_relay = None;
                    self.traffic_vids.clear();
                    self.traffic_count = 0;
                    self.remotes.clear();
                    self.local_spawns.clear();
                    self.local_player_spawned = false;
                    self.local_player_vid = None;
                    self.local_positions.clear();
                    self.local_position_seq.clear();
                    // Never restart the whole agent while the player is in
                    // the game: that closes the game-facing socket and is the
                    // reconnect failure seen on map changes. The swarm is
                    // swapped in-process below.
                } else {
                    web::push_log(&self.logs, format!("live game map: {map}"));
                }
                // Swap on every map change, including the first map of a run:
                // the agent starts with no map (swarm `map_<key>`), and must
                // join `<map>_<key>` so it meets players (and hubs) on that
                // map only. swap_swarm keeps the P2P port and public endpoint.
                if new_name != old_name {
                    self.remotes.clear();
                    self.pending_positions.clear();
                    self.local_spawns.clear();
                    self.local_player_spawned = false;
                    self.local_player_vid = None;
                    self.local_positions.clear();
                    self.local_position_seq.clear();
                    self.remote_world_enabled = false;
                    match self.swap_swarm() {
                        Ok(()) => {
                            self.remote_world_enabled = true;
                            self.log("new map swarm started");
                        }
                        Err(error) => {
                            self.log(format!("new map swarm failed: {error}"));
                        }
                    }
                }
            }
        }
        match text.as_bytes()[0] {
            b'p' => {
                send_game_text(&self.shared, "p");
                self.send_player_list();
            }
            b'H' => {
                self.ready = true;
                self.on_ready();
            }
            b'Z' => self.on_local_position(text),
            b'O' => self.on_local_vehicle(text),
            b'W' | b'V' | b'Y' | b'X' | b'R' => self.on_local_control(text, false),
            b'E' => self.on_local_event(text),
            b'C' => self.on_local_chat(text),
            _ => {}
        }
    }

    fn restart_bt_dht(&mut self, session: u64) {
        // Dropping the old handle stops its thread.
        self.bt_dht = None;
        // The UDP announce restarts on the next 5 s tick with the new session.
        self.bt_dht_udp = None;
        if self.cfg.bt_dht && !self.cfg.private_mode {
            self.bt_dht = Some(crate::mainline::spawn(session, self.mainline_port()));
        }
    }

    /// Public TCP endpoint for a swapped swarm. Keep what other players can
    /// actually dial: an explicit `--public-p2p-endpoint`, or the NAT-mapped
    /// address while the TCP port is unchanged. The LAN address is the last
    /// resort (it used to be the only choice, which hid internet players
    /// after a map change).
    fn swap_public_endpoint(&self, p2p_port: u16, previous_port: u16) -> String {
        if let Some(endpoint) = self.cfg.public_p2p_endpoint.clone() {
            return match endpoint.strip_suffix(":0") {
                Some(host) => format!("{host}:{p2p_port}"),
                None => endpoint,
            };
        }
        if p2p_port == previous_port {
            if let Some(tcp) = self.shared.nat.lock().ok().and_then(|nat| nat.external_tcp()) {
                return tcp;
            }
            if let Some(forwarded) = &self.forwarded_endpoint {
                return forwarded.clone();
            }
        }
        format!("{}:{}", self.lan_ip, p2p_port)
    }

    /// The swap binds a new UDP fast-path port (and maybe a new TCP port):
    /// ask the NAT worker to map them, as at startup.
    fn request_port_mapping_after_swap(&mut self) {
        let attempted = self
            .shared
            .nat
            .lock()
            .map(|nat| nat.attempted)
            .unwrap_or(false);
        if self.cfg.private_mode
            || self.cfg.public_p2p_endpoint.is_some()
            || (self.cfg.no_port_forward && !attempted)
        {
            return;
        }
        let Ok(lan_ip) = self.lan_ip.parse() else {
            return;
        };
        let request = ForwardRequest {
            lan_ip,
            tcp_port: self.p2p_port,
            udp_port: (self.fast_udp_port > 0).then_some(self.fast_udp_port),
            upnp: self.cfg.upnp,
            natpmp: self.cfg.natpmp,
            stun: self.cfg.stun,
        };
        if self.nat_cmd_tx.send(request).is_ok() {
            self.nat_pending = true;
        }
    }

    /// The router has our port mapped to another machine on the LAN (two
    /// players behind one router on the default port). External and internal
    /// ports must match, so bind the next free port in the firewall range,
    /// swap the socket in place and let the caller request a new mapping.
    fn move_conflicting_ports(&mut self, tcp: bool, udp: bool) -> bool {
        const MAX_NAT_PORT_MOVES: u32 = 16;
        if self.nat_port_moves >= MAX_NAT_PORT_MOVES
            || self.cfg.private_mode
            || self.cfg.public_p2p_endpoint.is_some()
        {
            return false;
        }
        self.nat_port_moves += 1;
        let peer_id = self.node.local_id();
        let mut moved = false;
        if tcp {
            let from = self.p2p_port;
            if let Some(mut transport) = bind_next_in_range(from, P2P_TCP_RANGE, |port| {
                TcpTransport::bind(&format!("0.0.0.0:{port}"), peer_id)
            }) {
                let port = transport.local_addr().map(|a| a.port()).unwrap_or(0);
                let endpoint = format!("{}:{port}", self.lan_ip);
                transport.set_public_endpoint(endpoint.clone().into_bytes());
                self.node.replace_transport(Box::new(transport));
                self.node.set_advertised_endpoint(endpoint.clone());
                self.p2p_port = port;
                self.public_endpoint = endpoint;
                self.forwarded_endpoint = None;
                if let Some(h) = &self.bt_dht {
                    h.set_announce_port(port);
                }
                self.log(format!(
                    "router maps TCP {from} to another machine: moved to TCP {port}"
                ));
                moved = true;
            }
        }
        if udp && self.fast_udp_port > 0 {
            let from = self.fast_udp_port;
            if let Some(mut udp) = bind_next_in_range(from, P2P_UDP_RANGE, |port| {
                UdpTransport::bind(&format!("0.0.0.0:{port}"), peer_id)
            }) {
                let port = udp.local_addr().map(|a| a.port()).unwrap_or(0);
                udp.set_public_endpoint(format!("{}:{port}", self.lan_ip).into_bytes());
                self.node.attach_fast_transport(Box::new(udp));
                self.fast_udp_port = port;
                self.log(format!(
                    "router maps UDP {from} to another machine: moved to UDP {port}"
                ));
                moved = true;
            }
        }
        if moved {
            if let Ok(mut dashboard) = self.dashboard.lock() {
                dashboard.p2p_endpoint = self.public_endpoint.clone();
                dashboard.p2p_udp_port = self.fast_udp_port;
            }
            self.check_host_firewall();
        }
        moved
    }

    /// Linux: warn (dashboard + log) when ufw will drop our bound P2P ports.
    fn check_host_firewall(&mut self) {
        if self.cfg.private_mode {
            self.firewall_warning = None;
            return;
        }
        let udp = (self.fast_udp_port > 0).then_some(self.fast_udp_port);
        self.firewall_warning = crate::agent::firewall::ufw_warning(self.p2p_port, udp);
        if self.firewall_warning != self.firewall_warning_logged {
            if let Some(warning) = &self.firewall_warning {
                println!("[firewall] {warning}");
                self.log(format!("firewall: {warning}"));
            }
            self.firewall_warning_logged = self.firewall_warning.clone();
        }
    }

    /// Without a UPnP/NAT-PMP mapping we advertise our LAN address, which
    /// only LAN peers can dial. Once a peer on a public address has connected
    /// to our TCP port (Mainline peers dial `<external ip>:<p2p port>`), the
    /// port is evidently forwarded: advertise the public address instead, so
    /// peers that learn about us through gossip, Locate or a `Connect`
    /// request can dial us too. This is what lets a pair play when only one
    /// side has its TCP port open.
    fn detect_forwarded_port(&mut self) {
        if self.forwarded_endpoint.is_some()
            || self.cfg.private_mode
            || self.cfg.public_p2p_endpoint.is_some()
            || !self.node.public_inbound_seen()
        {
            return;
        }
        let advertised_public = self
            .public_endpoint
            .rsplit_once(':')
            .and_then(|(host, _)| host.trim_matches(['[', ']']).parse::<std::net::IpAddr>().ok())
            .is_some_and(crate::transport::is_public_ip);
        if advertised_public {
            return;
        }
        let nat_ip = self.shared.nat.lock().ok().and_then(|nat| nat.external_ip.clone());
        let mainline_ip = self
            .bt_dht
            .as_ref()
            .and_then(|h| h.stats.lock().ok().map(|stats| stats.external_ip.clone()))
            .filter(|ip| !ip.is_empty());
        let Some(ip) = nat_ip.or(mainline_ip) else {
            return;
        };
        let Ok(parsed) = ip.parse::<std::net::IpAddr>() else {
            return;
        };
        if !crate::transport::is_public_ip(parsed) {
            return;
        }
        let endpoint = match parsed {
            std::net::IpAddr::V6(_) => format!("[{ip}]:{}", self.p2p_port),
            std::net::IpAddr::V4(_) => format!("{ip}:{}", self.p2p_port),
        };
        self.log(format!(
            "TCP port {} is reachable from the internet (manual forward): advertising {endpoint}",
            self.p2p_port
        ));
        self.node.set_advertised_endpoint(endpoint.clone());
        self.public_endpoint = endpoint.clone();
        self.forwarded_endpoint = Some(endpoint);
        if let Ok(mut dashboard) = self.dashboard.lock() {
            dashboard.p2p_endpoint = self.public_endpoint.clone();
        }
    }

    /// True when other players can open a TCP connection to us from the
    /// internet: an explicit public endpoint, a UPnP/NAT-PMP mapping, a
    /// detected manual forward, or an internet peer that already connected.
    fn reachable_from_internet(&self) -> bool {
        if self.cfg.private_mode {
            return false;
        }
        let mapped = self
            .shared
            .nat
            .lock()
            .map(|nat| nat.tcp_external_port.is_some())
            .unwrap_or(false);
        self.explicit_public
            || mapped
            || self.forwarded_endpoint.is_some()
            || self.node.public_inbound_seen()
    }

    /// Reachable players relay for players who cannot reach each other.
    fn update_relay_volunteer(&mut self) {
        let volunteer = self.cfg.volunteer_relay
            && !self.cfg.no_relay
            && !self.cfg.private_mode
            && self.reachable_from_internet();
        let relay = self.cfg.host || self.cfg.seed_only || volunteer;
        self.node.set_relay_for_others(relay);
        if volunteer != self.relay_volunteer_logged {
            self.relay_volunteer_logged = volunteer;
            self.log(if volunteer {
                "relay: our TCP port is reachable, relaying for NATed players"
            } else {
                "relay: no longer relaying (TCP port not reachable)"
            });
        }
    }

    /// UDP port other players should punch toward: the observed/mapped public
    /// UDP endpoint when known, else our local fast-path port.
    fn udp_announce_port(&self) -> u16 {
        let public = String::from_utf8_lossy(self.node.fast_public_endpoint()).to_string();
        Self::endpoint_port(&public).unwrap_or(self.fast_udp_port)
    }

    fn ensure_udp_dht(&mut self) {
        if !self.cfg.bt_dht || self.cfg.private_mode || !self.cfg.punch || self.fast_udp_port == 0
        {
            self.bt_dht_udp = None;
            return;
        }
        let port = self.udp_announce_port();
        match &self.bt_dht_udp {
            Some(handle) => handle.set_announce_port(port),
            None => {
                let session = self.node.config().session;
                self.bt_dht_udp = Some(crate::mainline::spawn_udp(session, port));
            }
        }
    }

    fn endpoint_port(endpoint: &str) -> Option<u16> {
        endpoint
            .rsplit_once(':')
            .and_then(|(_, port)| port.parse().ok())
            .filter(|port| *port != 0)
    }

    /// TCP port other players should dial: the public mapping when known.
    fn mainline_port(&self) -> u16 {
        Self::endpoint_port(&self.public_endpoint).unwrap_or(self.p2p_port)
    }

    fn swap_swarm(&mut self) -> Result<(), String> {
        // Remember every TCP endpoint seen in the old swarm. The new node will
        // dial these peers; the P2P session handshake rejects peers that are on
        // a different map, and accepts the ones still on this map.
        for peer in self.node.peers() {
            if !peer.endpoint.is_empty() && !self.historic_peers.contains(&peer.endpoint) {
                self.historic_peers.push(peer.endpoint);
            }
        }
        let peer_id = self.node.local_id();
        let position = self.node.position();
        let private = self.cfg.private_mode;
        let previous_port = self.p2p_port;
        // Release the old listener before binding the same TCP port for the new
        // swarm. Keeping this port stable is what lets peers that were on the
        // previous map find the new session and answer the session handshake.
        let dummy_transport = TcpTransport::bind("127.0.0.1:0", peer_id)
            .map_err(|e| format!("dummy swarm TCP bind: {e}"))?;
        let dummy = Node::new(peer_id, NodeConfig::new(0), Box::new(dummy_transport));
        let old_node = std::mem::replace(&mut self.node, dummy);
        drop(old_node);
        let bind_host = if private { "127.0.0.1" } else { "0.0.0.0" };
        // Same port as before; if it was taken meanwhile, another port in the
        // firewall-allowed range, and only then any port.
        let mut transport = match bind_in_range(previous_port, P2P_TCP_RANGE, |port| {
            TcpTransport::bind(&format!("{bind_host}:{port}"), peer_id)
        }) {
            Ok(transport) => transport,
            Err(_) => TcpTransport::bind(&format!("{bind_host}:0"), peer_id)
                .map_err(|e| format!("new swarm TCP bind: {e}"))?,
        };
        let p2p_port = transport.local_addr().map_err(|e| e.to_string())?.port();
        let public = if private {
            String::new()
        } else {
            self.swap_public_endpoint(p2p_port, previous_port)
        };
        transport.set_public_endpoint(public.clone().into_bytes());
        let session = session_id(&self.cfg.server_key());
        let mut nc = NodeConfig::new(session);
        nc.upload_radii = self.cfg.upload_radii();
        nc.download_radii = self.cfg.download_radii();
        nc.upload_bps = self.cfg.effective_upload_bps();
        nc.download_bps = self.cfg.download_bps;
        nc.band = self.cfg.band_config();
        nc.max_connections = self.cfg.max_connections;
        nc.advertise_as_bootstrap = self.cfg.host || self.cfg.seed_only;
        nc.bootstrap_seeds = self
            .cfg
            .seed
            .clone()
            .map(|s| s.into_bytes())
            .into_iter()
            .collect();
        nc.relay_for_others = self.cfg.host || self.cfg.seed_only;
        nc.use_relays = !self.cfg.no_relay;
        nc.relay_via = self
            .cfg
            .relay_endpoints()
            .into_iter()
            .map(|s| s.into_bytes())
            .collect();
        nc.private_mode = private;
        let mut node = Node::new(peer_id, nc, Box::new(transport));
        node.set_position(position);
        if let Some(token) = &self.cfg.hub_token {
            node.set_hub_token(token.clone());
        }
        let mut fast_udp_port = 0u16;
        if self.cfg.punch && !private {
            // Keep the UDP port too (the old socket was dropped with the old
            // node): a random port would fall outside the ufw rule and the
            // router mapping.
            let wanted_udp = if self.fast_udp_port > 0 {
                self.fast_udp_port
            } else {
                self.cfg.p2p_udp_port
            };
            let udp = bind_in_range(wanted_udp, P2P_UDP_RANGE, |port| {
                UdpTransport::bind(&format!("0.0.0.0:{port}"), peer_id)
            })
            .or_else(|_| UdpTransport::bind("0.0.0.0:0", peer_id));
            if let Ok(mut udp) = udp {
                fast_udp_port = udp.local_addr().map(|a| a.port()).unwrap_or(0);
                let advertised = format!("{}:{}", self.lan_ip, fast_udp_port);
                udp.set_public_endpoint(advertised.into_bytes());
                node.attach_fast_transport(Box::new(udp));
            }
        }
        if !public.is_empty() {
            node.set_advertised_endpoint(public.clone());
        }
        self.node = node;
        self.locate_quadrant = None;
        self.next_locate_refresh = 0;
        self.p2p_port = p2p_port;
        self.fast_udp_port = fast_udp_port;
        self.public_endpoint = public;
        if let Ok(mut dashboard) = self.dashboard.lock() {
            dashboard.session = format!("{session:#x}");
            dashboard.key = self.cfg.key.clone();
            dashboard.server_key = self.cfg.server_key();
            dashboard.map = self.cfg.map.clone();
        }
        self.restart_bt_dht(session);
        self.next_pid = 1;
        self.next_vid = 1;
        self.traffic_relay = None;
        self.traffic_vids.clear();
        self.traffic_count = 0;
        self.traffic_record_path.clear();
        send_game_text(&self.shared, "BMMStats:0,0,0,0,0,0");
        self.request_port_mapping_after_swap();
        self.check_host_firewall();
        self.log(format!(
            "swarm switched to {} on TCP {} / UDP {}",
            self.cfg.server_key(),
            self.p2p_port,
            self.fast_udp_port
        ));
        Ok(())
    }

    fn ingest_traffic(&mut self, json: &str) {
        if !self.cfg.ai_traffic {
            return;
        }
        let frame: serde_json::Value = match serde_json::from_str(json) {
            Ok(frame) => frame,
            Err(_) => return,
        };
        let Some(cars) = frame.as_array() else {
            return;
        };
        self.traffic_count = cars.len();
        self.traffic_frame = Some(frame.clone());
        if let Some(relay) = self.traffic_relay.as_mut() {
            if let Err(error) = relay.push(&frame) {
                self.log(format!("ai traffic relay: {error}"));
            }
        }
        if self.traffic_record_path.is_empty() {
            let dir = AgentConfig::config_path()
                .parent()
                .map(|p| p.join("traffic"))
                .unwrap_or_else(|| std::path::PathBuf::from("."));
            let _ = std::fs::create_dir_all(&dir);
            let name = self.cfg.map_name();
            self.traffic_record_path = dir.join(format!("{name}.jsonl")).display().to_string();
        }
        if let Ok(mut file) = std::fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(&self.traffic_record_path)
        {
            let _ = writeln!(file, "{{\"t\":{},\"cars\":{}}}", self.now, json);
        }
    }

    fn on_local_position(&mut self, text: &str) {
        let (_code, pid, vid, data) = match beam::parse_control(text) {
            Some(v) => v,
            None => return,
        };
        if pid != LOCAL_PID {
            return;
        }
        if self.traffic_vids.contains(&vid) {
            if let Some(relay) = self.traffic_relay.as_mut() {
                let _ = relay.push_position(vid, &data);
            }
            return;
        }
        if let Some(pos) = beam::extract_pos(&data) {
            if traffic_position_valid(&pos) {
                self.node.set_position(Vec3::new(pos[0], pos[1], pos[2]));
            }
        }
        self.next_position_seq = self.next_position_seq.wrapping_add(1);
        let seq = self.next_position_seq;
        self.local_position_seq.insert(vid, seq);
        self.local_positions.insert(vid, data);
        self.publish_positions();
    }

    fn on_local_vehicle(&mut self, text: &str) {
        let sub = match text.as_bytes().get(1) {
            Some(b) => *b,
            None => return,
        };
        match sub {
            b's' => {
                let car = match beam::parse_local_spawn(text) {
                    Some(c) => c,
                    None => return,
                };
                let vid = beam::extract_vid(&car).unwrap_or_else(|| {
                    let mut v = self.next_vid;
                    while self.local_spawns.contains_key(&v) {
                        v = v.wrapping_add(1);
                    }
                    self.next_vid = v.wrapping_add(1);
                    v
                });
                let entity = if let Some(entity) = self.local_entities.get(&vid).copied() {
                    entity
                } else {
                    let entity = EntityId::from_parts(&self.node.local_id(), self.next_entity);
                    self.next_entity = self.next_entity.wrapping_add(1);
                    self.local_entities.insert(vid, entity);
                    entity
                };
                // Every local `Os` spawn is a player-owned vehicle. AI traffic
                // is ingested through the separate BMMTraffic path; classifying
                // by spawn order incorrectly discards a legitimate second car.
                let is_ai = false;
                if !is_ai {
                    self.local_player_spawned = true;
                    self.local_player_vid = Some(vid);
                }
                if !is_ai {
                    if let Some(pos) = beam::extract_pos(&car) {
                        if traffic_position_valid(&pos) {
                            self.node.set_position(Vec3::new(pos[0], pos[1], pos[2]));
                        }
                    }
                }
                if self.cfg.verbose {
                    println!("[game] local spawn vid={vid}");
                }
                self.local_spawns.insert(vid, car.clone());
                if is_ai {
                    self.traffic_vids.insert(vid);
                    self.traffic_count = self.traffic_vids.len();
                    if let Some(relay) = self.traffic_relay.as_mut() {
                        if let Err(error) = relay.push_local_car(vid, &car) {
                            self.log(format!("AI traffic relay: {error}"));
                        }
                    }
                }

                // Echo the spawn back so the local client registers the vehicle
                // under its server id (pid-vid).
                let name = beam::sanitize_name(&self.cfg.name);
                let role = beam::sanitize_role(&self.cfg.role);
                send_game_text(
                    &self.shared,
                    &beam::format_spawn(LOCAL_PID, &role, &name, vid, &car),
                );

                if !is_ai {
                    let msg = AppMsg::Spawn {
                        name,
                        role,
                        entity,
                        vid,
                        car,
                    }
                    .encode();
                    self.node.broadcast_app(msg, Tier::LowFreq, true);
                    self.publish_positions();

                    // The local car now exists in the game. Replay the known
                    // remote world so remote vehicles are created in the level
                    // after the local player's spawn, not only at game-ready
                    // time (which can happen while the main menu is still up).
                    let owners: Vec<PeerId> = self.remotes.keys().copied().collect();
                    for owner in owners {
                        self.inject_remote_player(&owner);
                    }
                    for peer in self.node.peers() {
                        if peer.active {
                            self.node
                                .send_app(peer.id, AppMsg::RequestSnapshot.encode());
                        }
                    }
                    self.enforce_render_cap();
                }
            }
            b'd' => {
                if let Some(vid) = beam::parse_delete(text) {
                    let entity = self.local_entities.remove(&vid);
                    let is_ai = self.traffic_vids.remove(&vid);
                    if self.local_player_vid == Some(vid) {
                        self.local_player_spawned = false;
                        self.local_player_vid = None;
                    }
                    self.local_spawns.remove(&vid);
                    self.local_positions.remove(&vid);
                    self.local_position_seq.remove(&vid);
                    if is_ai {
                        if let Some(relay) = self.traffic_relay.as_mut() {
                            let _ = relay.push_delete(vid);
                        }
                    } else if let Some(entity) = entity {
                        let msg = AppMsg::Delete { entity, vid }.encode();
                        self.node.broadcast_app(msg, Tier::LowFreq, true);
                    }
                    self.traffic_count = self.traffic_vids.len();
                    self.publish_positions();
                }
            }
            b'c' | b'r' | b't' | b'p' => {
                let (code, pid, vid, data) = match beam::parse_control(text) {
                    Some(v) => v,
                    None => return,
                };
                if pid != LOCAL_PID {
                    return;
                }
                if &code == b"Oc" {
                    self.local_spawns.insert(vid, data.clone());
                }
                let msg = AppMsg::Control { code, vid, data }.encode();
                self.node.broadcast_app(msg, Tier::LowFreq, true);
            }
            b'm' => {
                if let Some((_pid, vid)) = beam::parse_camera(text) {
                    let msg = AppMsg::Camera { vid }.encode();
                    self.node.broadcast_app(msg, Tier::LowFreq, true);
                }
            }
            _ => {}
        }
    }

    fn on_local_control(&mut self, text: &str, _reliable: bool) {
        let (code, pid, vid, data) = match beam::parse_control(text) {
            Some(v) => v,
            None => return,
        };
        if pid != LOCAL_PID {
            return;
        }
        let msg = AppMsg::Control { code, vid, data }.encode();
        // Controller/electrics/inputs/powertrain packs are per-tick state: let
        // the token bucket drop them under pressure instead of building a
        // reliable backlog.
        self.node.broadcast_app(msg, Tier::LowFreq, false);
    }

    fn on_local_event(&mut self, text: &str) {
        if let Some((name, data)) = beam::parse_event(text) {
            // BeamNG.Earth publishes the local anchor in its bngePose event.
            // Use it as a fallback when the optional BeamMMOEarth bridge is not
            // active, so the agent can still build bngeAnchors for peers.
            if name == "bngePose" {
                if let Ok(value) = serde_json::from_str::<serde_json::Value>(&data) {
                    let lat = value.get("aLat").and_then(|v| v.as_f64());
                    let lon = value.get("aLon").and_then(|v| v.as_f64());
                    if let (Some(lat), Some(lon)) = (lat, lon) {
                        if (-90.0..=90.0).contains(&lat) && (-180.0..=180.0).contains(&lon) {
                            let changed = self.local_anchor != Some((lat, lon));
                            self.local_anchor = Some((lat, lon));
                            if changed {
                                self.refresh_all_peer_node_positions();
                            }
                            self.send_earth_anchors();
                        }
                    }
                }
            }
            let msg = AppMsg::Event { name, data }.encode();
            self.node.broadcast_app(msg, Tier::LowFreq, true);
        }
    }

    fn on_local_chat(&mut self, text: &str) {
        if let Some((name, message)) = beam::parse_chat(text) {
            let msg = AppMsg::Chat { name, message }.encode();
            self.node.broadcast_app(msg, Tier::Gossip, true);
        }
    }

    /// A new launcher/game session starts with an empty BeamNG world.
    /// Never carry injected/local-player state across sessions: stale injected
    /// flags suppress the replay, while stale local entities can be mistaken
    /// for a second player's vehicle.
    fn reset_game_session(&mut self) {
        self.announce_requested = false;
        self.local_spawns.clear();
        self.local_positions.clear();
        self.local_position_seq.clear();
        self.local_entities.clear();
        self.local_player_spawned = false;
        self.local_player_vid = None;
        self.local_anchor = None;
        let owners: Vec<PeerId> = self.remotes.keys().copied().collect();
        for owner in owners {
            self.node.set_peer_position_override(owner, None);
        }
        self.pending_positions.clear();
        for player in self.remotes.values_mut() {
            for vehicle in player.vehicles.values_mut() {
                vehicle.injected = false;
            }
        }
    }

    fn on_ready(&mut self) {
        let name = beam::sanitize_name(&self.cfg.name);
        send_game_text(&self.shared, &format!("Sn{name}"));

        // The local game starts empty; allow the render cap to spawn its
        // selection into the new game session.
        for player in self.remotes.values_mut() {
            for vehicle in player.vehicles.values_mut() {
                vehicle.injected = false;
            }
        }

        // Replay every currently visible remote vehicle so a late-joining local
        // game sees the same world the agent already knows about.
        let owners: Vec<PeerId> = self.remotes.keys().copied().collect();
        for owner in owners {
            self.inject_remote_player(&owner);
        }
        for peer in self.node.peers() {
            if peer.active {
                self.node
                    .send_app(peer.id, AppMsg::RequestSnapshot.encode());
            }
        }
        self.send_player_list();
        self.enforce_render_cap();
        println!("[game] sync requested (H) — sent local world state");
    }

    fn send_player_list(&self) {
        let mut names = vec![beam::sanitize_name(&self.cfg.name)];
        let mut pings = vec![(LOCAL_PID, 0u16)];
        let mut remotes: Vec<&RemotePlayer> = self.remotes.values().filter(|p| p.visible).collect();
        remotes.sort_by_key(|p| p.pid);
        for player in remotes {
            names.push(player.name.clone());
            pings.push((player.pid, 0));
        }
        self.shared
            .players
            .store(names.len() as u32, Ordering::Relaxed);
        send_game_text(
            &self.shared,
            &beam::format_player_list(&names, self.cfg.max_players),
        );
        send_game_bytes(&self.shared, &beam::format_pings(&pings));
    }

    fn announce_remote(&mut self, owner: PeerId) {
        let welcome = match self.remotes.get_mut(&owner) {
            Some(player) if player.visible && !player.announced => {
                player.announced = true;
                Some(player.name.clone())
            }
            _ => None,
        };
        if let Some(name) = welcome {
            send_game_text(&self.shared, &format!("JWelcome {name}!"));
        }
    }

    // -----------------------------------------------------------------------
    // P2P events
    // -----------------------------------------------------------------------

    /// Apply the two independent directional tiers for a peer: receive data
    /// controls local visibility; send data controls whether we replay our world.
    fn apply_peer_tiers(&mut self, id: PeerId) {
        let Some(peer) = self.node.peer_snapshot(id) else {
            return;
        };
        let recv_data = peer.recv_tier >= Tier::LowFreq;
        let send_data = peer.send_tier >= Tier::LowFreq;
        if recv_data {
            if let Some(player) = self.remotes.get_mut(&id) {
                player.visible = true;
            }
            let ok = self.node.send_app(id, AppMsg::RequestSnapshot.encode());
            if self.cfg.verbose {
                println!("[debug] request snapshot to {id}: {ok}");
            }
        } else {
            self.remove_remote(id, false);
        }
        if send_data || peer.active {
            let snapshot = self.build_snapshot();
            let ok = self.node.send_app(id, snapshot);
            if self.cfg.verbose {
                println!("[debug] send snapshot to {id}: {ok}");
            }
        }
        self.send_player_list();
    }

    fn handle_node_event(&mut self, event: NodeEvent) {
        match event {
            NodeEvent::Discovered { id, distance, .. } => {
                self.refresh_peer_node_position(id);
                if self.cfg.verbose {
                    println!(
                        "[p2p] discovered {id} at {distance:.0}m (tier {})",
                        self.node
                            .peer_snapshot(id)
                            .map(|p| p.tier.as_str())
                            .unwrap_or("none")
                    );
                }
            }
            NodeEvent::Activated {
                id,
                send_tier,
                recv_tier,
            } => {
                if self.cfg.verbose {
                    println!(
                        "[p2p] {id} activated (send {}, recv {})",
                        send_tier.as_str(),
                        recv_tier.as_str()
                    );
                }
                self.log(format!(
                    "{id} activated (send {}, recv {})",
                    send_tier.as_str(),
                    recv_tier.as_str()
                ));
                self.apply_peer_tiers(id);
            }
            NodeEvent::Promoted {
                id,
                from_send,
                to_send,
                from_recv,
                to_recv,
            } => {
                if self.cfg.verbose {
                    println!(
                        "[p2p] {id} promoted send {}->{}, recv {}->{}",
                        from_send.as_str(),
                        to_send.as_str(),
                        from_recv.as_str(),
                        to_recv.as_str()
                    );
                }
                self.apply_peer_tiers(id);
            }
            NodeEvent::Demoted {
                id,
                from_send,
                to_send,
                from_recv,
                to_recv,
            } => {
                if self.cfg.verbose {
                    println!(
                        "[p2p] {id} demoted send {}->{}, recv {}->{}",
                        from_send.as_str(),
                        to_send.as_str(),
                        from_recv.as_str(),
                        to_recv.as_str()
                    );
                }
                self.apply_peer_tiers(id);
            }
            NodeEvent::Deactivated { id } => {
                if self.cfg.verbose {
                    println!("[p2p] {id} deactivated");
                }
                self.remove_remote(id, false);
                self.send_player_list();
            }
            NodeEvent::Connected { id } => {
                if self.cfg.verbose {
                    println!("[p2p] {id} connected");
                }
            }
            NodeEvent::Moved { id, .. } => {
                self.refresh_peer_node_position(id);
            }
            NodeEvent::DhtReceived {
                peer,
                key,
                ttl,
                forwarded,
                terminal,
            } => {
                let id = peer_hex(peer);
                let b64 = Self::location_key_base64(key);
                self.log(format!(
                    "DHT Locate {} key={b64} ttl={ttl} forwarded={forwarded}{}",
                    short_peer(&id),
                    if terminal { " terminal" } else { "" }
                ));
            }
            NodeEvent::DhtBootstrap { peer, key } => {
                let id = peer_hex(peer);
                let b64 = Self::location_key_base64(key);
                self.log(format!("DHT bootstrap -> {} key={b64}", short_peer(&id)));
            }
            NodeEvent::RadiusChanged {
                direction,
                tier,
                from,
                to,
            } => {
                if self.cfg.verbose {
                    println!(
                        "[p2p] {} {} radius {:.0}m -> {:.0}m",
                        direction.as_str(),
                        tier.as_str(),
                        from,
                        to
                    );
                }
                self.log(format!(
                    "{} {} radius {:.0}m -> {:.0}m",
                    direction.as_str(),
                    tier.as_str(),
                    from,
                    to
                ));
            }
            NodeEvent::FastPathEstablished { id } => {
                if self.cfg.verbose {
                    println!("[p2p] {id} direct UDP path established");
                }
                self.log(format!("{id} direct UDP path established"));
            }
            NodeEvent::FastPathLost { id } => {
                if self.cfg.verbose {
                    println!("[p2p] {id} direct UDP path lost");
                }
                self.log(format!("{id} direct UDP path lost"));
            }
            NodeEvent::Disconnected { id, .. } => {
                self.log(format!("{id} disconnected"));
                let name = self
                    .remotes
                    .get(&id)
                    .map(|p| p.name.clone())
                    .unwrap_or_else(|| "Player".to_string());
                self.remove_remote(id, true);
                let msg = AppMsg::Left { target: id, name }.encode();
                self.node.broadcast_app(msg, Tier::Gossip, true);
                self.send_player_list();
            }
            NodeEvent::AppReceived { owner, payload, .. } => {
                if self.cfg.verbose {
                    println!(
                        "[p2p] raw app from {owner} bytes={} decoded={}",
                        payload.len(),
                        AppMsg::decode(&payload).is_some()
                    );
                }
                if let Some(msg) = AppMsg::decode(&payload) {
                    self.handle_remote_app(owner, msg);
                }
            }
            NodeEvent::StateReceived { owner, payload, .. } => {
                if let Some(AppMsg::Positions { entries }) = AppMsg::decode(&payload) {
                    self.handle_remote_positions(owner, entries);
                }
            }
            NodeEvent::BootstrapResult { peers } => {
                println!("[p2p] bootstrap returned {peers} peer(s)");
            }
            _ => {}
        }
    }

    /// Relay the floating-origin anchors to BeamNG.Earth's existing
    /// `bngeAnchors` client event. BeamMMO's player ids are local to each
    /// agent, so the table is built with this agent's pids.
    fn send_earth_anchors(&self) {
        let Some((my_lat, my_lon)) = self.local_anchor else {
            return;
        };
        let mut map = serde_json::Map::new();
        let name = beam::sanitize_name(&self.cfg.name);
        map.insert(
            "0".to_string(),
            serde_json::json!({
                "aLat": my_lat, "aLon": my_lon, "lat": my_lat, "lon": my_lon,
                "name": name, "h": 0.0
            }),
        );
        for player in self.remotes.values() {
            if !player.visible {
                continue;
            }
            let Some((lat, lon)) = player.anchor else {
                continue;
            };
            map.insert(
                player.pid.to_string(),
                serde_json::json!({
                    "aLat": lat, "aLon": lon, "lat": lat, "lon": lon,
                    "name": player.name, "h": 0.0
                }),
            );
        }
        if map.len() > 0 {
            let json = serde_json::Value::Object(map);
            send_game_text(&self.shared, &format!("E:bngeAnchors:{json}"));
        }
    }

    fn handle_remote_app(&mut self, owner: PeerId, msg: AppMsg) {
        if self.cfg.verbose {
            println!("[p2p] app from {owner}: {msg:?}");
        }
        if !self.remote_world_enabled {
            return;
        }
        if let AppMsg::Forward { owner, payload } = msg {
            if let Some(inner) = AppMsg::decode(&payload) {
                self.apply_remote_app(owner, inner);
            }
            return;
        }
        if self.cfg.host || self.cfg.seed_only {
            // Controls/camera are per-tick input, not state. Forwarding them as
            // reliable creates an O(N^2) retry backlog and causes input lag.
            // Per-tick input is lossy; absolute position keyframes below are
            // reliable and are forwarded by this same relay.
            let reliable = !matches!(msg, AppMsg::Control { .. } | AppMsg::Camera { .. });
            let forwarded = AppMsg::Forward {
                owner,
                payload: msg.encode(),
            }
            .encode();
            for peer in self.node.peers() {
                if peer.id != owner {
                    self.node
                        .send_app_with_reliability(peer.id, forwarded.clone(), reliable);
                }
            }
        }
        self.apply_remote_app(owner, msg);
    }

    fn apply_remote_app(&mut self, owner: PeerId, msg: AppMsg) {
        match msg {
            AppMsg::PlayerInfo { name, role } => {
                let mut changed = false;
                {
                    let player = self.ensure_remote(owner);
                    let name = beam::sanitize_name(&name);
                    let role = beam::sanitize_role(&role);
                    if player.name != name || player.role != role {
                        player.name = name;
                        player.role = role;
                        changed = true;
                    }
                }
                self.announce_remote(owner);
                if changed {
                    self.send_player_list();
                }
            }
            AppMsg::Anchor { lat, lon } => {
                if -90.0 <= lat && lat <= 90.0 && -180.0 <= lon && lon <= 180.0 {
                    let changed = self.remotes.get(&owner).and_then(|player| player.anchor)
                        != Some((lat, lon));
                    let player = self.ensure_remote(owner);
                    player.anchor = Some((lat, lon));
                    self.send_earth_anchors();
                    self.refresh_peer_node_position(owner);
                    // Anchors are rebroadcast every 5s. Only a changed anchor
                    // may need spawn replay; otherwise 60 peers would trigger
                    // 12 render-cap sweeps per second.
                    if changed {
                        self.retry_remote_spawns(owner);
                    }
                }
            }
            AppMsg::Snapshot {
                name,
                role,
                spawns,
                positions,
            } => {
                if self.cfg.host && name.trim().ends_with("(AI)") {
                    return;
                }
                let mut stale_remote: Vec<(EntityId, u16, bool)> = Vec::new();
                {
                    let now = self.now;
                    let player = self.ensure_remote(owner);
                    player.name = beam::sanitize_name(&name);
                    player.role = beam::sanitize_role(&role);
                    player.visible = true;
                    player.last_spawn_at = now;
                    for spawn in &spawns {
                        let vehicle =
                            player
                                .vehicles
                                .entry(spawn.entity)
                                .or_insert(RemoteVehicle {
                                    entity: spawn.entity,
                                    vid: spawn.vid,
                                    car: None,
                                    position: None,
                                    last_seq: 0,
                                    injected: false,
                                });
                        vehicle.vid = spawn.vid;
                        if vehicle.car.as_deref() != Some(spawn.car.as_str()) {
                            vehicle.car = Some(spawn.car.clone());
                            vehicle.injected = false;
                        }
                    }
                    for pos in &positions {
                        let vehicle = player.vehicles.entry(pos.entity).or_insert(RemoteVehicle {
                            entity: pos.entity,
                            vid: pos.vid,
                            car: None,
                            position: None,
                            last_seq: 0,
                            injected: false,
                        });
                        vehicle.vid = pos.vid;
                        if pos.seq >= vehicle.last_seq {
                            vehicle.last_seq = pos.seq;
                            vehicle.position = Some(pos.json.clone());
                        }
                    }
                    // A Snapshot is the sender's authoritative full local world.
                    // Remove stale remote entities that are no longer in it;
                    // otherwise a duplicate vehicle can survive forever.
                    let live: std::collections::HashSet<EntityId> =
                        spawns.iter().map(|s| s.entity).collect();
                    let stale: Vec<(EntityId, u16, bool)> = player
                        .vehicles
                        .iter()
                        .filter(|(entity, _)| !live.contains(entity))
                        .map(|(entity, vehicle)| (*entity, vehicle.vid, vehicle.injected))
                        .collect();
                    for (entity, vid, injected) in stale {
                        player.vehicles.remove(&entity);
                        stale_remote.push((entity, vid, injected));
                    }
                }
                for (entity, vid, injected) in stale_remote {
                    if injected {
                        if let Some(pid) = self.remotes.get(&owner).map(|p| p.pid) {
                            send_game_text(&self.shared, &beam::format_delete(pid, vid));
                        }
                    }
                    self.pending_positions.remove(&(owner, entity));
                }
                self.announce_remote(owner);
                for spawn in &spawns {
                    self.inject_remote_spawn(owner, spawn.entity);
                }
                for pos in &positions {
                    self.inject_remote_position(owner, pos.entity);
                }
                self.send_player_list();
            }
            AppMsg::Spawn {
                name,
                role,
                entity,
                vid,
                car,
            } => {
                if self.cfg.host && name.trim().ends_with("(AI)") {
                    return;
                }
                if self.cfg.verbose {
                    println!("[p2p] spawn from {owner} vid={vid}");
                }
                {
                    let now = self.now;
                    let player = self.ensure_remote(owner);
                    player.name = beam::sanitize_name(&name);
                    player.role = beam::sanitize_role(&role);
                    player.visible = true;
                    player.last_spawn_at = now;
                    let vehicle = player.vehicles.entry(entity).or_insert(RemoteVehicle {
                        entity,
                        vid,
                        car: None,
                        position: None,
                        last_seq: 0,
                        injected: false,
                    });
                    vehicle.vid = vid;
                    if vehicle.car.as_deref() != Some(car.as_str()) {
                        vehicle.car = Some(car);
                        vehicle.injected = false;
                    }
                }
                self.announce_remote(owner);
                self.inject_remote_spawn(owner, entity);
                self.send_player_list();
            }
            AppMsg::Delete { entity, vid: _ } => {
                // Ignore a delete that races a just-received snapshot/spawn.
                // Disconnect cleanup uses remove_remote_with_name and is not
                // subject to this grace period.
                if self
                    .remotes
                    .get(&owner)
                    .map(|p| self.now.saturating_sub(p.last_spawn_at) < 2_000)
                    .unwrap_or(false)
                {
                    return;
                }
                // Delete by entity, then use the removed vehicle's own game vid.
                // The vid carried in a late/retried Delete can refer to a reused
                // game vehicle, so never use it to address a local game car.
                let removed = self
                    .remotes
                    .get_mut(&owner)
                    .and_then(|p| p.vehicles.remove(&entity));
                if let Some(vehicle) = removed {
                    if vehicle.injected {
                        if let Some(pid) = self.remotes.get(&owner).map(|p| p.pid) {
                            send_game_text(&self.shared, &beam::format_delete(pid, vehicle.vid));
                        }
                    }
                }
                self.pending_positions.remove(&(owner, entity));
                self.enforce_render_cap();
            }
            AppMsg::Positions { entries } => {
                self.handle_remote_positions(owner, entries);
            }
            AppMsg::Control { code, vid, data } => {
                if &code == b"Oc" {
                    if let Some(vehicle) = self
                        .remotes
                        .get_mut(&owner)
                        .and_then(|p| p.vehicles.values_mut().find(|vehicle| vehicle.vid == vid))
                    {
                        vehicle.car = Some(data.clone());
                    }
                }
                let entity = self
                    .remotes
                    .get(&owner)
                    .and_then(|p| p.vehicles.values().find(|v| v.vid == vid))
                    .map(|v| v.entity);
                if entity
                    .map(|e| self.remote_vehicle_injected(owner, e))
                    .unwrap_or(false)
                {
                    if let Some(pid) = self.remotes.get(&owner).map(|p| p.pid) {
                        send_game_text(&self.shared, &beam::format_control(code, pid, vid, &data));
                    }
                }
            }
            AppMsg::Camera { vid } => {
                let entity = self
                    .remotes
                    .get(&owner)
                    .and_then(|p| p.vehicles.values().find(|v| v.vid == vid))
                    .map(|v| v.entity);
                if entity
                    .map(|e| self.remote_vehicle_injected(owner, e))
                    .unwrap_or(false)
                {
                    if let Some(pid) = self.remotes.get(&owner).map(|p| p.pid) {
                        send_game_text(&self.shared, &beam::format_camera(pid, vid));
                    }
                }
            }
            AppMsg::Chat { name, message } => {
                let display = {
                    let player = self.ensure_remote(owner);
                    let name = beam::sanitize_name(&name);
                    if player.name == "Player" && !name.is_empty() {
                        player.name = name.clone();
                    }
                    player.name.clone()
                };
                send_game_text(&self.shared, &beam::format_chat(&display, &message));
            }
            AppMsg::Event { name, data } => {
                send_game_text(&self.shared, &format!("E:{name}:{data}"));
            }
            AppMsg::Positions { entries } => {
                self.handle_remote_positions(owner, entries);
            }
            AppMsg::Left { target, name } => {
                let display = self
                    .remotes
                    .get(&target)
                    .map(|p| p.name.clone())
                    .unwrap_or(name);
                self.remove_remote_with_name(target, true, &display);
                self.send_player_list();
            }
            AppMsg::RequestSnapshot => {
                // Answer any active peer. The requester may have connected after
                // our local vehicle spawned, so a directional send-tier check
                // here can otherwise leave it with positions but no car config.
                let wants = self
                    .node
                    .peer_snapshot(owner)
                    .map(|p| p.active)
                    .unwrap_or(false);
                if wants {
                    let snapshot = self.build_snapshot();
                    self.node.send_app(owner, snapshot);
                }
            }
            AppMsg::Forward { owner, payload } => {
                if let Some(inner) = AppMsg::decode(&payload) {
                    self.apply_remote_app(owner, inner);
                }
            }
        }
    }

    fn handle_remote_positions(&mut self, owner: PeerId, entries: Vec<PositionState>) {
        if !self.remote_world_enabled {
            return;
        }
        let mut teleported = false;
        for entry in entries {
            let old_position = self
                .remotes
                .get(&owner)
                .and_then(|player| player.vehicles.get(&entry.entity))
                .and_then(|vehicle| vehicle.position.as_deref())
                .and_then(beam::extract_pos);
            let new_position = beam::extract_pos(&entry.json);
            let jumped = match (old_position, new_position) {
                (Some(old), Some(new)) => {
                    let old = crate::math::Vec3::new(old[0], old[1], old[2]);
                    let new = crate::math::Vec3::new(new[0], new[1], new[2]);
                    old.distance(new) >= REMOTE_TELEPORT_M
                }
                _ => false,
            };
            {
                let player = self.ensure_remote(owner);
                let vehicle = player
                    .vehicles
                    .entry(entry.entity)
                    .or_insert(RemoteVehicle {
                        entity: entry.entity,
                        vid: entry.vid,
                        car: None,
                        position: None,
                        last_seq: 0,
                        injected: false,
                    });
                vehicle.vid = entry.vid;
                if entry.seq >= vehicle.last_seq {
                    vehicle.last_seq = entry.seq;
                    vehicle.position = Some(entry.json);
                }
            }
            teleported |= jumped;
            self.inject_remote_position(owner, entry.entity);
        }
        let missing_car = self
            .remotes
            .get(&owner)
            .map(|player| {
                player.visible
                    && player
                        .vehicles
                        .values()
                        .any(|vehicle| vehicle.car.is_none())
            })
            .unwrap_or(false);
        let reason = if teleported {
            Some("remote teleport")
        } else if missing_car {
            Some("missing remote spawn")
        } else {
            None
        };
        if let Some(reason) = reason {
            if self
                .last_snapshot_request
                .get(&owner)
                .map(|last| self.now.saturating_sub(*last) >= 2_000)
                .unwrap_or(true)
            {
                self.last_snapshot_request.insert(owner, self.now);
                self.node.send_app(owner, AppMsg::RequestSnapshot.encode());
                self.log(format!("{reason} for {owner}; requested snapshot"));
            }
        }
    }

    // -----------------------------------------------------------------------
    // Injection into the local game
    // -----------------------------------------------------------------------

    #[allow(clippy::map_entry)] // alloc_pid needs to inspect the map first
    fn ensure_remote(&mut self, owner: PeerId) -> &mut RemotePlayer {
        if !self.remotes.contains_key(&owner) {
            let pid = self.alloc_pid();
            self.remotes.insert(
                owner,
                RemotePlayer {
                    pid,
                    name: "Player".to_string(),
                    role: "USER".to_string(),
                    visible: false,
                    announced: false,
                    last_spawn_at: 0,
                    anchor: None,
                    vehicles: HashMap::new(),
                },
            );
        }
        self.remotes.get_mut(&owner).expect("just inserted")
    }

    fn alloc_pid(&mut self) -> u8 {
        let mut pid = self.next_pid.max(1);
        for _ in 0..254 {
            if pid == 0 {
                pid = 1;
            }
            if !self.remotes.values().any(|p| p.pid == pid) {
                self.next_pid = pid.wrapping_add(1);
                if self.next_pid == 0 {
                    self.next_pid = 1;
                }
                return pid;
            }
            pid = pid.wrapping_add(1);
        }
        255
    }

    fn remote_vehicle_injected(&self, owner: PeerId, entity: EntityId) -> bool {
        self.remotes
            .get(&owner)
            .and_then(|p| p.vehicles.get(&entity))
            .map(|v| v.injected)
            .unwrap_or(false)
    }

    fn inject_remote_spawn(&mut self, owner: PeerId, entity: EntityId) {
        let (pid, name, role, vid, car, injected, remote_anchor) = match self.remotes.get(&owner) {
            Some(player) => match player.vehicles.get(&entity) {
                Some(vehicle) => (
                    player.pid,
                    player.name.clone(),
                    player.role.clone(),
                    vehicle.vid,
                    vehicle.car.clone(),
                    vehicle.injected,
                    player.anchor,
                ),
                None => return,
            },
            None => return,
        };
        let car = match car {
            Some(car) => car,
            None => return,
        };
        if !injected {
            // Earth sessions must not place a remote car with raw coordinates
            // from another floating origin. Vanilla (no anchors) stays raw.
            let anchor_pair = match (self.local_anchor, remote_anchor) {
                (Some(local), Some(remote)) => Some((remote, local)),
                _ => None, // vanilla or one-sided peer: keep the raw path
            };
            // The local game can receive remote snapshots while the level and
            // local player are still initialising. Sending Os then creates a
            // car BeamNG later discards, while leaving `injected` stale.
            // A restarted agent can miss the game's local Os event while still
            // receiving Zp positions. Once a local position exists, the level is
            // ready enough to inject remote cars. Earth additionally has its
            // anchor as a readiness signal.
            if !self.local_player_spawned && self.local_positions.is_empty() {
                if let Some(vehicle) = self
                    .remotes
                    .get_mut(&owner)
                    .and_then(|p| p.vehicles.get_mut(&entity))
                {
                    vehicle.injected = false;
                }
                return;
            }
            if self.max_render_cars > 0 && self.rendered_cars() >= self.max_render_cars as usize {
                return;
            }
            // Between the local Os and its first Zp there is no position frame
            // yet, but the player exists: `local_game_position` then falls back
            // to the spawn position. Skipping the check in that window spawned
            // remote cars on top of the player.
            if !self.local_positions.is_empty() || self.local_player_spawned {
                let local_position = self.local_game_position();
                let too_close = self
                    .remotes
                    .get(&owner)
                    .and_then(|player| player.vehicles.get(&entity))
                    .and_then(|vehicle| {
                        self.remote_vehicle_distance(vehicle, remote_anchor, local_position)
                    })
                    .map(|distance| distance < SPAWN_EXCLUSION_M)
                    .unwrap_or(false);
                if too_close && !name.ends_with("(AI)") {
                    return;
                }
            }
            let spawn_car = match anchor_pair {
                Some(((rlat, rlon), (llat, llon))) => {
                    geodesy::transform_spawn_car(&car, rlat, rlon, llat, llon).unwrap_or(car)
                }
                None => car,
            };
            send_game_text(
                &self.shared,
                &beam::format_spawn(pid, &role, &name, vid, &spawn_car),
            );
            if let Some(vehicle) = self
                .remotes
                .get_mut(&owner)
                .and_then(|p| p.vehicles.get_mut(&entity))
            {
                vehicle.injected = true;
            }
        }
        self.inject_pending_position(owner, entity);
    }

    fn retry_remote_spawns(&mut self, owner: PeerId) {
        let entities: Vec<EntityId> = self
            .remotes
            .get(&owner)
            .map(|p| p.vehicles.keys().copied().collect())
            .unwrap_or_default();
        for entity in entities {
            self.inject_remote_spawn(owner, entity);
        }
        self.enforce_render_cap();
    }

    fn inject_remote_position(&mut self, owner: PeerId, entity: EntityId) {
        let (pid, vid, json, injected) = match self.remotes.get(&owner) {
            Some(player) => match player.vehicles.get(&entity) {
                Some(vehicle) => (
                    player.pid,
                    vehicle.vid,
                    vehicle.position.clone(),
                    vehicle.injected,
                ),
                None => return,
            },
            None => return,
        };
        let json = match json {
            Some(json) => json,
            None => return,
        };
        if injected {
            send_game_text(&self.shared, &beam::format_position(pid, vid, &json));
        } else {
            self.pending_positions.insert((owner, entity), json);
        }
    }

    fn inject_pending_position(&mut self, owner: PeerId, entity: EntityId) {
        let (vid, json) = match self.pending_positions.remove(&(owner, entity)) {
            Some(json) => {
                let vid = self
                    .remotes
                    .get(&owner)
                    .and_then(|p| p.vehicles.get(&entity))
                    .map(|v| v.vid)
                    .unwrap_or(0);
                (vid, json)
            }
            None => return,
        };
        if let Some(pid) = self.remotes.get(&owner).map(|p| p.pid) {
            send_game_text(&self.shared, &beam::format_position(pid, vid, &json));
        }
    }

    fn inject_remote_player(&mut self, owner: &PeerId) {
        let entities: Vec<EntityId> = match self.remotes.get(owner) {
            Some(player) if player.visible => player.vehicles.keys().copied().collect(),
            _ => return,
        };
        for entity in entities {
            self.inject_remote_spawn(*owner, entity);
            self.inject_remote_position(*owner, entity);
        }
    }

    fn rendered_cars(&self) -> usize {
        self.remotes
            .values()
            .flat_map(|player| player.vehicles.values())
            .filter(|vehicle| vehicle.injected)
            .count()
    }

    fn location_key_cells(x: u32, y: u32) -> u64 {
        let mut key = 0u64;
        for bit in 0..32 {
            key |= (((x >> bit) & 1) as u64) << (bit * 2);
            key |= (((y >> bit) & 1) as u64) << (bit * 2 + 1);
        }
        key
    }

    fn location_key_from_latlon(lat: f64, lon: f64) -> u64 {
        let n = ((1u64 << 32) - 1) as f64;
        let x = (((lon + 180.0) / 360.0).clamp(0.0, 1.0) * n) as u32;
        // North is the low half (bit 0), south is the high half (bit 1).
        let y = (((90.0 - lat) / 180.0).clamp(0.0, 1.0) * n) as u32;
        Self::location_key_cells(x, y)
    }

    fn location_key_from_local(x: f32, y: f32) -> u64 {
        let offset = (1u64 << 31) as f64;
        let max = ((1u64 << 32) - 1) as f64;
        let cx = ((x as f64 / crate::dht::LOCAL_CELL_M).floor() + offset).clamp(0.0, max) as u32;
        // BeamNG +y is north; invert so north remains quadtree bit 0.
        let cy = ((-y as f64 / crate::dht::LOCAL_CELL_M).floor() + offset).clamp(0.0, max) as u32;
        Self::location_key_cells(cx, cy)
    }

    fn location_key_for(&self, position: crate::math::Vec3, anchor: Option<(f64, f64)>) -> u64 {
        if let Some((lat, lon)) = anchor {
            let (glat, glon, _) = geodesy::Anchor::new(lat, lon).world_to_geodetic(
                position.x as f64,
                position.y as f64,
                position.z as f64,
            );
            Self::location_key_from_latlon(glat, glon)
        } else {
            Self::location_key_from_local(position.x, position.y)
        }
    }

    fn local_location_key(&self) -> Option<u64> {
        let position = self
            .local_positions
            .values()
            .filter_map(|json| beam::extract_pos(json))
            .find(|pos| pos.iter().all(|value| value.is_finite()))?;
        let p = crate::math::Vec3::new(position[0], position[1], position[2]);
        Some(self.location_key_for(p, self.local_anchor))
    }

    /// Convert a peer's advertised raw position into this agent's local Earth
    /// frame. The node's descriptor remains raw on the wire; only distance and
    /// tier decisions use the override.
    fn location_key_base64(key: u64) -> String {
        const ALPHABET: &[u8; 64] =
            b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
        let bytes = key.to_be_bytes();
        let mut out = String::with_capacity(12);
        for chunk in bytes.chunks(3) {
            let b0 = chunk[0];
            let b1 = *chunk.get(1).unwrap_or(&0);
            let b2 = *chunk.get(2).unwrap_or(&0);
            out.push(ALPHABET[(b0 >> 2) as usize] as char);
            out.push(ALPHABET[(((b0 & 0x03) << 4) | (b1 >> 4)) as usize] as char);
            if chunk.len() > 1 {
                out.push(ALPHABET[(((b1 & 0x0f) << 2) | (b2 >> 6)) as usize] as char);
            } else {
                out.push('=');
            }
            if chunk.len() > 2 {
                out.push(ALPHABET[(b2 & 0x3f) as usize] as char);
            } else {
                out.push('=');
            }
        }
        out
    }

    fn refresh_peer_node_position(&mut self, owner: PeerId) {
        let Some(raw) = self.node.peer_raw_position(owner) else {
            return;
        };
        let remote_anchor = self.remotes.get(&owner).and_then(|player| player.anchor);
        let (Some((local_lat, local_lon)), Some((remote_lat, remote_lon))) =
            (self.local_anchor, remote_anchor)
        else {
            // Standard maps have no anchors, but still get a local-map key.
            let key = if self.local_anchor.is_none() && remote_anchor.is_none() {
                Some(self.location_key_for(raw, None))
            } else {
                None
            };
            self.node.set_peer_position_override(owner, None);
            self.node.set_peer_location_key(owner, key);
            return;
        };
        let (x, y, z) = geodesy::transform_world_position(
            raw.x as f64,
            raw.y as f64,
            raw.z as f64,
            remote_lat,
            remote_lon,
            local_lat,
            local_lon,
        );
        let effective = crate::math::Vec3::new(x as f32, y as f32, z as f32);
        self.node.set_peer_position_override(owner, Some(effective));
        let key = match (self.local_anchor, remote_anchor) {
            (Some(_), Some((rlat, rlon))) => Some(self.location_key_for(raw, Some((rlat, rlon)))),
            (None, None) => Some(self.location_key_for(raw, None)),
            _ => None,
        };
        self.node.set_peer_location_key(owner, key);
    }

    fn refresh_all_peer_node_positions(&mut self) {
        let owners: Vec<PeerId> = self.remotes.keys().copied().collect();
        for owner in owners {
            self.refresh_peer_node_position(owner);
        }
    }

    fn local_game_position(&self) -> crate::math::Vec3 {
        self.local_positions
            .values()
            .filter_map(|json| beam::extract_pos(json))
            .find(|pos| pos.iter().all(|value| value.is_finite()))
            .map(|pos| crate::math::Vec3::new(pos[0], pos[1], pos[2]))
            .unwrap_or_else(|| self.node.position())
    }

    fn remote_vehicle_local_position(
        &self,
        vehicle: &RemoteVehicle,
        remote_anchor: Option<(f64, f64)>,
    ) -> Option<crate::math::Vec3> {
        let position = vehicle
            .position
            .as_deref()
            .or(vehicle.car.as_deref())
            .and_then(beam::extract_pos)
            .filter(|pos| pos.iter().all(|value| value.is_finite()))?;
        let (x, y, z) = match (self.local_anchor, remote_anchor) {
            (Some((local_lat, local_lon)), Some((remote_lat, remote_lon))) => {
                geodesy::transform_world_position(
                    position[0] as f64,
                    position[1] as f64,
                    position[2] as f64,
                    remote_lat,
                    remote_lon,
                    local_lat,
                    local_lon,
                )
            }
            _ => (position[0] as f64, position[1] as f64, position[2] as f64),
        };
        Some(crate::math::Vec3::new(x as f32, y as f32, z as f32))
    }

    fn remote_vehicle_distance(
        &self,
        vehicle: &RemoteVehicle,
        remote_anchor: Option<(f64, f64)>,
        local_position: crate::math::Vec3,
    ) -> Option<f32> {
        Some(local_position.distance(self.remote_vehicle_local_position(vehicle, remote_anchor)?))
    }

    fn visible_car_count(&self) -> usize {
        if self.local_positions.is_empty() {
            return 0;
        }
        let local_position = self.local_game_position();
        let gossip = self.node.download_radii().gossip;
        self.remotes
            .values()
            .filter(|player| player.visible)
            .flat_map(|player| {
                player
                    .vehicles
                    .values()
                    .map(move |vehicle| (player.anchor, vehicle))
            })
            .filter(|(_, vehicle)| vehicle.car.is_some())
            .filter(|(anchor, vehicle)| {
                self.remote_vehicle_distance(vehicle, *anchor, local_position)
                    .map(|distance| distance <= gossip)
                    .unwrap_or(false)
            })
            .count()
    }

    fn auto_adjust_render(&mut self) {
        if !self.cfg.auto_render
            || self.connection.is_none()
            || self.local_spawns.is_empty()
            || self.game_feed_rate_5s <= 0.0
            || self.now.saturating_sub(self.last_game_packet_ms) > 2_000
        {
            return;
        }
        // Average over five one-second samples, require a wide deadband and a
        // ten-second cooldown before changing the cap again. This prevents a
        // car from oscillating in and out while the feed hovers near target.
        if self.now.saturating_sub(self.last_render_adjust_ms) < 10_000 {
            return;
        }
        let target = self.cfg.render_target_ups as f32;
        let target_fps = self.cfg.render_target_fps as f32;
        let avg = self.game_feed_rate_5s;
        let fps = self.game_fps.unwrap_or(0.0);
        let low = target * 0.85;
        let high = target * 1.15;
        let fps_low = target_fps * 0.90;
        let fps_high = target_fps * 1.05;
        // Grow toward every remote car we know about, not just the cars that
        // currently happen to be inside the radius. The update-rate target and
        // the ten-second cooldown still decide when to stop.
        let total_cars = self
            .remotes
            .values()
            .flat_map(|player| player.vehicles.values())
            .filter(|vehicle| vehicle.car.is_some())
            .count();
        let active_cap = u32::try_from(total_cars).unwrap_or(u32::MAX).max(1);
        let mut adjusted = None;
        if avg < low || (fps > 0.0 && fps < fps_low) {
            let next_cap = if self.max_render_cars == 0 {
                active_cap.saturating_sub(1)
            } else {
                self.max_render_cars.saturating_sub(1)
            }
            .max(1);
            if next_cap < self.max_render_cars || self.max_render_cars == 0 {
                self.max_render_cars = next_cap;
                adjusted = Some(next_cap);
            }
        } else if avg > high
            && (fps == 0.0 || fps > fps_high)
            && self.max_render_cars > 0
            && self.max_render_cars < active_cap
        {
            let next_cap = self.max_render_cars.saturating_add(1);
            if next_cap >= active_cap {
                // Use the real active count rather than 0 ("all"); 0 made the
                // cap look as if rendering had dropped below one car.
                self.max_render_cars = active_cap;
                adjusted = Some(active_cap);
            } else {
                self.max_render_cars = next_cap;
                adjusted = Some(next_cap);
            }
        }
        if let Some(cap) = adjusted {
            self.last_render_adjust_ms = self.now;
            self.log(format!(
                "auto render: 5s avg {avg:.1} updates/s, {fps:.1} fps, cap {}",
                if cap == 0 {
                    "all".to_string()
                } else {
                    cap.to_string()
                }
            ));
        }
    }

    fn enforce_render_cap(&mut self) {
        let cap = if self.max_render_cars == 0 {
            usize::MAX
        } else {
            self.max_render_cars as usize
        };
        // Rank every known car by distance from the local player. Only the
        // nearest `max_render_cars` are allowed into the local game.
        // Without a local position every car would be measured against the
        // origin, which produces nonsense nearest sets. Wait for a real local
        // position instead.
        if self.local_positions.is_empty() {
            return;
        }
        let local_position = self.local_game_position();
        if !local_position.x.is_finite()
            || !local_position.y.is_finite()
            || !local_position.z.is_finite()
        {
            return;
        }
        let gossip = self.node.download_radii().gossip;
        let mut candidates: Vec<(f32, PeerId, EntityId, u8)> = Vec::new();
        for (owner, player) in &self.remotes {
            if !player.visible {
                continue;
            }
            for (entity, vehicle) in &player.vehicles {
                if vehicle.car.is_none() {
                    continue;
                }
                // Apply the dynamic radius per vehicle. A player can own many
                // cars spread across the map; the peer radius alone would treat
                // all of them as if they were at the player's single position.
                let distance =
                    match self.remote_vehicle_distance(vehicle, player.anchor, local_position) {
                        Some(distance)
                            if distance <= gossip
                                && (distance >= SPAWN_EXCLUSION_M || vehicle.injected) =>
                        {
                            distance
                        }
                        // Missing, non-finite or out-of-radius data is never
                        // registered at [0,0,0] or at the peer's position. New
                        // cars inside the exclusion zone are held back; an
                        // already-present car is not removed from under us.
                        _ => continue,
                    };
                candidates.push((distance, *owner, *entity, player.pid));
            }
        }
        candidates.sort_by(|a, b| a.0.total_cmp(&b.0));
        let chosen: std::collections::HashSet<(PeerId, EntityId)> = candidates
            .iter()
            .take(cap)
            .map(|(_, owner, entity, _)| (*owner, *entity))
            .collect();

        // Remove cars that fell outside the nearest set.
        let injected: Vec<(PeerId, EntityId, u16, u8)> = self
            .remotes
            .iter()
            .flat_map(|(owner, player)| {
                player
                    .vehicles
                    .iter()
                    .filter(|(_, vehicle)| vehicle.injected)
                    .map(move |(entity, vehicle)| (*owner, *entity, vehicle.vid, player.pid))
            })
            .collect();
        for (owner, entity, vid, pid) in injected {
            if chosen.contains(&(owner, entity)) {
                continue;
            }
            send_game_text(&self.shared, &beam::format_delete(pid, vid));
            if let Some(vehicle) = self
                .remotes
                .get_mut(&owner)
                .and_then(|player| player.vehicles.get_mut(&entity))
            {
                vehicle.injected = false;
            }
        }

        // Spawn the nearest cars that are not in the game yet.
        for (_, owner, entity, _) in candidates {
            if self.rendered_cars() >= cap {
                break;
            }
            self.inject_remote_spawn(owner, entity);
        }
    }

    fn remove_remote(&mut self, owner: PeerId, full: bool) {
        let name = self
            .remotes
            .get(&owner)
            .map(|p| p.name.clone())
            .unwrap_or_else(|| "Player".to_string());
        self.remove_remote_with_name(owner, full, &name);
    }

    fn remove_remote_with_name(&mut self, owner: PeerId, full: bool, name: &str) {
        let snapshot = self.remotes.get(&owner).map(|player| {
            (
                player.pid,
                player
                    .vehicles
                    .values()
                    .map(|vehicle| (vehicle.entity, vehicle.vid, vehicle.injected))
                    .collect::<Vec<_>>(),
            )
        });
        if let Some((pid, vehicles)) = snapshot {
            for (_entity, vid, injected) in vehicles {
                if injected {
                    send_game_text(&self.shared, &beam::format_delete(pid, vid));
                }
            }
            self.pending_positions.retain(|(o, _), _| *o != owner);
            if let Some(player) = self.remotes.get_mut(&owner) {
                player.vehicles.clear();
                player.visible = false;
                player.announced = false;
            }
            if full {
                self.remotes.remove(&owner);
                send_game_text(&self.shared, &format!("L{name} left the server!"));
            }
        }
        self.enforce_render_cap();
    }

    // -----------------------------------------------------------------------
    // Snapshot / publishing
    // -----------------------------------------------------------------------

    fn send_local_stats(&self) {
        let known_players = self.remotes.len();
        let tracked_players = self
            .remotes
            .values()
            .filter(|player| player.visible)
            .count();
        let rendered_players = self
            .remotes
            .values()
            .filter(|player| player.vehicles.values().any(|vehicle| vehicle.injected))
            .count();
        let known_cars = self
            .remotes
            .values()
            .flat_map(|player| player.vehicles.values())
            .filter(|vehicle| vehicle.car.is_some())
            .count();
        let tracked_cars = self.visible_car_count();
        let rendered_cars = self.rendered_cars();
        send_game_text(
            &self.shared,
            &format!(
                "BMMStats:{rendered_players},{tracked_players},{known_players},{rendered_cars},{tracked_cars},{known_cars}"
            ),
        );
    }

    /// Local cars that send `Zp` positions but have no `Os` spawn record.
    /// Peers can track them but never render them, because the snapshot
    /// carries no car config. This happens whenever the game's `Os` reached
    /// the agent before a reset that cleared `local_spawns` (BMMap arrives up
    /// to 2 s after the new map's car spawned), or was sent while no launcher
    /// was connected.
    fn missing_local_spawns(&self) -> Vec<u16> {
        let mut vids: Vec<u16> = self
            .local_positions
            .keys()
            .filter(|vid| !self.traffic_vids.contains(vid) && !self.local_spawns.contains_key(vid))
            .copied()
            .collect();
        vids.sort_unstable();
        vids
    }

    /// Ask the game to re-send `Os` for its local cars (`Oa:`, handled by
    /// MPVehicleGE in beammo-native.zip) while any is missing. Runs on the
    /// 5 s world-resync tick, so a dropped request is simply repeated.
    fn request_missing_local_spawns(&mut self) {
        if !self.ready {
            return;
        }
        let missing = self.missing_local_spawns();
        if missing.is_empty() {
            if self.announce_requested {
                self.announce_requested = false;
                self.log("local car spawn re-announced by the game");
            }
            return;
        }
        if !self.announce_requested {
            self.announce_requested = true;
            self.log(format!(
                "local car(s) {missing:?} send positions but no spawn: asking the game to re-announce"
            ));
        }
        send_game_text(&self.shared, "Oa:");
    }

    fn build_snapshot(&self) -> Vec<u8> {
        let mut spawns: Vec<VehicleSpawn> = self
            .local_spawns
            .iter()
            .filter(|(vid, _)| !self.traffic_vids.contains(vid))
            .filter_map(|(vid, car)| {
                let entity = *self.local_entities.get(vid)?;
                Some(VehicleSpawn {
                    entity,
                    vid: *vid,
                    car: car.clone(),
                })
            })
            .collect();
        spawns.sort_by_key(|s| s.vid);
        let mut positions: Vec<PositionState> = self
            .local_positions
            .iter()
            .filter(|(vid, _)| !self.traffic_vids.contains(vid))
            .filter_map(|(vid, json)| {
                let entity = *self.local_entities.get(vid)?;
                Some(PositionState {
                    entity,
                    vid: *vid,
                    seq: *self.local_position_seq.get(vid).unwrap_or(&0),
                    json: json.clone(),
                })
            })
            .collect();
        positions.sort_by_key(|p| p.vid);
        AppMsg::Snapshot {
            name: beam::sanitize_name(&self.cfg.name),
            role: beam::sanitize_role(&self.cfg.role),
            spawns,
            positions,
        }
        .encode()
    }

    fn publish_positions(&mut self) {
        if self.local_positions.is_empty() {
            return;
        }
        let mut entries: Vec<PositionState> = self
            .local_positions
            .iter()
            .filter(|(vid, _)| !self.traffic_vids.contains(vid))
            .filter_map(|(vid, json)| {
                let entity = *self.local_entities.get(vid)?;
                Some(PositionState {
                    entity,
                    vid: *vid,
                    seq: *self.local_position_seq.get(vid).unwrap_or(&0),
                    json: json.clone(),
                })
            })
            .collect();
        entries.sort_by_key(|p| p.vid);
        self.node.publish_state(
            AppMsg::Positions {
                entries: entries.clone(),
            }
            .encode(),
        );
        // Absolute keyframes are separate from lossy per-tick state. Four per
        // second is enough to correct drift without recreating input backlog.
        if self.now >= self.next_position_keyframe {
            self.next_position_keyframe = self.now + 250;
            self.node
                .broadcast_app(AppMsg::Positions { entries }.encode(), Tier::LowFreq, true);
        }
    }
}

// ---------------------------------------------------------------------------
// Game-facing transport threads
// ---------------------------------------------------------------------------

fn game_tcp_main(listener: TcpListener, shared: Arc<Shared>) {
    for incoming in listener.incoming() {
        match incoming {
            Ok(stream) => {
                let shared = shared.clone();
                thread::spawn(move || {
                    if let Err(e) = handle_launcher(stream, shared) {
                        eprintln!("[game] launcher connection ended: {e}");
                    }
                });
            }
            Err(e) => {
                eprintln!("[game] accept failed: {e}");
                thread::sleep(Duration::from_millis(200));
            }
        }
    }
}

fn handle_launcher(mut stream: TcpStream, shared: Arc<Shared>) -> std::io::Result<()> {
    stream.set_nodelay(true).ok();
    stream.set_read_timeout(Some(Duration::from_secs(30))).ok();

    let mut code = [0u8; 1];
    stream.read_exact(&mut code)?;
    match code[0] {
        b'P' => {
            stream.write_all(b"P")?;
            return Ok(());
        }
        b'I' => {
            let players = shared.players.load(Ordering::Relaxed).max(1);
            let info = beam::server_info_json(
                &shared.cfg.map,
                &shared.cfg.name,
                players,
                shared.cfg.max_players,
            );
            write_frame(&mut stream, info.as_bytes())?;
            return Ok(());
        }
        b'C' => {}
        other => {
            eprintln!("[game] unexpected handshake byte {:?}", other as char);
            return Ok(());
        }
    }

    let version = match read_frame(&mut stream) {
        Some(v) => v,
        None => return Ok(()),
    };
    if !version.starts_with(b"VC") {
        let _ = write_frame(&mut stream, b"KInvalid client version");
        return Ok(());
    }
    write_frame(&mut stream, b"A")?;

    let key = match read_frame(&mut stream) {
        Some(k) => k,
        None => return Ok(()),
    };
    if key.len() > 50 {
        let _ = write_frame(&mut stream, b"KInvalid authentication key");
        return Ok(());
    }
    // An empty key is accepted: BeamMMO is keyed by the P2P session key, and the
    // launcher may be offline. The real BeamMP backend is never contacted.

    // The launcher expects `P<client id>` here. We always give the local game
    // player id 0; remote players are mapped into 1..=254 by this agent.
    write_frame(&mut stream, format!("P{LOCAL_PID}").as_bytes())?;

    loop {
        let packet = match read_frame(&mut stream) {
            Some(p) => p,
            None => return Ok(()),
        };
        if packet == b"SR" {
            // BeamMP servers answer the mod-list request with a JSON array. An
            // empty array means "no server-side mods" and is what current
            // launchers expect; the legacy "-" answer also works but logs a
            // JSON parse warning in the launcher.
            write_frame(&mut stream, b"[]")?;
        } else if packet == b"Done" {
            break;
        } else if packet.starts_with(b"f") {
            write_frame(&mut stream, b"CO")?;
        } else {
            break;
        }
    }

    let magic = random_magic();
    *shared.magic.lock().unwrap() = Some(magic.clone());
    let mut magic_packet = b"U".to_vec();
    magic_packet.extend_from_slice(&magic);
    write_frame(&mut stream, &magic_packet)?;

    let mut map_packet = b"M".to_vec();
    map_packet.extend_from_slice(shared.cfg.map.as_bytes());
    write_frame(&mut stream, &map_packet)?;

    let connection = shared.next_connection.fetch_add(1, Ordering::Relaxed) + 1;
    let writer = stream.try_clone()?;
    *shared.writer.lock().unwrap() = Some((connection, writer));
    let _ = shared.tx.send(GameEvent::HandshakeDone(connection));

    // The TCP channel can be idle because positions and pings travel over UDP.
    stream.set_read_timeout(None).ok();
    while let Some(packet) = read_frame(&mut stream) {
        if packet.is_empty() {
            continue;
        }
        let decompressed = match beam::decompress(&packet) {
            Some(d) => d,
            None => continue,
        };
        if decompressed.is_empty() {
            continue;
        }
        // Binary time sync is answered on the launcher TCP stream directly;
        // routing it through the agent event loop can miss it when the game
        // connection is still being brought up.
        if decompressed[0] == b't' {
            let now = std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map(|d| d.as_millis() as u64)
                .unwrap_or(0);
            let response = beam::format_time_response(&decompressed, now);
            write_frame(&mut stream, &response)?;
            continue;
        }
        if shared.tx.send(GameEvent::Packet(decompressed)).is_err() {
            break;
        }
    }

    {
        let mut writer = shared.writer.lock().unwrap();
        if writer.as_ref().map(|(id, _)| *id) == Some(connection) {
            *writer = None;
            *shared.magic.lock().unwrap() = None;
        }
    }
    let _ = shared.tx.send(GameEvent::LauncherGone(connection));
    Ok(())
}

fn game_udp_main(socket: UdpSocket, shared: Arc<Shared>) {
    let _ = socket.set_read_timeout(Some(Duration::from_millis(250)));
    let mut buffer = vec![0u8; 65_535];
    // The launcher proves ownership of the UDP socket by echoing the current
    // magic; afterwards its datagrams are accepted only from that source. Both
    // are reset when the launcher reconnects with a new magic.
    let mut bound_magic: Option<Vec<u8>> = None;
    let mut bound_source: Option<std::net::SocketAddr> = None;

    loop {
        let (n, source) = match socket.recv_from(&mut buffer) {
            Ok(v) => v,
            Err(ref e)
                if matches!(
                    e.kind(),
                    std::io::ErrorKind::WouldBlock | std::io::ErrorKind::TimedOut
                ) =>
            {
                continue;
            }
            Err(e) => {
                eprintln!("[game] udp receive failed: {e}");
                break;
            }
        };
        let data = &buffer[..n];
        if data == b"P" {
            let _ = socket.send_to(b"P", source);
            continue;
        }
        if data.len() < 2 || data[1] != b':' {
            continue;
        }
        // BeamMP prefixes UDP packets with `client_id + 1`; the local game is
        // always mapped to server player id 0, so only 0x01 is ours.
        let id = data[0].wrapping_sub(1);
        if id != LOCAL_PID {
            continue;
        }
        let rest = &data[2..];

        let current_magic = shared.magic.lock().unwrap().clone();
        if let Some(ref magic) = current_magic {
            if rest.len() == magic.len() && rest == magic.as_slice() {
                if bound_magic.as_ref() != Some(magic) {
                    if shared.cfg.verbose {
                        println!("[game] UDP magic bound from {source}");
                    }
                    bound_magic = Some(magic.clone());
                    bound_source = Some(source);
                }
                continue;
            }
        }
        if bound_magic.as_ref() != current_magic.as_ref() {
            continue;
        }
        if bound_source != Some(source) {
            continue;
        }
        if rest == b"p" {
            let _ = socket.send_to(b"p", source);
            continue;
        }
        if let Some(packet) = beam::decompress(rest) {
            if !packet.is_empty() {
                let _ = shared.tx.send(GameEvent::Packet(packet));
            }
        }
    }
}

// ---------------------------------------------------------------------------
// Small helpers
// ---------------------------------------------------------------------------

fn send_game_bytes(shared: &Shared, data: &[u8]) {
    let mut guard = shared.writer.lock().unwrap();
    if let Some((_id, stream)) = guard.as_mut() {
        let _ = stream.set_write_timeout(Some(Duration::from_secs(2)));
        let mut frame = Vec::with_capacity(4 + data.len());
        frame.extend_from_slice(&(data.len() as u32).to_le_bytes());
        frame.extend_from_slice(data);
        if stream.write_all(&frame).is_err() {
            *guard = None;
        }
    }
}

/// Bind `port`; if that fails and it lies inside `range`, try the rest of the
/// range in order (wrapping). A second agent on the same machine then still
/// lands on a port the firewall rule and README cover. Port 0 and ports
/// outside the range are tried as given only.
fn bind_in_range<T>(
    port: u16,
    range: (u16, u16),
    mut bind: impl FnMut(u16) -> std::io::Result<T>,
) -> std::io::Result<T> {
    let first = match bind(port) {
        Ok(bound) => return Ok(bound),
        Err(error) => error,
    };
    if port == 0 || port < range.0 || port > range.1 {
        return Err(first);
    }
    let span = u32::from(range.1 - range.0) + 1;
    for step in 1..span {
        let candidate = range.0 + ((u32::from(port - range.0) + step) % span) as u16;
        if let Ok(bound) = bind(candidate) {
            return Ok(bound);
        }
    }
    Err(first)
}

/// Bind the next free port after `current` in `range` (wrapping, never
/// `current` itself), or the start of the range when `current` lies outside.
fn bind_next_in_range<T>(
    current: u16,
    range: (u16, u16),
    mut bind: impl FnMut(u16) -> std::io::Result<T>,
) -> Option<T> {
    let span = u32::from(range.1 - range.0) + 1;
    let start = if (range.0..=range.1).contains(&current) {
        u32::from(current - range.0) + 1
    } else {
        0
    };
    (0..span)
        .map(|step| range.0 + ((start + step) % span) as u16)
        .filter(|port| *port != current)
        .find_map(|port| bind(port).ok())
}

fn send_game_text(shared: &Shared, text: &str) {
    send_game_bytes(shared, text.as_bytes());
}

fn read_frame(stream: &mut TcpStream) -> Option<Vec<u8>> {
    let mut header = [0u8; 4];
    if stream.read_exact(&mut header).is_err() {
        return None;
    }
    let len = u32::from_le_bytes(header) as usize;
    if len > 100 * 1024 * 1024 {
        return None;
    }
    let mut data = vec![0u8; len];
    if stream.read_exact(&mut data).is_err() {
        return None;
    }
    Some(data)
}

fn write_frame(stream: &mut TcpStream, data: &[u8]) -> std::io::Result<()> {
    let mut frame = Vec::with_capacity(4 + data.len());
    frame.extend_from_slice(&(data.len() as u32).to_le_bytes());
    frame.extend_from_slice(data);
    stream.write_all(&frame)
}

fn random_magic() -> Vec<u8> {
    let counter = MAGIC_COUNTER.fetch_add(1, Ordering::Relaxed);
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_nanos() as u64;
    let mut state =
        nanos ^ counter.wrapping_mul(0x9E37_79B9_7F4A_7C15) ^ (std::process::id() as u64);
    let mut out = vec![0u8; 64];
    for byte in out.iter_mut() {
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
        *byte = (state & 0xff) as u8;
    }
    out
}

fn peer_hex(id: PeerId) -> String {
    let mut out = String::with_capacity(32);
    for byte in id.as_bytes() {
        use std::fmt::Write as _;
        let _ = write!(out, "{byte:02x}");
    }
    out
}

fn short_peer(id: &str) -> String {
    if id.len() > 12 {
        format!("{}…", &id[..12])
    } else {
        id.to_string()
    }
}

fn is_private_ip(host: &str) -> bool {
    let octets: Vec<u8> = host
        .split('.')
        .filter_map(|part| part.parse().ok())
        .collect();
    if octets.len() != 4 {
        return false;
    }
    octets[0] == 10
        || (octets[0] == 192 && octets[1] == 168)
        || (octets[0] == 172 && (16..=31).contains(&octets[1]))
        || octets[0] == 127
}

fn guess_local_ip() -> String {
    // Connecting a UDP socket does not send anything; it only asks the OS which
    // source address it would use. Try a public address first (gives the LAN IP
    // when there is a default route) and fall back to common router addresses so
    // an offline/LAN-only machine still advertises a usable address.
    const TARGETS: [&str; 4] = [
        "8.8.8.8:80",
        "192.168.0.1:9",
        "10.255.255.255:9",
        "172.16.0.1:9",
    ];
    for target in TARGETS {
        if let Ok(socket) = UdpSocket::bind("0.0.0.0:0") {
            if socket.connect(target).is_ok() {
                if let Ok(addr) = socket.local_addr() {
                    let ip = addr.ip().to_string();
                    if ip != "0.0.0.0" && !ip.starts_with("127.") {
                        return ip;
                    }
                }
            }
        }
    }
    "127.0.0.1".to_string()
}

/// Best-effort: open the dashboard in the user's desktop browser. On a
/// headless host (no DISPLAY/WAYLAND_DISPLAY) or a seed-only VPS this is a
/// no-op instead of an error.
fn open_dashboard(url: &str) {
    if url.is_empty() {
        return;
    }
    #[cfg(target_os = "linux")]
    {
        if std::env::var_os("DISPLAY").is_none() && std::env::var_os("WAYLAND_DISPLAY").is_none() {
            return;
        }
        let _ = std::process::Command::new("xdg-open")
            .arg(url)
            .stdin(std::process::Stdio::null())
            .stdout(std::process::Stdio::null())
            .stderr(std::process::Stdio::null())
            .spawn();
    }
    #[cfg(target_os = "macos")]
    {
        let _ = std::process::Command::new("open")
            .arg(url)
            .stdin(std::process::Stdio::null())
            .stdout(std::process::Stdio::null())
            .stderr(std::process::Stdio::null())
            .spawn();
    }
    #[cfg(windows)]
    {
        let _ = std::process::Command::new("cmd")
            .args(["/C", "start", "", url])
            .stdin(std::process::Stdio::null())
            .stdout(std::process::Stdio::null())
            .stderr(std::process::Stdio::null())
            .spawn();
    }
}

fn beamng_is_running() -> bool {
    #[cfg(unix)]
    {
        if let Ok(entries) = std::fs::read_dir("/proc") {
            for entry in entries.flatten() {
                let path = entry.path().join("cmdline");
                let Ok(bytes) = std::fs::read(path) else {
                    continue;
                };
                let mut args = bytes.split(|byte| *byte == 0);
                let Some(argv0) = args.next() else {
                    continue;
                };
                let argv0 = String::from_utf8_lossy(argv0);
                if !argv0.ends_with("BeamNG.drive.x64") {
                    continue;
                }
                // A crashed game can linger as a zombie; it has no window and
                // must not block a fresh launch.
                if !entry.path().join("exe").exists() {
                    continue;
                }
                let mut renderer = false;
                for arg in args {
                    if arg.starts_with(b"--type=") {
                        renderer = true;
                        break;
                    }
                }
                if !renderer {
                    return true;
                }
            }
        }
    }
    #[cfg(windows)]
    {
        if let Ok(output) = std::process::Command::new("tasklist")
            .args(["/FI", "IMAGENAME eq BeamNG.drive.x64.exe", "/NH"])
            .output()
        {
            if String::from_utf8_lossy(&output.stdout).contains("BeamNG.drive.x64.exe") {
                return true;
            }
        }
    }
    false
}

fn clear_beamng_cef_lock(user_path: &std::path::Path) {
    let cef = user_path.join("temp").join("html").join("cef_150");
    for name in ["SingletonLock", "SingletonSocket", "SingletonCookie"] {
        let _ = std::fs::remove_file(cef.join(name));
    }
}

fn find_beamng_game() -> Option<std::path::PathBuf> {
    let mut candidates: Vec<std::path::PathBuf> = Vec::new();
    #[cfg(target_os = "linux")]
    {
        if let Some(home) = std::env::var_os("HOME") {
            let home = std::path::PathBuf::from(home);
            for steam in [
                home.join(".steam/steam"),
                home.join(".steam/debian-installation"),
                home.join(".local/share/Steam"),
            ] {
                candidates
                    .push(steam.join("steamapps/common/BeamNG.drive/BinLinux/BeamNG.drive.x64"));
            }
        }
        candidates.push(std::path::PathBuf::from(
            "/usr/share/steam/steamapps/common/BeamNG.drive/BinLinux/BeamNG.drive.x64",
        ));
    }
    #[cfg(windows)]
    {
        for var in ["PROGRAMFILES(X86)", "PROGRAMFILES"] {
            if let Some(base) = std::env::var_os(var) {
                let base = std::path::PathBuf::from(base);
                candidates.push(
                    base.join("Steam/steamapps/common/BeamNG.drive/Bin64/BeamNG.drive.x64.exe"),
                );
                // Standalone BeamNG install (non-Steam) used on the Windows
                // test machine.
                candidates.push(base.join("BeamNG.drive/BeamNG.drive.exe"));
                candidates.push(base.join("BeamNG.drive/Bin64/BeamNG.drive.x64.exe"));
            }
        }
    }
    candidates.into_iter().find(|path| path.is_file())
}

fn find_beammp_launcher(configured: Option<&str>) -> String {
    if let Some(path) = configured {
        let path = std::path::Path::new(path);
        if path.is_file() {
            return path.display().to_string();
        }
    }
    if let Ok(path) = std::env::var("BEAMMP_LAUNCHER") {
        let path = std::path::PathBuf::from(path);
        if path.is_file() {
            return path.display().to_string();
        }
    }
    let mut candidates: Vec<std::path::PathBuf> = Vec::new();
    if let Ok(exe) = std::env::current_exe() {
        if let Some(dir) = exe.parent() {
            candidates.push(dir.join("BeamMP-Launcher"));
            candidates.push(dir.join("BeamMP-Launcher.exe"));
        }
    }
    #[cfg(target_os = "linux")]
    {
        if let Some(home) = std::env::var_os("HOME") {
            let home = std::path::PathBuf::from(home);
            candidates.push(home.join(".local/share/BeamMP-Launcher/BeamMP-Launcher"));
            candidates.push(home.join("BeamMP-Launcher/BeamMP-Launcher"));
        }
        candidates.push(std::path::PathBuf::from("/opt/beammo/BeamMP-Launcher"));
        candidates.push(std::path::PathBuf::from("/usr/local/bin/BeamMP-Launcher"));
    }
    #[cfg(windows)]
    {
        for var in ["LOCALAPPDATA", "PROGRAMFILES", "PROGRAMFILES(X86)"] {
            if let Some(base) = std::env::var_os(var) {
                let base = std::path::PathBuf::from(base);
                candidates.push(base.join("BeamMP-Launcher").join("BeamMP-Launcher.exe"));
                candidates.push(
                    base.join("Programs")
                        .join("BeamMP-Launcher")
                        .join("BeamMP-Launcher.exe"),
                );
            }
        }
    }
    candidates
        .into_iter()
        .find(|path| path.is_file())
        .map(|path| path.display().to_string())
        .unwrap_or_default()
}

/// Read the latest `fps = ...` line from BeamNG's current log. This is the same
/// value shown by BeamNG's performance overlay and is written to the log when
/// the game updates its performance stats.
fn read_beamng_fps() -> Option<(f32, u64)> {
    use std::io::{Seek, SeekFrom};
    let path = beamng_log_path()?;
    let metadata = std::fs::metadata(&path).ok()?;
    let age_s = metadata
        .modified()
        .ok()
        .and_then(|modified| modified.elapsed().ok())
        .map(|elapsed| elapsed.as_secs())
        .unwrap_or(0);
    let len = metadata.len();
    let mut file = std::fs::File::open(&path).ok()?;
    file.seek(SeekFrom::Start(len.saturating_sub(64 * 1024)))
        .ok()?;
    let mut text = String::new();
    file.read_to_string(&mut text).ok()?;
    let mut latest = None;
    for line in text.lines() {
        let Some(index) = line.rfind("fps =") else {
            continue;
        };
        let raw = line[index + 5..].trim();
        let token = raw
            .trim_start_matches('=')
            .trim()
            .split(|c: char| c == ',' || c.is_whitespace())
            .next()
            .unwrap_or("");
        if let Ok(value) = token.parse::<f32>() {
            if value.is_finite() && value > 0.0 {
                latest = Some(value);
            }
        }
    }
    latest.map(|fps| (fps, age_s))
}

fn beamng_user_path() -> Option<std::path::PathBuf> {
    #[cfg(target_os = "linux")]
    {
        let home = std::env::var_os("HOME")?;
        let path = std::path::PathBuf::from(home).join(".local/share/BeamNG/BeamNG.drive/current");
        if path.is_dir() {
            return Some(path);
        }
    }
    #[cfg(windows)]
    {
        let local = std::env::var_os("LOCALAPPDATA")?;
        let path = std::path::PathBuf::from(local)
            .join("BeamNG")
            .join("BeamNG.drive")
            .join("current");
        if path.is_dir() {
            return Some(path);
        }
    }
    None
}

fn beamng_log_path() -> Option<std::path::PathBuf> {
    let path = beamng_user_path()?.join("beamng.log");
    if path.is_file() {
        Some(path)
    } else {
        None
    }
}

/// BeamMP's client only auto-applies the vehicle/event queue while the player
/// is under `queueApplySpeed` (default 2 m/s). Driving keeps new players behind
/// the "Events queued" button. This tiny extra BeamNG mod calls the client's own
/// queue flush every 250 ms, independent of speed. It is separate from the
/// BeamMP mod, so the BeamMP Launcher will not overwrite it.
fn install_native_mod(user_path: &std::path::Path) -> Result<bool, String> {
    let bytes = include_bytes!("../../assets/beammo-native.zip");
    let mods_dir = user_path.join("mods");
    let path = mods_dir.join("beammo-native.zip");
    std::fs::create_dir_all(&mods_dir).map_err(|error| error.to_string())?;
    // Older builds used BeamMP's private multiplayer folder, which BeamNG's
    // Mods manager does not scan. Remove that copy so only the visible root
    // mod remains.
    let _ = std::fs::remove_file(mods_dir.join("multiplayer").join("beammo-native.zip"));
    let changed = std::fs::read(&path).map(|old| old != bytes).unwrap_or(true);
    if changed {
        std::fs::write(&path, bytes).map_err(|error| error.to_string())?;
    }
    activate_native_mod(&mods_dir, &path)?;
    Ok(changed)
}

fn activate_native_mod(
    mods_dir: &std::path::Path,
    zip_path: &std::path::Path,
) -> Result<(), String> {
    let db_path = mods_dir.join("db.json");
    let text = std::fs::read_to_string(&db_path)
        .unwrap_or_else(|_| "{\"header\":{\"version\":1.1},\"mods\":{}}".to_string());
    let mut root: serde_json::Value = serde_json::from_str(&text)
        .unwrap_or_else(|_| serde_json::json!({"header":{"version":1.1},"mods":{}}));
    let mods = root
        .get_mut("mods")
        .and_then(|value| value.as_object_mut())
        .ok_or_else(|| "mods/db.json has no mods object".to_string())?;
    mods.remove("multiplayerbeammp");
    let metadata = std::fs::metadata(zip_path).map_err(|error| error.to_string())?;
    let seconds = |time: std::io::Result<std::time::SystemTime>| {
        time.ok()
            .and_then(|time| time.duration_since(std::time::UNIX_EPOCH).ok())
            .map(|duration| duration.as_secs())
            .unwrap_or(0)
    };
    let entry = serde_json::json!({
        "active": true,
        "dateAdded": seconds(std::fs::metadata(zip_path).and_then(|m| m.created())),
        "dirname": "/mods/",
        "filename": "beammo-native.zip",
        "fullpath": "/mods/beammo-native.zip",
        "modType": "mod",
        "modname": "beammo-native",
        "stat": {
            "accesstime": seconds(metadata.accessed()),
            "createtime": seconds(metadata.created()),
            "filesize": metadata.len(),
            "filetype": "file",
            "modtime": seconds(metadata.modified()),
            "readonly": metadata.permissions().readonly()
        }
    });
    mods.insert("beammo-native".to_string(), entry);
    let serialized = serde_json::to_string_pretty(&root).map_err(|error| error.to_string())?;
    std::fs::write(&db_path, serialized).map_err(|error| error.to_string())
}

#[cfg(test)]
mod port_tests {
    use super::{bind_in_range, bind_next_in_range};
    use std::io;

    fn busy(taken: &[u16]) -> impl FnMut(u16) -> io::Result<u16> + '_ {
        move |port| {
            if taken.contains(&port) {
                Err(io::Error::new(io::ErrorKind::AddrInUse, "busy"))
            } else {
                Ok(port)
            }
        }
    }

    #[test]
    fn busy_default_port_falls_back_inside_the_firewall_range() {
        let range = (41200, 41299);
        assert_eq!(bind_in_range(41255, range, busy(&[])).unwrap(), 41255);
        assert_eq!(bind_in_range(41255, range, busy(&[41255, 41256])).unwrap(), 41257);
        // Wraps to the start of the range.
        assert_eq!(bind_in_range(41299, range, busy(&[41299])).unwrap(), 41200);
        // Ports outside the range, and port 0, are never moved.
        assert!(bind_in_range(50000, range, busy(&[50000])).is_err());
        assert_eq!(bind_in_range(0, range, busy(&[])).unwrap(), 0);
    }

    #[test]
    fn conflict_moves_to_the_next_port_never_the_same_one() {
        let range = (41200, 41299);
        assert_eq!(bind_next_in_range(41255, range, busy(&[])), Some(41256));
        assert_eq!(bind_next_in_range(41299, range, busy(&[])), Some(41200));
        assert_eq!(bind_next_in_range(41255, range, busy(&[41256, 41257])), Some(41258));
        // From outside the range, start at its first port.
        assert_eq!(bind_next_in_range(63377, range, busy(&[])), Some(41200));
        let all: Vec<u16> = (41200..=41299).collect();
        assert_eq!(bind_next_in_range(41255, range, busy(&all)), None);
    }
}

#[cfg(test)]
mod location_key_tests {
    use super::Agent;
    use crate::dht::split_key;

    #[test]
    fn standard_map_cells_are_one_centimetre() {
        let (x0, y0) = split_key(Agent::location_key_from_local(0.0, 0.0));
        // 1 cm east is the next cell; 0.5 cm is still the same cell.
        assert_eq!(split_key(Agent::location_key_from_local(0.005, 0.0)).0, x0);
        assert_eq!(split_key(Agent::location_key_from_local(0.0101, 0.0)).0, x0 + 1);
        // 1 m north is 100 cells toward the low (north) half.
        assert_eq!(split_key(Agent::location_key_from_local(0.0, 1.0)).1, y0 - 100);
        // A 10 km map edge is a million cells out, far inside the 32-bit range.
        assert_eq!(
            split_key(Agent::location_key_from_local(-10_000.0, 0.0)).0,
            x0 - 1_000_000
        );
    }
}
