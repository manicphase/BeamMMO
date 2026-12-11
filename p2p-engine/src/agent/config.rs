use std::env;
use std::path::PathBuf;
use std::time::{SystemTime, UNIX_EPOCH};

use serde::{Deserialize, Serialize};

use crate::interest::Radii;

/// P2P TCP ports the Linux package allows in ufw and the README documents.
/// The default port is inside; if it is busy the agent takes the next free
/// port in this range, so a firewall rule for the range always covers it.
pub const P2P_TCP_RANGE: (u16, u16) = (41200, 41299);
/// UDP fast-path (hole punching) ports, as for [`P2P_TCP_RANGE`].
pub const P2P_UDP_RANGE: (u16, u16) = (59000, 59099);

#[derive(Clone, Debug)]
pub struct AgentConfig {
    /// Shared session/map key. Peers with different keys never talk.
    pub key: String,
    pub name: String,
    /// Persistent per-install identity. Derived into the P2P PeerId so restarts
    /// keep the same logical player instead of appearing as a new peer.
    pub instance_id: String,
    pub role: String,
    /// BeamNG level, e.g. `/levels/italy/info.json`.
    pub map: String,
    /// TCP+UDP port the BeamMP launcher connects to (the "server" port).
    pub game_port: u16,
    /// TCP port used for peer-to-peer agent traffic. A CLI `0` picks an
    /// ephemeral port; a saved `0` migrates to the package default 41255.
    pub p2p_port: u16,
    /// UDP port used for the hole-punched fast path. A CLI `0` picks an
    /// ephemeral port; a saved `0` migrates to the package default 59076.
    pub p2p_udp_port: u16,
    /// Attempt direct UDP hole punching for position data.
    pub punch: bool,
    /// Endpoint advertised to other agents, e.g. `192.168.1.5:30815`.
    pub public_p2p_endpoint: Option<String>,
    /// P2P endpoint of the seed/host agent.
    pub seed: Option<String>,
    /// Extra relay endpoints (usually only needed when a swarm has several
    /// reachable seeds). The `--seed` endpoint is always used as a relay too.
    pub relays: Vec<String>,
    /// Disable NAT fallback relaying entirely.
    pub no_relay: bool,
    /// Relay for NATed players once our TCP port is reachable from the
    /// internet (`--no-volunteer-relay` turns it off).
    pub volunteer_relay: bool,
    /// Try to open the P2P ports on the router automatically.
    pub no_port_forward: bool,
    pub upnp: bool,
    pub natpmp: bool,
    pub stun: bool,
    pub verbose: bool,
    /// Local web dashboard port (0 = ephemeral).
    pub web_port: u16,
    pub web_bind: String,
    pub no_web: bool,
    /// Remember peers across runs so a missing seed does not strand the agent.
    pub peer_cache: bool,
    /// Explicit cache file; otherwise a per-session file in the cache dir.
    pub peer_cache_path: Option<String>,
    /// Target upload in bytes/sec; split equally between the three upload radii.
    pub upload_bps: u32,
    /// Target download in bytes/sec; split equally between the three download radii.
    pub download_bps: u32,
    pub max_connections: usize,
    pub max_players: u32,
    pub upload_realtime: f32,
    pub upload_lowfreq: f32,
    pub upload_gossip: f32,
    pub download_realtime: f32,
    pub download_lowfreq: f32,
    pub download_gossip: f32,
    /// Enable bandwidth-driven radius growth/shrink.
    pub band_adaptation: bool,
    pub band_interval_ms: u64,
    pub grow_ratio: f32,
    pub shrink_ratio: f32,
    pub max_radius: f32,
    /// Act as the bootstrap seed for the swarm.
    pub host: bool,
    /// Discover peers through the public Mainline BitTorrent DHT.
    pub bt_dht: bool,
    /// Run only the swarm node: no local BeamMP/game listener. Useful for a
    /// public relay seed on a VPS.
    pub seed_only: bool,
    /// Capture and broadcast this player's local AI traffic.
    pub ai_traffic: bool,
    /// Hide this peer behind the seed/relay hub; no direct endpoints are shared.
    pub private_mode: bool,
    /// Account token accepted by the hub for private mode.
    pub hub_token: Option<String>,
    /// Internal: delay binding after a dashboard-triggered restart on platforms
    /// without exec(), so the previous process releases its sockets.
    pub start_delay_ms: u64,
    /// True when `--no-config` was given; don't load or save the config file.
    pub no_config: bool,
    /// Open the dashboard in the desktop browser on startup (best effort).
    pub open_dashboard: bool,
    /// Optional path to the BeamMP Launcher; auto-detected when unset.
    pub beammp_launcher: Option<String>,
    /// Maximum remote vehicles spawned into the local game; 0 = all.
    pub max_render_cars: u32,
    /// Automatically adjust max_render_cars to hold the target update rate.
    pub auto_render: bool,
    /// Target local game-feed updates per second for auto render.
    pub render_target_ups: u32,
    pub render_target_fps: u32,
    /// Native client: use BeamNG's simple_traffic models for remote vehicles.
    pub simplify_remote_vehicles: bool,
}

/// Settings persisted between runs. Command-line flags still win over these
/// values, so a deliberate `--p2p-port` override is respected.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(default)]
pub struct SavedConfig {
    pub name: String,
    pub key: String,
    #[serde(default)]
    pub instance_id: String,
    pub map: String,
    pub seed: Option<String>,
    pub p2p_port: u16,
    pub p2p_udp_port: u16,
    pub upload_bps: u32,
    pub download_bps: u32,
    pub max_render_cars: u32,
    pub auto_render: bool,
    pub render_target_ups: u32,
    pub render_target_fps: u32,
    pub simplify_remote_vehicles: bool,
}

impl Default for SavedConfig {
    fn default() -> Self {
        let cfg = AgentConfig::default();
        Self {
            name: cfg.name,
            key: cfg.key,
            instance_id: cfg.instance_id,
            map: cfg.map,
            seed: cfg.seed,
            p2p_port: cfg.p2p_port,
            p2p_udp_port: cfg.p2p_udp_port,
            upload_bps: cfg.upload_bps,
            download_bps: cfg.download_bps,
            max_render_cars: cfg.max_render_cars,
            auto_render: cfg.auto_render,
            render_target_ups: cfg.render_target_ups,
            render_target_fps: cfg.render_target_fps,
            simplify_remote_vehicles: cfg.simplify_remote_vehicles,
        }
    }
}

impl SavedConfig {
    /// `BEAM_CONFIG_PATH` overrides the location (useful for tests and portable
    /// installs). Otherwise use the platform config directory.
    pub fn path() -> PathBuf {
        if let Some(path) = env::var_os("BEAM_CONFIG_PATH") {
            if !path.is_empty() {
                return PathBuf::from(path);
            }
        }
        #[cfg(windows)]
        {
            if let Some(appdata) = env::var_os("APPDATA") {
                return PathBuf::from(appdata).join("BeamMMO").join("config.json");
            }
        }
        #[cfg(target_os = "macos")]
        {
            if let Some(home) = env::var_os("HOME") {
                return PathBuf::from(home)
                    .join("Library/Application Support/BeamMMO")
                    .join("config.json");
            }
        }
        #[cfg(all(unix, not(target_os = "macos")))]
        {
            if let Some(config) = env::var_os("XDG_CONFIG_HOME") {
                return PathBuf::from(config).join("beammo").join("config.json");
            }
            if let Some(home) = env::var_os("HOME") {
                return PathBuf::from(home)
                    .join(".config")
                    .join("beammo")
                    .join("config.json");
            }
        }
        PathBuf::from("beammo-config.json")
    }

    pub fn load() -> Self {
        let path = Self::path();
        let Ok(text) = std::fs::read_to_string(&path) else {
            // Persist the generated instance identity on first run too, not
            // only when an existing config is migrated.
            let config = Self::default();
            let _ = config.save();
            return config;
        };
        let mut config: Self = serde_json::from_str(&text).unwrap_or_default();
        let defaults = AgentConfig::default();
        let mut changed = false;
        // Older/test-written configs used 0 for the P2P ports. In a saved
        // config that means "package default", not an OS-random ephemeral port:
        // random ports fall outside the ufw range installed by the .deb.
        if config.p2p_port == 0 {
            config.p2p_port = defaults.p2p_port;
            changed = true;
        }
        if config.p2p_udp_port == 0 {
            config.p2p_udp_port = defaults.p2p_udp_port;
            changed = true;
        }
        changed |= config.migrate_upload_default();
        if config.instance_id.trim().is_empty() {
            config.instance_id = new_instance_id();
            changed = true;
        }
        if changed {
            let _ = config.save();
        }
        config
    }

    /// A saved upload of exactly the old default was never chosen by the
    /// user: move it to the current default. Returns true when changed.
    fn migrate_upload_default(&mut self) -> bool {
        if self.upload_bps == OLD_DEFAULT_UPLOAD_BPS {
            self.upload_bps = DEFAULT_UPLOAD_BPS;
            true
        } else {
            false
        }
    }

    pub fn save(&self) -> Result<(), String> {
        let path = Self::path();
        if let Some(parent) = path.parent() {
            std::fs::create_dir_all(parent).map_err(|error| error.to_string())?;
        }
        let text = serde_json::to_string_pretty(self).map_err(|error| error.to_string())?;
        std::fs::write(&path, text).map_err(|error| error.to_string())
    }

    pub fn apply_to(&self, cfg: &mut AgentConfig) {
        if !self.name.trim().is_empty() {
            cfg.name = self.name.clone();
        }
        cfg.key = self.key.clone();
        if !self.instance_id.trim().is_empty() {
            cfg.instance_id = self.instance_id.clone();
        }
        if let Some(seed) = self.seed.clone().filter(|seed| !seed.trim().is_empty()) {
            cfg.seed = Some(seed);
        }
        // The live game reports the map; do not preselect or restore one.
        // cfg.map stays empty until a BMMap packet arrives.
        // The CLI can still request 0 for an ephemeral test port; a saved 0
        // is treated as the documented package default.
        if self.p2p_port != 0 {
            cfg.p2p_port = self.p2p_port;
        }
        if self.p2p_udp_port != 0 {
            cfg.p2p_udp_port = self.p2p_udp_port;
        }
        cfg.upload_bps = self.upload_bps.max(1);
        cfg.download_bps = self.download_bps.max(1);
        cfg.max_render_cars = self.max_render_cars;
        cfg.auto_render = self.auto_render;
        cfg.render_target_ups = self.render_target_ups.max(1);
        cfg.render_target_fps = self.render_target_fps.max(1);
        cfg.simplify_remote_vehicles = self.simplify_remote_vehicles;
    }

    pub fn from_cfg(cfg: &AgentConfig) -> Self {
        Self {
            name: cfg.name.clone(),
            key: cfg.key.clone(),
            instance_id: cfg.instance_id.clone(),
            map: cfg.map.clone(),
            seed: cfg.seed.clone(),
            p2p_port: cfg.p2p_port,
            p2p_udp_port: cfg.p2p_udp_port,
            upload_bps: cfg.upload_bps,
            download_bps: cfg.download_bps,
            max_render_cars: cfg.max_render_cars,
            auto_render: cfg.auto_render,
            render_target_ups: cfg.render_target_ups,
            render_target_fps: cfg.render_target_fps,
            simplify_remote_vehicles: cfg.simplify_remote_vehicles,
        }
    }
}

/// Generate a persistent identity seed on first use. The exact format is
/// opaque; what matters is that it is stored once and reused.
fn new_instance_id() -> String {
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_nanos())
        .unwrap_or(0);
    let pid = std::process::id();
    format!("{nanos:032x}{pid:08x}")
}

impl AgentConfig {
    /// The upload target the node actually uses. A dedicated seed still on
    /// the player default gets the larger seed budget; this is not written
    /// back, so the saved config keeps the player value.
    pub fn effective_upload_bps(&self) -> u32 {
        if self.seed_only && self.upload_bps == DEFAULT_UPLOAD_BPS {
            SEED_UPLOAD_BPS
        } else {
            self.upload_bps
        }
    }

    pub fn config_path() -> PathBuf {
        SavedConfig::path()
    }

    pub fn save(&self) -> Result<(), String> {
        if self.no_config {
            return Ok(());
        }
        SavedConfig::from_cfg(self).save()
    }
}

impl Default for AgentConfig {
    fn default() -> Self {
        Self {
            key: "public".to_string(),
            name: "Player".to_string(),
            instance_id: new_instance_id(),
            role: "USER".to_string(),
            map: String::new(),
            game_port: 30814,
            p2p_port: 41255,
            p2p_udp_port: 59076,
            punch: true,
            public_p2p_endpoint: None,
            seed: None,
            ai_traffic: true,
            relays: Vec::new(),
            no_relay: false,
            volunteer_relay: true,
            no_port_forward: false,
            upnp: true,
            natpmp: true,
            stun: true,
            verbose: false,
            web_port: 8420,
            web_bind: "0.0.0.0".to_string(),
            no_web: false,
            peer_cache: true,
            peer_cache_path: None,
            upload_bps: DEFAULT_UPLOAD_BPS,
            download_bps: 1024 * 1024,
            max_connections: 24,
            max_players: 32,
            upload_realtime: 150.0,
            upload_lowfreq: 650.0,
            upload_gossip: 1600.0,
            download_realtime: 150.0,
            download_lowfreq: 650.0,
            download_gossip: 1600.0,
            band_adaptation: true,
            band_interval_ms: 1_000,
            grow_ratio: 0.50,
            shrink_ratio: 1.00,
            max_radius: 50_000.0,
            host: false,
            bt_dht: true,
            seed_only: false,
            private_mode: false,
            hub_token: None,
            start_delay_ms: 0,
            no_config: false,
            open_dashboard: true,
            beammp_launcher: None,
            max_render_cars: 8,
            auto_render: true,
            render_target_ups: 50,
            render_target_fps: 60,
            simplify_remote_vehicles: true,
        }
    }
}

impl AgentConfig {
    pub fn upload_radii(&self) -> Radii {
        Radii::new(
            self.upload_realtime,
            self.upload_lowfreq,
            self.upload_gossip,
        )
    }

    pub fn download_radii(&self) -> Radii {
        Radii::new(
            self.download_realtime,
            self.download_lowfreq,
            self.download_gossip,
        )
    }

    pub fn band_config(&self) -> crate::interest::BandConfig {
        crate::interest::BandConfig {
            enabled: self.band_adaptation,
            interval_ms: self.band_interval_ms,
            grow_ratio: self.grow_ratio,
            shrink_ratio: self.shrink_ratio,
            max_radius: self.max_radius,
        }
        .sanitized()
    }

    pub fn map_name(&self) -> String {
        let map = self.map.trim();
        let name = map
            .strip_prefix("/levels/")
            .and_then(|rest| rest.split('/').next())
            .filter(|name| !name.is_empty())
            .unwrap_or("map");
        name.to_string()
    }

    /// The public swarm key: `<map_name>_<key>`, e.g. `italy_public`.
    pub fn server_key(&self) -> String {
        let suffix = self.key.trim().trim_matches('_');
        let suffix = if suffix.is_empty() { "public" } else { suffix };
        format!("{}_{}", self.map_name(), suffix)
    }

    /// Endpoints we may use as NAT relays. The bootstrap seed is a relay by
    /// default; `--relay` adds more and `--no-relay` disables the fallback.
    pub fn relay_endpoints(&self) -> Vec<String> {
        if self.no_relay {
            return Vec::new();
        }
        let mut out: Vec<String> = Vec::new();
        if let Some(seed) = &self.seed {
            out.push(seed.clone());
        }
        for relay in &self.relays {
            if !out.contains(relay) {
                out.push(relay.clone());
            }
        }
        out.retain(|endpoint| !endpoint.trim().is_empty());
        out
    }

    pub fn from_args<I: IntoIterator<Item = String>>(args: I) -> Result<Self, String> {
        let args: Vec<String> = args.into_iter().collect();
        let mut cfg = Self {
            hub_token: env::var("BEAM_HUB_TOKEN")
                .ok()
                .filter(|token| !token.trim().is_empty()),
            ..Self::default()
        };
        if !args.iter().any(|arg| arg == "--no-config") {
            SavedConfig::load().apply_to(&mut cfg);
        }
        let mut iter = args.into_iter();
        while let Some(arg) = iter.next() {
            let mut value = |name: &str| -> Result<String, String> {
                iter.next()
                    .ok_or_else(|| format!("{name} requires a value"))
            };
            match arg.as_str() {
                "--key" => cfg.key = value("--key")?,
                "--name" => cfg.name = value("--name")?,
                "--role" => cfg.role = value("--role")?,
                "--map" => cfg.map = value("--map")?,
                "--port" => {
                    cfg.game_port = value("--port")?
                        .parse()
                        .map_err(|_| "--port must be a number".to_string())?
                }
                "--p2p-port" => {
                    cfg.p2p_port = value("--p2p-port")?
                        .parse()
                        .map_err(|_| "--p2p-port must be a number".to_string())?
                }
                "--p2p-udp-port" => {
                    cfg.p2p_udp_port = value("--p2p-udp-port")?
                        .parse()
                        .map_err(|_| "--p2p-udp-port must be a number".to_string())?
                }
                "--no-punch" => cfg.punch = false,
                "--no-ai-traffic" => cfg.ai_traffic = false,
                "--private" | "--hide-ip" => cfg.private_mode = true,
                "--hub-token" => cfg.hub_token = Some(value("--hub-token")?),
                "--public-endpoint" => cfg.public_p2p_endpoint = Some(value("--public-endpoint")?),
                "--seed" => cfg.seed = Some(value("--seed")?),
                "--relay" => cfg.relays.push(value("--relay")?),
                "--no-relay" => cfg.no_relay = true,
                "--no-volunteer-relay" => cfg.volunteer_relay = false,
                "--no-port-forward" => cfg.no_port_forward = true,
                "--no-upnp" => cfg.upnp = false,
                "--no-nat-pmp" => cfg.natpmp = false,
                "--no-stun" => cfg.stun = false,
                "--verbose" | "-v" => cfg.verbose = true,
                "--web-port" => {
                    cfg.web_port = value("--web-port")?
                        .parse()
                        .map_err(|_| "--web-port must be a number".to_string())?;
                    cfg.no_web = false;
                }
                "--web-bind" => cfg.web_bind = value("--web-bind")?,
                "--no-web" => cfg.no_web = true,
                "--no-open-dashboard" | "--no-browser" => cfg.open_dashboard = false,
                "--open-dashboard" => cfg.open_dashboard = true,
                "--beammp-launcher" => cfg.beammp_launcher = Some(value("--beammp-launcher")?),
                "--max-render-cars" => {
                    cfg.max_render_cars = value("--max-render-cars")?
                        .parse()
                        .map_err(|_| "--max-render-cars must be a number".to_string())?
                }
                "--auto-render" => cfg.auto_render = true,
                "--no-auto-render" => cfg.auto_render = false,
                "--simplify-remote" => cfg.simplify_remote_vehicles = true,
                "--no-simplify-remote" => cfg.simplify_remote_vehicles = false,
                "--render-target-ups" => {
                    cfg.render_target_ups = value("--render-target-ups")?
                        .parse()
                        .map_err(|_| "--render-target-ups must be updates/second".to_string())?
                }
                "--no-config" => cfg.no_config = true,
                "--no-peer-cache" => cfg.peer_cache = false,
                "--peer-cache" => {
                    cfg.peer_cache = true;
                    cfg.peer_cache_path = Some(value("--peer-cache")?);
                }
                "--bandwidth" | "--upload-bps" => {
                    cfg.upload_bps = value("--upload-bps")?
                        .parse()
                        .map_err(|_| "--upload-bps must be bytes/second".to_string())?
                }
                "--download-bps" => {
                    cfg.download_bps = value("--download-bps")?
                        .parse()
                        .map_err(|_| "--download-bps must be bytes/second".to_string())?
                }
                "--start-delay-ms" => {
                    cfg.start_delay_ms = value("--start-delay-ms")?
                        .parse()
                        .map_err(|_| "--start-delay-ms must be milliseconds".to_string())?
                }
                "--no-band-adaptation" => cfg.band_adaptation = false,
                "--band-adaptation" => cfg.band_adaptation = true,
                "--band-interval-ms" => {
                    cfg.band_interval_ms = value("--band-interval-ms")?
                        .parse()
                        .map_err(|_| "--band-interval-ms must be a number".to_string())?
                }
                "--grow-ratio" => {
                    cfg.grow_ratio = value("--grow-ratio")?
                        .parse()
                        .map_err(|_| "--grow-ratio must be a fraction".to_string())?
                }
                "--shrink-ratio" => {
                    cfg.shrink_ratio = value("--shrink-ratio")?
                        .parse()
                        .map_err(|_| "--shrink-ratio must be a fraction".to_string())?
                }
                "--max-radius" => {
                    cfg.max_radius = value("--max-radius")?
                        .parse()
                        .map_err(|_| "--max-radius must be metres".to_string())?
                }
                "--max-peers" => {
                    cfg.max_connections = value("--max-peers")?
                        .parse()
                        .map_err(|_| "--max-peers must be a number".to_string())?
                }
                "--max-players" => {
                    cfg.max_players = value("--max-players")?
                        .parse()
                        .map_err(|_| "--max-players must be a number".to_string())?
                }
                "--radii" | "--upload-radii" => {
                    let raw = value("--radii")?;
                    let (rt, lf, gs) = parse_radii(&raw)?;
                    cfg.upload_realtime = rt;
                    cfg.upload_lowfreq = lf;
                    cfg.upload_gossip = gs;
                    if arg == "--radii" {
                        cfg.download_realtime = rt;
                        cfg.download_lowfreq = lf;
                        cfg.download_gossip = gs;
                    }
                }
                "--download-radii" => {
                    let raw = value("--download-radii")?;
                    let (rt, lf, gs) = parse_radii(&raw)?;
                    cfg.download_realtime = rt;
                    cfg.download_lowfreq = lf;
                    cfg.download_gossip = gs;
                }
                "--host" => cfg.host = true,
                // Mainline is always on; kept so old launch scripts still parse.
                "--bt-dht" => cfg.bt_dht = true,
                "--no-bt-dht" => cfg.bt_dht = false,
                "--seed-only" | "--no-game" => {
                    cfg.seed_only = true;
                    cfg.host = true;
                }
                "--help" | "-h" => return Err(HELP.to_string()),
                other => return Err(format!("unknown argument '{other}'")),
            }
        }
        if cfg.private_mode {
            if cfg.host || cfg.seed_only {
                return Err("--private cannot be combined with --host/--seed-only".into());
            }
            if cfg.seed.is_none() {
                return Err("--private requires --seed <hub-p2p-endpoint>".into());
            }
            if cfg.no_relay {
                return Err("--private cannot be combined with --no-relay".into());
            }
            // A private peer must never expose a reachable socket or punch a
            // direct path; everything goes through the hub.
            cfg.punch = false;
            cfg.no_port_forward = true;
            cfg.volunteer_relay = false;
            cfg.upnp = false;
            cfg.natpmp = false;
            cfg.stun = false;
        }
        Ok(cfg)
    }
}

fn parse_radii(raw: &str) -> Result<(f32, f32, f32), String> {
    let mut parts = raw.split(',');
    let rt = parts.next().and_then(|value| value.trim().parse().ok());
    let lf = parts.next().and_then(|value| value.trim().parse().ok());
    let gs = parts.next().and_then(|value| value.trim().parse().ok());
    match (rt, lf, gs) {
        (Some(rt), Some(lf), Some(gs)) => Ok((rt, lf, gs)),
        _ => Err("radii must be realtime,lowfreq,gossip".into()),
    }
}

pub const HELP: &str = r#"beam-p2p-agent — run BeamNG.drive through a P2P BeamMP swarm

Every player runs this agent. In BeamNG, open the BeamMP mod's Direct Connect
screen and connect to 127.0.0.1:<--port> (default 30814). Agents then exchange
vehicle data directly, using distance bands to decide who gets realtime,
low-frequency or gossip data. Peers that cannot reach each other directly are
relayed through the seed.

USAGE:
  beam-p2p-agent [OPTIONS]

OPTIONS:
  --key <KEY>                 Session/map key. Must match across the swarm.
  --name <NAME>               Player name shown in game (default: Player).
  --role <ROLE>               Player role string (default: USER).
  --map <MAP>                 BeamNG level, e.g. /levels/italy/info.json.
  --port <PORT>               Game-facing TCP+UDP port (default 30814).
  --p2p-port <PORT>           P2P TCP port (default 41255; 0 = random).
  --p2p-udp-port <PORT>       P2P UDP port (default 59076; 0 = random).
  --no-punch                  Disable direct UDP hole punching (relay only).
  --public-endpoint <IP:PORT> Endpoint other agents should use to reach you.
  --seed <IP:PORT>            P2P endpoint of the swarm host's agent.
  --private, --hide-ip        Hide behind the hub: relay all peer traffic and
                              advertise no direct endpoint (requires --seed).
  --hub-token <TOKEN>         Proxy account token (or BEAM_HUB_TOKEN env).
  --relay <IP:PORT>           Additional relay endpoint (repeatable).
  --no-volunteer-relay        Do not relay for NATed players, even when your
                              TCP port is reachable from the internet.
  --no-relay                  Never fall back to seed relaying for NAT.
  --no-port-forward           Do not try UPnP/NAT-PMP port mapping.
  --no-upnp                   Disable UPnP IGD port mapping.
  --no-nat-pmp                Disable NAT-PMP port mapping.
  --no-stun                   Disable STUN external-address lookup.
  --host                      Act as the swarm bootstrap seed.
  --no-bt-dht                 Disable Mainline DHT discovery (tests/offline only;
                              it is always on otherwise, except in private mode).
  --seed-only, --no-game      Run only the swarm node (public relay seed).
  --verbose, -v               Log discovered peers and connection changes.
  --peer-cache <FILE>         Remember peers in FILE for seedless bootstrapping.
  --no-peer-cache             Do not read/write the peer cache.
  --no-config                 Do not load or save the config file.
  --web-port <PORT>           Dashboard port (default 8420, 0 = ephemeral).
  --web-bind <ADDR>           Dashboard bind address (default 127.0.0.1).
  --no-web                    Disable the web dashboard.
  --no-browser                Do not open the dashboard in a browser on startup
                              (same as --no-open-dashboard). The dashboard
                              still runs; browse to its URL, and use its
                              Quit button to stop the agent.
  --open-dashboard            Open the dashboard on startup (default).
  --beammp-launcher <PATH>    BeamMP Launcher path for the dashboard button.
  --max-render-cars <N>       Max remote cars rendered locally (default 8; 0 = all).
  --auto-render               Auto-adjust rendered cars from game updates/s (default).
  --no-auto-render            Disable the automatic render adjustment.
  --render-target-ups <N>     Auto-render target game updates/s (default 50).
  --max-peers <N>             Max active peers (default 24).
  --max-players <N>           Max players shown to the game (default 32).
  --upload-bps <BYTES/SEC>    Upload target, split 1/3 per radius (default 393216,
                              384 KiB/s; 1048576 with --seed-only).
  --download-bps <BYTES/SEC>  Download target, split 1/3 per radius (default 1048576).
  --bandwidth <BYTES/SEC>     Alias for --upload-bps (backwards compatibility).
  --radii <RT,LF,GOSSIP>      Initial radii for both directions (default 150,650,1600).
  --upload-radii <RT,LF,G>    Initial upload radii only.
  --download-radii <RT,LF,G>  Initial download radii only.
  --grow-ratio <0..1>         Grow a radius below this share (default 0.5).
  --shrink-ratio <0..10>      Shrink a radius above this share (default 1.0).
  --band-interval-ms <MS>     Radius adjustment interval (default 1000).
  --max-radius <METRES>       Upper bound for adaptive radii (default 50000).
  --no-band-adaptation        Keep the initial radii fixed (debugging).
  --band-adaptation           Re-enable adaptive radii after --no-band-adaptation.
  -h, --help                  Show this help.

EXAMPLES:
  Host:    beam-p2p-agent --host --name Alice --key italy --p2p-port 30815
           -> prints P2P_ENDPOINT=<your-lan-ip>:30815
  Joiner:  beam-p2p-agent --name Bob --key italy --seed 192.168.1.5:30815

  Then, in each game: BeamMP -> Direct Connect -> 127.0.0.1:30814.
  Public relay: beam-p2p-agent --seed-only --key italy --p2p-port 30815

NOTES:
  * Run the BeamMP Launcher on the same machine as the agent.
  * Every player needs the same BeamNG version, map and mods installed; this
    agent does not distribute mods (BeamMP reports an empty mod list).
  * Private mode only dials the hub; other players see no endpoint for you.
    The hub can require an account token for this mode (see beam-p2p-hub).
  * Upload and download targets are split equally between the realtime,
    low-frequency and gossip radii. Each band grows when it is well under its
    one-third share and shrinks to move one player outward when it is over.
  * Internet play needs the host's P2P TCP port reachable (port-forwarding) or
    a publicly reachable seed. Joiners behind NAT are relayed by the seed.
  * The BeamMP Launcher may require a BeamMP login the first time so it can
    install the client mod; Direct Connect itself is served locally.
  * The agent never contacts the BeamMP backend; any/empty auth key is accepted.
"#;

/// Default upload target, bytes/second (384 KiB/s, about 3.1 Mbit/s).
///
/// Sized for the slow end of European fixed broadband rather than the median:
/// a quarter of a ~10-12 Mbit/s VDSL/cable upload, so the player's own game,
/// voice and calls keep headroom. It still covers ~32 realtime peers at
/// 20 Hz (~175 KB/s) with room for snapshots, gossip and lookups.
pub const DEFAULT_UPLOAD_BPS: u32 = 384 * 1024;
/// Upload default for a dedicated `--seed-only` relay (1 MiB/s). A seed in a
/// busy area answers every newcomer's bootstrap; at player budgets its backlog
/// overflowed and those answers were dropped.
pub const SEED_UPLOAD_BPS: u32 = 1024 * 1024;
/// The default saved by releases up to 0.3.4. A saved config holding exactly
/// this value was never changed by the user and moves to the new default.
const OLD_DEFAULT_UPLOAD_BPS: u32 = 256 * 1024;

pub fn from_env() -> Result<AgentConfig, String> {
    AgentConfig::from_args(env::args().skip(1))
}


#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn saved_zero_ports_use_package_defaults() {
        let mut cfg = AgentConfig::default();
        let saved = SavedConfig {
            p2p_port: 0,
            p2p_udp_port: 0,
            ..SavedConfig::default()
        };
        saved.apply_to(&mut cfg);
        assert_eq!(cfg.p2p_port, 41255);
        assert_eq!(cfg.p2p_udp_port, 59076);
    }

    #[test]
    fn cli_zero_ports_stay_ephemeral_and_no_config_is_recorded() {
        let cfg = AgentConfig::from_args(
            [
                "--no-config",
                "--p2p-port",
                "0",
                "--p2p-udp-port",
                "0",
            ]
            .into_iter()
            .map(String::from),
        )
        .expect("config");
        assert_eq!(cfg.p2p_port, 0);
        assert_eq!(cfg.p2p_udp_port, 0);
        assert!(cfg.no_config);
    }

    #[test]
    fn upload_default_and_seed_only_budget() {
        let parse = |args: &[&str]| {
            AgentConfig::from_args(args.iter().map(|arg| arg.to_string())).expect("config")
        };
        let player = parse(&["--no-config", "--host"]);
        assert_eq!(player.upload_bps, DEFAULT_UPLOAD_BPS);
        // `--host` is every public-swarm player; only a dedicated seed gets more.
        assert_eq!(player.effective_upload_bps(), DEFAULT_UPLOAD_BPS);
        let seed = parse(&["--no-config", "--seed-only"]);
        assert_eq!(seed.effective_upload_bps(), SEED_UPLOAD_BPS);
        // Not written back: a saved config keeps the player value.
        assert_eq!(SavedConfig::from_cfg(&seed).upload_bps, DEFAULT_UPLOAD_BPS);
        let custom = parse(&["--no-config", "--seed-only", "--upload-bps", "50000"]);
        assert_eq!(custom.effective_upload_bps(), 50000);
    }

    #[test]
    fn saved_old_default_upload_moves_to_the_new_default() {
        let mut old = SavedConfig {
            upload_bps: OLD_DEFAULT_UPLOAD_BPS,
            ..SavedConfig::default()
        };
        assert!(old.migrate_upload_default());
        assert_eq!(old.upload_bps, DEFAULT_UPLOAD_BPS);
        // A value the user picked is kept.
        let mut chosen = SavedConfig {
            upload_bps: 200_000,
            ..SavedConfig::default()
        };
        assert!(!chosen.migrate_upload_default());
        assert_eq!(chosen.upload_bps, 200_000);
    }

    #[test]
    fn no_browser_keeps_the_dashboard_closed() {
        let parse = |args: &[&str]| {
            AgentConfig::from_args(args.iter().map(|arg| arg.to_string())).expect("config")
        };
        assert!(parse(&["--no-config"]).open_dashboard);
        assert!(!parse(&["--no-config", "--no-browser"]).open_dashboard);
        assert!(!parse(&["--no-config", "--no-open-dashboard"]).open_dashboard);
    }
}
