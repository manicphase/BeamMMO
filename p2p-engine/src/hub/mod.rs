//! Public BeamMMO bootstrap/relay hub.
//!
//! One process provides:
//! * a P2P bootstrap seed and one-hop relay for NATed/private players;
//! * an HTTP account and bootstrap API (put Caddy/nginx in front for HTTPS);
//! * an admin-configurable requirement that private-proxy users present an
//!   account token.

pub mod accounts;
pub mod http;

use std::env;
use std::fs;
use std::net::UdpSocket;
use std::path::PathBuf;
use std::sync::mpsc;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use crate::identity::{session_id, PeerId};
use crate::math::Vec3;
use crate::node::{Node, NodeConfig, NodeEvent};
use crate::transport::TcpTransport;

pub use accounts::{Account, AccountStore};

/// Configuration for the public hub.
#[derive(Clone, Debug)]
pub struct HubConfig {
    pub key: String,
    pub map: String,
    pub name: String,
    pub p2p_bind: String,
    pub p2p_port: u16,
    pub public_endpoint: Option<String>,
    pub http_bind: String,
    pub http_port: u16,
    /// Public URL used by the landing page (e.g. https://hub.example.com).
    pub public_url: Option<String>,
    pub state_dir: PathBuf,
    pub require_accounts: bool,
    pub closed_registration: bool,
    pub admin_token: Option<String>,
    pub upload_bps: u32,
    pub download_bps: u32,
    pub max_connections: usize,
    pub verbose: bool,
}

impl Default for HubConfig {
    fn default() -> Self {
        Self {
            key: "public".to_string(),
            map: "/levels/italy/info.json".to_string(),
            name: "BeamMMO Hub".to_string(),
            p2p_bind: "0.0.0.0".to_string(),
            p2p_port: 30815,
            public_endpoint: None,
            http_bind: "127.0.0.1".to_string(),
            http_port: 8080,
            public_url: None,
            state_dir: PathBuf::from("hub-data"),
            require_accounts: true,
            closed_registration: false,
            admin_token: env::var("BEAM_HUB_ADMIN_TOKEN")
                .ok()
                .filter(|token| !token.trim().is_empty()),
            upload_bps: 2_000_000,
            download_bps: 8_000_000,
            max_connections: 4096,
            verbose: false,
        }
    }
}

impl HubConfig {
    pub fn map_name(&self) -> String {
        let map = self
            .map
            .trim()
            .strip_prefix("/levels/")
            .unwrap_or(self.map.trim())
            .strip_suffix("/info.json")
            .unwrap_or_else(|| {
                self.map
                    .trim()
                    .strip_prefix("/levels/")
                    .unwrap_or(self.map.trim())
            });
        if map.is_empty() {
            "map".to_string()
        } else {
            map.to_string()
        }
    }

    pub fn server_key(&self) -> String {
        let suffix = self.key.trim().trim_matches('_');
        let suffix = if suffix.is_empty() { "public" } else { suffix };
        format!("{}_{}", self.map_name(), suffix)
    }

    pub fn from_args<I: IntoIterator<Item = String>>(args: I) -> Result<Self, String> {
        let mut cfg = Self::default();
        let mut iter = args.into_iter();
        while let Some(arg) = iter.next() {
            let mut value = |name: &str| -> Result<String, String> {
                iter.next()
                    .ok_or_else(|| format!("{name} requires a value"))
            };
            match arg.as_str() {
                "--key" => cfg.key = value("--key")?,
                "--map" => cfg.map = value("--map")?,
                "--name" => cfg.name = value("--name")?,
                "--p2p-bind" => cfg.p2p_bind = value("--p2p-bind")?,
                "--p2p-port" => {
                    cfg.p2p_port = value("--p2p-port")?
                        .parse()
                        .map_err(|_| "--p2p-port must be a number".to_string())?
                }
                "--public-endpoint" => cfg.public_endpoint = Some(value("--public-endpoint")?),
                "--http-bind" => cfg.http_bind = value("--http-bind")?,
                "--http-port" => {
                    cfg.http_port = value("--http-port")?
                        .parse()
                        .map_err(|_| "--http-port must be a number".to_string())?
                }
                "--public-url" => cfg.public_url = Some(value("--public-url")?),
                "--state-dir" => cfg.state_dir = PathBuf::from(value("--state-dir")?),
                "--require-accounts" => cfg.require_accounts = true,
                "--no-require-accounts" => cfg.require_accounts = false,
                "--closed-registration" => cfg.closed_registration = true,
                "--open-registration" => cfg.closed_registration = false,
                "--admin-token" => cfg.admin_token = Some(value("--admin-token")?),
                "--upload-bps" => {
                    cfg.upload_bps = value("--upload-bps")?
                        .parse()
                        .map_err(|_| "--upload-bps must be bytes/second".to_string())?
                }
                "--download-bps" => {
                    cfg.download_bps = value("--download-bps")?
                        .parse()
                        .map_err(|_| "--download-bps must be bytes/second".to_string())?
                }
                "--max-peers" => {
                    cfg.max_connections = value("--max-peers")?
                        .parse()
                        .map_err(|_| "--max-peers must be a number".to_string())?
                }
                "--verbose" | "-v" => cfg.verbose = true,
                "--help" | "-h" => return Err(HELP.to_string()),
                other => return Err(format!("unknown argument '{other}'")),
            }
        }
        if cfg.map.trim().is_empty() {
            return Err("--map must not be empty".into());
        }
        if cfg.key.trim().is_empty() {
            return Err("--key must not be empty".into());
        }
        cfg.max_connections = cfg.max_connections.max(1);
        if cfg
            .public_url
            .as_deref()
            .map(str::trim)
            .unwrap_or("")
            .is_empty()
        {
            cfg.public_url = None;
        }
        Ok(cfg)
    }
}

#[derive(Clone, Debug, Default)]
pub struct HubStatus {
    pub known: usize,
    pub active: usize,
    pub hidden: usize,
    pub relayed: usize,
    pub candidates: usize,
    pub bytes_sent: u64,
    pub bytes_dropped: u64,
    pub uptime_ms: u64,
    pub peers: Vec<HubPeer>,
}

#[derive(Clone, Debug)]
pub struct HubPeer {
    pub id: String,
    pub short: String,
    pub distance: f32,
    pub send_tier: String,
    pub recv_tier: String,
    pub active: bool,
    pub hidden: bool,
    pub relayed: bool,
}

pub struct HubState {
    pub accounts: AccountStore,
    pub accounts_path: PathBuf,
    pub seed: String,
    pub http_url: String,
    pub session: u64,
    pub status: HubStatus,
}

#[derive(Debug)]
pub enum HubCommand {
    SetAuth { require: bool, tokens: Vec<String> },
}

pub fn run() -> Result<(), String> {
    let cfg = HubConfig::from_args(env::args().skip(1))?;
    fs::create_dir_all(&cfg.state_dir)
        .map_err(|e| format!("cannot create {}: {e}", cfg.state_dir.display()))?;

    let accounts_path = cfg.state_dir.join("accounts");
    let accounts = AccountStore::load(
        &accounts_path,
        cfg.require_accounts,
        cfg.closed_registration,
    );
    let admin_token_configured = cfg.admin_token.is_some();
    let admin_token = accounts::ensure_admin_token(&cfg.state_dir, cfg.admin_token.clone())?;

    let public_endpoint = cfg
        .public_endpoint
        .clone()
        .unwrap_or_else(|| format!("{}:{}", guess_local_ip(), cfg.p2p_port));
    let full_key = cfg.server_key();
    let session = session_id(&full_key);
    let id = PeerId::from_seed(format!("hub|{}|{}", cfg.name, public_endpoint).as_bytes());

    let mut transport = TcpTransport::bind(&format!("{}:{}", cfg.p2p_bind, cfg.p2p_port), id)
        .map_err(|e| format!("failed to bind P2P port {}: {e}", cfg.p2p_port))?;
    let p2p_port = transport.local_addr().map_err(|e| e.to_string())?.port();
    let public_endpoint = if public_endpoint.ends_with(":0") {
        format!(
            "{}:{}",
            &public_endpoint[..public_endpoint.len() - 2],
            p2p_port
        )
    } else {
        public_endpoint
    };
    transport.set_public_endpoint(public_endpoint.clone().into_bytes());

    let mut node_config = NodeConfig::new(session);
    node_config.advertise_as_bootstrap = true;
    node_config.relay_for_others = true;
    node_config.max_connections = cfg.max_connections;
    node_config.upload_bps = cfg.upload_bps;
    node_config.download_bps = cfg.download_bps;
    node_config.band.enabled = false;
    node_config.burst_bytes = 256 * 1024;
    node_config.gossip_fanout = 8;
    node_config.peer_timeout_ms = 30_000;
    let mut node = Node::new(id, node_config, Box::new(transport));
    node.set_position(Vec3::ZERO);
    node.set_hidden_auth(accounts.require_accounts, accounts.tokens());

    let http_listener = std::net::TcpListener::bind((cfg.http_bind.as_str(), cfg.http_port))
        .map_err(|e| {
            format!(
                "failed to bind HTTP {}:{}: {e}",
                cfg.http_bind, cfg.http_port
            )
        })?;
    http_listener
        .set_nonblocking(true)
        .map_err(|e| e.to_string())?;
    let http_port = http_listener
        .local_addr()
        .map_err(|e| e.to_string())?
        .port();
    let http_host = if cfg.http_bind == "0.0.0.0" || cfg.http_bind == "::" {
        guess_local_ip()
    } else {
        cfg.http_bind.clone()
    };

    let http_url = cfg
        .public_url
        .clone()
        .unwrap_or_else(|| format!("http://{http_host}:{http_port}/"));
    let http_url = if http_url.ends_with('/') {
        http_url
    } else {
        format!("{http_url}/")
    };
    let shared = Arc::new(Mutex::new(HubState {
        accounts,
        accounts_path: accounts_path.clone(),
        seed: public_endpoint.clone(),
        http_url,
        session,
        status: HubStatus::default(),
    }));
    let (cmd_tx, cmd_rx) = mpsc::channel::<HubCommand>();

    println!("HUB_P2P_ENDPOINT={public_endpoint}");
    println!("HUB_SEED_ENDPOINT={public_endpoint}");
    println!("HUB_HTTP_URL=http://{http_host}:{http_port}/");
    println!(
        "HUB_REQUIRE_ACCOUNTS={}",
        u8::from(
            shared
                .lock()
                .map(|state| state.accounts.require_accounts)
                .unwrap_or(cfg.require_accounts)
        )
    );
    if admin_token_configured {
        println!("HUB_ADMIN_TOKEN=configured");
    } else {
        println!(
            "HUB_ADMIN_TOKEN_FILE={}",
            accounts::admin_token_file(&cfg.state_dir).display()
        );
    }
    println!(
        "HUB_ACCOUNTS_FILE={}",
        cfg.state_dir.join("accounts").display()
    );
    println!("BeamMMO public hub");
    println!("  P2P seed      : {public_endpoint}");
    println!("  HTTP API      : http://{http_host}:{http_port}/ (put HTTPS in front)");
    println!(
        "  accounts      : {} (private proxy auth {})",
        shared
            .lock()
            .map(|state| state.accounts.account_count())
            .unwrap_or(0),
        if shared
            .lock()
            .map(|state| state.accounts.require_accounts)
            .unwrap_or(true)
        {
            "required"
        } else {
            "open"
        }
    );
    if admin_token_configured {
        println!("  admin token   : configured via CLI/env");
    } else {
        println!(
            "  admin token   : {}",
            accounts::admin_token_file(&cfg.state_dir).display()
        );
    }
    if public_endpoint.starts_with("127.") || public_endpoint.starts_with("10.") {
        println!("  WARNING       : set --public-endpoint <vps-ip>:<port> for remote players");
    }

    let http_shared = shared.clone();
    let http_admin = admin_token.clone();
    std::thread::spawn(move || {
        http::serve(http_listener, http_shared, cmd_tx, http_admin);
    });

    let started = Instant::now();
    let mut last_status = 0u64;
    loop {
        let now = started.elapsed().as_millis() as u64;
        while let Ok(command) = cmd_rx.try_recv() {
            match command {
                HubCommand::SetAuth { require, tokens } => {
                    node.set_hidden_auth(require, tokens);
                }
            }
        }
        let events = node.tick(now);
        for event in events {
            if cfg.verbose {
                match &event {
                    NodeEvent::Connected { id } => println!("[hub] peer {id} connected"),
                    NodeEvent::Disconnected { id, reason } => {
                        println!("[hub] peer {id} left ({reason})")
                    }
                    NodeEvent::AuthRejected { id } => {
                        println!("[hub] rejected private peer {id}: account token missing/revoked")
                    }
                    _ => {}
                }
            } else if matches!(event, NodeEvent::AuthRejected { .. }) {
                if let NodeEvent::AuthRejected { id } = event {
                    println!("[hub] rejected private peer {id}: account token missing/revoked");
                }
            }
        }
        if now.saturating_sub(last_status) >= 500 {
            last_status = now;
            let status = snapshot(&node, started);
            if let Ok(mut state) = shared.lock() {
                state.status = status;
            }
        }
        std::thread::sleep(Duration::from_millis(20));
    }
}

fn snapshot(node: &Node, started: Instant) -> HubStatus {
    let stats = node.stats();
    let peers: Vec<HubPeer> = node
        .peers()
        .into_iter()
        .map(|peer| HubPeer {
            short: short_id(peer.id),
            id: hex_id(peer.id),
            distance: peer.distance,
            send_tier: peer.send_tier.as_str().to_string(),
            recv_tier: peer.recv_tier.as_str().to_string(),
            active: peer.active,
            hidden: peer.relay_only,
            relayed: peer.relayed,
        })
        .collect();
    HubStatus {
        known: stats.peers_known,
        active: stats.active,
        hidden: stats.hidden,
        relayed: stats.relayed,
        candidates: stats.candidates,
        bytes_sent: stats.bytes_sent,
        bytes_dropped: stats.bytes_dropped,
        uptime_ms: started.elapsed().as_millis() as u64,
        peers,
    }
}

pub fn short_id(id: PeerId) -> String {
    use std::fmt::Write as _;
    let mut out = String::with_capacity(12);
    for byte in &id.0[..6] {
        let _ = write!(out, "{byte:02x}");
    }
    out
}

pub fn hex_id(id: PeerId) -> String {
    use std::fmt::Write as _;
    let mut out = String::with_capacity(32);
    for byte in &id.0 {
        let _ = write!(out, "{byte:02x}");
    }
    out
}

fn guess_local_ip() -> String {
    UdpSocket::bind("0.0.0.0:0")
        .and_then(|socket| {
            socket.connect("8.8.8.8:80")?;
            socket.local_addr()
        })
        .map(|addr| addr.ip().to_string())
        .unwrap_or_else(|_| "127.0.0.1".to_string())
}

pub const HELP: &str = r#"beam-p2p-hub — public BeamMMO bootstrap/relay hub for a VPS

Runs the P2P bootstrap seed, a one-hop relay for NATed peers, and the HTTP
account/bootstrap API. Private players use --private --seed <this-hub> and
never advertise a direct endpoint. Put Caddy/nginx in front for HTTPS.

USAGE:
  beam-p2p-hub [OPTIONS]

OPTIONS:
  --key <KEY>                 Session/map key (players must match).
  --map <MAP>                 BeamNG level (players must match).
  --name <NAME>               Hub display name.
  --p2p-bind <ADDR>           P2P TCP bind (default 0.0.0.0).
  --p2p-port <PORT>           Public P2P seed port (default 30815).
  --public-endpoint <IP:PORT> Address advertised to players (set this on a VPS).
  --http-bind <ADDR>          HTTP bind (default 127.0.0.1; use a reverse proxy).
  --http-port <PORT>          HTTP port (default 8080, 0 = ephemeral).
  --public-url <URL>          Public HTTPS URL shown on the landing page.
  --state-dir <DIR>           Accounts/state directory (default ./hub-data).
  --require-accounts          Private proxy requires an account token (default).
  --no-require-accounts       Allow anonymous private proxying.
  --closed-registration       Only an admin can create accounts.
  --open-registration         Anyone may register (default).
  --admin-token <TOKEN>       Admin bearer token (or BEAM_HUB_ADMIN_TOKEN).
  --upload-bps <BYTES/SEC>    Relay/upload budget (default 2000000).
  --download-bps <BYTES/SEC>  Relay/download budget (default 8000000).
  --max-peers <N>             Maximum P2P connections (default 4096).
  --verbose, -v               Log peer connects/disconnects and rejects.

ENDPOINTS:
  GET  /api/bootstrap         Seed endpoint/session for clients
  GET  /api/status            Public status (no IP addresses)
  POST /api/register          {"name":"..."} -> {"token":"..."}
  GET  /api/me                Bearer account token
  POST /api/admin/config      {"require_accounts":true} (admin bearer)
  POST /api/admin/revoke      {"name":"..."} (admin bearer)
  GET  /api/admin/accounts    Account names/created times (admin bearer)
"#;
