use std::collections::HashMap;
use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::sync::mpsc::Sender;
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::Duration;

use super::{HubCommand, HubState};

const MAX_HEADER_BYTES: usize = 32 * 1024;
const MAX_BODY_BYTES: usize = 64 * 1024;

pub fn serve(
    listener: TcpListener,
    shared: Arc<Mutex<HubState>>,
    commands: Sender<HubCommand>,
    admin_token: String,
) {
    listener.set_nonblocking(true).ok();
    loop {
        match listener.accept() {
            Ok((stream, _peer)) => {
                let shared = shared.clone();
                let commands = commands.clone();
                let admin_token = admin_token.clone();
                thread::spawn(move || {
                    let _ = handle(stream, shared, commands, admin_token);
                });
            }
            Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => {
                thread::sleep(Duration::from_millis(20));
            }
            Err(_) => thread::sleep(Duration::from_millis(50)),
        }
    }
}

struct Request {
    method: String,
    path: String,
    headers: HashMap<String, String>,
    body: Vec<u8>,
}

impl Request {
    fn header(&self, name: &str) -> Option<&str> {
        self.headers
            .get(&name.to_ascii_lowercase())
            .map(String::as_str)
    }

    fn bearer(&self) -> Option<&str> {
        self.header("authorization")
            .and_then(|value| value.strip_prefix("Bearer "))
            .map(str::trim)
            .filter(|token| !token.is_empty())
    }
}

struct Response {
    status: u16,
    content_type: &'static str,
    body: Vec<u8>,
    cache: bool,
}

impl Response {
    fn json(status: u16, body: String) -> Self {
        Self {
            status,
            content_type: "application/json; charset=utf-8",
            body: body.into_bytes(),
            cache: false,
        }
    }

    fn html(body: String) -> Self {
        Self {
            status: 200,
            content_type: "text/html; charset=utf-8",
            body: body.into_bytes(),
            cache: false,
        }
    }

    fn text(status: u16, body: impl Into<String>) -> Self {
        Self {
            status,
            content_type: "text/plain; charset=utf-8",
            body: body.into().into_bytes(),
            cache: false,
        }
    }

    fn error(status: u16, message: &str) -> Self {
        Self::json(
            status,
            format!("{{\"error\":\"{}\"}}", escape_json(message)),
        )
    }
}

fn handle(
    mut stream: TcpStream,
    shared: Arc<Mutex<HubState>>,
    commands: Sender<HubCommand>,
    admin_token: String,
) -> std::io::Result<()> {
    stream.set_read_timeout(Some(Duration::from_secs(5)))?;
    stream.set_write_timeout(Some(Duration::from_secs(5)))?;
    let Some(request) = read_request(&mut stream)? else {
        return Ok(());
    };

    let response = route(&request, &shared, &commands, &admin_token);
    let reason = match response.status {
        200 => "OK",
        204 => "No Content",
        400 => "Bad Request",
        401 => "Unauthorized",
        403 => "Forbidden",
        404 => "Not Found",
        409 => "Conflict",
        429 => "Too Many Requests",
        500 => "Internal Server Error",
        503 => "Service Unavailable",
        _ => "OK",
    };
    let mut head = format!(
        "HTTP/1.1 {} {}\r\nContent-Type: {}\r\nContent-Length: {}\r\nConnection: close\r\nAccess-Control-Allow-Origin: *\r\nAccess-Control-Allow-Headers: Authorization, Content-Type\r\nAccess-Control-Allow-Methods: GET, POST, OPTIONS\r\nX-Content-Type-Options: nosniff\r\n{}",
        response.status,
        reason,
        response.content_type,
        response.body.len(),
        if response.cache {
            ""
        } else {
            "Cache-Control: no-store\r\n"
        }
    );
    head.push_str("\r\n");
    stream.write_all(head.as_bytes())?;
    stream.write_all(&response.body)?;
    stream.flush()?;
    Ok(())
}

fn read_request(stream: &mut TcpStream) -> std::io::Result<Option<Request>> {
    let mut buffer = Vec::new();
    let mut chunk = [0u8; 2048];
    let (header_end, separator_len) = loop {
        if let Some(found) = find_header_end(&buffer) {
            break found;
        }
        if buffer.len() > MAX_HEADER_BYTES {
            return Ok(None);
        }
        match stream.read(&mut chunk) {
            Ok(0) => return Ok(None),
            Ok(n) => buffer.extend_from_slice(&chunk[..n]),
            Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => return Ok(None),
            Err(error) => return Err(error),
        }
    };
    let header_text = String::from_utf8_lossy(&buffer[..header_end]).to_string();
    let mut lines = header_text.lines();
    let Some(request_line) = lines.next() else {
        return Ok(None);
    };
    let mut parts = request_line.split_whitespace();
    let method = parts.next().unwrap_or("").to_ascii_uppercase();
    let raw_path = parts.next().unwrap_or("/");
    let path = raw_path.split('?').next().unwrap_or("/").to_string();
    let mut headers = HashMap::new();
    for line in lines {
        if let Some((name, value)) = line.split_once(':') {
            headers.insert(name.trim().to_ascii_lowercase(), value.trim().to_string());
        }
    }
    let content_length = headers
        .get("content-length")
        .and_then(|value| value.parse::<usize>().ok())
        .unwrap_or(0)
        .min(MAX_BODY_BYTES);
    let body_start = header_end + separator_len;
    let mut body = buffer.get(body_start..).unwrap_or_default().to_vec();
    while body.len() < content_length {
        match stream.read(&mut chunk) {
            Ok(0) => break,
            Ok(n) => body.extend_from_slice(&chunk[..n]),
            Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => break,
            Err(error) => return Err(error),
        }
    }
    body.truncate(content_length);
    Ok(Some(Request {
        method,
        path,
        headers,
        body,
    }))
}

fn find_header_end(buffer: &[u8]) -> Option<(usize, usize)> {
    buffer
        .windows(4)
        .position(|window| window == b"\r\n\r\n")
        .map(|index| (index, 4))
        .or_else(|| {
            buffer
                .windows(2)
                .position(|window| window == b"\n\n")
                .map(|index| (index, 2))
        })
}

fn route(
    request: &Request,
    shared: &Arc<Mutex<HubState>>,
    commands: &Sender<HubCommand>,
    admin_token: &str,
) -> Response {
    if request.method == "OPTIONS" {
        return Response {
            status: 204,
            content_type: "text/plain",
            body: Vec::new(),
            cache: false,
        };
    }
    match (request.method.as_str(), request.path.as_str()) {
        ("GET", "/") | ("GET", "/index.html") => {
            let state = match shared.lock() {
                Ok(state) => state,
                Err(_) => return Response::error(500, "state unavailable"),
            };
            Response::html(landing(&state))
        }
        ("GET", "/api/status") => {
            let state = match shared.lock() {
                Ok(state) => state,
                Err(_) => return Response::error(500, "state unavailable"),
            };
            Response::json(200, status_json(&state))
        }
        ("GET", "/api/bootstrap") => {
            let state = match shared.lock() {
                Ok(state) => state,
                Err(_) => return Response::error(500, "state unavailable"),
            };
            Response::json(200, bootstrap_json(&state))
        }
        ("GET", "/healthz") => Response::text(200, "ok\n"),
        ("POST", "/api/register") => register(request, shared, commands, admin_token),
        ("GET", "/api/me") => me(request, shared),
        ("GET", "/api/admin/accounts") => admin_accounts(request, shared, admin_token),
        ("POST", "/api/admin/config") => admin_config(request, shared, commands, admin_token),
        ("POST", "/api/admin/revoke") => admin_revoke(request, shared, commands, admin_token),
        _ => Response::error(404, "not found"),
    }
}

fn is_admin(request: &Request, admin_token: &str) -> bool {
    request
        .bearer()
        .map(|token| token == admin_token)
        .unwrap_or(false)
}

fn register(
    request: &Request,
    shared: &Arc<Mutex<HubState>>,
    commands: &Sender<HubCommand>,
    admin_token: &str,
) -> Response {
    let mut state = match shared.lock() {
        Ok(state) => state,
        Err(_) => return Response::error(500, "state unavailable"),
    };
    let admin = is_admin(request, admin_token);
    if state.accounts.closed_registration && !admin {
        return Response::error(403, "registration is closed; ask the hub admin");
    }
    let Some(name) = json_string(&request.body, "name") else {
        return Response::error(400, "expected {\"name\":\"...\"}");
    };
    let account = match state.accounts.register(&name) {
        Ok(account) => account,
        Err(error) => return Response::error(409, &error),
    };
    if let Err(error) = state.accounts.save(&state.accounts_path) {
        state.accounts.revoke(&account.name);
        return Response::error(500, &format!("cannot save accounts: {error}"));
    }
    let tokens = state.accounts.tokens();
    let require = state.accounts.require_accounts;
    let body = format!(
        "{{\"name\":\"{}\",\"token\":\"{}\",\"require_accounts\":{}}}",
        escape_json(&account.name),
        escape_json(&account.token),
        require
    );
    let _ = commands.send(HubCommand::SetAuth { require, tokens });
    Response::json(200, body)
}

fn me(request: &Request, shared: &Arc<Mutex<HubState>>) -> Response {
    let state = match shared.lock() {
        Ok(state) => state,
        Err(_) => return Response::error(500, "state unavailable"),
    };
    let Some(token) = request.bearer() else {
        return Response::error(401, "missing bearer token");
    };
    let Some(account) = state.accounts.token_owner(token) else {
        return Response::error(401, "unknown or revoked token");
    };
    Response::json(
        200,
        format!(
            "{{\"name\":\"{}\",\"created_ms\":{},\"require_accounts\":{}}}",
            escape_json(&account.name),
            account.created_ms,
            state.accounts.require_accounts
        ),
    )
}

fn admin_accounts(request: &Request, shared: &Arc<Mutex<HubState>>, admin_token: &str) -> Response {
    if !is_admin(request, admin_token) {
        return Response::error(401, "admin token required");
    }
    let state = match shared.lock() {
        Ok(state) => state,
        Err(_) => return Response::error(500, "state unavailable"),
    };
    let mut out = String::from("{\"accounts\":[");
    for (index, account) in state.accounts.accounts.values().enumerate() {
        if index > 0 {
            out.push(',');
        }
        out.push_str(&format!(
            "{{\"name\":\"{}\",\"created_ms\":{}}}",
            escape_json(&account.name),
            account.created_ms
        ));
    }
    out.push_str("],");
    out.push_str(&format!(
        "\"require_accounts\":{},\"closed_registration\":{}}}",
        state.accounts.require_accounts, state.accounts.closed_registration
    ));
    Response::json(200, out)
}

fn admin_config(
    request: &Request,
    shared: &Arc<Mutex<HubState>>,
    commands: &Sender<HubCommand>,
    admin_token: &str,
) -> Response {
    if !is_admin(request, admin_token) {
        return Response::error(401, "admin token required");
    }
    let Some(require) = json_bool(&request.body, "require_accounts") else {
        return Response::error(400, "expected {\"require_accounts\":true|false}");
    };
    let mut state = match shared.lock() {
        Ok(state) => state,
        Err(_) => return Response::error(500, "state unavailable"),
    };
    state.accounts.require_accounts = require;
    if let Err(error) = state.accounts.save(&state.accounts_path) {
        return Response::error(500, &format!("cannot save accounts: {error}"));
    }
    let tokens = state.accounts.tokens();
    let _ = commands.send(HubCommand::SetAuth { require, tokens });
    Response::json(
        200,
        format!("{{\"ok\":true,\"require_accounts\":{}}}", require),
    )
}

fn admin_revoke(
    request: &Request,
    shared: &Arc<Mutex<HubState>>,
    commands: &Sender<HubCommand>,
    admin_token: &str,
) -> Response {
    if !is_admin(request, admin_token) {
        return Response::error(401, "admin token required");
    }
    let Some(name) = json_string(&request.body, "name") else {
        return Response::error(400, "expected {\"name\":\"...\"}");
    };
    let mut state = match shared.lock() {
        Ok(state) => state,
        Err(_) => return Response::error(500, "state unavailable"),
    };
    let removed = state.accounts.revoke(&name);
    if let Err(error) = state.accounts.save(&state.accounts_path) {
        return Response::error(500, &format!("cannot save accounts: {error}"));
    }
    let tokens = state.accounts.tokens();
    let require = state.accounts.require_accounts;
    let _ = commands.send(HubCommand::SetAuth { require, tokens });
    Response::json(200, format!("{{\"ok\":true,\"removed\":{removed}}}"))
}

fn bootstrap_json(state: &HubState) -> String {
    format!(
        "{{\"seed\":\"{}\",\"p2p\":\"{}\",\"udp\":\"\",\"session\":\"0x{:x}\",\"protocol\":{},\"require_accounts\":{},\"private_proxy\":true}}",
        escape_json(&state.seed),
        escape_json(&state.seed),
        state.session,
        crate::protocol::VERSION,
        state.accounts.require_accounts
    )
}

fn status_json(state: &HubState) -> String {
    let status = &state.status;
    let mut peers = String::new();
    for (index, peer) in status.peers.iter().enumerate() {
        if index > 0 {
            peers.push(',');
        }
        peers.push_str(&format!(
            "{{\"id\":\"{}\",\"short\":\"{}\",\"distance\":{:.2},\"send_tier\":\"{}\",\"recv_tier\":\"{}\",\"active\":{},\"hidden\":{},\"relayed\":{}}}",
            escape_json(&peer.id),
            escape_json(&peer.short),
            peer.distance,
            escape_json(&peer.send_tier),
            escape_json(&peer.recv_tier),
            peer.active,
            peer.hidden,
            peer.relayed
        ));
    }
    format!(
        "{{\"name\":\"BeamMMO Hub\",\"seed\":\"{}\",\"session\":\"0x{:x}\",\"protocol\":{},\"require_accounts\":{},\"closed_registration\":{},\"accounts\":{},\"known\":{},\"active\":{},\"hidden\":{},\"relayed\":{},\"candidates\":{},\"bytes_sent\":{},\"bytes_dropped\":{},\"uptime_ms\":{},\"peers\":[{}]}}",
        escape_json(&state.seed),
        state.session,
        crate::protocol::VERSION,
        state.accounts.require_accounts,
        state.accounts.closed_registration,
        state.accounts.account_count(),
        status.known,
        status.active,
        status.hidden,
        status.relayed,
        status.candidates,
        status.bytes_sent,
        status.bytes_dropped,
        status.uptime_ms,
        peers
    )
}

fn landing(state: &HubState) -> String {
    let status = &state.status;
    let account_badge = if state.accounts.require_accounts {
        "<span class=\"badge warn\">accounts required for private mode</span>"
    } else {
        "<span class=\"badge ok\">anonymous private mode enabled</span>"
    };
    let registration_badge = if state.accounts.closed_registration {
        "<span class=\"badge\">registration closed</span>"
    } else {
        "<span class=\"badge\">open registration</span>"
    };
    let mut peers = String::new();
    for peer in &status.peers {
        peers.push_str(&format!(
            "<tr><td title=\"{}\">{}</td><td>{:.1} m</td><td>{}</td><td>{}</td><td>{}</td><td>{}</td></tr>",
            escape_json(&peer.id),
            escape_json(&peer.short),
            peer.distance,
            escape_json(&peer.send_tier),
            escape_json(&peer.recv_tier),
            if peer.hidden { "hidden" } else { "direct" },
            if peer.relayed { "relay" } else { "-" }
        ));
    }
    if peers.is_empty() {
        peers.push_str("<tr><td colspan=\"6\" class=\"muted\">no peers connected yet</td></tr>");
    }
    format!(
        r#"<!doctype html>
<html lang="en"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1">
<title>BeamMMO Hub</title>
<style>
:root{{--bg:#0c0f14;--panel:#141a22;--line:#243040;--text:#e7edf6;--dim:#8fa0b5;--blue:#59a7ff;--green:#58d68d;--orange:#ffb454;--red:#ff6b6b}}
*{{box-sizing:border-box}}body{{margin:0;background:var(--bg);color:var(--text);font:14px/1.45 ui-sans-serif,system-ui,-apple-system,Segoe UI,Roboto,sans-serif}}
header{{display:flex;align-items:center;gap:10px;flex-wrap:wrap;padding:18px 24px;border-bottom:1px solid var(--line);background:linear-gradient(180deg,#101722,#0c0f14)}}
h1{{font-size:18px;margin:0 12px 0 0}}h2{{font-size:13px;margin:0 0 10px;text-transform:uppercase;letter-spacing:.8px;color:var(--dim)}}
.badge{{padding:3px 8px;border:1px solid var(--line);border-radius:999px;color:var(--dim);font-size:12px}}
.badge.ok{{color:var(--green);border-color:#1f5c3a}}.badge.warn{{color:var(--orange);border-color:#6b4a12}}
main{{max-width:1100px;margin:0 auto;padding:22px 24px 60px}}
.cards{{display:grid;grid-template-columns:repeat(auto-fit,minmax(150px,1fr));gap:12px;margin-bottom:18px}}
.card{{background:var(--panel);border:1px solid var(--line);border-radius:10px;padding:13px 14px}}
.card .k{{font-size:11px;text-transform:uppercase;letter-spacing:.7px;color:var(--dim)}}.card .v{{font-size:22px;font-weight:650;margin-top:3px}}
.grid{{display:grid;grid-template-columns:1.1fr .9fr;gap:18px}}@media(max-width:850px){{.grid{{grid-template-columns:1fr}}}}
.panel{{background:var(--panel);border:1px solid var(--line);border-radius:10px;padding:16px;margin-bottom:18px}}
code,pre{{font-family:ui-monospace,SFMono-Regular,Menlo,monospace}}pre{{background:#0a0e13;border:1px solid var(--line);border-radius:8px;padding:12px;overflow:auto;font-size:12.5px;color:#cfe2ff}}
table{{width:100%;border-collapse:collapse;font-size:13px}}th,td{{text-align:left;padding:7px 8px;border-bottom:1px solid var(--line)}}th{{color:var(--dim);font-weight:600;font-size:11px;text-transform:uppercase;letter-spacing:.6px}}
.muted{{color:var(--dim)}}.ok{{color:var(--green)}}.warn{{color:var(--orange)}}.no{{color:var(--red)}}
input,button{{font:inherit}}input{{background:#0a0e13;border:1px solid var(--line);color:var(--text);border-radius:7px;padding:8px 10px;width:100%}}
button{{background:#1b4f86;border:1px solid #2c6fb8;color:white;border-radius:7px;padding:8px 12px;cursor:pointer}}button:hover{{background:#21609f}}
.row{{display:flex;gap:8px;align-items:center;margin:8px 0}}.row input{{flex:1}}
small{{color:var(--dim)}}#tokenOut{{display:none;margin-top:10px}}
</style></head><body>
<header><h1>BeamMMO Hub</h1>{account_badge}{registration_badge}<span class="badge" id="uptime">…</span><span class="badge"><span class="ok">●</span> <span id="live">live</span></span></header>
<main>
<div class="cards">
<div class="card"><div class="k">P2P seed</div><div class="v" style="font-size:15px" id="seed">{seed}</div></div>
<div class="card"><div class="k">Known peers</div><div class="v" id="known">{known}</div></div>
<div class="card"><div class="k">Hidden proxies</div><div class="v" id="hidden">{hidden}</div></div>
<div class="card"><div class="k">Accounts</div><div class="v" id="accounts">{accounts}</div></div>
</div>
<div class="grid">
<div>
<div class="panel"><h2>Join this hub</h2>
<p class="muted">Normal players only need the seed. Private players hide their IP by relaying every peer frame through this hub; their advertised endpoint stays empty.</p>
<pre>--seed {seed}

# hide my IP (requires a token when accounts are required)
--seed {seed} --private --hub-token &lt;token&gt;</pre>
<p class="muted">The P2P port must be reachable from the internet. Put this HTTP API behind HTTPS (Caddy/nginx); the hub itself binds localhost by default.</p>
</div>
<div class="panel"><h2>Create a proxy account</h2>
<div class="row"><input id="regName" maxlength="32" placeholder="name (letters, digits, _ -)"><button onclick="register()">Register</button></div>
<small>Open registration is for convenience. Use <code>--closed-registration</code> and create accounts as admin on a public deployment.</small>
<div id="tokenOut"><h2 style="margin-top:14px">Your token (shown once)</h2><pre id="token"></pre><small>Pass it via <code>BEAM_HUB_TOKEN</code> or <code>--hub-token</code>. Treat it as a password.</small></div>
</div>
<div class="panel"><h2>Admin</h2>
<div class="row"><input id="adminToken" type="password" placeholder="admin token (CLI/env or state-dir/admin.token)"></div>
<label class="muted"><input type="checkbox" id="requireAccounts" {require_checked} style="width:auto"> require an account for private proxies</label>
<div class="row"><button onclick="applyAdmin()">Apply</button><input id="revokeName" placeholder="revoke account name"><button onclick="revoke()">Revoke</button></div>
<small id="adminMsg" class="muted"></small>
</div>
</div>
<div>
<div class="panel"><h2>Peers</h2><table><tr><th>Peer</th><th>Distance</th><th>Send</th><th>Recv</th><th>Mode</th><th>Path</th></tr>{peers}</table></div>
<div class="panel"><h2>Bootstrap API</h2><pre>curl {http_url}api/bootstrap</pre><small>Returns the seed endpoint and session id. No peer IP addresses are served.</small></div>
</div>
</div>
</main>
<script>
const $ = id => document.getElementById(id);
const esc = s => String(s ?? '');
async function refresh() {{
  try {{
    const d = await fetch('/api/status').then(r => r.json());
    $('known').textContent = d.known;
    $('hidden').textContent = d.hidden;
    $('accounts').textContent = d.accounts;
    $('uptime').textContent = 'up ' + Math.floor(d.uptime_ms/1000) + 's';
    $('seed').textContent = d.seed;
    $('live').textContent = 'live';
  }} catch (e) {{ $('live').textContent = 'offline'; }}
}}
async function register() {{
  const name = $('regName').value.trim();
  const r = await fetch('/api/register', {{method:'POST',headers:{{'Content-Type':'application/json'}},body:JSON.stringify({{name}})}});
  const d = await r.json();
  if (d.token) {{ $('token').textContent = d.token; $('tokenOut').style.display = 'block'; }}
  else alert(d.error || 'registration failed');
}}
function adminHeaders() {{ return {{'Content-Type':'application/json','Authorization':'Bearer ' + $('adminToken').value.trim()}}; }}
async function applyAdmin() {{
  const r = await fetch('/api/admin/config', {{method:'POST',headers:adminHeaders(),body:JSON.stringify({{require_accounts:$('requireAccounts').checked}})}});
  const d = await r.json();
  $('adminMsg').textContent = d.ok ? 'saved' : (d.error || 'failed');
}}
async function revoke() {{
  const name = $('revokeName').value.trim();
  const r = await fetch('/api/admin/revoke', {{method:'POST',headers:adminHeaders(),body:JSON.stringify({{name}})}});
  const d = await r.json();
  $('adminMsg').textContent = d.ok ? (d.removed ? 'revoked' : 'not found') : (d.error || 'failed');
}}
refresh(); setInterval(refresh, 2000);
</script>
</body></html>"#,
        seed = escape_json(&state.seed),
        known = status.known,
        hidden = status.hidden,
        accounts = state.accounts.account_count(),
        require_checked = if state.accounts.require_accounts {
            "checked"
        } else {
            ""
        },
        peers = peers,
        http_url = escape_json(&state.http_url),
    )
}

fn json_string(body: &[u8], key: &str) -> Option<String> {
    let text = std::str::from_utf8(body).ok()?;
    let needle = format!("\"{key}\"");
    let start = text.find(&needle)? + needle.len();
    let rest = text[start..].trim_start();
    let rest = rest.strip_prefix(':')?.trim_start();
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
                'r' => out.push('\r'),
                other => out.push(other),
            },
            other => out.push(other),
        }
    }
    None
}

fn json_bool(body: &[u8], key: &str) -> Option<bool> {
    let text = std::str::from_utf8(body).ok()?;
    let needle = format!("\"{key}\"");
    let start = text.find(&needle)? + needle.len();
    let rest = text[start..].trim_start().strip_prefix(':')?.trim_start();
    if rest.starts_with("true") {
        Some(true)
    } else if rest.starts_with("false") {
        Some(false)
    } else {
        None
    }
}

fn escape_json(value: &str) -> String {
    let mut out = String::with_capacity(value.len());
    for ch in value.chars() {
        match ch {
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            c if c.is_control() => out.push(' '),
            c => out.push(c),
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_json_fields() {
        assert_eq!(
            json_string(br#"{"name":"alice"}"#, "name").as_deref(),
            Some("alice")
        );
        assert_eq!(
            json_string(br#"{"name":"a\"b"}"#, "name").as_deref(),
            Some("a\"b")
        );
        assert_eq!(
            json_bool(br#"{"require_accounts":true}"#, "require_accounts"),
            Some(true)
        );
        assert_eq!(
            json_bool(br#"{"require_accounts":false}"#, "require_accounts"),
            Some(false)
        );
        assert_eq!(
            json_bool(br#"{"require_accounts":1}"#, "require_accounts"),
            None
        );
    }

    #[test]
    fn finds_crlf_and_lf_headers() {
        assert_eq!(find_header_end(b"GET / HTTP/1.1\r\n\r\n"), Some((14, 4)));
        assert_eq!(find_header_end(b"GET / HTTP/1.1\n\n"), Some((14, 2)));
    }

    #[test]
    fn escapes_json() {
        assert_eq!(escape_json("a\"b\\c\n"), "a\\\"b\\\\c\\n");
    }
}
