use std::fs::{self, File};
use std::io::{Read, Write};
use std::net::TcpStream;
use std::path::PathBuf;
use std::process::{Child, Command, Stdio};
use std::thread;
use std::time::{Duration, Instant};

struct Children(Vec<Child>);
impl Drop for Children {
    fn drop(&mut self) {
        for child in &mut self.0 {
            let _ = child.kill();
            let _ = child.wait();
        }
    }
}

fn http(addr: &str, request: &str) -> String {
    let mut stream = TcpStream::connect(addr).expect("http connect");
    stream.set_read_timeout(Some(Duration::from_secs(5))).ok();
    stream.write_all(request.as_bytes()).unwrap();
    let mut out = Vec::new();
    stream.read_to_end(&mut out).unwrap();
    let text = String::from_utf8_lossy(&out).to_string();
    text.split("\r\n\r\n").nth(1).unwrap_or("").to_string()
}

fn post(addr: &str, path: &str, body: &str, token: Option<&str>) -> String {
    let mut request = format!(
        "POST {path} HTTP/1.1\r\nHost: {addr}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n",
        body.len()
    );
    if let Some(token) = token {
        request.push_str(&format!("Authorization: Bearer {token}\r\n"));
    }
    request.push_str("\r\n");
    request.push_str(body);
    http(addr, &request)
}

fn field(body: &str, key: &str) -> Option<String> {
    let needle = format!("\"{key}\":\"");
    let start = body.find(&needle)? + needle.len();
    let rest = &body[start..];
    let end = rest.find('"')?;
    Some(rest[..end].to_string())
}

fn wait_for_file(path: &PathBuf, needles: &[&str], timeout: Duration) -> String {
    let deadline = Instant::now() + timeout;
    loop {
        let text = fs::read_to_string(path).unwrap_or_default();
        if needles.iter().all(|needle| text.contains(needle)) {
            return text;
        }
        if Instant::now() > deadline {
            panic!(
                "timed out waiting for {needles:?} in {}:\n{text}",
                path.display()
            );
        }
        thread::sleep(Duration::from_millis(100));
    }
}

#[test]
fn public_hub_registers_private_proxy_and_can_revoke_it() {
    let dir = std::env::temp_dir().join(format!(
        "beammo-hub-e2e-{}-{}",
        std::process::id(),
        Instant::now().elapsed().as_nanos()
    ));
    let _ = fs::remove_dir_all(&dir);
    fs::create_dir_all(&dir).unwrap();
    let hub_log = File::create(dir.join("hub.log")).unwrap();
    let hub_err = hub_log.try_clone().unwrap();
    let hub = Command::new(env!("CARGO_BIN_EXE_beam-p2p-hub"))
        .args([
            "--p2p-port",
            "0",
            "--http-port",
            "0",
            "--state-dir",
            dir.to_str().unwrap(),
            "--admin-token",
            "testadmin",
            "--verbose",
        ])
        .stdout(Stdio::from(hub_log))
        .stderr(Stdio::from(hub_err))
        .spawn()
        .expect("spawn hub");
    let mut children = Children(vec![hub]);
    let log = wait_for_file(
        &dir.join("hub.log"),
        &["HUB_P2P_ENDPOINT=", "HUB_HTTP_URL="],
        Duration::from_secs(5),
    );
    let seed_line = log
        .lines()
        .find(|line| line.starts_with("HUB_P2P_ENDPOINT="))
        .unwrap();
    let seed_port = seed_line.rsplit(':').next().unwrap();
    let seed = format!("127.0.0.1:{seed_port}");
    let http_line = log
        .lines()
        .find(|line| line.starts_with("HUB_HTTP_URL="))
        .unwrap();
    let http_addr = http_line
        .trim_start_matches("HUB_HTTP_URL=http://")
        .trim_end_matches('/')
        .to_string();

    // Open registration returns a token.
    let response = post(&http_addr, "/api/register", r#"{"name":"bob"}"#, None);
    let token = field(&response, "token").expect("registration token");
    assert_eq!(token.len(), 48);

    // Normal and private agents join the same hub.
    let agent_bin = env!("CARGO_BIN_EXE_beam-p2p-agent");
    let agent = |name: &str, extra: &[&str]| {
        let mut command = Command::new(agent_bin);
        command.args([
            "--name",
            name,
            "--port",
            "0",
            "--p2p-port",
            "0",
            "--p2p-udp-port",
            "0",
            "--web-port",
            "0",
            "--no-web",
            "--no-browser",
            "--no-port-forward",
            "--no-peer-cache",
            "--no-config",
            "--no-ai-traffic",
            "--no-band-adaptation",
            "--no-auto-render",
            "--max-render-cars",
            "0",
            "--seed",
            &seed,
        ]);
        command.args(extra);
        command
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .expect("spawn agent")
    };
    children.0.push(agent("Alice", &[]));
    let mut private_args = vec!["--private", "--hub-token", token.as_str()];
    children.0.push(agent("Bob", &private_args));
    private_args.clear();

    let deadline = Instant::now() + Duration::from_secs(10);
    let mut status = String::new();
    while Instant::now() < deadline {
        status = http(
            &http_addr,
            &format!("GET /api/status HTTP/1.1\r\nHost: {http_addr}\r\nConnection: close\r\n\r\n"),
        );
        if status.contains("\"hidden\":1") && status.contains("\"known\":2") {
            break;
        }
        thread::sleep(Duration::from_millis(200));
    }
    assert!(
        status.contains("\"hidden\":1"),
        "hub should report one hidden proxy peer: {status}"
    );

    let revoked = post(
        &http_addr,
        "/api/admin/revoke",
        r#"{"name":"bob"}"#,
        Some("testadmin"),
    );
    assert!(revoked.contains("\"removed\":true"), "revoke: {revoked}");
    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        let status = http(
            &http_addr,
            &format!("GET /api/status HTTP/1.1\r\nHost: {http_addr}\r\nConnection: close\r\n\r\n"),
        );
        if status.contains("\"hidden\":0") {
            break;
        }
        if Instant::now() > deadline {
            panic!("revoked private peer stayed connected: {status}");
        }
        thread::sleep(Duration::from_millis(200));
    }
    let _ = fs::remove_dir_all(&dir);
}
