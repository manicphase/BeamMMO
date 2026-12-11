//! End-to-end test: two real agents speaking the BeamMP launcher protocol,
//! exchanging vehicle spawns and positions through the P2P engine.

use std::io::{BufRead, BufReader, Read, Write};
use std::net::{TcpStream, UdpSocket};
use std::process::{Child, Command, Stdio};
use std::sync::mpsc::{self, Receiver};
use std::thread;
use std::time::{Duration, Instant};

use flate2::read::ZlibDecoder;

struct AgentProc {
    child: Child,
    game_port: u16,
    p2p_endpoint: String,
    web_url: Option<String>,
    // Keep the stdout reader alive so the agent never sees a broken pipe.
    _lines: Receiver<String>,
}

impl Drop for AgentProc {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

fn spawn_agent(name: &str, extra: &[&str]) -> AgentProc {
    spawn_agent_on(name, Some("/levels/gridmap_v2/info.json"), extra)
}

/// A game port where both TCP and UDP can bind. The agent binds UDP on the
/// TCP port number; with `--port 0` Windows may hand out a TCP port inside a
/// UDP-excluded range (Hyper-V/WSL reservations), failing with os error 10013.
fn free_game_port() -> u16 {
    for _ in 0..50 {
        let tcp = std::net::TcpListener::bind("127.0.0.1:0").expect("probe tcp");
        let port = tcp.local_addr().unwrap().port();
        if std::net::UdpSocket::bind(("127.0.0.1", port)).is_ok() {
            return port;
        }
    }
    0
}

/// `map: None` starts like a real launch: no map until the game reports one.
fn spawn_agent_on(name: &str, map: Option<&str>, extra: &[&str]) -> AgentProc {
    let game_port = free_game_port().to_string();
    let mut args = vec![
        "--name",
        name,
        "--key",
        "bridge-test",
        "--port",
        game_port.as_str(),
        "--p2p-port",
        "0",
        "--p2p-udp-port",
        "0",
        "--public-endpoint",
        "127.0.0.1:0",
        "--no-port-forward",
        "--no-ai-traffic",
        "--no-peer-cache",
        "--no-bt-dht",
        "--no-config",
        "--no-web",
        // Tests that pass --web-port must never pop up a browser window.
        "--no-browser",
        "--no-band-adaptation",
        "--no-auto-render",
        "--max-render-cars",
        "0",
    ];
    if let Some(map) = map {
        args.push("--map");
        args.push(map);
    }
    args.extend_from_slice(extra);
    if std::env::var("AGENT_LOG").is_ok() {
        args.push("--verbose");
    }

    let mut child = Command::new(env!("CARGO_BIN_EXE_beam-p2p-agent"))
        .args(&args)
        .stdout(Stdio::piped())
        .stderr(Stdio::inherit())
        .spawn()
        .expect("spawn agent");

    let stdout = child.stdout.take().expect("stdout");
    let (tx, rx) = mpsc::channel();
    let log_name = name.to_string();
    thread::spawn(move || {
        for line in BufReader::new(stdout).lines().flatten() {
            if std::env::var("AGENT_LOG").is_ok() {
                eprintln!("[{log_name}] {line}");
            }
            if tx.send(line).is_err() {
                break;
            }
        }
    });

    let deadline = Instant::now() + Duration::from_secs(10);
    let mut game_port = None;
    let mut p2p_endpoint = None;
    let mut web_url = None;
    let mut web_seen = false;
    while game_port.is_none() || p2p_endpoint.is_none() || !web_seen {
        let remaining = deadline.saturating_duration_since(Instant::now());
        if remaining.is_zero() {
            panic!("agent '{name}' did not report its ports in time");
        }
        let line = rx.recv_timeout(remaining).expect("agent startup line");
        if let Some(v) = line.strip_prefix("GAME_PORT=") {
            game_port = v.parse().ok();
        } else if let Some(v) = line.strip_prefix("P2P_ENDPOINT=") {
            p2p_endpoint = Some(v.to_string());
        } else if let Some(v) = line.strip_prefix("WEB_URL=") {
            web_seen = true;
            if !v.trim().is_empty() {
                web_url = Some(v.trim().to_string());
            }
        }
    }

    AgentProc {
        child,
        game_port: game_port.unwrap(),
        p2p_endpoint: p2p_endpoint.unwrap(),
        web_url,
        _lines: rx,
    }
}

fn http_get(addr: &str, path: &str) -> String {
    let mut stream = TcpStream::connect(addr).expect("connect web ui");
    stream
        .write_all(
            format!("GET {path} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n")
                .as_bytes(),
        )
        .expect("send http request");
    let mut response = String::new();
    stream
        .read_to_string(&mut response)
        .expect("read http response");
    response
        .split_once("\r\n\r\n")
        .map(|(_, body)| body.to_string())
        .unwrap_or_default()
}

fn http_post(addr: &str, path: &str, body: &str) -> String {
    let mut stream = TcpStream::connect(addr).expect("connect web ui");
    stream
        .write_all(
            format!(
                "POST {path} HTTP/1.1\r\nHost: localhost\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                body.len(),
                body
            )
            .as_bytes(),
        )
        .expect("send http request");
    let mut response = String::new();
    stream
        .read_to_string(&mut response)
        .expect("read http response");
    response
        .split_once("\r\n\r\n")
        .map(|(_, body)| body.to_string())
        .unwrap_or_default()
}

fn write_frame(stream: &mut TcpStream, data: &[u8]) {
    stream
        .write_all(&(data.len() as u32).to_le_bytes())
        .expect("header");
    stream.write_all(data).expect("body");
}

fn read_frame_blocking(stream: &mut TcpStream) -> Option<Vec<u8>> {
    let mut header = [0u8; 4];
    stream.read_exact(&mut header).ok()?;
    let len = u32::from_le_bytes(header) as usize;
    let mut data = vec![0u8; len];
    stream.read_exact(&mut data).ok()?;
    Some(decompress(&data))
}

fn decompress(data: &[u8]) -> Vec<u8> {
    if !data.starts_with(b"ABG:") {
        return data.to_vec();
    }
    let mut out = Vec::new();
    ZlibDecoder::new(&data[4..])
        .read_to_end(&mut out)
        .expect("zlib");
    out
}

struct MockLauncher {
    tcp: TcpStream,
    udp: UdpSocket,
    frames: Receiver<Vec<u8>>,
    magic: Vec<u8>,
    map: Vec<u8>,
}

impl MockLauncher {
    fn join(game_port: u16) -> Self {
        let mut tcp = TcpStream::connect(("127.0.0.1", game_port)).expect("connect game port");
        tcp.set_nodelay(true).ok();

        tcp.write_all(b"C").unwrap();
        write_frame(&mut tcp, b"VC2.3.0");
        assert_eq!(read_frame_blocking(&mut tcp).unwrap(), b"A");
        write_frame(&mut tcp, b"offline-key");
        assert_eq!(read_frame_blocking(&mut tcp).unwrap(), b"P0");
        write_frame(&mut tcp, b"SR");
        assert_eq!(read_frame_blocking(&mut tcp).unwrap(), b"[]");
        write_frame(&mut tcp, b"Done");

        let u = read_frame_blocking(&mut tcp).expect("magic packet");
        assert_eq!(u[0], b'U');
        assert_eq!(u.len(), 1 + 64, "BeamMP servers send a 64-byte UDP magic");
        let magic = u[1..].to_vec();
        let map = read_frame_blocking(&mut tcp).expect("map packet");
        assert_eq!(map[0], b'M');
        // An agent started without --map (as real launches are) has no map
        // yet and sends a bare "M"; the game reports it later with BMMap.
        assert!(
            map.len() == 1 || map[1..].starts_with(b"/levels/"),
            "expected a BeamNG level path, got {:?}",
            String::from_utf8_lossy(&map)
        );

        let udp = UdpSocket::bind("127.0.0.1:0").unwrap();
        let mut handshake = vec![0x01u8, b':'];
        handshake.extend_from_slice(&magic);
        assert_eq!(handshake.len(), 66, "BeamMP UDP magic packet is 66 bytes");
        udp.send_to(&handshake, ("127.0.0.1", game_port)).unwrap();

        // Wait until the agent has bound this UDP socket to player id 0,
        // mirroring what the real launcher does before sending gameplay data.
        udp.set_read_timeout(Some(Duration::from_millis(500))).ok();
        let mut buf = [0u8; 64];
        let deadline = Instant::now() + Duration::from_secs(3);
        let mut bound = false;
        while Instant::now() < deadline && !bound {
            udp.send_to(b"\x01:p", ("127.0.0.1", game_port)).unwrap();
            if let Ok((n, _)) = udp.recv_from(&mut buf) {
                if &buf[..n] == b"p" {
                    bound = true;
                }
            }
        }
        assert!(bound, "agent never answered the UDP ping");
        udp.set_read_timeout(None).ok();

        // Start a blocking reader so frame collection is reliable.
        let mut reader = tcp.try_clone().unwrap();
        let (tx, frames) = mpsc::channel();
        thread::spawn(move || {
            while let Some(frame) = read_frame_blocking(&mut reader) {
                if tx.send(frame).is_err() {
                    break;
                }
            }
        });

        write_frame(&mut tcp, b"H");
        Self {
            tcp,
            udp,
            frames,
            magic,
            map,
        }
    }

    fn send_text(&mut self, packet: &str) {
        write_frame(&mut self.tcp, packet.as_bytes());
    }

    fn spawn_vehicle(&mut self, game_port: u16, vid: u16, pos: [f32; 3]) {
        let car = format!(
            "{{\"pid\":0,\"vid\":{vid},\"jbm\":\"covet\",\"pos\":[{},{},{}],\"rot\":[0,0,1,0],\"vcf\":{{\"paints\":[]}}}}",
            pos[0], pos[1], pos[2]
        );
        let packet = format!("Os:0:{car}");
        write_frame(&mut self.tcp, packet.as_bytes());
        self.send_position(game_port, vid, pos);
    }

    fn send_position(&mut self, game_port: u16, vid: u16, pos: [f32; 3]) {
        let json = format!(
            "{{\"tim\":1.0,\"pos\":[{},{},{}],\"rot\":[0,0,1,0],\"vel\":[0,0,0],\"rvel\":[0,0,0],\"ping\":0.01}}",
            pos[0], pos[1], pos[2]
        );
        let mut packet = b"\x01:Zp:".to_vec();
        packet.extend_from_slice(format!("0-{vid}:{json}").as_bytes());
        self.udp.send_to(&packet, ("127.0.0.1", game_port)).unwrap();
    }

    fn ping(&mut self) {
        write_frame(&mut self.tcp, b"p");
    }

    fn disconnect(self) {
        use std::net::Shutdown;
        let _ = self.tcp.shutdown(Shutdown::Both);
    }

    fn drain(&self, out: &mut Vec<Vec<u8>>, duration: Duration) {
        let deadline = Instant::now() + duration;
        while let Some(remaining) = deadline.checked_duration_since(Instant::now()) {
            match self.frames.recv_timeout(remaining) {
                Ok(frame) => out.push(frame),
                Err(_) => break,
            }
        }
    }
}

fn contains(frames: &[Vec<u8>], needle: &str) -> bool {
    frames
        .iter()
        .any(|frame| String::from_utf8_lossy(frame).contains(needle))
}

#[test]
fn two_agents_exchange_beamng_vehicle_data() {
    let host = spawn_agent("Alice", &["--host"]);
    let joiner = spawn_agent("Bob", &["--seed", &host.p2p_endpoint]);

    let mut alice = MockLauncher::join(host.game_port);
    alice.spawn_vehicle(host.game_port, 111, [0.0, 0.0, 0.0]);

    let mut bob = MockLauncher::join(joiner.game_port);
    bob.spawn_vehicle(joiner.game_port, 222, [20.0, 0.0, 0.0]);

    let mut alice_frames = Vec::new();
    let mut bob_frames = Vec::new();
    let deadline = Instant::now() + Duration::from_secs(15);

    while Instant::now() < deadline {
        alice.ping();
        bob.ping();
        alice.send_position(host.game_port, 111, [0.0, 0.0, 0.0]);
        bob.send_position(joiner.game_port, 222, [20.0, 0.0, 0.0]);
        alice.drain(&mut alice_frames, Duration::from_millis(150));
        bob.drain(&mut bob_frames, Duration::from_millis(150));

        let host_sees_bob =
            contains(&alice_frames, "Os:USER:Bob:1-222:") && contains(&alice_frames, "Zp:1-222:");
        let joiner_sees_alice =
            contains(&bob_frames, "Os:USER:Alice:1-111:") && contains(&bob_frames, "Zp:1-111:");
        if host_sees_bob && joiner_sees_alice {
            assert!(contains(&alice_frames, "Ss2/32:Alice,Bob"));
            assert!(contains(&bob_frames, "Ss2/32:Bob,Alice"));
            assert!(contains(&alice_frames, "JWelcome Bob!"));
            assert!(contains(&bob_frames, "JWelcome Alice!"));
            return;
        }
        thread::sleep(Duration::from_millis(100));
    }

    panic!(
        "agents did not exchange data in time.\nAlice saw {} frames, Bob saw {} frames.\nAlice last frames: {:?}\nBob last frames: {:?}",
        alice_frames.len(),
        bob_frames.len(),
        alice_frames.iter().rev().take(8).map(|f| String::from_utf8_lossy(f).to_string()).collect::<Vec<_>>(),
        bob_frames.iter().rev().take(8).map(|f| String::from_utf8_lossy(f).to_string()).collect::<Vec<_>>(),
    );
}

#[test]
fn third_agent_discovers_peer_through_the_seed() {
    let host = spawn_agent("Alice", &["--host"]);
    let bob_proc = spawn_agent("Bob", &["--seed", &host.p2p_endpoint]);
    let carol_proc = spawn_agent("Carol", &["--seed", &host.p2p_endpoint]);

    let mut alice = MockLauncher::join(host.game_port);
    alice.spawn_vehicle(host.game_port, 111, [0.0, 0.0, 0.0]);
    let mut bob = MockLauncher::join(bob_proc.game_port);
    bob.spawn_vehicle(bob_proc.game_port, 222, [25.0, 0.0, 0.0]);
    let mut carol = MockLauncher::join(carol_proc.game_port);
    carol.spawn_vehicle(carol_proc.game_port, 333, [45.0, 0.0, 0.0]);

    let mut alice_frames = Vec::new();
    let mut bob_frames = Vec::new();
    let mut carol_frames = Vec::new();
    let deadline = Instant::now() + Duration::from_secs(20);

    while Instant::now() < deadline {
        alice.ping();
        bob.ping();
        carol.ping();
        alice.send_position(host.game_port, 111, [0.0, 0.0, 0.0]);
        bob.send_position(bob_proc.game_port, 222, [25.0, 0.0, 0.0]);
        carol.send_position(carol_proc.game_port, 333, [45.0, 0.0, 0.0]);
        alice.drain(&mut alice_frames, Duration::from_millis(120));
        bob.drain(&mut bob_frames, Duration::from_millis(120));
        carol.drain(&mut carol_frames, Duration::from_millis(120));

        let host_ok = contains(&alice_frames, ":Bob:") && contains(&alice_frames, ":Carol:");
        let bob_ok = contains(&bob_frames, ":Carol:") && contains(&bob_frames, "-333:");
        let carol_ok = contains(&carol_frames, ":Bob:") && contains(&carol_frames, "-222:");
        if host_ok && bob_ok && carol_ok {
            return;
        }
        thread::sleep(Duration::from_millis(100));
    }

    panic!(
        "third agent did not discover the other peer.\nAlice: {:?}\nBob: {:?}\nCarol: {:?}",
        alice_frames
            .iter()
            .rev()
            .take(6)
            .map(|f| String::from_utf8_lossy(f).to_string())
            .collect::<Vec<_>>(),
        bob_frames
            .iter()
            .rev()
            .take(6)
            .map(|f| String::from_utf8_lossy(f).to_string())
            .collect::<Vec<_>>(),
        carol_frames
            .iter()
            .rev()
            .take(6)
            .map(|f| String::from_utf8_lossy(f).to_string())
            .collect::<Vec<_>>(),
    );
}

#[test]
fn distance_bands_gate_vehicle_data_until_peers_approach() {
    let host = spawn_agent("Alice", &["--host"]);
    let bob_proc = spawn_agent("Bob", &["--seed", &host.p2p_endpoint]);

    let mut alice = MockLauncher::join(host.game_port);
    alice.spawn_vehicle(host.game_port, 111, [0.0, 0.0, 0.0]);
    let mut bob = MockLauncher::join(bob_proc.game_port);
    // 5 km apart: outside every default band.
    bob.spawn_vehicle(bob_proc.game_port, 222, [5000.0, 0.0, 0.0]);

    let mut alice_frames = Vec::new();
    let mut bob_frames = Vec::new();

    let far_deadline = Instant::now() + Duration::from_secs(4);
    while Instant::now() < far_deadline {
        alice.ping();
        bob.ping();
        alice.send_position(host.game_port, 111, [0.0, 0.0, 0.0]);
        bob.send_position(bob_proc.game_port, 222, [5000.0, 0.0, 0.0]);
        alice.drain(&mut alice_frames, Duration::from_millis(100));
        bob.drain(&mut bob_frames, Duration::from_millis(100));
        thread::sleep(Duration::from_millis(100));
    }
    assert!(
        !contains(&alice_frames, ":Bob:"),
        "far peer must not send vehicle data into the host game"
    );
    assert!(
        !contains(&bob_frames, ":Alice:"),
        "far peer must not receive the host player"
    );

    // Drive Bob next to Alice; periodic bootstrap hellos tell the seed where Bob is.
    let near_deadline = Instant::now() + Duration::from_secs(15);
    while Instant::now() < near_deadline {
        alice.ping();
        bob.ping();
        alice.send_position(host.game_port, 111, [0.0, 0.0, 0.0]);
        bob.send_position(bob_proc.game_port, 222, [30.0, 0.0, 0.0]);
        alice.drain(&mut alice_frames, Duration::from_millis(120));
        bob.drain(&mut bob_frames, Duration::from_millis(120));
        if contains(&alice_frames, ":Bob:") && contains(&bob_frames, ":Alice:") {
            return;
        }
        thread::sleep(Duration::from_millis(100));
    }
    panic!(
        "peers did not exchange data after moving close.\nAlice: {:?}\nBob: {:?}",
        alice_frames
            .iter()
            .rev()
            .take(8)
            .map(|f| String::from_utf8_lossy(f).to_string())
            .collect::<Vec<_>>(),
        bob_frames
            .iter()
            .rev()
            .take(8)
            .map(|f| String::from_utf8_lossy(f).to_string())
            .collect::<Vec<_>>(),
    );
}

/// Two joiners whose advertised endpoints are unreachable (simulating NAT) must
/// still exchange vehicle data: the seed relays for them.
#[test]
fn nat_peers_exchange_vehicle_data_through_seed_relay() {
    let host = spawn_agent("Alice", &["--host"]);
    // 127.0.0.1:1 is not a listening port, so direct peer connections fail.
    let bob_proc = spawn_agent(
        "Bob",
        &[
            "--seed",
            &host.p2p_endpoint,
            "--public-endpoint",
            "127.0.0.1:1",
        ],
    );
    let carol_proc = spawn_agent(
        "Carol",
        &[
            "--seed",
            &host.p2p_endpoint,
            "--public-endpoint",
            "127.0.0.1:1",
        ],
    );

    let mut alice = MockLauncher::join(host.game_port);
    alice.spawn_vehicle(host.game_port, 111, [0.0, 0.0, 0.0]);
    let mut bob = MockLauncher::join(bob_proc.game_port);
    bob.spawn_vehicle(bob_proc.game_port, 222, [20.0, 0.0, 0.0]);
    let mut carol = MockLauncher::join(carol_proc.game_port);
    carol.spawn_vehicle(carol_proc.game_port, 333, [40.0, 0.0, 0.0]);

    let mut alice_frames = Vec::new();
    let mut bob_frames = Vec::new();
    let mut carol_frames = Vec::new();
    let deadline = Instant::now() + Duration::from_secs(30);

    while Instant::now() < deadline {
        alice.ping();
        bob.ping();
        carol.ping();
        alice.send_position(host.game_port, 111, [0.0, 0.0, 0.0]);
        bob.send_position(bob_proc.game_port, 222, [20.0, 0.0, 0.0]);
        carol.send_position(carol_proc.game_port, 333, [40.0, 0.0, 0.0]);
        alice.drain(&mut alice_frames, Duration::from_millis(100));
        bob.drain(&mut bob_frames, Duration::from_millis(100));
        carol.drain(&mut carol_frames, Duration::from_millis(100));

        // Player ids are assigned locally and depend on discovery order, so match
        // the vehicle id rather than a specific pid.
        let bob_sees_carol =
            contains(&bob_frames, "Os:USER:Carol:") && contains(&bob_frames, "-333:");
        let carol_sees_bob =
            contains(&carol_frames, "Os:USER:Bob:") && contains(&carol_frames, "-222:");
        let alice_sees_both =
            contains(&alice_frames, ":Bob:") && contains(&alice_frames, ":Carol:");
        if bob_sees_carol && carol_sees_bob && alice_sees_both {
            break;
        }
        thread::sleep(Duration::from_millis(100));
    }
    assert!(
        contains(&bob_frames, "Os:USER:Carol:") && contains(&bob_frames, "-333:"),
        "Bob never saw Carol through the relay"
    );

    // A vehicle spawned after the relay is established must also propagate.
    bob.spawn_vehicle(bob_proc.game_port, 444, [22.0, 0.0, 0.0]);
    let spawn_deadline = Instant::now() + Duration::from_secs(15);
    while Instant::now() < spawn_deadline {
        bob.send_position(bob_proc.game_port, 444, [22.0, 0.0, 0.0]);
        carol.drain(&mut carol_frames, Duration::from_millis(100));
        let saw_spawn_444 = carol_frames.iter().any(|frame| {
            frame.starts_with(b"Os:USER:Bob:") && String::from_utf8_lossy(frame).contains("-444:")
        });
        if saw_spawn_444 {
            return;
        }
        thread::sleep(Duration::from_millis(100));
    }

    panic!(
        "NATed peers did not exchange data through the relay.\nAlice: {:?}\nBob: {:?}\nCarol: {:?}",
        alice_frames
            .iter()
            .rev()
            .take(8)
            .map(|f| String::from_utf8_lossy(f).to_string())
            .collect::<Vec<_>>(),
        bob_frames
            .iter()
            .rev()
            .take(8)
            .map(|f| String::from_utf8_lossy(f).to_string())
            .collect::<Vec<_>>(),
        carol_frames
            .iter()
            .rev()
            .take(8)
            .map(|f| String::from_utf8_lossy(f).to_string())
            .collect::<Vec<_>>(),
    );
}

/// The agent must speak enough of BeamMP's server protocol for the real
/// launcher and game to work: magic, map, sync, ping, player list and time.
#[test]
fn handshake_ping_and_time_sync_match_beammp_server() {
    let host = spawn_agent("Alice", &["--host"]);
    let mut alice = MockLauncher::join(host.game_port);

    assert_eq!(alice.magic.len(), 64);
    assert_eq!(alice.map[0], b'M');
    assert_eq!(
        alice.map[1..],
        *b"/levels/gridmap_v2/info.json",
        "the map configured with --map must be sent to the launcher"
    );

    let mut frames = Vec::new();
    alice.drain(&mut frames, Duration::from_millis(500));
    assert!(
        contains(&frames, "SnAlice"),
        "the server must send Sn<name> when the game requests sync: {:?}",
        frames
            .iter()
            .map(|f| String::from_utf8_lossy(f).to_string())
            .collect::<Vec<_>>()
    );

    // TCP ping: server answers "p" and refreshes the player list.
    alice.ping();
    alice.drain(&mut frames, Duration::from_millis(500));
    assert!(contains(&frames, "p"));
    assert!(contains(&frames, "Ss1/32:Alice"));
    assert!(
        frames.iter().any(|f| f.starts_with(b"Sp")),
        "player pings packet is missing"
    );

    // Time sync: the client sends 11 bytes (code + 8 time bytes + 2 self-ping);
    // the server replaces the self-ping with an 8-byte millisecond timestamp.
    let mut request = vec![b't'];
    request.extend_from_slice(&0x1122_3344_5566_7788u64.to_le_bytes());
    request.extend_from_slice(&7u16.to_le_bytes());
    assert_eq!(request.len(), 11);
    write_frame(&mut alice.tcp, &request);
    let deadline = Instant::now() + Duration::from_secs(2);
    let mut response = None;
    while Instant::now() < deadline && response.is_none() {
        alice.drain(&mut frames, Duration::from_millis(100));
        if let Some(pos) = frames.iter().position(|f| f.first() == Some(&b't')) {
            response = Some(frames.remove(pos));
        }
    }
    let response = response.unwrap_or_else(|| {
        panic!(
            "time sync response; frames: {:?}",
            frames
                .iter()
                .map(|f| String::from_utf8_lossy(f).to_string())
                .collect::<Vec<_>>()
        )
    });
    assert_eq!(response.len(), 17);
    assert_eq!(&response[1..9], &0x1122_3344_5566_7788u64.to_le_bytes());
}

/// Chat, vehicle deletion and disconnect notifications must reach remote games.
#[test]
fn chat_delete_and_leave_reach_remote_players() {
    let host = spawn_agent("Alice", &["--host"]);
    let bob_proc = spawn_agent("Bob", &["--seed", &host.p2p_endpoint]);

    let mut alice = MockLauncher::join(host.game_port);
    alice.spawn_vehicle(host.game_port, 111, [0.0, 0.0, 0.0]);
    let mut bob = MockLauncher::join(bob_proc.game_port);
    bob.spawn_vehicle(bob_proc.game_port, 222, [20.0, 0.0, 0.0]);

    let mut alice_frames = Vec::new();
    let mut bob_frames = Vec::new();
    let deadline = Instant::now() + Duration::from_secs(15);
    while Instant::now() < deadline {
        alice.ping();
        bob.ping();
        alice.send_position(host.game_port, 111, [0.0, 0.0, 0.0]);
        bob.send_position(bob_proc.game_port, 222, [20.0, 0.0, 0.0]);
        alice.drain(&mut alice_frames, Duration::from_millis(100));
        bob.drain(&mut bob_frames, Duration::from_millis(100));
        if contains(&alice_frames, "Os:USER:Bob:") && contains(&bob_frames, "Os:USER:Alice:") {
            break;
        }
        thread::sleep(Duration::from_millis(100));
    }
    assert!(
        contains(&bob_frames, "Os:USER:Alice:"),
        "spawn did not arrive"
    );

    alice.send_text("C:Alice: hello bob");
    let chat_deadline = Instant::now() + Duration::from_secs(5);
    while Instant::now() < chat_deadline {
        bob.drain(&mut bob_frames, Duration::from_millis(100));
        if contains(&bob_frames, "C:Alice: hello bob") {
            break;
        }
    }
    assert!(
        contains(&bob_frames, "C:Alice: hello bob"),
        "chat was not relayed to Bob"
    );

    // The agent deliberately ignores a delete that arrives within 2 s of a
    // spawn/snapshot to avoid racing a replay. Wait past that grace period.
    thread::sleep(Duration::from_millis(2_500));
    alice.send_text("Od:0-111");
    let delete_deadline = Instant::now() + Duration::from_secs(5);
    while Instant::now() < delete_deadline {
        bob.drain(&mut bob_frames, Duration::from_millis(100));
        if bob_frames
            .iter()
            .any(|f| f.starts_with(b"Od:") && String::from_utf8_lossy(f).contains("-111"))
        {
            break;
        }
    }
    assert!(
        bob_frames
            .iter()
            .any(|f| f.starts_with(b"Od:") && String::from_utf8_lossy(f).contains("-111")),
        "vehicle deletion was not relayed to Bob"
    );

    // Simulate the local launcher/game closing.
    alice.disconnect();
    let leave_deadline = Instant::now() + Duration::from_secs(5);
    while Instant::now() < leave_deadline {
        bob.drain(&mut bob_frames, Duration::from_millis(100));
        if contains(&bob_frames, "LAlice left the server!") {
            break;
        }
    }
    assert!(
        contains(&bob_frames, "LAlice left the server!"),
        "Bob never saw Alice leave"
    );
}

/// The public-seed topology: a headless seed with no game, two NATed players.
#[test]
fn seed_only_relay_supports_two_nat_players() {
    let seed = spawn_agent("Seed", &["--seed-only"]);
    let bob_proc = spawn_agent(
        "Bob",
        &[
            "--seed",
            &seed.p2p_endpoint,
            "--public-endpoint",
            "127.0.0.1:1",
        ],
    );
    let carol_proc = spawn_agent(
        "Carol",
        &[
            "--seed",
            &seed.p2p_endpoint,
            "--public-endpoint",
            "127.0.0.1:1",
        ],
    );

    let mut bob = MockLauncher::join(bob_proc.game_port);
    bob.spawn_vehicle(bob_proc.game_port, 222, [0.0, 0.0, 0.0]);
    let mut carol = MockLauncher::join(carol_proc.game_port);
    carol.spawn_vehicle(carol_proc.game_port, 333, [20.0, 0.0, 0.0]);

    let mut bob_frames = Vec::new();
    let mut carol_frames = Vec::new();
    let deadline = Instant::now() + Duration::from_secs(20);
    while Instant::now() < deadline {
        bob.ping();
        carol.ping();
        bob.send_position(bob_proc.game_port, 222, [0.0, 0.0, 0.0]);
        carol.send_position(carol_proc.game_port, 333, [20.0, 0.0, 0.0]);
        bob.drain(&mut bob_frames, Duration::from_millis(100));
        carol.drain(&mut carol_frames, Duration::from_millis(100));
        if contains(&bob_frames, "Os:USER:Carol:")
            && contains(&carol_frames, "Os:USER:Bob:")
            && contains(&bob_frames, "-333:")
            && contains(&carol_frames, "-222:")
        {
            return;
        }
        thread::sleep(Duration::from_millis(100));
    }
    panic!(
        "seed-only relay did not connect the players.\nBob: {:?}\nCarol: {:?}",
        bob_frames
            .iter()
            .rev()
            .take(8)
            .map(|f| String::from_utf8_lossy(f).to_string())
            .collect::<Vec<_>>(),
        carol_frames
            .iter()
            .rev()
            .take(8)
            .map(|f| String::from_utf8_lossy(f).to_string())
            .collect::<Vec<_>>(),
    );
}

#[test]
fn rendered_tracked_known_stats_are_sent_to_the_game() {
    let host = spawn_agent("Alice", &["--host"]);
    let mut alice = MockLauncher::join(host.game_port);
    alice.spawn_vehicle(host.game_port, 111, [0.0, 0.0, 0.0]);

    let mut frames = Vec::new();
    let deadline = Instant::now() + Duration::from_secs(5);
    while Instant::now() < deadline {
        alice.ping();
        alice.send_position(host.game_port, 111, [0.0, 0.0, 0.0]);
        alice.drain(&mut frames, Duration::from_millis(100));
        if contains(&frames, "BMMStats:") {
            return;
        }
        thread::sleep(Duration::from_millis(50));
    }
    panic!(
        "agent did not send BMMStats: {:?}",
        frames
            .iter()
            .rev()
            .take(8)
            .map(|f| String::from_utf8_lossy(f).to_string())
            .collect::<Vec<_>>()
    );
}

#[test]
fn cars_cannot_spawn_inside_local_player() {
    let host = spawn_agent("Alice", &["--host"]);
    let bob_proc = spawn_agent("Bob", &["--seed", &host.p2p_endpoint]);

    let mut alice = MockLauncher::join(host.game_port);
    alice.spawn_vehicle(host.game_port, 111, [0.0, 0.0, 0.0]);
    let mut bob = MockLauncher::join(bob_proc.game_port);
    bob.spawn_vehicle(bob_proc.game_port, 222, [1.0, 0.0, 0.0]);

    let mut frames = Vec::new();
    let near_deadline = Instant::now() + Duration::from_secs(5);
    while Instant::now() < near_deadline {
        alice.ping();
        bob.ping();
        alice.send_position(host.game_port, 111, [0.0, 0.0, 0.0]);
        bob.send_position(bob_proc.game_port, 222, [1.0, 0.0, 0.0]);
        alice.drain(&mut frames, Duration::from_millis(100));
        thread::sleep(Duration::from_millis(50));
    }
    assert!(
        !contains(&frames, "-222:"),
        "car within the 5 m exclusion zone must not spawn: {:?}",
        frames
            .iter()
            .rev()
            .take(8)
            .map(|f| String::from_utf8_lossy(f).to_string())
            .collect::<Vec<_>>()
    );

    let away_deadline = Instant::now() + Duration::from_secs(10);
    while Instant::now() < away_deadline {
        alice.ping();
        bob.ping();
        alice.send_position(host.game_port, 111, [0.0, 0.0, 0.0]);
        bob.send_position(bob_proc.game_port, 222, [20.0, 0.0, 0.0]);
        alice.drain(&mut frames, Duration::from_millis(100));
        if contains(&frames, "-222:") {
            return;
        }
        thread::sleep(Duration::from_millis(50));
    }
    panic!(
        "car outside the 5 m exclusion zone did not spawn: {:?}",
        frames
            .iter()
            .rev()
            .take(8)
            .map(|f| String::from_utf8_lossy(f).to_string())
            .collect::<Vec<_>>()
    );
}

/// The launcher/game can leave and reconnect without restarting the agent.
#[test]
fn launcher_can_reconnect_to_the_same_agent() {
    let host = spawn_agent("Alice", &["--host"]);

    let mut first = MockLauncher::join(host.game_port);
    first.spawn_vehicle(host.game_port, 101, [0.0, 0.0, 0.0]);
    let mut frames = Vec::new();
    first.drain(&mut frames, Duration::from_millis(500));
    assert!(contains(&frames, "SnAlice"));
    first.disconnect();

    // Give the agent a moment to process the disconnect, then reconnect.
    thread::sleep(Duration::from_millis(300));
    let mut second = MockLauncher::join(host.game_port);
    second.spawn_vehicle(host.game_port, 102, [5.0, 0.0, 0.0]);
    let mut frames = Vec::new();
    let deadline = Instant::now() + Duration::from_secs(5);
    while Instant::now() < deadline {
        second.ping();
        second.drain(&mut frames, Duration::from_millis(100));
        if contains(&frames, "SnAlice")
            && frames
                .iter()
                .any(|f| f.starts_with(b"Os:USER:Alice:0-102:"))
        {
            return;
        }
        thread::sleep(Duration::from_millis(50));
    }
    panic!(
        "agent did not serve the reconnected launcher; frames: {:?}",
        frames
            .iter()
            .map(|f| String::from_utf8_lossy(f).to_string())
            .collect::<Vec<_>>()
    );
}

/// Restarting a joiner without `--seed` must still find the host from the
/// remembered-peer cache written by the previous run.
#[test]
fn peer_cache_allows_seedless_bootstrapping() {
    let cache = std::env::temp_dir().join(format!(
        "beammo-cache-agent-test-{}-{}.cache",
        std::process::id(),
        Instant::now().elapsed().as_nanos()
    ));
    let cache_text = cache.to_string_lossy().to_string();

    let host = spawn_agent("Alice", &["--host"]);
    let bob_proc = spawn_agent(
        "Bob",
        &["--seed", &host.p2p_endpoint, "--peer-cache", &cache_text],
    );

    let mut alice = MockLauncher::join(host.game_port);
    alice.spawn_vehicle(host.game_port, 111, [0.0, 0.0, 0.0]);
    let mut bob = MockLauncher::join(bob_proc.game_port);
    bob.spawn_vehicle(bob_proc.game_port, 222, [20.0, 0.0, 0.0]);

    let mut alice_frames = Vec::new();
    let mut bob_frames = Vec::new();
    let deadline = Instant::now() + Duration::from_secs(10);
    while Instant::now() < deadline {
        alice.ping();
        bob.ping();
        alice.send_position(host.game_port, 111, [0.0, 0.0, 0.0]);
        bob.send_position(bob_proc.game_port, 222, [20.0, 0.0, 0.0]);
        alice.drain(&mut alice_frames, Duration::from_millis(100));
        bob.drain(&mut bob_frames, Duration::from_millis(100));
        if contains(&alice_frames, "-222:") && contains(&bob_frames, "-111:") {
            break;
        }
        thread::sleep(Duration::from_millis(50));
    }
    assert!(
        contains(&bob_frames, "-111:"),
        "Bob never saw Alice before the restart"
    );

    // Wait for the periodic cache write, then verify the seed was recorded.
    thread::sleep(Duration::from_secs(6));
    let text = std::fs::read_to_string(&cache).expect("peer cache was not written");
    assert!(text.starts_with("beammo-peer-cache 3"));
    assert!(
        text.lines().any(|line| line.starts_with("S ")),
        "the host should be cached as a bootstrap seed:\n{text}"
    );

    drop(bob);
    drop(bob_proc);
    thread::sleep(Duration::from_millis(500));

    // No --seed this time: only the cache knows how to reach Alice.
    let bob2_proc = spawn_agent("Bob2", &["--peer-cache", &cache_text]);
    let mut bob2 = MockLauncher::join(bob2_proc.game_port);
    bob2.spawn_vehicle(bob2_proc.game_port, 333, [25.0, 0.0, 0.0]);

    let mut frames = Vec::new();
    let deadline = Instant::now() + Duration::from_secs(15);
    while Instant::now() < deadline {
        bob2.ping();
        bob2.send_position(bob2_proc.game_port, 333, [25.0, 0.0, 0.0]);
        bob2.drain(&mut frames, Duration::from_millis(100));
        if contains(&frames, "Os:USER:Alice:") && contains(&frames, "-111:") {
            let _ = std::fs::remove_file(&cache);
            return;
        }
        thread::sleep(Duration::from_millis(50));
    }
    let _ = std::fs::remove_file(&cache);
    panic!(
        "cached seedless bootstrapping failed; frames: {:?}",
        frames
            .iter()
            .rev()
            .take(10)
            .map(|f| String::from_utf8_lossy(f).to_string())
            .collect::<Vec<_>>()
    );
}

/// The embedded dashboard must serve its page and a valid status snapshot.
#[test]
fn web_dashboard_serves_page_and_status_json() {
    let host = spawn_agent(
        "Alice",
        &[
            "--host",
            "--web-port",
            "0",
            "--upload-bps",
            "123456",
            "--download-bps",
            "654321",
        ],
    );
    let url = host.web_url.as_ref().expect("web url");
    let address = url.trim_start_matches("http://").trim_end_matches('/');

    let status = http_get(address, "/api/status");
    assert!(status.contains("\"name\":\"Alice\""), "status: {status}");
    assert!(status.contains("\"peers_known\":"), "status: {status}");
    assert!(status.contains("\"uptime_ms\":"), "status: {status}");
    assert!(status.contains("\"nat\":{"), "status: {status}");
    assert!(status.contains("\"logs\":["), "status: {status}");
    assert!(status.contains("\"bootstrap\":{"), "status: {status}");
    assert!(status.contains("\"upload_bps\":123456"), "status: {status}");
    assert!(
        status.contains("\"download_bps\":654321"),
        "status: {status}"
    );
    assert!(
        status.contains("\"bands\":{\"upload\":["),
        "status: {status}"
    );
    let page = http_get(address, "/");
    assert!(page.contains("<title>BeamMMO</title>"));
    assert!(page.contains("/api/status"));
    assert!(page.contains("Bootstrap &amp; internet"));
    let added = http_post(address, "/api/bootstrap", r#"{"address":"127.0.0.1:1"}"#);
    assert!(added.contains("\"ok\":true"), "bootstrap add: {added}");
    let bad = http_post(address, "/api/bootstrap", r#"{"address":"not-an-address"}"#);
    assert!(bad.contains("error"), "bootstrap reject: {bad}");

    let health = http_get(address, "/healthz");
    assert_eq!(health.trim(), "ok");

    let missing = http_get(address, "/nope");
    assert!(missing.contains("not found"));
}

/// The dashboard Quit button stops the agent cleanly (exit status 0), but
/// only with its header: a blind cross-site POST is refused.
#[test]
fn dashboard_quit_stops_the_agent() {
    let mut host = spawn_agent("Alice", &["--host", "--web-port", "0", "--no-browser"]);
    let url = host.web_url.clone().expect("web url");
    let address = url.trim_start_matches("http://").trim_end_matches('/');
    // The agent may advertise its LAN address; quit is loopback-only.
    let port = address.rsplit(':').next().expect("port");
    let local = format!("127.0.0.1:{port}");

    assert!(http_get(&local, "/api/quit").contains("\"allowed\":true"));
    let refused = http_post(&local, "/api/quit", "");
    assert!(refused.contains("only accepted"), "quit without header: {refused}");
    assert!(host.child.try_wait().expect("try_wait").is_none());

    let mut stream = TcpStream::connect(&local).expect("connect web ui");
    stream
        .write_all(
            b"POST /api/quit HTTP/1.1\r\nHost: localhost\r\nX-BeamMMO: quit\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
        )
        .expect("send quit");
    let mut response = String::new();
    stream.read_to_string(&mut response).expect("read quit");
    assert!(response.contains("202 Accepted"), "quit: {response}");

    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        if let Some(status) = host.child.try_wait().expect("try_wait") {
            assert!(status.success(), "agent exit status: {status}");
            break;
        }
        assert!(Instant::now() < deadline, "agent did not exit after quit");
        thread::sleep(Duration::from_millis(50));
    }
}

/// Real UDP sockets: two agents should discover each other through the seed and
/// establish a direct fast path without any game/launcher involved.
#[test]
fn agents_establish_a_real_udp_fast_path() {
    let host = spawn_agent("Alice", &["--host", "--web-port", "0"]);
    let join = spawn_agent("Bob", &["--seed", &host.p2p_endpoint, "--web-port", "0"]);
    let host_address = host
        .web_url
        .as_ref()
        .expect("host web url")
        .trim_start_matches("http://")
        .trim_end_matches('/')
        .to_string();
    let join_address = join
        .web_url
        .as_ref()
        .expect("joiner web url")
        .trim_start_matches("http://")
        .trim_end_matches('/')
        .to_string();

    let deadline = Instant::now() + Duration::from_secs(20);
    let mut host_fast = 0;
    while Instant::now() < deadline {
        let status = http_get(&host_address, "/api/status");
        if let Some(value) = status
            .split("\"fast_paths\":")
            .nth(1)
            .and_then(|rest| rest.split(',').next())
            .and_then(|value| value.parse::<usize>().ok())
        {
            host_fast = value;
            if host_fast > 0 {
                break;
            }
        }
        thread::sleep(Duration::from_millis(200));
    }
    let join_status = http_get(&join_address, "/api/status");
    let join_fast = join_status
        .split("\"fast_paths\":")
        .nth(1)
        .and_then(|rest| rest.split(',').next())
        .and_then(|value| value.parse::<usize>().ok())
        .unwrap_or(0);
    assert!(
        host_fast > 0 && join_fast > 0,
        "expected a direct UDP path on both agents (host={host_fast}, join={join_fast})"
    );
    assert!(
        join_status.contains("\"fast\":true"),
        "the peer table should report the fast path: {join_status}"
    );
    assert!(
        join_status.contains("\"recv_tier\":"),
        "the peer table should report both directional tiers: {join_status}"
    );
}

/// Real agents with adaptive radii enabled report live per-band usage.
#[test]
fn dashboard_reports_live_per_band_usage() {
    let host = spawn_agent(
        "Alice",
        &[
            "--host",
            "--web-port",
            "0",
            "--band-adaptation",
            "--upload-bps",
            "12000",
            "--download-bps",
            "12000",
        ],
    );
    let join = spawn_agent(
        "Bob",
        &[
            "--seed",
            &host.p2p_endpoint,
            "--web-port",
            "0",
            "--band-adaptation",
            "--upload-bps",
            "12000",
            "--download-bps",
            "12000",
        ],
    );
    let address = host
        .web_url
        .as_ref()
        .expect("web url")
        .trim_start_matches("http://")
        .trim_end_matches('/')
        .to_string();

    let deadline = Instant::now() + Duration::from_secs(10);
    let mut saw_usage = false;
    let mut status = String::new();
    while Instant::now() < deadline {
        status = http_get(&address, "/api/status");
        let used: Vec<f32> = status
            .split("\"used_bps\":")
            .skip(1)
            .filter_map(|rest| rest.split(',').next()?.parse::<f32>().ok())
            .collect();
        if used.iter().any(|value| *value > 0.0) {
            saw_usage = true;
            break;
        }
        thread::sleep(Duration::from_millis(250));
    }
    assert!(status.contains("\"upload_radii\":"), "status: {status}");
    assert!(status.contains("\"download_radii\":"), "status: {status}");
    assert!(
        status.contains("\"budget_bps\":4000.00"),
        "each band should receive a third of 12000 B/s: {status}"
    );
    assert!(
        saw_usage,
        "per-band usage should become non-zero while peers exchange updates: {status}"
    );
    drop(join);
}

#[test]
fn first_map_of_a_run_joins_that_maps_swarm() {
    const ITALY: &str = "/levels/italy/info.json";
    // Alice starts like a real launch: no map, so swarm `map_bridge-test`.
    // Carol is already on Italy (`italy_bridge-test`) and seeds from Alice.
    // They can only meet if Alice swaps swarms on her *first* BMMap.
    let host = spawn_agent_on("Alice", None, &["--host"]);
    let carol_proc = spawn_agent_on("Carol", Some(ITALY), &["--seed", &host.p2p_endpoint]);

    let mut alice = MockLauncher::join(host.game_port);
    alice.send_text(&format!("BMMap:{ITALY}"));
    thread::sleep(Duration::from_millis(500));
    alice.spawn_vehicle(host.game_port, 111, [0.0, 0.0, 0.0]);
    let mut carol = MockLauncher::join(carol_proc.game_port);
    carol.send_text(&format!("BMMap:{ITALY}"));
    carol.spawn_vehicle(carol_proc.game_port, 333, [20.0, 0.0, 0.0]);

    let mut alice_frames = Vec::new();
    let mut carol_frames = Vec::new();
    let deadline = Instant::now() + Duration::from_secs(20);
    while Instant::now() < deadline {
        alice.ping();
        carol.ping();
        alice.send_position(host.game_port, 111, [0.0, 0.0, 0.0]);
        carol.send_position(carol_proc.game_port, 333, [20.0, 0.0, 0.0]);
        alice.drain(&mut alice_frames, Duration::from_millis(150));
        carol.drain(&mut carol_frames, Duration::from_millis(150));
        if contains(&alice_frames, "Os:USER:Carol:") && contains(&carol_frames, "Os:USER:Alice:") {
            return;
        }
        thread::sleep(Duration::from_millis(100));
    }
    panic!(
        "Alice (first map Italy) and Carol (Italy) never met.\nAlice last: {:?}\nCarol last: {:?}",
        alice_frames.iter().rev().take(6).map(|f| String::from_utf8_lossy(f).to_string()).collect::<Vec<_>>(),
        carol_frames.iter().rev().take(6).map(|f| String::from_utf8_lossy(f).to_string()).collect::<Vec<_>>(),
    );
}

#[test]
fn car_spawned_before_first_map_report_is_reannounced() {
    const ITALY: &str = "/levels/italy/info.json";
    // Real join order: the level loads, BeamNG spawns the player's car (Os)
    // and only up to 2 s later BeamMMONative reports BMMap. The map swap
    // clears local_spawns, leaving Alice with positions but no Os, so Carol
    // could track her but never render her until Alice spawned a new car.
    // The agent must ask the game to re-announce (`Oa:`) and accept the answer.
    let host = spawn_agent_on("Alice", None, &["--host"]);
    let carol_proc = spawn_agent_on("Carol", Some(ITALY), &["--seed", &host.p2p_endpoint]);

    let mut alice = MockLauncher::join(host.game_port);
    alice.spawn_vehicle(host.game_port, 111, [0.0, 0.0, 0.0]);
    thread::sleep(Duration::from_millis(300));
    alice.send_text(&format!("BMMap:{ITALY}"));
    let mut carol = MockLauncher::join(carol_proc.game_port);
    carol.send_text(&format!("BMMap:{ITALY}"));
    carol.spawn_vehicle(carol_proc.game_port, 333, [20.0, 0.0, 0.0]);

    let mut alice_frames = Vec::new();
    let mut carol_frames = Vec::new();
    let mut answered = false;
    let deadline = Instant::now() + Duration::from_secs(25);
    while Instant::now() < deadline {
        alice.ping();
        carol.ping();
        alice.send_position(host.game_port, 111, [0.0, 0.0, 0.0]);
        carol.send_position(carol_proc.game_port, 333, [20.0, 0.0, 0.0]);
        alice.drain(&mut alice_frames, Duration::from_millis(150));
        carol.drain(&mut carol_frames, Duration::from_millis(150));
        if !answered && alice_frames.iter().any(|f| f.starts_with(b"Oa:")) {
            // What MPVehicleGE.resendLocalVehicles does: re-send the same Os.
            answered = true;
            alice.spawn_vehicle(host.game_port, 111, [0.0, 0.0, 0.0]);
        }
        if contains(&carol_frames, "Os:USER:Alice:") {
            assert!(answered, "Carol rendered Alice without a re-announce");
            return;
        }
        thread::sleep(Duration::from_millis(100));
    }
    panic!(
        "Carol never received Alice's car (re-announce requested: {answered}).\nAlice last: {:?}\nCarol last: {:?}",
        alice_frames.iter().rev().take(6).map(|f| String::from_utf8_lossy(f).to_string()).collect::<Vec<_>>(),
        carol_frames.iter().rev().take(6).map(|f| String::from_utf8_lossy(f).to_string()).collect::<Vec<_>>(),
    );
}
