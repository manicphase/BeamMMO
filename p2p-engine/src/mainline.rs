//! Opt-in iterative Mainline DHT (BEP 5) peer discovery.
//!
//! Every BeamMMO player on a session announces its P2P TCP endpoint under a
//! deterministic session infohash. Discovery only: BeamMMO's handshake and
//! location Kademlia remain authoritative.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::net::{SocketAddr, ToSocketAddrs, UdpSocket};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc::{channel, Receiver};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

const BOOTSTRAPS: &[&str] = &[
    "router.bittorrent.com:6881",
    "dht.transmissionbt.com:6881",
    "dht.libtorrent.org:25401",
];
const ALPHA: usize = 3;
const MAX_QUERIES: usize = 48;
const CYCLE: Duration = Duration::from_secs(60);

#[derive(Clone, Debug, Default)]
pub struct Stats {
    pub nodes: usize,
    pub queries: u64,
    pub responses: u64,
    pub tokens: u64,
    pub values: u64,
    pub announces: u64,
    pub cycles: u64,
    pub last_cycle_epoch_ms: u64,
}

pub struct Handle {
    pub rx: Receiver<SocketAddr>,
    pub stats: Arc<Mutex<Stats>>,
    pub stop: Arc<AtomicBool>,
}

#[derive(Clone, Debug)]
enum BVal {
    Bytes(Vec<u8>),
    Int(i64),
    List(Vec<BVal>),
    Dict(BTreeMap<Vec<u8>, BVal>),
}

fn bend(v: &BVal, out: &mut Vec<u8>) {
    match v {
        BVal::Bytes(b) => {
            out.extend_from_slice(b.len().to_string().as_bytes());
            out.push(b':');
            out.extend_from_slice(b);
        }
        BVal::Int(i) => {
            out.push(b'i');
            out.extend_from_slice(i.to_string().as_bytes());
            out.push(b'e');
        }
        BVal::List(l) => {
            out.push(b'l');
            for x in l {
                bend(x, out);
            }
            out.push(b'e');
        }
        BVal::Dict(d) => {
            out.push(b'd');
            for (k, v) in d {
                out.extend_from_slice(k.len().to_string().as_bytes());
                out.push(b':');
                out.extend_from_slice(k);
                bend(v, out);
            }
            out.push(b'e');
        }
    }
}
fn bdec(buf: &[u8], pos: &mut usize) -> Option<BVal> {
    let c = *buf.get(*pos)?;
    if c == b'i' {
        *pos += 1;
        let st = *pos;
        while *buf.get(*pos)? != b'e' {
            *pos += 1;
        }
        let s = std::str::from_utf8(&buf[st..*pos]).ok()?;
        *pos += 1;
        return Some(BVal::Int(s.parse().ok()?));
    }
    if c == b'l' {
        *pos += 1;
        let mut l = Vec::new();
        while *buf.get(*pos)? != b'e' {
            l.push(bdec(buf, pos)?);
        }
        *pos += 1;
        return Some(BVal::List(l));
    }
    if c == b'd' {
        *pos += 1;
        let mut d = BTreeMap::new();
        while *buf.get(*pos)? != b'e' {
            let BVal::Bytes(k) = bdec(buf, pos)? else {
                return None;
            };
            d.insert(k, bdec(buf, pos)?);
        }
        *pos += 1;
        return Some(BVal::Dict(d));
    }
    let st = *pos;
    while buf[*pos].is_ascii_digit() {
        *pos += 1;
    }
    let n: usize = std::str::from_utf8(&buf[st..*pos]).ok()?.parse().ok()?;
    if *buf.get(*pos)? != b':' {
        return None;
    }
    *pos += 1;
    let b = buf.get(*pos..*pos + n)?.to_vec();
    *pos += n;
    Some(BVal::Bytes(b))
}
fn text(s: &str) -> BVal {
    BVal::Bytes(s.as_bytes().to_vec())
}
fn id_for(seed: u64, salt: u8) -> [u8; 20] {
    let mut h = seed ^ ((salt as u64) << 56);
    let mut out = [0u8; 20];
    for b in &mut out {
        h ^= h >> 33;
        h = h.wrapping_mul(0xff51afd7ed558ccd);
        *b = (h >> 32) as u8;
    }
    out
}
fn xor_dist(a: &[u8; 20], b: &[u8; 20]) -> [u8; 20] {
    let mut d = [0u8; 20];
    for i in 0..20 {
        d[i] = a[i] ^ b[i];
    }
    d
}
fn dist_cmp(a: &[u8; 20], b: &[u8; 20]) -> std::cmp::Ordering {
    a.cmp(b)
}
fn dict_get<'a>(d: &'a BTreeMap<Vec<u8>, BVal>, k: &str) -> Option<&'a BVal> {
    d.get(k.as_bytes())
}
fn bytes_of(v: &BVal) -> Option<&[u8]> {
    if let BVal::Bytes(b) = v {
        Some(b)
    } else {
        None
    }
}
fn compact_nodes(b: &[u8], out: &mut HashMap<SocketAddr, [u8; 20]>) {
    for c in b.chunks_exact(26) {
        let mut id = [0u8; 20];
        id.copy_from_slice(&c[..20]);
        let ip = [c[20], c[21], c[22], c[23]];
        let port = u16::from_be_bytes([c[24], c[25]]);
        if port > 0 {
            out.insert(SocketAddr::from((ip, port)), id);
        }
    }
}
fn query(tid: u8, q: &str, id: [u8; 20], args: &[(&str, BVal)]) -> Vec<u8> {
    let mut a = BTreeMap::new();
    a.insert(b"id".to_vec(), BVal::Bytes(id.to_vec()));
    for (k, v) in args {
        a.insert(k.as_bytes().to_vec(), v.clone());
    }
    let mut d = BTreeMap::new();
    d.insert(b"t".to_vec(), BVal::Bytes(vec![tid, b'm']));
    d.insert(b"y".to_vec(), text("q"));
    d.insert(b"q".to_vec(), text(q));
    d.insert(b"a".to_vec(), BVal::Dict(a));
    let mut out = Vec::new();
    bend(&BVal::Dict(d), &mut out);
    out
}
fn epoch_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
}

pub fn spawn(session: u64, announce_port: u16) -> Handle {
    let (tx, rx) = channel();
    let stats = Arc::new(Mutex::new(Stats::default()));
    let st = stats.clone();
    let stop = Arc::new(AtomicBool::new(false));
    let stop_thread = stop.clone();
    thread::spawn(move || {
        let infohash = id_for(session, 0x11);
        let node_id = id_for(session, 0x22);
        let socket = match UdpSocket::bind("0.0.0.0:0") {
            Ok(s) => s,
            Err(_) => return,
        };
        let _ = socket.set_read_timeout(Some(Duration::from_millis(500)));
        let mut nodes: HashMap<SocketAddr, [u8; 20]> = HashMap::new();
        let mut tokens: HashMap<SocketAddr, Vec<u8>> = HashMap::new();
        let mut seen: HashSet<SocketAddr> = HashSet::new();
        let mut queried: HashSet<SocketAddr> = HashSet::new();
        let mut last_cycle = Instant::now() - CYCLE;
        let mut tid = 0u8;
        loop {
            if last_cycle.elapsed() >= CYCLE {
                last_cycle = Instant::now();
                queried.clear();
                for h in BOOTSTRAPS {
                    if let Ok(mut it) = h.to_socket_addrs() {
                        if let Some(a) = it.next() {
                            nodes.entry(a).or_insert([0u8; 20]);
                        }
                    }
                }
                if let Ok(mut s) = st.lock() {
                    s.cycles += 1;
                    s.last_cycle_epoch_ms = epoch_ms();
                }
            }
            // Iterative lookup: query the ALPHA closest not-yet-queried DHT nodes.
            let mut frontier: Vec<(SocketAddr, [u8; 20], [u8; 20])> = nodes
                .iter()
                .filter(|(a, _)| !queried.contains(*a))
                .map(|(a, id)| (*a, *id, xor_dist(id, &infohash)))
                .collect();
            frontier.sort_by(|a, b| dist_cmp(&a.2, &b.2));
            frontier.truncate(ALPHA);
            for (addr, _, _) in frontier {
                queried.insert(addr);
                tid = tid.wrapping_add(1);
                let _ = socket.send_to(
                    &query(
                        tid,
                        "get_peers",
                        node_id,
                        &[("info_hash", BVal::Bytes(infohash.to_vec()))],
                    ),
                    addr,
                );
                if let Ok(mut s) = st.lock() {
                    s.queries += 1;
                }
            }
            let mut buf = [0u8; 8192];
            if let Ok((n, from)) = socket.recv_from(&mut buf) {
                let mut pos = 0;
                let Some(BVal::Dict(d)) = bdec(&buf[..n], &mut pos) else {
                    thread::sleep(Duration::from_millis(50));
                    continue;
                };
                if dict_get(&d, "y").and_then(bytes_of) != Some(b"r") {
                    thread::sleep(Duration::from_millis(50));
                    continue;
                }
                let Some(BVal::Dict(r)) = dict_get(&d, "r") else {
                    thread::sleep(Duration::from_millis(50));
                    continue;
                };
                if let Ok(mut s) = st.lock() {
                    s.responses += 1;
                }
                if let Some(b) = dict_get(r, "nodes").and_then(bytes_of) {
                    compact_nodes(b, &mut nodes);
                }
                if let Some(token) = dict_get(r, "token").and_then(bytes_of) {
                    tokens.insert(from, token.to_vec());
                    if let Ok(mut s) = st.lock() {
                        s.tokens += 1;
                    }
                }
                if let Some(BVal::List(vals)) = dict_get(r, "values") {
                    for v in vals {
                        if let Some(b) = bytes_of(v) {
                            if b.len() == 6 {
                                let ip = [b[0], b[1], b[2], b[3]];
                                let port = u16::from_be_bytes([b[4], b[5]]);
                                let addr = SocketAddr::from((ip, port));
                                if port != 0 && port != announce_port && seen.insert(addr) {
                                    if let Ok(mut s) = st.lock() {
                                        s.values += 1;
                                    }
                                    let _ = tx.send(addr);
                                }
                            }
                        }
                    }
                }
                if let Some(token) = tokens.get(&from).cloned() {
                    let mut a = BTreeMap::new();
                    a.insert(b"id".to_vec(), BVal::Bytes(node_id.to_vec()));
                    a.insert(b"info_hash".to_vec(), BVal::Bytes(infohash.to_vec()));
                    a.insert(b"port".to_vec(), BVal::Int(announce_port as i64));
                    a.insert(b"implied_port".to_vec(), BVal::Int(0));
                    a.insert(b"token".to_vec(), BVal::Bytes(token));
                    let mut d = BTreeMap::new();
                    d.insert(b"t".to_vec(), BVal::Bytes(vec![tid, b'a']));
                    d.insert(b"y".to_vec(), text("q"));
                    d.insert(b"q".to_vec(), text("announce_peer"));
                    d.insert(b"a".to_vec(), BVal::Dict(a));
                    let mut out = Vec::new();
                    bend(&BVal::Dict(d), &mut out);
                    let _ = socket.send_to(&out, from);
                    if let Ok(mut s) = st.lock() {
                        s.announces += 1;
                    }
                }
                if let Ok(mut s) = st.lock() {
                    s.nodes = nodes.len();
                }
            }
            thread::sleep(Duration::from_millis(50));
        }
    });
    Handle { rx, stats, stop }
}
