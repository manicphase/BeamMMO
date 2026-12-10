//! Persistent cache of peers seen in a session.
//!
//! The bootstrap seed is not always reachable (restart, internet outage, player
//! moved away). Remembering recently seen peers lets an agent reconnect to them
//! directly on the next launch using the same `--key`/map, without any seed.
//!
//! The format is deliberately small and human-readable:
//!
//! ```text
//! beammo-peer-cache 3
//! session 0123456789abcdef
//! S <peer-id-hex> <tcp> <udp> <x> <y> <z> <up-rt> <up-lf> <up-gs> <down-rt> <down-lf> <down-gs> <relay-only> <seq> <updated> <seen-epoch>
//! P ...
//! ```
//!
//! `S` marks the bootstrap/relay seed (dialled even if far away), `P` is an
//! ordinary peer.

use std::io::Write;
use std::path::{Path, PathBuf};
use std::time::{SystemTime, UNIX_EPOCH};

use crate::identity::PeerId;
use crate::interest::Radii;
use crate::math::Vec3;
use crate::protocol::PeerDescriptor;

const MAGIC: &str = "beammo-peer-cache 3";
const MAX_ENTRIES: usize = 512;
const MAX_AGE_SECS: u64 = 7 * 24 * 3600;

#[derive(Clone, Debug)]
pub struct CacheEntry {
    pub descriptor: PeerDescriptor,
    /// Node-relative last-seen time. Loaded entries use 0 so they survive until
    /// refreshed by gossip/bootstrap.
    pub last_seen_ms: u64,
    pub bootstrap: bool,
    /// Unix timestamp used for pruning across runs.
    pub seen_epoch: u64,
}

impl CacheEntry {
    pub fn new(
        descriptor: PeerDescriptor,
        last_seen_ms: u64,
        bootstrap: bool,
        seen_epoch: u64,
    ) -> Self {
        Self {
            descriptor,
            last_seen_ms,
            bootstrap,
            seen_epoch,
        }
    }
}

pub fn now_epoch() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs()
}

pub fn cache_dir() -> PathBuf {
    if let Ok(dir) = std::env::var("BEAMMMO_CACHE_DIR") {
        if !dir.trim().is_empty() {
            return PathBuf::from(dir);
        }
    }
    if let Ok(dir) = std::env::var("XDG_CACHE_HOME") {
        if !dir.trim().is_empty() {
            return PathBuf::from(dir).join("beammo");
        }
    }
    if let Ok(home) = std::env::var("HOME") {
        if !home.trim().is_empty() {
            return PathBuf::from(home).join(".cache").join("beammo");
        }
    }
    PathBuf::from(".beammo")
}

pub fn default_path(session: u64) -> PathBuf {
    cache_dir().join(format!("peers-{session:016x}.cache"))
}

fn hex_encode(bytes: &[u8]) -> String {
    let mut out = String::with_capacity(bytes.len() * 2);
    for byte in bytes {
        use std::fmt::Write as _;
        let _ = write!(out, "{byte:02x}");
    }
    out
}

fn hex_decode(text: &str) -> Option<Vec<u8>> {
    if text.len() % 2 != 0 {
        return None;
    }
    let mut out = Vec::with_capacity(text.len() / 2);
    let bytes = text.as_bytes();
    for pair in bytes.chunks_exact(2) {
        let hi = (pair[0] as char).to_digit(16)?;
        let lo = (pair[1] as char).to_digit(16)?;
        out.push(((hi << 4) | lo) as u8);
    }
    Some(out)
}

/// Read the cache for `session`. Malformed or stale entries are ignored.
pub fn load(path: &Path, session: u64) -> Vec<CacheEntry> {
    let text = match std::fs::read_to_string(path) {
        Ok(text) => text,
        Err(_) => return Vec::new(),
    };
    let mut lines = text.lines();
    if lines.next().map(str::trim) != Some(MAGIC) {
        return Vec::new();
    }
    let Some(session_line) = lines.next() else {
        return Vec::new();
    };
    let Some(session_text) = session_line.trim().strip_prefix("session ") else {
        return Vec::new();
    };
    let Ok(file_session) = u64::from_str_radix(session_text.trim(), 16) else {
        return Vec::new();
    };
    if file_session != session {
        return Vec::new();
    }

    let now = now_epoch();
    let mut out = Vec::new();
    for line in lines {
        let line = line.trim();
        if line.is_empty() || line.starts_with('#') {
            continue;
        }
        let fields: Vec<&str> = line.split_whitespace().collect();
        if fields.len() != 17 {
            continue;
        }
        let bootstrap = match fields[0] {
            "S" => true,
            "P" => false,
            _ => continue,
        };
        let Some(id) = hex_decode(fields[1]) else {
            continue;
        };
        if id.len() != 16 {
            continue;
        }
        let mut peer_id = [0u8; 16];
        peer_id.copy_from_slice(&id);
        let tcp = hex_decode(fields[2]).unwrap_or_default();
        let udp = hex_decode(fields[3]).unwrap_or_default();
        let (Ok(px), Ok(py), Ok(pz)) = (
            fields[4].parse::<f32>(),
            fields[5].parse::<f32>(),
            fields[6].parse::<f32>(),
        ) else {
            continue;
        };
        let (Ok(up_rt), Ok(up_lf), Ok(up_gs)) = (
            fields[7].parse::<f32>(),
            fields[8].parse::<f32>(),
            fields[9].parse::<f32>(),
        ) else {
            continue;
        };
        let (Ok(down_rt), Ok(down_lf), Ok(down_gs)) = (
            fields[10].parse::<f32>(),
            fields[11].parse::<f32>(),
            fields[12].parse::<f32>(),
        ) else {
            continue;
        };
        let relay_only = matches!(fields[13], "1" | "true");
        let (Ok(seq), Ok(updated), Ok(seen)) = (
            fields[14].parse::<u64>(),
            fields[15].parse::<u64>(),
            fields[16].parse::<u64>(),
        ) else {
            continue;
        };
        if seen != 0 && now.saturating_sub(seen) > MAX_AGE_SECS {
            continue;
        }
        out.push(CacheEntry {
            descriptor: PeerDescriptor {
                id: PeerId::from_bytes(peer_id),
                endpoint: tcp,
                udp_endpoint: udp,
                position: Vec3::new(px, py, pz),
                upload_radii: Radii::new(up_rt, up_lf, up_gs),
                download_radii: Radii::new(down_rt, down_lf, down_gs),
                relay_only,
                // Re-learned from the peer's own descriptor when we meet it.
                relay: false,
                udp_hard: false,
                seq,
                updated_ms: updated,
            },
            last_seen_ms: 0,
            bootstrap,
            seen_epoch: seen,
        });
    }
    out.sort_by(|a, b| b.seen_epoch.cmp(&a.seen_epoch));
    out.truncate(MAX_ENTRIES);
    out
}

/// Write the cache atomically. `now_ms` is the agent's uptime used to convert
/// the in-memory relative timestamps to wall-clock ones.
pub fn save(
    path: &Path,
    session: u64,
    now_ms: u64,
    entries: &[(PeerDescriptor, u64, bool)],
) -> std::io::Result<()> {
    if let Some(parent) = path.parent() {
        if !parent.as_os_str().is_empty() {
            std::fs::create_dir_all(parent)?;
        }
    }
    let now = now_epoch();
    let mut lines = String::new();
    lines.push_str(MAGIC);
    lines.push('\n');
    lines.push_str(&format!("session {session:016x}\n"));
    let mut sorted: Vec<&(PeerDescriptor, u64, bool)> = entries.iter().collect();
    sorted.sort_by(|a, b| b.1.cmp(&a.1));
    for (descriptor, last_seen_ms, bootstrap) in sorted.into_iter().take(MAX_ENTRIES) {
        let age = now_ms.saturating_sub(*last_seen_ms) / 1000;
        let seen = now.saturating_sub(age);
        lines.push_str(&format!(
            "{} {} {} {} {:.2} {:.2} {:.2} {:.2} {:.2} {:.2} {:.2} {:.2} {:.2} {} {} {} {}\n",
            if *bootstrap { "S" } else { "P" },
            hex_encode(descriptor.id.as_bytes()),
            hex_encode(&descriptor.endpoint),
            hex_encode(&descriptor.udp_endpoint),
            descriptor.position.x,
            descriptor.position.y,
            descriptor.position.z,
            descriptor.upload_radii.realtime,
            descriptor.upload_radii.lowfreq,
            descriptor.upload_radii.gossip,
            descriptor.download_radii.realtime,
            descriptor.download_radii.lowfreq,
            descriptor.download_radii.gossip,
            u8::from(descriptor.relay_only),
            descriptor.seq,
            descriptor.updated_ms,
            seen
        ));
    }
    let tmp = path.with_extension("cache.tmp");
    {
        let mut file = std::fs::File::create(&tmp)?;
        file.write_all(lines.as_bytes())?;
        file.sync_all()?;
    }
    std::fs::rename(tmp, path)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn temp_path(name: &str) -> PathBuf {
        std::env::temp_dir().join(format!(
            "beammo-peers-test-{}-{name}.cache",
            std::process::id()
        ))
    }

    fn descriptor(id: u64) -> PeerDescriptor {
        PeerDescriptor {
            id: PeerId::from_u64(id),
            endpoint: b"192.168.1.9:30815".to_vec(),
            udp_endpoint: b"192.168.1.9:30816".to_vec(),
            position: Vec3::new(1.5, 2.0, 3.0),
            upload_radii: Radii::new(100.0, 500.0, 1000.0),
            download_radii: Radii::new(120.0, 550.0, 1100.0),
            relay_only: true,
            relay: false,
            udp_hard: false,
            seq: 7,
            updated_ms: 42,
        }
    }

    #[test]
    fn roundtrip_preserves_peers_and_bootstrap_flag() {
        let path = temp_path("roundtrip");
        let session = 0x0123_4567_89ab_cdef;
        let entries = vec![(descriptor(1), 1_000, true), (descriptor(2), 2_000, false)];
        save(&path, session, 3_000, &entries).unwrap();
        let loaded = load(&path, session);
        assert_eq!(loaded.len(), 2);
        let seed = loaded
            .iter()
            .find(|e| e.descriptor.id == PeerId::from_u64(1))
            .unwrap();
        assert!(seed.bootstrap);
        assert_eq!(seed.descriptor.endpoint, b"192.168.1.9:30815");
        assert_eq!(seed.descriptor.udp_endpoint, b"192.168.1.9:30816");
        assert_eq!(seed.descriptor.position, Vec3::new(1.5, 2.0, 3.0));
        assert_eq!(
            seed.descriptor.upload_radii,
            Radii::new(100.0, 500.0, 1000.0)
        );
        assert_eq!(
            seed.descriptor.download_radii,
            Radii::new(120.0, 550.0, 1100.0)
        );
        assert!(
            !loaded
                .iter()
                .find(|e| e.descriptor.id == PeerId::from_u64(2))
                .unwrap()
                .bootstrap
        );
        let _ = std::fs::remove_file(&path);
    }

    #[test]
    fn other_sessions_are_not_loaded() {
        let path = temp_path("session");
        save(&path, 1, 0, &[(descriptor(1), 0, true)]).unwrap();
        assert!(load(&path, 2).is_empty());
        assert_eq!(load(&path, 1).len(), 1);
        let _ = std::fs::remove_file(&path);
    }

    #[test]
    fn malformed_lines_are_ignored() {
        let path = temp_path("malformed");
        let session = 42u64;
        let text = format!(
            "{MAGIC}\nsession {session:016x}\nnot a valid line\nS zz zz zz 0 0 0 1 2 3 1 2 3 0 0 0 0\n"
        );
        std::fs::write(&path, text).unwrap();
        assert!(load(&path, session).is_empty());
        let _ = std::fs::remove_file(&path);
    }

    #[test]
    fn default_path_contains_the_session() {
        let path = default_path(0xabcd);
        assert!(path.to_string_lossy().contains("000000000000abcd"));
    }
}
