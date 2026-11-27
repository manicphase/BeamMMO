//! Helpers for BeamMP's text wire protocol and the launcher's zlib framing.
//!
//! BeamMP packets are short text strings. Packets larger than ~400 bytes are
//! zlib-compressed by the launcher and prefixed with `ABG:`. The game server
//! consumes decompressed text; this module mirrors that.

use std::io::Read;

const MAX_DECOMPRESSED: usize = 32 * 1024 * 1024;

/// Remove the launcher's optional `ABG:` zlib wrapper.
pub fn decompress(packet: &[u8]) -> Option<Vec<u8>> {
    if !packet.starts_with(b"ABG:") {
        return Some(packet.to_vec());
    }
    let mut out = Vec::new();
    let mut decoder = flate2::read::ZlibDecoder::new(&packet[4..]);
    decoder
        .by_ref()
        .take(MAX_DECOMPRESSED as u64)
        .read_to_end(&mut out)
        .ok()?;
    Some(out)
}

pub fn sanitize_name(name: &str) -> String {
    // BeamMP's spawn packet is parsed client-side with the Lua pattern
    // `^(%w+):([%g%s]+):(%d+-%d+):({.+})`, so names may only contain printable
    // ASCII (minus the ':' field separator). Anything else becomes '_' rather
    // than making the whole vehicle invisible on other clients.
    let cleaned: String = name
        .chars()
        .map(|c| {
            if (' '..='~').contains(&c) && c != ':' && c != ',' {
                c
            } else {
                '_'
            }
        })
        .collect();
    let trimmed = cleaned.trim();
    if trimmed.is_empty() {
        "Player".to_string()
    } else {
        trimmed.chars().take(64).collect()
    }
}

pub fn sanitize_role(role: &str) -> String {
    let cleaned: String = role.chars().filter(|c| c.is_ascii_alphanumeric()).collect();
    if cleaned.is_empty() {
        "USER".to_string()
    } else {
        cleaned
    }
}

pub fn parse_pid_vid(text: &str) -> Option<(u8, u16)> {
    let (pid, vid) = text.split_once('-')?;
    Some((pid.parse().ok()?, vid.parse().ok()?))
}

/// Parse a packet shaped `<code>:<pid>-<vid>:<data>` (e.g. `Oc`, `We`, `Vi`).
pub fn parse_control(packet: &str) -> Option<([u8; 2], u8, u16, String)> {
    let bytes = packet.as_bytes();
    if bytes.len() < 4 || bytes[2] != b':' {
        return None;
    }
    let code = [bytes[0], bytes[1]];
    let rest = &packet[3..];
    let (ids, data) = rest.split_once(':')?;
    let (pid, vid) = parse_pid_vid(ids)?;
    Some((code, pid, vid, data.to_string()))
}

/// `Om:<player>:<pid>-<vid>`
pub fn parse_camera(packet: &str) -> Option<(u8, u16)> {
    let rest = packet.strip_prefix("Om:")?;
    let (pid_text, ids) = rest.split_once(':')?;
    let _pid: u8 = pid_text.parse().ok()?;
    let (_, vid) = parse_pid_vid(ids)?;
    Some((_pid, vid))
}

/// `Os:0:<car json>` -> car json
pub fn parse_local_spawn(packet: &str) -> Option<String> {
    let rest = packet.strip_prefix("Os:")?;
    let (_placeholder, json) = rest.split_once(':')?;
    Some(json.to_string())
}

/// `Od:<pid>-<vid>` -> vid
pub fn parse_delete(packet: &str) -> Option<u16> {
    let rest = packet.strip_prefix("Od:")?;
    let (_, vid) = parse_pid_vid(rest.split(':').next()?)?;
    Some(vid)
}

/// Extract `"vid":<number>` from vehicle JSON.
pub fn extract_vid(json: &str) -> Option<u16> {
    let idx = json.find("\"vid\"")?;
    let after = &json[idx + 5..];
    let colon = after.find(':')?;
    let digits: String = after[colon + 1..]
        .trim_start()
        .chars()
        .take_while(|c| c.is_ascii_digit())
        .collect();
    digits.parse().ok()
}

/// Extract `"pos":[x,y,z]` from vehicle/position JSON.
pub fn extract_pos(json: &str) -> Option<[f32; 3]> {
    let idx = json.find("\"pos\"")?;
    let after = &json[idx + 5..];
    let open = after.find('[')?;
    let close = after[open..].find(']')? + open;
    let inner = &after[open + 1..close];
    let mut values = [0.0f32; 3];
    let mut n = 0;
    for part in inner.split(',') {
        if n >= 3 {
            break;
        }
        values[n] = part.trim().parse().ok()?;
        n += 1;
    }
    if n == 3 {
        Some(values)
    } else {
        None
    }
}

/// `C:<name>: <message>`
pub fn parse_chat(packet: &str) -> Option<(String, String)> {
    let rest = packet.strip_prefix("C:")?;
    let (name, message) = rest.split_once(':')?;
    let name = name.trim();
    if name.is_empty() {
        return None;
    }
    Some((name.to_string(), message.trim_start().to_string()))
}

/// `E:<name>:<data>`
pub fn parse_event(packet: &str) -> Option<(String, String)> {
    let rest = packet.strip_prefix("E:")?;
    let (name, data) = rest.split_once(':')?;
    Some((name.to_string(), data.to_string()))
}

pub fn format_spawn(pid: u8, role: &str, name: &str, vid: u16, car_json: &str) -> String {
    format!(
        "Os:{}:{}:{}-{}:{}",
        sanitize_role(role),
        sanitize_name(name),
        pid,
        vid,
        car_json
    )
}

pub fn format_position(pid: u8, vid: u16, json: &str) -> String {
    format!("Zp:{}-{}:{}", pid, vid, json)
}

pub fn format_control(code: [u8; 2], pid: u8, vid: u16, data: &str) -> String {
    format!(
        "{}{}:{}-{}:{}",
        code[0] as char, code[1] as char, pid, vid, data
    )
}

pub fn format_camera(pid: u8, vid: u16) -> String {
    format!("Om:{}:{}-{}", pid, pid, vid)
}

pub fn format_delete(pid: u8, vid: u16) -> String {
    format!("Od:{}-{}", pid, vid)
}

pub fn format_chat(name: &str, message: &str) -> String {
    format!("C:{}: {}", sanitize_name(name), message)
}

pub fn format_player_list(names: &[String], max_players: u32) -> String {
    format!("Ss{}/{}:{}", names.len(), max_players, names.join(","))
}

pub fn format_pings(entries: &[(u8, u16)]) -> Vec<u8> {
    let mut out = Vec::with_capacity(3 + entries.len() * 3);
    out.extend_from_slice(b"Sp");
    out.push(entries.len().min(255) as u8);
    for (id, ping) in entries.iter().take(255) {
        out.push(*id);
        out.extend_from_slice(&ping.to_le_bytes());
    }
    out
}

/// The client sends `t` + 7 bytes of its own time + 2 bytes self-ping. The
/// server replaces the trailing self-ping with its 64-bit millisecond time.
pub fn format_time_response(request: &[u8], server_ms: u64) -> Vec<u8> {
    let mut out = request.to_vec();
    if out.len() >= 2 {
        out.truncate(out.len() - 2);
    }
    out.extend_from_slice(&server_ms.to_le_bytes());
    out
}

pub fn server_info_json(map: &str, name: &str, players: u32, max_players: u32) -> String {
    format!(
        "{{\"name\":\"{}\",\"map\":\"{}\",\"players\":{},\"maxplayers\":{},\"description\":\"BeamMMO P2P\",\"mods\":[],\"tags\":[],\"password\":false}}",
        name.replace('"', "'"),
        map.replace('"', "'"),
        players,
        max_players
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn spawn_and_position_helpers() {
        let json = r#"{"pid":0,"vid":42,"jbm":"covet","pos":[-1.5,2,3.25],"vcf":{}}"#;
        assert_eq!(extract_vid(json), Some(42));
        assert_eq!(extract_pos(json), Some([-1.5, 2.0, 3.25]));
        assert_eq!(
            parse_local_spawn(&format!("Os:0:{}", json)).as_deref(),
            Some(json)
        );

        let spawn = format_spawn(3, "USER", "Alice", 42, json);
        assert!(spawn.starts_with("Os:USER:Alice:3-42:{"));
        assert_eq!(
            parse_pid_vid(spawn.split(':').nth(3).unwrap()),
            Some((3, 42))
        );
    }

    #[test]
    fn control_and_camera_helpers() {
        let (code, pid, vid, data) = parse_control("We:0-9:{\"a\":1}").unwrap();
        assert_eq!(code, *b"We");
        assert_eq!((pid, vid), (0, 9));
        assert_eq!(data, "{\"a\":1}");
        assert_eq!(format_control(code, 4, vid, &data), "We:4-9:{\"a\":1}");
        assert_eq!(parse_camera("Om:0:0-9"), Some((0, 9)));
        assert_eq!(format_camera(4, 9), "Om:4:4-9");
        assert_eq!(parse_delete("Od:0-9"), Some(9));
        assert_eq!(format_delete(4, 9), "Od:4-9");
    }

    #[test]
    fn chat_and_event_helpers() {
        assert_eq!(
            parse_chat("C:Alice: hello world"),
            Some(("Alice".into(), "hello world".into()))
        );
        assert_eq!(format_chat("Alice", "hi"), "C:Alice: hi");
        assert_eq!(
            parse_event("E:MyEvent:{\"x\":1}"),
            Some(("MyEvent".into(), "{\"x\":1}".into()))
        );
        assert_eq!(sanitize_name("A:B\nC"), "A_B_C");
    }

    #[test]
    fn player_list_and_pings() {
        assert_eq!(
            format_player_list(&["A".into(), "B".into()], 16),
            "Ss2/16:A,B"
        );
        let pings = format_pings(&[(0, 12), (2, 300)]);
        assert_eq!(&pings[..3], b"Sp\x02");
        assert_eq!(pings[3], 0);
        assert_eq!(&pings[4..6], &12u16.to_le_bytes());
    }

    #[test]
    fn zlib_roundtrip() {
        use flate2::write::ZlibEncoder;
        use std::io::Write;
        let mut enc = ZlibEncoder::new(Vec::new(), flate2::Compression::fast());
        enc.write_all(b"hello hello hello").unwrap();
        let compressed = enc.finish().unwrap();
        let mut packet = b"ABG:".to_vec();
        packet.extend_from_slice(&compressed);
        assert_eq!(decompress(&packet).unwrap(), b"hello hello hello");
        assert_eq!(decompress(b"plain").unwrap(), b"plain");
    }
}
