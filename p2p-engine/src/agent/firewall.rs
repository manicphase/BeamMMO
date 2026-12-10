//! Host firewall checks.
//!
//! UPnP/NAT-PMP only opens the router. On Linux, ufw usually drops inbound
//! traffic by default, so a mapped port is still unreachable unless ufw allows
//! it. ufw rules are readable only by root, but its on/off switch and default
//! policy are world-readable, and the `.deb` install script records the port
//! ranges it allowed in [`MARKER_PATH`]. That is enough to tell the player when
//! they need to run `ufw allow` and with which ports.
//!
//! Windows Firewall allows programs rather than ports (the player clicks
//! "Allow" once), so no check is needed there.

use crate::agent::config::{P2P_TCP_RANGE, P2P_UDP_RANGE};

/// Written by the `.deb` postinst after it allows the BeamMMO port ranges.
/// One rule per line: `tcp 41200 41299` / `udp 59000 59099`.
pub const MARKER_PATH: &str = "/etc/beammo/ufw-allowed";

/// The warning to show for the agent's bound ports, or `None` when ufw is off,
/// accepts inbound by default, or the package already allowed both ports.
pub fn ufw_warning(tcp: u16, udp: Option<u16>) -> Option<String> {
    if !cfg!(target_os = "linux") {
        return None;
    }
    let read = |path: &str| std::fs::read_to_string(path).ok();
    ufw_warning_from(
        read("/etc/ufw/ufw.conf").as_deref(),
        read("/etc/default/ufw").as_deref(),
        read(MARKER_PATH).as_deref(),
        tcp,
        udp,
    )
}

/// Pure decision behind [`ufw_warning`], from the contents of
/// `/etc/ufw/ufw.conf`, `/etc/default/ufw` and the package marker.
pub fn ufw_warning_from(
    ufw_conf: Option<&str>,
    defaults: Option<&str>,
    marker: Option<&str>,
    tcp: u16,
    udp: Option<u16>,
) -> Option<String> {
    let enabled = setting(ufw_conf?, "ENABLED")
        .map(|value| value.eq_ignore_ascii_case("yes"))
        .unwrap_or(false);
    if !enabled {
        return None;
    }
    // ufw's own default when the file does not say is DROP.
    let policy = defaults
        .and_then(|text| setting(text, "DEFAULT_INPUT_POLICY"))
        .unwrap_or_else(|| "DROP".to_string());
    if policy.eq_ignore_ascii_case("ACCEPT") {
        return None;
    }
    let allowed = marker.map(parse_marker).unwrap_or_default();
    let covered = |proto: &str, port: u16| {
        allowed
            .iter()
            .any(|(p, lo, hi)| p == proto && (*lo..=*hi).contains(&port))
    };
    let tcp_blocked = tcp != 0 && !covered("tcp", tcp);
    let udp_blocked = udp.filter(|port| *port != 0 && !covered("udp", *port));
    if !tcp_blocked && udp_blocked.is_none() {
        return None;
    }
    let mut rules: Vec<String> = Vec::new();
    let mut ports: Vec<String> = Vec::new();
    if tcp_blocked {
        rules.push(rule("tcp", tcp, P2P_TCP_RANGE));
        ports.push(format!("TCP {tcp}"));
    }
    if let Some(udp) = udp_blocked {
        rules.push(rule("udp", udp, P2P_UDP_RANGE));
        ports.push(format!("UDP {udp}"));
    }
    let command = rules
        .iter()
        .map(|r| format!("sudo ufw allow {r}"))
        .collect::<Vec<_>>()
        .join(" && ");
    Some(format!(
        "The Linux firewall (ufw) is on and drops inbound traffic by default, so other players \
         cannot reach {} even when the router maps it, unless you have allowed it. Run: {command}",
        ports.join(" / ")
    ))
}

/// The shell command part of a [`ufw_warning`] message, or an empty string
/// when the warning does not contain one.
pub fn command_from_warning(warning: &str) -> &str {
    warning
        .split_once("Run: ")
        .map(|(_, command)| command)
        .unwrap_or("")
}

/// Allow the whole BeamMMO range when the port is inside it (one rule keeps
/// working if the agent later picks another free port), else just the port.
fn rule(proto: &str, port: u16, range: (u16, u16)) -> String {
    if (range.0..=range.1).contains(&port) {
        format!("{}:{}/{proto}", range.0, range.1)
    } else {
        format!("{port}/{proto}")
    }
}

/// `KEY=value` or `KEY="value"` from a shell-style config file.
fn setting(text: &str, key: &str) -> Option<String> {
    text.lines().find_map(|line| {
        let line = line.trim();
        if line.starts_with('#') {
            return None;
        }
        let (k, v) = line.split_once('=')?;
        (k.trim() == key).then(|| v.trim().trim_matches(['"', '\'']).to_string())
    })
}

fn parse_marker(text: &str) -> Vec<(String, u16, u16)> {
    text.lines()
        .filter_map(|line| {
            let mut parts = line.split_whitespace();
            let proto = parts.next()?.to_ascii_lowercase();
            let lo: u16 = parts.next()?.parse().ok()?;
            let hi: u16 = parts.next().map_or(Some(lo), |v| v.parse().ok())?;
            Some((proto, lo.min(hi), lo.max(hi)))
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    const ON: &str = "# /etc/ufw/ufw.conf\nENABLED=yes\nLOGLEVEL=low\n";
    const DROP: &str = "IPV6=yes\nDEFAULT_INPUT_POLICY=\"DROP\"\n";
    const MARKER: &str = "tcp 41200 41299\nudp 59000 59099\n";

    #[test]
    fn no_warning_when_ufw_is_off_or_accepting() {
        assert_eq!(ufw_warning_from(None, Some(DROP), None, 41255, Some(59076)), None);
        assert_eq!(
            ufw_warning_from(Some("ENABLED=no\n"), Some(DROP), None, 41255, Some(59076)),
            None
        );
        assert_eq!(
            ufw_warning_from(
                Some(ON),
                Some("DEFAULT_INPUT_POLICY=\"ACCEPT\"\n"),
                None,
                41255,
                Some(59076)
            ),
            None
        );
    }

    #[test]
    fn package_rules_cover_ports_in_range() {
        assert_eq!(ufw_warning_from(Some(ON), Some(DROP), Some(MARKER), 41255, Some(59076)), None);
        assert_eq!(ufw_warning_from(Some(ON), Some(DROP), Some(MARKER), 41299, None), None);
    }

    #[test]
    fn warns_with_the_exact_command_for_uncovered_ports() {
        let warning = ufw_warning_from(Some(ON), Some(DROP), None, 41255, Some(59076)).unwrap();
        assert!(warning.contains("TCP 41255 / UDP 59076"), "{warning}");
        assert!(
            warning.contains("sudo ufw allow 41200:41299/tcp && sudo ufw allow 59000:59099/udp"),
            "{warning}"
        );
        assert_eq!(
            command_from_warning(&warning),
            "sudo ufw allow 41200:41299/tcp && sudo ufw allow 59000:59099/udp"
        );
        assert_eq!(command_from_warning("no command here"), "");
        // A port outside the BeamMMO ranges gets a rule for that port only,
        // and a covered UDP port is not mentioned.
        let warning =
            ufw_warning_from(Some(ON), Some(DROP), Some(MARKER), 50000, Some(59001)).unwrap();
        assert!(warning.contains("Run: sudo ufw allow 50000/tcp"), "{warning}");
        assert!(!warning.contains("udp"), "{warning}");
        // Missing default policy means ufw's DROP.
        assert!(ufw_warning_from(Some(ON), None, None, 41255, None).is_some());
    }
}
