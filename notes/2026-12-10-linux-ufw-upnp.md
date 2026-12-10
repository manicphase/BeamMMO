# UPnP "works on Windows but not Linux": ufw, fixed port ranges

Date: 2026-12-10. Status: implemented in source; the .deb scripts were tested
with a fake ufw. Not yet installed on the Ubuntu host.

## Diagnosis (Ubuntu host 192.168.0.15, via `ssh -J <user>@<jump-host>`)
- UPnP works. A probe agent on TCP 41299 / UDP 59099 logged
  `[nat] TCP 198.51.100.10:41299, UDP 198.51.100.10:59099 via upnp`. The
  router table (GetGenericPortMappingEntry on http://192.168.0.1:5000/ctl/IPConn)
  listed `41299 TCP -> 192.168.0.15:41299 enabled`.
- From the LAN (jump host 192.168.0.49), 41299 got no answer even on
  192.168.0.15 directly. The manually forwarded 41255 answered.
- `/etc/ufw/ufw.conf` has `ENABLED=yes`, and `/etc/default/ufw` has
  `DEFAULT_INPUT_POLICY="DROP"`. ufw drops every port it has no rule for.
  Windows Firewall allows programs, not ports, so mapped ports just work there.
- The launchers made it worse. Joiners used `--p2p-port 0 --p2p-udp-port 0`
  (random ports, never in a ufw rule) and `--no-port-forward`. Swarm swaps
  also rebound UDP to port 0.
- After the user added `ufw allow 41200:41299/tcp` and `59000:59099/udp`,
  41299 / 41210 / UDP 59010 were reachable from the LAN, and 41150 / UDP
  58999 stayed blocked.
- The router does not hairpin UPnP mappings: the public IP from inside the
  LAN answers on 41255 (manual forward) but not on 41299. Reachability from
  the internet must be tested from outside, e.g. a phone hotspot.

## Changes
- `config.rs`: `P2P_TCP_RANGE = 41200..=41299` and
  `P2P_UDP_RANGE = 59000..=59099`. The defaults 41255 / 59076 are inside.
- `runtime.rs`:
  - `bind_in_range`: a busy port inside the range falls back to the next
    free port in the range, at startup and on swarm swap. The swap now keeps
    the UDP port too.
  - External port always equals internal. If the router reports our port
    mapped to another machine (UPnP 718 ConflictInMappingEntry, or NAT-PMP
    assigning a different port), `move_conflicting_ports` binds the next free
    port in the range. It swaps it in with `Node::replace_transport` /
    `attach_fast_transport`, re-announces to Mainline, and requests the
    mapping again (at most 16 moves).
  - Log: `router maps TCP N to another machine: moved to TCP M`.
- `nat.rs`: the mapping result is `PortMap::{Mapped, Conflict, Failed}`, and
  `NatReport.tcp_conflict / udp_conflict` are new. SOAP 500 faults are now
  read, so 718 is seen.
- `firewall.rs`, Linux only: reads `/etc/ufw/ufw.conf`, `/etc/default/ufw`
  and `/etc/beammo/ufw-allowed` (all world-readable).
  - When ufw is on with a DROP/REJECT policy and the bound ports are not
    covered, it shows a warning under Router / NAT and logs
    `[firewall] ... Run: sudo ufw allow 41200:41299/tcp && sudo ufw allow 59000:59099/udp`.
  - The warning is hidden once a public peer has connected.
- Dashboard: the "P2P TCP" row now shows the advertised endpoint (UPnP
  mapping, detected manual forward, or post-swap) instead of the startup LAN
  address. A detected manual forward also counts as internet-reachable.
- Packaging:
  - `linux/start-agent.sh`: joiners use the default ports and keep
    UPnP/NAT-PMP on.
  - New `linux/postinst`: `ufw allow` both ranges, and write
    `/etc/beammo/ufw-allowed` (`tcp 41200 41299 [added]`).
  - New `linux/postrm`: on remove/purge, delete only rules marked `added`, so
    rules the user created are kept.
  - `build-installers.sh` installs both scripts (0755); `README.txt` is
    updated.

## For the Ubuntu host now
The ranges were added by hand, so there is no marker file and the new agent
will still warn. Either install the .deb, or run:

    sudo mkdir -p /etc/beammo
    printf 'tcp 41200 41299\nudp 59000 59099\n' | sudo tee /etc/beammo/ufw-allowed

## Unrelated test problem seen
One `cargo test --test agent_bridge` run left 30 `beam-p2p-agent` processes
running. Later tests then fail at random (extra players, startup
"Disconnected"). Every failing test passes alone. This was already there
before these changes; the test agents use port 0, so the range logic does
not affect them.
