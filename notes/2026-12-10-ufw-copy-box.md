# Copyable ufw rule in the dashboard

Date: 2026-12-10. Released in 0.3.4.

## UI

The dashboard's **Network ports** panel now has a hidden row that appears only
when the agent is behind ufw and the P2P ports are not covered:

    Linux firewall rule (ufw)
    sudo ufw allow 43380/tcp && sudo ufw allow 43381/udp   [Copy]

The input is read-only; the Copy button writes the command to the clipboard via
`navigator.clipboard.writeText`, with the existing prompt fallback when the
clipboard API is unavailable.

## Status field

`GET /api/status` now carries `ufw_command`, the exact shell command extracted
from `firewall_warning` (`firewall::command_from_warning`). It is empty when
there is no warning, so the UI hides the box. The message text already came
from `agent/firewall.rs`; no extra firewall probing is done.

## README

`README.md` gained an **Install on Linux** section: download the `.deb`, install
with `sudo apt install ./beammo_*_amd64.deb` (or `dpkg` + `apt-get install -f`),
run `beammmo`, and remove with `sudo apt remove beammo`. `packaging/README.txt`
has the same instructions and mentions the dashboard Copy box.

## Verification

`cargo test --lib`: 100 passed, 4 ignored. `cargo test --test simulation`: 26
passed. New tests cover command extraction and the status/UI copy elements.

Live dashboard check against a test agent on `:8448` with ufw on and ports
43380/43381:

    ufwBox display: block
    value: sudo ufw allow 43380/tcp && sudo ufw allow 43381/udp
    feedback: ufw command copied.
    clipboard: sudo ufw allow 43380/tcp && sudo ufw allow 43381/udp

Screenshot was captured at `/tmp/ufw-copy.png` (not committed).

## 0.3.4 artifacts

Locally built 2026-12-10 23:17 UTC:

    ac10dc2c671663c756622a9bd85768d644149e1b4e3d7c506cf838b1e6839117  BeamMMO-Setup-0.3.4_standalone.exe
    df5662fa54da441d44f87b374aa97579cb3bd904384ed1191d39116031ed0c44  beammo_0.3.4_standalone_amd64.deb
