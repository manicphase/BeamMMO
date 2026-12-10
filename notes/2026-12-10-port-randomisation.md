# Why P2P ports changed on every restart

Date: 2026-12-10. Released in 0.3.4.

## Cause

`~/.config/beammo/config.json` contained:

    "p2p_port": 0,
    "p2p_udp_port": 0

In `AgentConfig`, 0 means "pick an ephemeral port". `bind_in_range()` tries the
requested port first, so `bind(0)` makes the OS allocate a random free port and
the function returns immediately; the 41200-41299 / 59000-59099 range is never
consulted. Every restart therefore got new ports (39653/55464, then 43513/38231,
...), and because those are outside the .deb's ufw range, the dashboard showed
a firewall warning and the copy box.

The 0 values were test pollution: `--no-config` only disabled *loading*, not
*saving*. An `agent_bridge` host received a fake `BMMap`, called
`AgentConfig::save()` and wrote the test values (`Alice`, `bridge-test`, ports 0)
to the real config. The same file had `key: "bridge-test"`.

## Fix

* A saved `0` now migrates to the documented package defaults (41255/59076) in
  `SavedConfig::load` and is written back. `apply_to` also refuses to override
  the existing default with 0.
* A CLI `--p2p-port 0` / `--p2p-udp-port 0` still means ephemeral; tests rely on
  that.
* `--no-config` now prevents saving as well as loading (`AgentConfig::save`
  no-ops). `hub_bridge` agents also pass `--no-config`, so tests cannot write
  the real config again.
* Restored the local config to `Dave` / `public` / ports 41255, 59076.

## Verification

Two consecutive restarts of the source build on `:8420` report the same ports:

    run1: 0.3.3 Dave public ports 41255 59076 ufw_command ''
    run2: 0.3.3 Dave public ports 41255 59076 ufw_command ''

`GET /api/status` has no ufw warning because 41255/59076 are inside the package
ranges. The copy box is therefore hidden in this configuration; it appears
again whenever the ports are not covered (custom ports or missing ufw rules).

Tests: `cargo test --lib` 100 passed, 4 ignored; simulation 26; agent_bridge 15/16 (the UDP fast-path test fails identically on the v0.3.3 baseline in this environment).

## 0.3.4 artifacts

Locally built 2026-12-10 23:17 UTC:

    ac10dc2c671663c756622a9bd85768d644149e1b4e3d7c506cf838b1e6839117  BeamMMO-Setup-0.3.4_standalone.exe
    df5662fa54da441d44f87b374aa97579cb3bd904384ed1191d39116031ed0c44  beammo_0.3.4_standalone_amd64.deb
