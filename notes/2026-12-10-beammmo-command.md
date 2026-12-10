# `beammmo` command (0.3.3)

Date: 2026-12-10. Packaging-only release; no wire or agent behavior change.

The product is BeamMMO (three m's), but the 0.3.2 `.deb` only installed
`/usr/bin/beammo`. 0.3.3 installs both:

    /usr/bin/beammmo -> /opt/beammo/start-agent.sh   # canonical
    /usr/bin/beammo  -> /opt/beammo/start-agent.sh   # kept as an alias

The desktop entry now uses `Exec=beammmo`, and `packaging/README.txt` tells
Linux users to run `beammmo`. The Debian package name, `/opt/beammo` prefix and
config paths are unchanged so 0.3.2 upgrades in place.

For the current user, `~/.local/bin/beammmo` is also symlinked to
`/opt/beammo/start-agent.sh`; `~/.local/bin` is already on PATH, so the command
works without reinstalling.

## 0.3.3 build

Version bumped in `p2p-engine/Cargo.toml` (+ `Cargo.lock`),
`packaging/build-installers.sh`, `packaging/linux/control`,
`packaging/windows/BeamMMO.nsi`, `packaging/README.txt` and
`packaging/windows/BeamMMO.cmd`.

Built 2026-12-10 22:59 UTC; the artifacts in `releases/v0.3.3` match:

    123d4805c950ee0df9ef3d8ceb62bd63eb6b345dd1a3ed0ab44285b6052a6c14  BeamMMO-Setup-0.3.3_standalone.exe
    ac8381959fec0cb705412f4172a1e7964bb5b10d5bf14d6aaf8163c25d1ad41f  beammo_0.3.3_standalone_amd64.deb

The authoritative copy is `releases/v0.3.3/SHA256SUMS-0.3.3.txt`.

The built `.deb` was inspected: both `/usr/bin/beammmo` and `/usr/bin/beammo`
are present, `Exec=beammmo`, and the packaged agent reports `0.3.3`.
