# BeamMMO agent instructions

## Project layout

- `p2p-engine/` — Rust P2P agent (`beam-p2p-agent`) and protocol code.
- `p2p-engine/src/agent/app.rs` — application messages, entity IDs, positions.
- `p2p-engine/src/agent/runtime.rs` — game/P2P bridge, rendering, deletion.
- `packaging/` — Linux and Windows packaging.
- `notes/` — diagnosis and test notes. Keep it current.

## Current protocol invariants

- Every vehicle has a stable 128-bit `EntityId`; remote maps use it as the key.
- BeamNG `vid` is local to one game and is used only for formatting game commands.
- Position data is absolute (`Zp` full JSON), never delta encoded.
- `PositionState.seq` is monotonic per entity; ignore stale/out-of-order frames.
- Spawn/Snapshot/Position replay must work when a peer joins after the local car
  already spawned.
- Owner disconnect must remove all rendered vehicles for that owner.
- A transient Delete must not permanently remove a vehicle while a newer
  snapshot/spawn for that entity still exists.

Current source: **0.0.23** (`47e5953`, “Periodic world snapshot resync for late
joiners”) unless `git fetch` shows a newer `standalone` commit.

## Known issues (open)

- **Ubuntu late-join delete:** Ubuntu receives
  `Os:USER:WorkLaptop:2-0`, then MPVehicleGE deletes `WorkLaptop 2-0`
  (`Vehicle:delete`). This is **NOT fixed** until the Ubuntu `beamng.log`
  contains a stable `applyVehSpawn` for `serverVehicleID 2-0`
  (“Spawning new vehicle … from server”) with no following delete for `2-0`,
  and the car stays rendered for **>10 s**. Do not mark it fixed from
  `/api/status` counts alone.
- **Host snapshot can omit its own car:** if the host's local car is classified
  into `traffic_vids` (duplicate/AI spawn), `build_snapshot` sends
  `spawns: []`, so late joiners only get positions and cannot render it.
- **Sender has positions but no Os (2026-12-09, fixed in source):** a car spawned
  before the first `BMMap` lost its `Os` in the map swap, and
  `resendLocalVehicles` always sent 0. The agent now asks the game with `Oa:`. See
  `notes/2026-12-09-join-missing-os-reannounce.md`; it still needs an in-game check.

## Testing

- Unit tests: `cd p2p-engine && cargo test --lib`.
- Build Linux: `cargo build --release`.
- Build Windows from Windows: `cargo build --release --target x86_64-pc-windows-gnu`.
  This target needs a mingw-w64 GCC linker (rust-lld alone lacks the import
  libraries). Install to `%LOCALAPPDATA%\BeamMMO\beam-p2p-agent.exe`.
- Windows BeamNG standalone path:
  `C:\Program Files (x86)\BeamNG.drive\BeamNG.drive.exe`.
- **Late-join test (Windows-first):** have Windows in Italy with its player car
  spawned and the agent connected; then start/restart the Ubuntu game and watch
  the Ubuntu `/api/status` for `WorkLaptop` rendered over >10 s. Check the Ubuntu
  `beamng.log` for `applyVehSpawn` (stable) versus `Vehicle:delete`.
- Also test the reverse order (Ubuntu first, Windows late-joins) and owner
  disconnect cleanup.
- Do not claim rendering works from `/api/status` counts alone; confirm the
  BeamNG log contains a real `applyVehSpawn` for the remote car.

## Working state

- Ubuntu host: dashboard `http://127.0.0.1:8430/` on the host; from Windows
  `http://192.168.0.15:8430/`.
- Windows: dashboard `http://192.168.0.47:8420/`; synced source `C:\BeamMMO`.
- Keep versions identical on both sides when changing the wire protocol.
- Record important diagnoses, exact commands and log lines in `notes/`.
