# Local-player spawn gate (0.0.24)

## Problem

A late-joining Ubuntu game received remote Snapshots while the level/local
player was still initialising. `inject_remote_spawn` sent `Os` and immediately
set `vehicle.injected = true`. BeamNG discarded the early vehicle, so every
later replay skipped it as already injected.

Observed symptom:

```text
Os:USER:WorkLaptop:1-1:...
MPVehicleGE.applyVehSpawn ...
MPVehicleGE.Player:delete ... WorkLaptop
```

## Fix

- `local_player_spawned` / `local_player_vid` track whether a non-AI local
  player vehicle exists.
- `inject_remote_spawn` returns without sending `Os` while that flag is false,
  and clears `injected` so it is retried.
- A local `Os` spawn sets the flag and replays all remote vehicles.
- Map switches clear the flag; local player deletion clears it.

## Live verification (2026-12-02)

Ubuntu late-joined a running Windows game:

```text
Ubuntu remotes: WorkLaptop — 1 vehicle, rendered 1
BeamNG log:
  onServerVehicleSpawned ... WorkLaptop with ID 1-1
  applyVehSpawn ... Spawning new vehicle autobello from server
  Spawned new vehicle autobello from server with id 47522
```

The car remained rendered after >10 seconds with no following delete for 1-1.

## Remaining test issue

The `agent_bridge` integration suite still has app-transport failures; the live
two-client late-join test above passes on 0.0.24.
