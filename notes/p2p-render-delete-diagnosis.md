# P2P vehicle render / delete diagnosis

## Current state (2026-12-02)

- Both machines run the 0.0.x P2P agent; Windows standalone BeamNG is at
  `C:\Program Files (x86)\BeamNG.drive\BeamNG.drive.exe`.
- Ubuntu runs BeamNG from Steam (Vulkan); Windows runs the standalone
  BeamNG (Direct3D11).
- Position data is absolute, not delta encoded:
  - `Zp` JSON contains full `pos`/`rot`/`vel`.
  - `PositionState` carries `entity`, `vid`, `seq`, and the full JSON.
  - Receivers must ignore `seq < last_seq` to prevent stale reordering.
- Snapshots are rebroadcast every 5 seconds to active peers.

## Symptom

Ubuntu receives the Windows car spawn:

```text
Os:USER:WorkLaptop:2-0:{... "pos":[776.11,739.75,179.43] ...}
```

But the Ubuntu BeamNG log then shows:

```text
MPVehicleGE.Player:delete| Removing player WorkLaptop (2)!
MPVehicleGE.Vehicle:delete| Vehicle 2-0 deleted!
```

So the vehicle reaches BeamNG but is deleted during the spawn/sequence.

There is also an earlier MPVehicleGE Lua error:

```text
getServerVehicleID| can't get server id from 17828
sendBeamstate at line 1343 of MPVehicleGE.lua
```

## Important IDs

- Windows local game vehicle: `vid: 0`, peer pid `2` (server ID `2-0`).
- Ubuntu local game vehicle: `vid: 47695`, peer pid `0`.
- The Windows car's `vid: 0` is not the problem by itself; server IDs are
  `pid-vid`, but MPVehicleGE must not treat `vid: 0` as its local vehicle.
- Entity IDs are the stable key for remote cars; BeamNG `vid` is only the
  local game id.

## Next investigation

1. Determine whether the delete originates in a remote `AppMsg::Delete`
   (for example `LauncherGone` on Windows) or in MPVehicleGE itself.
2. Separate "vehicle removed" from "owner disconnected":
   - owner disconnect must delete all of that owner's rendered vehicles;
   - a transient spawn/delete race must not remove a car that has a newer
     snapshot/spawn.
3. Add a tombstone/grace period or sequence to Spawn/Delete so a stale
   Delete cannot kill a newer absolute spawn.
4. Re-test with both agents at the same build, Windows already in Italy,
   then Ubuntu spawning afterward; verify the Windows car remains rendered
   for more than one 5-second snapshot cycle.

## Live endpoints

- Ubuntu dashboard: `http://127.0.0.1:8430/`
- Windows dashboard: `http://192.168.0.47:8420/`
- Ubuntu host seed: `192.168.0.15:41255`; public `198.51.100.10:41255`
- Windows game launcher: `C:\Program Files (x86)\BeamNG.drive\BeamNG.drive.exe`

## Windows install

The project is synced at `C:\BeamMMO`; the agent must be built with the
Windows target and copied over `%LOCALAPPDATA%\BeamMMO\beam-p2p-agent.exe`.
