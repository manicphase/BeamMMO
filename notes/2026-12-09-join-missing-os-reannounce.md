# Remote car not rendered on join, only after the owner spawns a new car

Date: 2026-12-09. Status: **fixed in source, needs an in-game confirmation**.

## Symptom
Joining a session, the other player's car stays invisible until that player
spawns a new car. Spawning a new car always works.

## Evidence
Windows agent log (`%LOCALAPPDATA%\BeamMMO\agent-0.1.18-nocache.out.log`):
HostPlayer (d87e17caea46) was driving vid 28199 (positions seq 1783+), yet every
snapshot he sent had no spawn record:

    app from d87e17caea46…: Snapshot { name: "HostPlayer", ..., spawns: [], positions: [PositionState { ... vid: 28199, seq: 1783 ...
    app from d87e17caea46…: Spawn { name: "HostPlayer", ..., vid: 30210, ...      <- only when they spawned a NEW car

Windows `beamng.log`: local car sent at 36 s, remote car only at 231 s
(`applyVehSpawn ... 2-30210`). Another run: 51 s vs 906 s. Every game log shows:

    BeamMMONative.BeamMMO| re-announced 0 local vehicle(s) after launcher connect

## Cause (the bug is on the sender's side)
1. When a level loads, BeamNG spawns the player's car and `Os` is sent at once.
   BeamMMONative polls the map every 2 s, so `BMMap:` arrives *after* that `Os`.
   The agent's map swap clears `local_spawns`. From then on the agent has `Zp`
   positions but no `Os` for the car, so its snapshots carry `spawns: []`.
   Peers track the car but cannot render it.
2. The recovery path never worked. `MPVehicleGE.resendLocalVehicles()`
   (called 3 s after a map change and on launcher connect) tested `veh.isLocal`
   on BeamNG scene objects from `getAllVehicles()`. Those objects have no such
   field, so it always re-sent 0 vehicles.
3. A new car works because it emits a fresh `onVehicleSpawned` → `Os`.

## Fix
- `p2p-engine/assets/beammo-native.zip` → `lua/ge/extensions/MPVehicleGE.lua`:
  - `resendLocalVehicles` looks up ownership via `getVehicleByGameID(id).isLocal`.
    It also covers a player car never echoed back (`id == be:getPlayerVehicleID(0)`),
    but never covers AI traffic.
  - New `Oa:` packet handler: re-announce local cars on agent request.
- `runtime.rs`: on the 5 s world-resync tick, if a non-traffic local vid has
  `Zp` positions but no `Os` (`missing_local_spawns`), send `Oa:` to the game
  (`request_missing_local_spawns`). The log shows:
  `local car(s) [vid] send positions but no spawn: asking the game to re-announce`
  and then `local car spawn re-announced by the game`.
- Test: `agent_bridge::car_spawned_before_first_map_report_is_reannounced`
  (sends `Os` before `BMMap`; Carol only renders Alice after the `Oa:` answer).

The original zip is backed up at `backups/beammo-native.pre-resend-fix.zip`.
The new agent rewrites `mods/beammo-native.zip` on start; BeamNG loads it on its
next start. With an old mod, `Oa:` only logs `Received unknown packet 'a'`.

## Verify in game (per AGENTS.md, not from /api/status)
Both machines need the new agent, and the game must be restarted once.
Join with the other player already driving. Then confirm:
- The joiner's `beamng.log` has `applyVehSpawn ... Spawning new vehicle` for the
  peer's existing car within ~10 s of joining.
- The sender's `beamng.log` has `re-announced 1 local vehicle(s)`.
