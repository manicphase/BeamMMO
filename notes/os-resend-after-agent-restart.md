# Re-announce local Os after launcher reconnect

Problem: if the BeamMMO agent restarts while BeamNG is already running, BeamNG
does not emit a fresh `onVehicleSpawned`. The agent receives `Zp` positions but
`local_spawns` stays empty (`locals[].spawned=false`), so its snapshots carry no
`Os` car config and peers cannot render it.

Fix:
- `MPVehicleGE.resendLocalVehicles()` iterates loaded local vehicles and calls
  the existing `sendVehicleSpawn()` without deleting or respawning them.
- `BeamMMONative` detects launcher false->true transitions and calls it once.

**2026-12-09:** this fix never worked. `veh.isLocal` does not exist on
`getAllVehicles()` scene objects, so the logs always say "re-announced 0".
It is fixed in `notes/2026-12-09-join-missing-os-reannounce.md`, which also adds
the agent-driven `Oa:` request.
