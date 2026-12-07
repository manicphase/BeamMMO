# Earth probe spawn diagnosis (2026-12-07)

Test host map: `/levels/beamng_earth/main.level.json`, anchor `57.970000,-3.980000`.

Findings:

- The mock Drop clients initially had no anchor. The host could not transform
  their positions, so raw cars ended up kilometres away after rebases.
- The agent now accepts the host's own `bngePose` event as an anchor fallback
  (`on_local_event`) and periodically rebroadcasts the local anchor.
- The native `BeamMMOEarth` bridge did not publish the host anchor in this
  session, so the `bngePose` fallback is the active path.
- Restarting the agent while BeamNG stayed running cleared
  `local_player_spawned`; on Earth, an anchor is now sufficient to allow remote
  `Os` injection.
- Probe1 was injected 10 m east of Dave. Host Earth status then showed
  `knownPeers=2` with Probe1 at the same anchor.
- The host game threw `MPVehicleGE.lua:1924 attempt to index local 'veh' (a nil
  value)` during the probe. Nil guard added to the native asset in 0.0.39.
  This guard requires a game/native-mod reload to take effect.

Mock-client peer-table positions still read `[0,0,0]`; the mock does not send a
P2P node position update. This is separate from the remote vehicle position.
