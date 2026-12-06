# BeamNG.Earth floating-origin integration

## Design

BeamNG.Earth gives each player an independent floating origin (anchor lat/lon).
Raw BeamMMO positions are therefore only comparable when both players share an
anchor.

BeamMMO now carries an optional per-agent anchor:

```text
AppMsg::Anchor { lat, lon }
```

The native mod publishes it from `beamngEarth/mpanchor.own()` via:

```text
BMMAnchor:{"lat":...,"lon":...}
```

The agent stores the local anchor and remote anchors, then emits BeamNG.Earth's
existing client event with this agent's local player IDs:

```text
E:bngeAnchors:{"0":{"aLat":...,"aLon":...,"lat":...,"lon":...,"name":...}, ...}
```

BeamNG.Earth's own `mpsession`/`mpanchor` code then transforms incoming remote
vehicle position packets into the local frame.

## Vanilla compatibility

- No BMMAnchor packet is sent when BeamNG.Earth is absent (the extension
  `pcall(require, 'beamngEarth/mpanchor')` fails silently).
- The agent sends no Anchor AppMsg in that case.
- Raw BeamMMO position handling is unchanged for vanilla maps and old peers.

## Remote spawns

Remote `Os` spawn positions are transformed in the agent using WGS84
ENU/ECEF geodesy (`p2p-engine/src/agent/geodesy.rs`) before BeamNG sees them.
The spawn is deferred until both the sender's and receiver's anchors are known.
Positions and rotations are transformed; if either anchor is absent, vanilla
raw handling is used.

## Files

- `p2p-engine/src/agent/app.rs` — Anchor wire message.
- `p2p-engine/src/agent/runtime.rs` — anchor store/relay and bngeAnchors event.
- `p2p-engine/assets/beammo-native.zip`
  - `lua/ge/extensions/BeamMMOEarth.lua`
  - `scripts/modScript.lua`
