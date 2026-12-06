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

## Remaining limitation

Remote vehicle **spawn** positions (`Os`) are still raw. Position packets are
transformed by Earth, so the car should correct immediately, but a spawn far
outside the local anchor is still a risk. `mpdefer`-style spawn deferral is the
next improvement if that shows up.

## Files

- `p2p-engine/src/agent/app.rs` — Anchor wire message.
- `p2p-engine/src/agent/runtime.rs` — anchor store/relay and bngeAnchors event.
- `p2p-engine/assets/beammo-native.zip`
  - `lua/ge/extensions/BeamMMOEarth.lua`
  - `scripts/modScript.lua`
