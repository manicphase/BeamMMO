# Anchor-aware peer tiers

Symptom:

```text
Drop55   5.9 m   send none      recv lowfreq
Drop50 857.4 m   send realtime  recv realtime
```

The dashboard displayed anchor-transformed vehicle distances, but the node still
ranked peers by their raw P2P descriptor positions. On BeamNG.Earth those are in
different floating-origin frames.

Fix:

- `PeerState` has an optional `position_override`.
- The agent receives each peer's anchor and converts the peer's raw descriptor
  position into its own local frame using `geodesy::transform_world_position`.
- `Node::recompute()` and radius/expiry calculations use the effective position.
- The wire descriptor stays raw; no protocol change.
- Overrides are refreshed on remote anchor changes, local anchor changes, peer
  movement events, and cleared on session reset.
- Unchanged periodic anchors still do not replay spawns.

Verified after agent restart:

```text
Drop55   5.9 m  send realtime  recv realtime  active
Drop54 190.4 m  send realtime  recv realtime  active
Drop56 212.3 m  send realtime  recv realtime  active
Drop50 857.4 m  send none      recv none      inactive
```
