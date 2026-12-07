# DHT-style location announcements

Each agent periodically (5 s) announces a 64-bit location key.

## Key construction

- BeamNG.Earth: convert local `x,y,z` through the local anchor to WGS84
  geodetic, then quadtree-encode 22 bits of longitude and 22 bits of latitude
  (44 significant bits).
- Standard maps: quadtree-encode local `x,y` at 10 m cells, 22 bits per axis.
- Keys are only compared within the same session/map key.

## Routing

New control body:

```text
Locate { origin descriptor, key, ttl }
```

- `Node::announce_location` sends to the three known peers with the smallest
  XOR distance to the target key.
- Each receiver forwards to up to three peers whose keys are strictly closer to
  the target than its own key.
- At the terminal peer (no closer peer, or TTL reached), it adds the announcer's
  descriptor as a candidate and queues a direct Hello.
- TTL is 4; announcements run every 5 s.
- Receiver validates that the descriptor belongs to the envelope sender.

## Compatibility

This adds body tag 17. All peers in a swarm must run a version that understands
it. Unknown bodies are ignored by older nodes, so they do not crash, but they
cannot participate in location bootstrap.

The wire peer descriptor remains in its original frame; Node's per-peer
anchor-transformed position/key overrides are local only.
