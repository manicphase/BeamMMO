# DHT-style location announcements

The agent recomputes its 64-bit location key every 5 s. It only sends
`Locate` when it enters a different quarter-cell, plus a refresh every 30 s
(2026-12-09).

## Key construction

Two 32-bit cell coordinates, Morton-interleaved (x in even bits, y in odd
bits); `dht::join_key` / `dht::split_key`.

- BeamNG.Earth (anchored): local `x,y,z` → WGS84 via the anchor; 360° of
  longitude and 180° of latitude are each split into 2^32 steps. One base
  cell is about **9.3 mm × cos(lat) by 4.7 mm**: not square, and x is the
  shorter side above 60° latitude.
- Standard maps: local `x,y` at **1 cm** cells (`dht::LOCAL_CELL_M`, was 10 m before 2026-12-10), offset by 2^31, 32 bits per axis (±21,000 km).
- Keys are only compared within the same session/map key.

## Routing

```text
Locate { origin descriptor, key, ttl }   (body tag 17, unchanged)
```

- `Node::announce_location(key, neighbours)`: one Locate for our own key to
  the 3 peers with the smallest XOR distance, plus one Locate per neighbour
  key to the single closest peer for that key. A FindNode lookup for our own
  key starts at the same time.
- Each receiver forwards to the **one** peer strictly closer to the target
  than itself (previously up to 3, up to ~120 messages per announcement).
- At the terminal peer (no closer peer, or TTL reached) it adds the origin as
  a candidate and queues a direct Hello. TTL is 4.
- Acceptance: the first hop must come from the origin (`origin.id == from`).
  A forwarded hop must come from a connected peer with `ttl < 4`.
  **Before 2026-12-09, forwarded hops were dropped** (the check required
  `origin.id == from` on every hop), so Locate never went beyond direct
  neighbours and never bootstrapped anyone new.
- Dedup: each node remembers `(origin, key)` for 20 s and drops repeats
  (dashboard: "duplicates dropped").

## Neighbour cells (cell-boundary fix)

XOR distance on Z-order keys is huge across a quadtree boundary even for
neighbours a metre apart. So we also look up the 3 cells at level L that touch
our quarter of our own level-L cell (beside, above/below, diagonal):
`dht::corner_neighbour_keys`. Anyone within half a cell is in our cell or one
of those.

The search scale is chosen by **population, not distance**:
`dht::neighbour_level(key, known, target)` picks the smallest level L whose search
area (our level-L cell plus the 3 corner cells) contains at least
`max(max cars to render, dht::MIN_NEIGHBOUR_TARGET = 8)` known players (the
live render cap, including auto-render changes; cap 0 = unlimited uses 8). `known` =
`Node::known_location_keys()`: one key per connected peer or candidate
(peers' own position-derived keys, plus keys learned from FindNode). Busy
areas get a small search area and empty ones a wide one. With fewer than 8
players known, L = 31 (whole map).

Base cell sizes, for reading the log line
(`DHT announce … level=L (cell X×Y m, target T of N known player(s))`):

- Map-local: 1 cm. Level L cell = 1 cm × 2^L (level 10 ≈ 10 m, level 17 ≈ 1.3 km, level 20 ≈ 10 km).
- Earth: about 9.3 mm × cos(lat) by 4.7 mm (`dht::base_cell_m`), so level 19
  ≈ 4.9 km × 2.4 km at the equator.

A re-announce is triggered when `(L, dht::cell_quadrant(key, L))` changes, so
a change in the known-player count that moves L also re-announces (at most
once per 5 s tick).

## Far contacts: dialling and keep-alive (2026-12-09)

The location DHT and the interest system used to share one connection rule:
candidates beyond the gossip radius (1600 m) were never dialled, and connected
peers outside every band got no Updates and timed out after 15 s. On sparse
maps the DHT therefore could not keep any routing contacts.

- Candidates found by the DHT (the origin when we are a Locate's terminal,
  FindNode results) carry a `dht` flag and are dialled like bootstrap seeds:
  regardless of distance or `max_connections`.
- `Node::dht_keepalive`: up to 16 connected routing contacts (the K=8 closest
  by key, then the head of each non-empty bucket for spread) get a `Ping`
  every 5 s when they have been silent for 5 s. No game data is sent. Other
  DHT-dialled peers time out as before, which bounds the cost.
- Dashboard: "DHT contacts kept" (count, keep-alive pings).
- Test: `simulation::far_location_dht_contacts_are_dialled_and_kept_alive`
  (A and B 40 km apart: B dials A after A's Locate; both still connected after
  40 s). Fails without the keep-alive.

## Compatibility

No wire change. Older peers still drop forwarded hops and forward to 3 peers
without dedup; mixed swarms work, but old nodes never act as the
middle of a forwarding chain.

## Tests

- `cargo test --lib dht` (key round trip, neighbour keys across the top-level
  split, level grows until the target player count is covered, Earth cell sizes).
- `cargo test --test simulation locate` (seed forwards A's Locate to B;
  a repeat inside 20 s is dropped). This test fails with the old acceptance check.

Windows test notes (2026-12-09): `hub::accounts` unit tests and `hub_bridge`
fail on Windows (`/dev/urandom`); `agent_bridge::chat_delete_and_leave_reach_remote_players`
fails at line 701 on clean HEAD too, and leaves an orphan `beam-p2p-agent
--name "Alice (AI)"` running that locks `target/debug/beam-p2p-agent.exe`.
Run `agent_bridge` with `--test-threads=1`.

Test harness (2026-12-09): `agent_bridge` picks a game port where both TCP and
UDP bind (`free_game_port`). With `--port 0`, Windows handed out TCP ports in
57143–58042, a UDP-excluded range on this machine (`netsh int ipv4 show
excludedportrange protocol=udp`), and every agent test failed with os error
10013. Each test agent also starts an "<name> (AI)" sidecar agent that is not
stopped with it; leftover sidecars re-Hello old seed ports and can join later
tests (seen once as an extra player in `two_agents_exchange_beamng_vehicle_data`).
Kill them between runs: `Get-Process beam-p2p-agent | Stop-Process`.
