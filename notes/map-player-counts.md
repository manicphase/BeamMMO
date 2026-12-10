# Map browser: public player counts from the Mainline DHT

Date: 2026-12-09. Source: 0.2.0 working tree (dashboard change, no wire change).

## What was added

The dashboard now has a **Maps & public players** panel directly below
**Session and server key**. It lists the built-in map catalog
(`p2p-engine/src/agent/maps.rs`) and, for every map, the number of peers that
announce its public swarm on the public Mainline BitTorrent DHT (BEP 5/32).


The **Public players** card totals the known per-map counts, and the running
map is tagged **running** in the table.

* Public swarm key for a map: `<level>_public` (e.g. `italy_public`), the same
  key the dashboard already documents as the default public swarm.
* Infohash: `session_infohash(session_id("<level>_public"))` — the existing
  `mainline.rs` wire derivation (salt `0x11`), so counts are exactly the peers
  a client joining that public map would discover.
* The panel reports when the census is scanning, when it last updated, and how
  many DHT nodes/replies it saw.

## How the count works

`mainline.rs` has a second, read-only Mainline DHT participant:

* `spawn_census(targets)` starts the `mainline-census` thread.
* Every 5 minutes (and on `POST /api/maps/refresh`) it runs one `get_peers`
  lookup per map in parallel: 3 queries in flight per map, up to 24 queries per
  map, 2 s query timeout, 30 s wall-clock budget.
* Only one scan runs at a time: one `mainline-census` thread owns the `Census`
  and calls `scan()` sequentially. A refresh request that arrives while a scan
  is running is dropped (the running scan is about to publish fresh counts);
  requests during the idle gap start a scan immediately. The separate
  `mainline-dht` discovery thread is independent and handles only the local
  session.
* Distinct compact `values` endpoints are counted (canonicalised IPv4/IPv6).
  No `announce_peer` is sent, so the census never adds itself as a player.
* The routing table persists between scans; dead nodes are failed out, and the
  table is pruned to the most recently seen half at 1024 entries. Later scans
  start warm and reach the K=8 nodes that store each map's announcements much
  more reliably than a cold scan.
* A peer found by any scan stays counted for 12 minutes. One Kademlia lookup can
  miss some of the K storer nodes, so the union of the last two or three scans
  is steadier than a single lookup; the count still decays once announcements
  stop being found.
* Bootstrap routers: `router.bittorrent.com`, `router.utorrent.com`,
  `dht.transmissionbt.com`, `dht.libtorrent.org:25401`.

The thread is only started with `--bt-dht`, and only when not in private mode
and the web UI is enabled. With the DHT off the panel shows the map catalog
with `—` and "Mainline DHT is off".

## API

* `maps` object in `GET /api/status` (the panel uses the existing 1 s poll):
  `{"enabled":true,"running":false,"updated_age_ms":20902,"nodes":1097,
  "queries":402,"responses":227,"total":9,"note":"","rows":[{"id":"italy",
  "label":"Italy","key":"italy_public","players":4,"current":false}, ...]}`
* `GET /api/maps` — the same object alone.
* `POST /api/maps/refresh` — queue an immediate scan (`202 {"ok":true}`).

## Tests

Unit tests (local fake DHT node, no network):

```bash
cd p2p-engine
cargo test --lib census
```

Live checks (public DHT):

```bash
cargo test --lib census_live -- --ignored --nocapture
cargo test --lib census_live_warm -- --ignored --nocapture
```

Observed on the Ubuntu host (2026-12-09):

* Cold 3-map scan: 4/9/1 peers for small_island/italy/beamng_earth, 162 nodes,
  45 replies in 6.5 s.
* Controlled probe: two agents on `gridmap_v2_liveprobe` were counted as
  `[2]` on three consecutive probes after their first announce cycle (the
  first probe, ~10 s after start, saw `[1]` while the announce converged).
* Live host restarted on 0.1.19 at `http://127.0.0.1:8430/`. A first 20-map
  scan (fresh process, empty retention) reported 17 players in 21 s (Italy 8,
  Small Island 5, Utah 1, Derby 1, Automation Test Track 1, Garage v2 1) with
  1313 DHT nodes, 477 queries and 295 replies; the next scan's union
  reported 33 (Italy 10, Small Island 6, Garage v2 3, ...). The last restart's
  first scan reported 13 (Italy 6, plus one each on seven other maps) with
  1226 nodes, 486 queries and 284 replies. The spread is expected: different
  lookups reach different storer nodes and announcements from earlier test
  agents linger for up to 30 minutes. Counts settle as those expire.
* The same live agent's normal discovery lookup independently reported 4
  `mainline_values` for `italy_public` while the census showed 4, matching the
  two independent implementations.

The exact commands:

```bash
# Terminal 1 + 2: two test agents on one public swarm.
cd p2p-engine
./target/release/beam-p2p-agent --seed-only --name CensusPeer1   --key liveprobe --map /levels/gridmap_v2/info.json   --p2p-port 43200 --p2p-udp-port 43201 --no-web --bt-dht   --no-peer-cache --no-config --no-port-forward --no-ai-traffic
./target/release/beam-p2p-agent --seed-only --name CensusPeer2   --key liveprobe --map /levels/gridmap_v2/info.json   --p2p-port 43210 --p2p-udp-port 43211 --no-web --bt-dht   --no-peer-cache --no-config --no-port-forward --no-ai-traffic

# Probe with the expected count.
BEAM_CENSUS_KEY=gridmap_v2_liveprobe BEAM_CENSUS_EXPECT=2   cargo test --lib census_live_key -- --ignored --nocapture
```

The live host runs the new build (dashboard at `http://127.0.0.1:8430/`, or
`http://192.168.0.15:8430/` from Windows). The 8431 NeutralSeed still runs an
older build without `--bt-dht`; it does not announce and is not counted.

## Limitations

* DHT counts are approximate. get_peers only sees nodes that stored an
  announcement; a lookup can miss some of the K closest storer nodes.
* Announcements remain stored for up to 30 minutes (`PEER_TTL_MS`), so a
  player who just left can still be counted.
* Only `<map>_public` is counted. Players on a private key (`italy_mykey`),
  private mode, or with `--no-bt-dht` are not counted.
* Custom/unknown maps cannot be enumerated from the DHT, so the panel shows the
  built-in catalog only (`italy`, `beamng_earth`, the stock levels in
  `agent/maps.rs`). BeamNG.earth was added to the catalog because the
  documented quick-play flow uses it.
* A player announcing both an IPv4 and an IPv6 endpoint can be counted twice.
