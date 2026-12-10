# Hierarchical quadtree location lookups

Date: 2026-12-10. Released as 0.3.2.

## Why

`FindNode` returns at most `K = 8` contacts per response. The old lookup had
one target and the location announce only used the population estimate from
already-known keys, so a crowded parent cell could hide nearer children:
a cell with ten players returned eight, and the remaining five in a child
cell were never explicitly queried.

## What changed

* `RoutingTable::closest()` now selects the nearest `K` from all known
  members, not only the K-most-recent per distance bucket, so a crowded cell
  cannot hide a nearer child behind newer contacts.
* `dht_closest()` always merges connected peers with routing contacts before
  sorting and truncating to `K`; a connected child missing from the routing
  view is no longer dropped.
* `dht::cell_level(key, known, 8)` finds the smallest **single** cell
  containing us with at least eight known players.
* `dht::cell_center(key, level)` produces a target inside that cell;
  `cell_contains()` checks responses; `next_cell_level()` decides whether to
  refine.
* Active lookups are now a map keyed by target: the exact location key plus a
  cell hierarchy. A `FindNodeResponse` with a full `K = 8` response starts the
  child cell containing us; each child response is filtered to that cell, and
  candidates are merged/deduped by peer id.
* Refinement stops when:
  - the response contains fewer than `K` peers,
  - the cell reaches `CELL_QUERY_MIN_LEVEL = 10` (about 10 m at 1 cm base
    cells, so the search never drills to square centimetres),
  - or `CELL_QUERY_MAX_STEPS = 4` child levels below the starting cell.
* At most `MAX_DHT_LOOKUPS = 6` lookups are active (exact + start cell + four
  children). Each still uses `ALPHA = 3` and up to `MAX_LOOKUP_QUERIES = 32`.
* The hierarchy is skipped when fewer than eight players are known: sparse
  swarms continue to rely on the exact-key lookup and Locate. The `Locate`
  corner cells are unchanged.

## Worked example

With 20 known players, a render cap of 5 and eight players in our cell:

1. Start cell level from `cell_level(..., 8)`; a parent with ten known players
   returns its nearest eight (`K`).
2. The response is full, so the lookup starts the child containing us; it
   returns the five players there (all of them, under the cap).
3. The union is deduped and used for injection; the render cap still shows
   the nearest five.

If the parent cell had only seven, the response would not be full and there is
no child query; the exact-key lookup and Locate continue independently.

## Limits

* A FindNode response has no total count, so "full" is inferred from exactly
  `K` returned contacts. A cell with more than eight can be missed if every
  responder reports fewer than eight.
* Only the child containing us is queried, not all four children; peers in a
  different child are reached through the corner `Locate` hints or the exact
  lookup.
* This is a routing/lookup change only; no wire-body change.

## Verification

`cargo test --lib` 97 passed, 4 ignored. `cargo test --test simulation` 26
passed. `cargo test --test agent_bridge` 16 passed. New tests cover nearest
selection from a crowded bucket, single-cell level/centre/contains, the refine
step floor/depth, starting a cell lookup at its centre without duplicating it,
and — end to end through `handle_inbound` — a full eight-peer cell response
starting the child lookup while a seven-peer response does not.

## 0.3.2 release build

Version bumped in `p2p-engine/Cargo.toml` (+ `Cargo.lock`),
`packaging/build-installers.sh`, `packaging/linux/control`,
`packaging/windows/BeamMMO.nsi`, `packaging/README.txt` and
`packaging/windows/BeamMMO.cmd`.

Built 2026-12-10 22:46 UTC with the same unpacked toolchain as 0.3.0/0.3.1;
the artifacts in `releases/v0.3.2` match:

    67c999909af9e60c246c925bab32c5a01ab5e10e0cc150f3080bdd2dc3171948  BeamMMO-Setup-0.3.2_standalone.exe
    e4f8b436585f3ea683b1837f75432ed8fe41d4b0afd9fdcd4521b5af0bc73b1c  beammo_0.3.2_standalone_amd64.deb

The packaged `.deb` reports `Version: 0.3.2~standalone`, includes the
`postinst`/`postrm` ufw scripts, and its agent smoke test reports `0.3.2`.
