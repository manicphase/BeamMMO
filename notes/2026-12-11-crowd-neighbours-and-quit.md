# Crowd neighbour discovery, clean quit, spawn-gate race (2026-12-11)

Released as 0.3.5. **No wire-protocol change**: `Bye` and the
FindNode answer format already exist, so a 0.3.4 peer interoperates.

## Tracking nearby players at scale

- **Gossip shares the nearest peers** (`Node::discoverable_for`): it used to
  stop at the first `MAX_GOSSIP_SHARE` (32) eligible descriptors in HashMap
  order, a random sample in a crowd. Now it collects all eligible peers and
  keeps the 32 nearest the *viewer* (`select_nth_unstable_by`, O(n)).
- **Candidate eviction by distance** (`make_candidate_room`): at
  `MAX_CANDIDATES` (4096) it used to drop the single stalest entry per insert,
  which in a crowd can be a player right beside us. Now it drops the farthest
  `CANDIDATE_EVICT_BATCH` (512) at once; bootstrap seeds go last.
- **Far plain candidates are forgotten** (`expire_candidates`, once a second):
  non-seed, non-DHT candidates beyond 2x our gossip radius are never dialled
  (`queue_candidate_hellos` skips them), so they are dropped.
  On Earth, distance uses the remembered location key when there is one
  (`candidate_distance`); raw descriptor positions can be in the candidate's
  own floating-origin frame.
- **Mixed FindNode answers** (`dht_find_node_answer`): K/2 XOR-closest
  (keeps Kademlia's prefix progress), the rest nearest on the ground
  (`RoutingTable::closest_geo`, `dht::key_distance_sq_m`: 1 cm local cells or
  cos(lat)-scaled Earth cells with antimeridian wrap). Finds neighbours just
  across a Z-order cell boundary. Applies to cell lookups too (the responder
  cannot tell them apart); the requester still filters by `cell_contains`.
- `Node::set_earth_keys` is set by the runtime from `local_anchor`.
- New counters `NodeStats::candidates_evicted`, `candidates_pruned_far`
  (not yet on the dashboard).

Test `newcomer_driving_into_a_crowd_finds_its_nearest_neighbours`
(200 players over 600 m x 600 m, newcomer drives in): connected to 8/8 nearest
with this change, **5/8 on `87d05bf`**.

### Open: overloaded seed in a hotspot

With the default 96 KB/s upload, a seed among 200 neighbours overflows its
reliable backlog (`MAX_RELIABLE_BACKLOG`, oldest dropped first) and the
newcomer's `BootstrapRequest` answers are lost: it ended with 1 known peer and
0 candidates. The crowd test gives the seed 4 MB/s. Control replies
(Bootstrap/Gossip/FindNode answers) should probably not compete with position
traffic for the backlog.

## Clean quit and `--no-browser`

- Dashboard **Quit BeamMMO** button -> `POST /api/quit` (needs header
  `X-BeamMMO: quit`; only from the same machine: loopback or our own LAN IP,
  `web::same_machine`). `GET /api/quit` -> `{"allowed":bool}`; the page hides
  the button elsewhere (e.g. viewing Ubuntu's dashboard from Windows).
- Runtime `shutdown`: `Node::leave()` (Bye to every peer, drops everything
  else queued, later ticks only flush), 10 x 20 ms ticks, peer-cache save,
  exit 0. Peers drop our cars immediately instead of after the silence
  timeout. Before `leaving` existed, the leaver's own Hello/position sent in
  the same tick arrived after the Bye and re-added it on the peer.
- `--no-browser` = `--no-open-dashboard`. Launchers: `beammmo --no-browser
  [seed]` (other `-flags` pass through; no seed prompt without a TTY) and
  `BeamMMO.cmd --no-browser`.
- All test/tool agent launches pass `--no-browser` (web-enabled tests used to
  open browser tabs).

## Spawn exclusion race (pre-existing, fixed)

`cars_cannot_spawn_inside_local_player` failed 8/10 on `87d05bf`. Cause: the
5 m `SPAWN_EXCLUSION_M` check in `inject_remote_spawn` ran only when
`local_positions` was non-empty. Between the local `Os` and its first `Zp`,
a remote car 1 m away was injected on top of the player. Now the check also
runs when `local_player_spawned` (position falls back to the spawn position via
`node.position()`). 10/10 after the fix.

## Testing notes

- Folder sync locks `target/` PDBs (LNK1201/LNK1104). Build with
  `CARGO_TARGET_DIR` outside `C:\BeamMMO`.
- Pre-existing Windows failures: `hub::accounts` x3 and `hub_bridge` read
  `/dev/urandom`.
- Not yet verified in-game or against Ubuntu: 192.168.0.15 answered ping from
  the jump host but nothing listened on 3080/8420/8430.

## Upload default 384 KiB/s

- `DEFAULT_UPLOAD_BPS` = 384 KiB/s (~3.1 Mbit/s), was 256 KiB/s; `NodeConfig`
  default raised from 96 KB/s to match. Basis: Ookla May 2026 medians range from
  ~28 Mbit/s up (Belgium) to ~277 (France), but ~26% of EU households (37% rural)
  have no FTTP and VDSL/cable uploads are often 10-40 Mbit/s. 384 KiB/s is about
  a quarter of a ~12 Mbit/s upload and covers ~32 realtime peers at 20 Hz
  (~175 KB/s estimated) with headroom.
- `--seed-only` on the player default uses `SEED_UPLOAD_BPS` = 1 MiB/s
  (`AgentConfig::effective_upload_bps`; not saved back). Not `--host`: the
  launchers pass `--host` for every public-swarm player.
- Saved configs holding exactly 262144 (the old default) migrate on load
  (`SavedConfig::migrate_upload_default`); other saved values are kept.
- Unchanged: the AI-traffic child agent keeps `--upload-bps 262144`, and the hub
  binary has its own config.

## 0.3.5 artifacts

Locally built 2026-12-11 19:22 UTC:

    4d4fe1f3cf96fc2af4fbfff6ec332cace320b91f3ffbc8985b33d99e8bf5f82e  BeamMMO-Setup-0.3.5_standalone.exe
    41ecbbed00ed1acc272dd0ac03754fc71f8ab9e7bad205e50bbb5832a2bcea36  beammo_0.3.5_standalone_amd64.deb
