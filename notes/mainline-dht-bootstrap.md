# Mainline DHT bootstrap

**Always on** since 2026-12-09, except in private mode, which must not publish
its address. `--no-bt-dht` exists only for tests/offline (the `agent_bridge`
tests pass it). The saved-config `bt_dht` field and the dashboard toggle were
removed; an old config's `"bt_dht": false` is ignored.
Code: `p2p-engine/src/mainline.rs` (`Dht` = protocol state, no I/O;
`spawn` = background thread).

## What it does

- Session infohash = `id_for(session, 0x11)` (`session_infohash`). This is a
  wire contract: every build must derive the same value, or players on
  different builds will not find each other.
- Node id is **random per process**. Before 2026-12-09 it was derived from the
  session, so every player on the same map had the *same* DHT node id.
- One UDP socket per family: `0.0.0.0:0` (BEP 5) and `[::]:0` (BEP 32,
  `nodes6`, 18-byte values). Bootstrap routers: `router.bittorrent.com`,
  `router.utorrent.com`, `dht.transmissionbt.com`, `dht.libtorrent.org:25401`.
- Lookup every 60 s: iterative `get_peers`, ALPHA=3 in flight, 4 s timeout,
  48-query budget, and it stops early once the K=8 closest nodes found have
  all answered.
  Then `announce_peer` to the 8 closest answers that gave us a token.
- Announced port = the **public TCP port** (NAT-PMP/UPnP mapping or explicit
  public endpoint), else the bound P2P port. A NAT report that changes it
  calls `Handle::set_announce_port`, and we announce again.
- Full DHT node: answers `ping`, `find_node`, `get_peers` (tokens + stored
  values), `announce_peer` (token-checked, 30 min TTL, 256 hashes × 100 peers),
  error 203/204 otherwise. Responses carry the BEP 42 `ip` field; we learn our
  external IP from other nodes' `ip` field and use it to filter our own entry.
- A peer that announces our session infohash **directly to us** is also
  reported to the runtime.
- Routing table capped at 512 nodes (keeps those closest to the infohash);
  nodes drop after 2 timeouts; stale nodes (>15 min) are pinged each cycle.
- Found addresses go to `Node::add_transient_seed`, **not** `add_bootstrap_seed`:
  - up to 3 Hello + BootstrapRequest attempts, 2 s apart, then forgotten;
  - an answer (HelloAck matched by a per-address nonce) hands the peer to the
    normal peer logic and forgets the address;
  - never added to `bootstrap_seeds` or `relay_via` (no permanent re-Hello,
    not a NAT relay), and the peer is excluded from the on-disk peer cache;
  - at most 64 pending; dashboard "Mainline dials" = answered / gave up / pending.
  The Mainline thread reports an address again after 10 min, so a player who
  is still announcing is found again. A DHT result is only an address hint;
  the BeamMMO Hello/session handshake decides. Some public nodes return junk
  values, so occasional `Mainline DHT peer …` dials that never connect are
  normal.
- Dropping the `Handle` (map change, toggle, shutdown) stops the thread.
  Before, the old thread kept running after a map change.

## Not implemented

- BEP 42 node-id restriction (our id is random, not derived from our IP).
  Some strict nodes may give us less trust. Lookups still work.
- BEP 44 (mutable items), BEP 51 (sample_infohashes).

## Tests

- `cd p2p-engine && cargo test --lib mainline` (8 offline tests).
- `cargo test --test simulation mainline_addresses` (transient dial: reachable
  address connects and is not stored; dead address dropped after 3 tries).
- Live, against the public DHT:
  `cargo test --lib mainline_live -- --ignored --nocapture`.
  2026-12-09 on Windows: 93 IPv4 nodes, 36 replies, 8 announces in ~10 s,
  external IP learned; 0 IPv6 nodes (no IPv6 route on that LAN).
- Dashboard → DHT panel: Mainline nodes (v4/v6, timeouts), announces (port),
  serving (queries answered, peers stored), external IP.

## First map of a run (fixed 2026-12-09)

Launchers do not pass `--map`, so the agent starts with an empty map and the
swarm key `map_<key>`. The first `BMMap` used to update `cfg.map` without
swapping the swarm (an `old_name != "map"` guard), so a run's first map was
shared by players on *any* map, and could never match a hub's `--map` session.
Now every map-name change, including the first, calls `swap_swarm`, which:

- keeps the P2P TCP port (seeds pointing at a host stay valid);
- keeps the **public** endpoint: an explicit `--public-p2p-endpoint`, or the
  NAT-mapped TCP address while the port is unchanged (before, a swap fell back
  to `lan_ip:port`, which hid internet players after any map change);
- asks the NAT worker to map the new ports again (`request_port_mapping_after_swap`);
- restarts Mainline on the new session.

Test: `agent_bridge::first_map_of_a_run_joins_that_maps_swarm` (Alice starts
with no map, gets `BMMap` Italy; Carol starts on Italy and seeds from Alice;
they only meet if Alice swaps). Fails with the old guard.
