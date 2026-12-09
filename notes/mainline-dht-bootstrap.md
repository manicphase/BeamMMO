# Optional Mainline DHT bootstrap

Enabled with `--bt-dht` (disabled by default). Not used in private mode.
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
- Found peers go to `Node::add_bootstrap_seed`; they are reported again after
  10 min in case the player rejoined. A DHT result is only an address hint;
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
- Live, against the public DHT:
  `cargo test --lib mainline_live -- --ignored --nocapture`.
  2026-12-09 on Windows: 93 IPv4 nodes, 36 replies, 8 announces in ~10 s,
  external IP learned; 0 IPv6 nodes (no IPv6 route on that LAN).
- Dashboard → DHT panel: Mainline nodes (v4/v6, timeouts), announces (port),
  serving (queries answered, peers stored), external IP.
