# Optional Mainline DHT bootstrap

Enabled with `--bt-dht` (disabled by default).

- Derives a deterministic 20-byte session infohash.
- Runs BEP 5 `get_peers` against public bootstrap routers:
  `router.bittorrent.com`, `dht.transmissionbt.com`, `dht.libtorrent.org`.
- Announces the agent's P2P TCP port with `announce_peer`.
- Parses compact `nodes` and `values`; discovered endpoints are fed into
  `Node::add_bootstrap_seed`, so normal BeamMMO Hello/session validation still
  applies.
- No seeded trust: a DHT result is only an address hint.
- No protocol change to BeamMMO; all peers may use the option independently.
- Not used in private mode.
