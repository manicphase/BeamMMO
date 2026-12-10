# Playing when only one side has its TCP port open

Date: 2026-12-10. Status: implemented in source and tested in simulation. Not
yet tried between real NATed machines.

## What already worked
- `TcpTransport` replies to a peer over the socket that peer opened
  (`peer_conns`, `learn`), so once the NATed side dials the open side, every
  feature works both ways over that one connection: Hello, spawns,
  snapshots, deletes, chat, DHT, positions.
- The NATed side finds the open side by itself through Mainline (lookups
  every 60 s) and through its own FindNode lookups.

## Gaps fixed
1. **Only the open side learns of the NATed one.** This happens through
   gossip, a FindNode result or a Locate terminal. The open side's dials fail
   and nothing asks the NATed side to dial back. Fixed with connection
   reversal:
   - `Body::Connect { target, requester, ttl }` is new wire tag 20. Older
     agents drop it as an unknown tag.
   - Each candidate records `via`, the connected peer that introduced it
     (Gossip, BootstrapResponse, FindNodeResponse, Locate). After
     `RELAY_HELLO_AFTER` (2) unanswered dials, the node sends `Connect` to
     `via`. Requests are at least 3 s apart, at most 5 per candidate, so two
     NATed peers stop asking.
   - Forwarding: deliver if connected to the target. Otherwise use
     `reverse_routes`, learned from the previous hop of each forwarded Locate
     and kept for 60 s, with TTL 4.
   - Receivers accept `Connect` only from connected peers, or from the
     requester itself, and handle at most 16 per tick.
   - The target adds the requester as a candidate that is dialled whatever
     its distance, and dials it immediately.
2. **Manual port forward is never advertised.** Without a UPnP/NAT-PMP
   mapping the agent advertised `<lan ip>:<port>`. Gossip and `Connect`
   therefore pointed others at an address they cannot dial. Now:
   - `TcpTransport` notes an accepted connection from a public IP
     (`is_public_ip`, exposed as `Node::public_inbound_seen`).
   - `detect_forwarded_port` (on the 5 s tick) then advertises
     `<external ip>:<p2p port>`. The external IP comes from STUN/NAT-PMP or
     the Mainline `ip` field. The address is kept across map swaps.
   - Log: `TCP port N is reachable from the internet (manual forward):
     advertising IP:N`.

## Tests
- `transport::tests::nat_peer_is_reachable_only_after_it_dials_out`: new
  `InMemoryNetwork::attach_nat`, which accepts traffic only from peers it
  dialled.
- `transport::tests::public_ip_classification`
- `simulation::open_peer_asks_a_nat_peer_found_by_findnode_to_dial_back`
- `simulation::connect_request_follows_the_locate_path_back_over_two_hops`
- `simulation::two_players_play_when_only_one_has_its_tcp_port_open`

With `reverse_due` forced to false, the two `Connect` tests fail. With it
restored, they pass. On the dashboard, the "Dial-back requests" card shows
`dht.connect_sent/forwarded/answered`.

## Limits
- Two peers with no open port still need a relay hub.
- A failed TCP dial blocks the tick for up to 150 ms
  (`connect_timeout`). It is rate-limited to once per 10 s per address.

## Sync incident, same day
The file sync replaced `runtime.rs` and `web.rs` with the other session's
versions (commits `bf1d62c` map browser, `e209871` 0.2.0). This session's
edits were left in `* (conflicted copy 2026-12-09 …).rs`. They were
three-way merged with base `0a4b39e`. The only conflicts were the removed
`SetBtDht` toggle next to the new `RefreshMaps` action; `RefreshMaps` was
kept. Pre-merge files are in `backups/sync-merge-2026-12-10/`.
