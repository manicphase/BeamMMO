# 2026-12-10 — Two players behind NAT: volunteer relays and reliable UDP

Before this, two players who were both behind NAT (no UPnP, no forward) could
play only through a configured seed/host that relayed for them. Peers found via
the Mainline DHT never became relays, only `--host`/`--seed-only` relayed, and
reliable traffic (spawns, deletes, handshakes) could only use TCP or a relay.

Wire format changed: protocol `VERSION` 5 → **6** (also covers the earlier
`Connect` body). Both sides must run the same build.

## 1. Any reachable player relays

- `PeerDescriptor.relay` (bit 1 of the flags byte; bit 0 is still
  `relay_only`): "my TCP port is reachable and I forward `Relay` frames".
- `Node::set_relay_for_others(bool)`; the agent sets it every 5 s:
  `host || seed_only || (volunteer_relay && reachable_from_internet())`, where
  reachable = explicit `--public-endpoint`, a UPnP/NAT-PMP TCP mapping, a
  detected manual forward, or an internet peer already connected to us.
  `--no-volunteer-relay` opts out; `--private` and `--no-relay` imply it.
- `Node::relay_for(target)` picks, in order:
  1. the connected peer that introduced the target (`Candidate.via`): it is
     connected to both of us, if it volunteers;
  2. a configured hub (`relay_via`, normally the seed);
  3. the nearest connected volunteer we reach over TCP.
  Every old `relay_hubs().first()` site uses it. Relayed frames are addressed to
  the hub's peer id, so the transport reuses the open connection.
- A relay that leaves is forgotten (`forget_relay`), so its targets re-pick.
- Dashboard: "Relaying for others" card with frames forwarded.

## 3. Reliable traffic over the punched UDP path (`src/rudp.rs`)

- New bodies `Rel {epoch, seq, index, count, data}` and
  `RelAck {epoch, next, bits}` (tags 21/22), only on the UDP fast path.
- Messages are split into 1000-byte fragments; window 64 in flight;
  cumulative + 64-bit selective ack; RTO from smoothed RTT (Karn), clamped
  100 ms–2 s with exponential backoff; 10 tries then the channel gives up.
- Strictly in-order delivery (a spawn cannot overtake a delete).
- Epochs: a new channel id per sender channel, receiver only switches at
  `seq 0` and never returns to a retired epoch.
- Used for a peer when a punched path exists **and** no direct TCP does
  (`tcp_direct` = peers that reached us over the main transport). Peers with
  TCP keep using TCP. Relayed peers move to UDP once punched (offloads relays).
- If the channel or path breaks, unacknowledged messages go back to the
  outbox for TCP/relay (`rel_fallback`).
- Handshake without TCP: once our TCP dials go unanswered, we send Punch + Hello
  straight to the candidate's `udp_endpoint`. A `Connect` (dial-back) request
  makes the target do the same immediately, so both NATs open. The reply
  (HelloAck) comes back on the reliable channel.
- Keepalive/punching now covers every peer without direct TCP, whatever its
  distance.
- Mainline: a second announce of the UDP port under
  `udp_session_infohash` (`id_for(session, 0x12)`). Addresses found there get
  `Node::add_transient_punch`: Punch + Hello once a second for 15 s. Two NATed
  players who find each other this way connect with no third party.
- Dashboard: "Reliable UDP" card (channels, messages sent/received, resends).

## Tests (tests/simulation.rs)
- `nat_players_connect_through_a_volunteer_relay` (also asserts they cannot
  meet without the volunteer).
- `nat_players_with_no_relay_play_over_punched_udp`: introducer does not
  relay; 1 datagram in 7 dropped; 12 multi-fragment messages arrive in order.
- `nat_players_found_only_through_mainline_meet_over_udp`.
- Both UDP tests were checked to fail with the channel or the UDP Hello
  disabled.
- `rudp` unit tests: ordering, heavy loss, give-up, epoch switching, unacked
  return.
- `InMemoryNetwork::new_datagram()` models UDP NAT: an outbound datagram opens
  the sender's NAT even if the other side drops it; `set_drop_every(n)` adds
  loss.

## Limits / not yet verified
- Punching fails between two symmetric NATs (some carrier-grade NAT and mobile
  networks). There a relay is still required: a reachable player or the seed.
- The Mainline UDP announce uses our observed public UDP port, else the local
  port, so it relies on the NAT preserving the port until a peer tells us our
  real one.
- Not yet tested on real networks.

## Symmetric NAT (birthday punching), same day

A symmetric NAT gives every destination a new public port, so the port a peer
advertises is useless to anyone else and plain punching fails. Implemented the
"birthday" technique for pairs where **one** side is symmetric:

- **Detection** (`Node::udp_nat()`: Unknown / Cone / Symmetric). Every
  `UdpProbeReply` says how a peer saw our fast-path socket. Observations are
  grouped by observed IP; two internet peers seeing different ports means
  symmetric, and the same port means cone. LAN peers (which see the LAN address)
  are never mixed with internet peers. This needs at least two internet peers
  with UDP.
  - Fix found while testing: the first `UdpProbe` was only sent once the 5 s
    interval had passed since t=0, and a punch had already opened the path by
    then, so probes never ran. "Never sent" now counts as due, and established
    paths are kept alive with `UdpProbe` instead of `Punch`. That refreshes the
    observation every 10 s.
- **Descriptor flag** `udp_hard` (flags bit 2) tells peers our NAT is symmetric.
- **Spray** (symmetric side, toward a cone peer it cannot reach):
  `Transport::spray(to, 256, punch)` keeps 256 extra sockets sending to the
  peer, so our NAT holds 256 mappings. This repeats every 2 s for a 25 s
  window. Spray sockets idle for 30 s close; at most 512 exist.
- **Probe** (cone side, toward a symmetric peer): Punch sent to ports on the
  peer's IP, 4 per tick (about 200/s in the agent). It tries ±16 around the last
  known port first, then a full permutation of 1024–65535 (step 40507), up to
  1500 per window. With 256 open mappings that hits one with ~99.7% probability.
- The hit punch arrives on a spray socket and is reported as `src#tag`
  (`split_tag`). The answer leaves through the same socket, and that tagged
  address becomes the fast path. Hello and the reliable channel then run over it.
  Observations from spray sockets are ignored.
- Windows repeat after a 60 s cooldown, three rounds at most.
- **Symmetric ↔ symmetric** cannot be punched. Those pairs use a relay, which is
  now any reachable volunteer.

Tests: `UdpSim` in transport.rs models public IPs, ports, cone and symmetric
NAT mappings with port-restricted filtering, and loss.
- `symmetric_nat_player_meets_a_cone_nat_player_by_birthday_punching` fails
  with spraying disabled.
- `two_cone_nat_players_punch_directly` (no probes needed).
- `two_symmetric_nat_players_fall_back_to_a_volunteer_relay` (cannot punch;
  connects only with a volunteer).
- `udp_spray_sockets_send_and_answer_through_their_own_socket` uses real
  localhost sockets.

Caveats: the probe burst looks like a port scan to some ISPs and routers.
Symmetric NATs that allocate ports from a small or sequential pool are covered
only by the ±16 prediction. Not yet tried on a real carrier-grade NAT.

## Later fixes (same day)

- **STUN on the fast-path socket.** `query_fast_stun` sends to
  `stun.l.google.com:19302` and `stun.cloudflare.com:3478` through the UDP
  fast-path socket every 60 s (only with `cfg.stun && cfg.punch`, and not in
  private mode). The answer gives the NAT's public UDP mapping for that socket,
  which goes into the descriptor and the NAT observations.
- **`prefer_public`**: a LAN or private address never overwrites a known
  public UDP endpoint.
- **Transient punches** (from Mainline UDP announces) now repeat every 2 s,
  60 times (2 minutes), not just a few times.
- **NAT detection**: probes and keepalives were due "5 s after the last send",
  and with no send yet they never fired. Now they're due immediately. Keepalives
  are `UdpProbe`s, so detection keeps getting observations.
- **`--no-relay`** now sets `NodeConfig.use_relays = false`. Before, it only
  turned off the hub config, and volunteers were still used.
- **Rel epoch** mixes in wall-clock nanoseconds, so a restarted agent never
  reuses its old epoch.

## Real-network test (2026-12-10)

Windows (192.168.1.25, behind home router A, public 198.51.100.20) and Ubuntu
(192.168.0.15, behind router B, public 198.51.100.10) are on different
networks (public addresses here are placeholders). All test agents used gridmap_v2,
`--no-port-forward --no-relay --no-peer-cache --no-config --no-ai-traffic`.

1. **Introducer.** Ubuntu ran a third agent `Intro`
   (`--no-volunteer-relay`, UPnP mapped 198.51.100.10:41296). Windows A and
   Ubuntu B both seeded from it. Results:
   - A↔B connected with `fast=true` and `relayed=false`.
   - Rel messages: A sent 11 and received 12; B sent 13 and received 11. No
     retransmits.
   - Intro `relay_forwarded = 0`.
   - STUN gave A `198.51.100.20:59095` and B `198.51.100.10:59097`.
   - All three detected `udp_nat = cone`.
2. **Mainline only**: no seed, no peer cache, `--bt-dht`, key `nattest2`.
   - A and B found each other through the Mainline UDP session announce and
     connected within 15 s of starting.
   - The link was `fast=true` and `relayed=false`, with rel 3/4 and 4/3, no
     retransmits or failures.
   - Both detected cone NAT, and no spraying was needed.

Not yet tried for real: a symmetric NAT or CGNAT (for example a phone
hotspot), and a game session with real cars over this path.
