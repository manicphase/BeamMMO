# BeamMMO

A peer-to-peer netcode experiment for BeamNG.drive: every player runs a local
BeamMP-compatible "server" and the players' games exchange vehicle data directly,
using distance bands and available bandwidth to decide what to send.

The implementation lives in [p2p-engine](p2p-engine/README.md) — see that README
for the architecture, build/run instructions and the BeamNG/BeamMP setup.

* Rust crate: `p2p-engine` (`p2p-netcode` library, `beam-p2p-agent` binary)
* Live debug dashboard while the agent runs: `http://127.0.0.1:8420/`
* Automatic port forwarding (NAT-PMP/UPnP), UDP hole punching and a persistent
  peer cache for seedless restarts
* Separate upload/download bandwidth targets with three dynamic radii per
  direction (each radius gets one third of its direction's budget)
* A public VPS hub (`beam-p2p-hub`) for bootstrapping, NAT relaying and optional
  IP-hiding private proxying, with a toggleable account requirement
* Original design notes: [Plan overview.md](Plan%20overview.md)
* Tests: `cd p2p-engine && cargo test`

# Quick play

1. Download and run the latest installer for your operating system
   (`BeamMMO-Setup-<version>.exe` on Windows, `beammo_<version>_amd64.deb` on
   Linux).
2. Start BeamMMO. When it asks for a seed, just press Enter. The dashboard
   opens in your browser.
3. Start BeamNG.drive (from Steam, or the dashboard's Launch BeamNG button).
   The BeamMMO mod is installed and enabled for you.
4. Load a map in Freeroam (BeamNG.earth also works!).
5. Everyone else on the same map finds you automatically, and you meet them in
   the game.

There are no addresses to swap and no port forwarding to set up. The agent
finds the other players on your map through the BitTorrent Mainline DHT, then
connects to them directly, punching through home routers where it can. If two
players can't reach each other directly, another player who can reach both
relays for them.

Each map is its own session. To play only with friends, set the same server key
in the dashboard's "Session and server key" panel. Players see only others with
the same map and key.

If Mainline is blocked on your network, you can still paste a friend's bootstrap
address into the dashboard's "Bootstrap & internet" section. Once you're
connected, gossip adds every player you see as a peer, so the swarm keeps
growing, and leaving the game doesn't disconnect other players from each other.
