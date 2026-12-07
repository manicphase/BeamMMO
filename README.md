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

- Download and run the latest installer for your operating system
- Start BeamMMO
- In the UI that opens, in the Bootstrap & Internet section either
- - Paste a friends bootstrap address, or
  - - Make sure port forwarding is enabled on your router and make sure the button under "INTERNET ACCESS" says "Public access enabled"
    - Copy your address from YOUR BOOTSTRAP ADDRESS (it should not start 127. or 192.)
    - Send that address to your friend
- Start BeamNG and join a map (BeamNG.earth also works!)
- Meet your friend in the game
- Add as many people as you want to join your session

This mod features gossip protocols which will automatically add other seen players as potential peers, growing to unlimited players. Leaving the game will not disconnect bootstrapped peers from each other or their games. Once a critical mass of players is reached, you probably won't need to bootstrap anymore.
