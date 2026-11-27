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
