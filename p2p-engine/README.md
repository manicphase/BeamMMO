# BeamMMO — peer-to-peer netcode for BeamNG.drive

`p2p-engine` is a distance- and bandwidth-aware P2P netcode engine plus a bridge
that makes BeamNG.drive (with the BeamMP client mod) join a single, serverless
swarm.

Instead of every player's game talking to one central BeamMP server, every
player runs a `beam-p2p-agent`. The agent pretends to be a BeamMP server to the
local BeamMP Launcher/game, and talks to the other agents directly (or through a
relay seed). Interest is decided by three dynamic upload and three download radii
around each player, so a map can hold far more players than one server's
bandwidth allows.

The design follows [`Plan overview.md`](../Plan%20overview.md) and is informed
by the real [BeamMP-Server](https://github.com/BeamMP/BeamMP-Server),
[BeamMP-Launcher](https://github.com/BeamMP/BeamMP-Launcher) and
[BeamMP client](https://github.com/BeamMP/BeamMP-client) sources (AGPL-3.0).

> **Verified against the real BeamMP Launcher v2.8.1 / BeamNG.drive 0.40.6.0**:
> two agents behind two real launchers exchange spawns and position updates, and
> the launcher's handshake, UDP magic, map and sync packets all match. See
> [Testing](#testing).

> **Default lobby:** session key `italy`, map `/levels/italy/info.json`.
> These are the agent defaults, and the guest start scripts use them.

**Added on top of the original engine**

* **Live web dashboard** at `http://127.0.0.1:8420/` (peers, directional tiers,
  per-radius bandwidth, fast paths, relay, NAT, cache, vehicle state and recent
  events).
* **Directional bandwidth targets** (`--upload-bps`, `--download-bps`) with three
  dynamic radii per direction. Each of the six radii receives one third of its
  direction's target and grows/shrinks to move one player at a time.
* **Automatic port forwarding** with NAT-PMP and UPnP IGD, plus STUN for external
  address discovery.
* **UDP hole punching** for a direct position-data fast path; reliable spawns,
  deletes and chat stay on TCP/relay.
* **Persistent peer cache** so a restart can reconnect without a seed.
* **Public VPS hub** (`beam-p2p-hub`): bootstrap seed, HTTP bootstrap/account
  API, and an optional **private proxy** that hides a player's IP by relaying
  every peer frame through the hub. Accounts for the proxy are toggleable at
  runtime.

### Dashboard session & bandwidth controls

The dashboard's **Public session by level** panel lists BeamNG levels. A public
session uses the level's own name as its key (`italy`, `gridmap_v2`, …). Tick
**Use a different key for a private session** to enter a custom key; that
session is not keyed by the level name and is effectively private-by-key.
Switching restarts the agent so the new key/map takes effect, and BeamMP
reconnects to the new level. Public sessions are level-keyed, not discovered
from a central directory.

The dashboard opens automatically in the default browser when the agent starts
on a desktop session. Use `--no-open-dashboard` for headless hosts or VPS seeds.
The top **Quick start** panel shows the exact Direct Connect address, the current
seed/key and a copyable invite command. The **Lag** card uses the live BeamMP
game packet feed rather than BeamNG's sporadic log samples: it reports game feed
age and packets/second, plus the oldest peer update. It shows **GAME STALL** if
no game packet arrives for 1.5s, **GAME SLOW** below 8 packets/s, and **PEER LAG**
when the oldest peer update is over 3s. The FPS card still shows the latest
`fps = …` sample from `beamng.log`, with its age, but that log is not continuous. Its **Launch BeamMP** button starts the
bundled launcher (auto-detected next to the agent, in the standard BeamMP install
location, or via `--beammp-launcher` / `BEAMMP_LAUNCHER`). The button is disabled
while BeamMP is already running/connected.

The **Dynamic radii & bandwidth** panel exposes live upload and download targets
in KiB/s. They are applied without restarting; each direction's target is split
equally across its three radii. The same panel has a **Max cars to render**
control: 0 means all active remote cars, otherwise only the nearest that many
remote vehicles are spawned into the local game. The default starts at **one
car**. **Auto-adjust rendered cars**
is on by default and targets an adjustable number of game updates per second
(default 50): below 90% of the target it removes one car, above 110% it adds one
until all active cars are rendered. The target and toggle are also exposed via
`POST /api/render/auto` with `{"enabled":true,"target_ups":50}`. The selection is re-evaluated
every two seconds, and the player roster shows how many cars each peer has
rendered. Lowering the cap removes the farthest cars; raising it injects waiting
cars. The API endpoints are `POST /api/session`
with `{"key":"...","map":"/levels/<level>/info.json"}`, `POST /api/bandwidth`
with `{"upload_bps":…,"download_bps":…}` (bytes/second), and `POST /api/render`
with `{"max_cars":N}`. The CLI option is `--max-render-cars N` (default 8; 0 = all).

### BeamMP event-queue auto-apply

BeamMP's client only auto-applies its vehicle/event queue while the player is
below `queueApplySpeed` (2 m/s by default). While driving, new players wait
behind the in-game **Events queued** button. The agent installs a separate
BeamNG extension at
`mods/unpacked/beammo_autoqueue/` which calls
`MPVehicleGE.applyQueuedEvents()` every 250 ms regardless of speed. It is a
separate mod, so the BeamMP Launcher does not overwrite it. This removes the
manual join/queue button without forking the BeamMP client.

---

## How it works

```
              gossip / discovery                 gossip / discovery
   Alice agent  <---------------->  Seed agent  <---------------->  Bob agent
        |  \                         (relay)                         /  |
        |   \---- realtime/lowfreq ---------------------------->----/   |
        |                                                                |
   local TCP+UDP :30814                                      local TCP+UDP :30814
        |                                                                |
  BeamMP Launcher                                             BeamMP Launcher
        |                                                                |
   BeamNG.drive                                                BeamNG.drive
```

* **Every peer is a server.** There is no authority after bootstrap. A peer's
  agent is the BeamMP server for its own game, and a client of the swarm.
* **Two independent directions, three radii each.** Every peer advertises both
  **upload radii** (what it will send) and **download radii** (what it wants to
  receive). Each set has the same three bands:

  | Radius | Default | Meaning |
  | --- | ---: | --- |
  | `realtime` | 150 m | high-frequency position/vehicle data (50 ms) |
  | `lowfreq` | 650 m | interpolation data (500 ms) |
  | `gossip` | 1600 m | "let me know this player exists and how to reach them" (2 s) |

  For a peer at distance `d`:

  ```
  send_tier = min(our_upload.tier(d),    their_download.tier(d))
  recv_tier = min(our_download.tier(d),  their_upload.tier(d))
  ```

  The two tiers are tracked separately: receive controls which remote vehicles
  are visible, send controls whether we replay our world to them.
* **Bandwidth targets are split three ways.** `--upload-bps` is divided equally
  between the realtime, low-frequency and gossip upload radii; `--download-bps`
  is divided the same way for download. Each band's measured byte rate is
  compared with its one-third share once per second.
* **Shrink to move one player outward.** When a band exceeds its share the
  radius shrinks to just inside the farthest peer in that band, moving that peer
  into the next band (realtime → low-frequency → gossip → out).
* **Grow to include one player.** When a band is below the grow threshold
  (default 50 % of its share) the radius grows to the nearest peer outside the
  band. Growth is only taken when the next peer's *projected* traffic still fits
  the share, which prevents an immediate shrink/grow oscillation around a single
  active peer.
* **Consent is respected.** Peers are never sent more than their advertised
  download radii allow, and are never asked for more than their upload radii
  allow.
* **Every message carries its sender's position.** `Envelope` includes the
  session, sender, position, sequence and timestamp, so even a ping or a gossip
  message lets the receiver re-evaluate the relationship. Game payloads (BeamMP
  packets) ride in `Body::App` / `Body::Update`.
* **Bounded connections.** `plan_connections` keeps everyone inside the
  real-time band unconditionally (close players always matter), fills remaining
  slots with the nearest low-frequency/gossip peers, and keeps the rest as
  promotable fallbacks.
* **Gossip, not broadcast.** Every 2 s a node sends a small peer list to a few
  active neighbours (deterministic, rotating fan-out). The seed/host also
  answers `BootstrapRequest`, so one `--seed` address and one `--key` is all a
  newcomer needs.
* **NAT fallback by relay.** If a direct handshake does not complete, the
  candidates' hellos and all later frames are tunnelled through the seed as
  `Body::Relay { to, frame }`. The seed only forwards one hop, only to peers it
  knows, and every peer still applies its own interest/bandwidth policy. A
  relayed peer is never relayed twice.
* **Transport-agnostic connections.** The engine only calls
  `Transport::{send, poll, learn}`. Built in: in-memory (tests), UDP and TCP. The
  TCP transport records which socket a peer actually arrived on
  (`Inbound::reply`), so replies to a NATed peer go back over the accepted
  connection rather than its unreachable advertised address.
* **UDP hole punching (fast path).** Every agent binds a P2P UDP socket. The
  rendezvous seed observes each peer's public UDP address and gossips it, and
  peers punch that address. Once a direct path exists, small lossy messages
  (positions and per-tick controller state) go over UDP; reliable spawns,
  deletes, chat and control stay on the TCP/relay path. Symmetric NATs that
  cannot be punched simply keep using the relay.
* **Automatic port forwarding.** On startup the agent tries NAT-PMP and UPnP IGD
  to map the P2P TCP and UDP ports, and uses STUN to discover the external
  address. Mappings are renewed in the background. Manual `--public-endpoint`
  still works and is never overwritten.
* **Remembered peers.** The agent writes recently seen peers (including the
  seed) to a per-session cache and loads them on the next run. A player who
  restarts can find the swarm even if the seed is temporarily unavailable or
  `--seed` is omitted.
* **Live dashboard.** A dependency-free HTTP server publishes a JSON snapshot at
  `/api/status` and a single-page UI at `/` (localhost by default).

### The BeamMP bridge

The agent implements the *server* side of BeamMP's wire protocol so the real
BeamMP Launcher and client mod work unmodified:

| Packet | Purpose |
| --- | --- |
| `C` / `VC…` / key / `A` | BeamMP authentication handshake |
| `P<id>` | server player id (always `0` locally) |
| `SR` → `[]` | empty mod list (no server-side mod downloads) |
| `Done` | launcher finished resource sync |
| `U<64 random bytes>` | UDP magic bound by the launcher |
| `M<level path>` | level to load |
| `Sn<name>` | sync notification after the game's `H` |
| `Ss<cnt>/<max>:names` | player list |
| `Sp<cnt>[id, ping u16]` | player pings |
| `Os/Oc/Or/Ot/Op/Om/Od` | spawn / config / reset / paint / camera / delete |
| `Zp:<pid>-<vid>:<json>` | position, rotation, velocity |
| `t` + 8-byte time + 2-byte ping | time sync (replies with an 8-byte server time) |
| `p` | ping / player-list refresh |
| `C:<name>: <msg>` | chat |
| `E:<name>:<data>` | custom events |
| `JWelcome <name>!`, `L<name> left the server!` | join/leave notifications |
| `I` | server-info JSON for the launcher |

Every agent keeps its own local player/vehicle id space. `AppMsg` packets carry
the origin's logical vehicle ids and the receiving agent rewrites them into its
own pid namespace, so BeamNG never sees colliding ids.

---

## Requirements

* BeamNG.drive with the BeamMP client mod installed (the BeamMP Launcher
  normally installs it; an internet connection is needed the first time so the
  launcher can update the mod).
* The **same BeamNG version, level and mods** on every player's machine. This
  project does not distribute mods (the launcher is told the mod list is empty).
* Rust 1.75+ to build.
* BeamMP Launcher must be running on the same machine as the agent.

## Build

```bash
cd p2p-engine
cargo build --release
# binaries: target/release/beam-p2p-agent and target/release/beam-p2p-hub
```

## Testing

Run the tests (unit + in-memory swarm + real-TCP/UDP agent tests, including NAT
relay, hole punching, the peer cache, directional bandwidth adaptation, the public
hub/private proxy and the web APIs — 74 tests):

```bash
cargo test
cargo run --release --bin swarm-demo   # deterministic 16-peer demo
```

### Optional: verify against the real BeamMP Launcher

The launcher mock in the Rust tests mirrors BeamMP's protocol, and the agent has
also been validated against a genuinely built BeamMP-Launcher v2.8.1 (BeamNG
0.40.6.0). If you have the launcher binary, run:

```bash
cargo build --release
BEAMMP_LAUNCHER=/path/to/BeamMP-Launcher \
  python3 tools/launcher_conformance.py        # one agent, one real launcher
BEAMMP_LAUNCHER=/path/to/BeamMP-Launcher \
  python3 tools/two_launcher_session.py        # two agents + two real launchers
```

`launcher_conformance.py` starts the agent and a real launcher in `--dev` mode,
triggers Direct Connect, emulates the game on the launcher's proxy port, and
checks that `P0`, `Sn`, `Ss`, `Sp`, the map (`M`), the binary `t` time-sync
reply and the spawn echo arrive.

`two_launcher_session.py` runs the complete path used by the game:

```
fake game A -> real launcher A -> agent A <--P2P--> agent B -> real launcher B -> fake game B
```

and asserts that each fake game receives the *other* player's `Os` spawn and
`Zp` positions. Expected output ends with `CONFORMANCE PASS` /
`TWO-LAUNCHER SESSION PASS`.

The launcher is not vendored; build it from
[BeamMP-Launcher](https://github.com/BeamMP/BeamMP-Launcher) (Linux: make
`httplib.h` and `nlohmann/json.hpp` available, then CMake with curl/OpenSSL/zlib).

The normal test suite also covers:

* real UDP hole punching between two agents with real sockets;
* NAT-PMP and STUN against local fake gateways/servers (this development
  environment's router exposes neither UPnP nor NAT-PMP, so live router mapping
  is inherently environment-dependent);
* the peer-cache file format and a full stop/restart with `--seed` omitted;
* the dashboard page, `/api/status`, `/healthz` and 404 handling.

## Quick start (LAN, same machine or same network)

Host:

```bash
./target/release/beam-p2p-agent \
  --host --name Alice --key italy \
  --map /levels/italy/info.json \
  --p2p-port 30815
```

It prints, among other things:

```
P2P_ENDPOINT=192.168.1.5:30815
P2P_UDP_ENDPOINT=192.168.1.5:30816
GAME_PORT=30814
WEB_URL=http://127.0.0.1:8420/
PEER_CACHE=/home/you/.cache/beammo/peers-....cache (3 remembered peer(s))
  upload        : 262144 B/s target (87381 per radius)
  download      : 1048576 B/s target (349525 per radius)
  radii         : up 150/650/1600 m · down 150/650/1600 m
```

Open `http://127.0.0.1:8420/` for the live dashboard. On a LAN it is reachable
from another machine with `--web-bind 0.0.0.0` (no authentication).

Each other player starts an agent with the host's endpoint:

```bash
./target/release/beam-p2p-agent \
  --name Bob --key italy \
  --map /levels/italy/info.json \
  --seed 192.168.1.5:30815
```

Then **every player**, including the host:

1. Starts the BeamMP Launcher and BeamNG.drive.
2. Opens BeamMP → **Direct Connect**.
3. Connects to `127.0.0.1:30814` (the default values in the BeamMP UI).
4. Optionally opens the local dashboard at `http://127.0.0.1:8420/`.

The game talks to its own local agent; the agents talk to each other. The
`--key` must match and is combined with `--map`, so different sessions/maps can
never see each other. The key is never transmitted; only its hash (the session
id) is.

> The BeamMP UI's Direct Connect defaults are already `127.0.0.1:30814`, so in
> the normal case there is nothing else to configure in-game.

## Internet play

* **Host reachable (recommended for a persistent world).** The agent tries
  NAT-PMP/UPnP automatically; check the `[nat]` log line or the dashboard's
  NAT panel for the external endpoint. If your router does not support either
  protocol, forward the host's `--p2p-port` (TCP) and `--p2p-udp-port` (UDP) and
  set `--public-endpoint <your-public-ip>:<port>`. Joiners use
  `--seed <public-ip>:<port>`.
* **Host behind NAT / no port forwarding.** Nobody can reach the host, so there
  is no swarm. Use a small publicly-hosted seed (`--seed-only` on a VPS) and let
  players join that; the seed relays peers that cannot connect directly:

  ```bash
  # On the VPS (no game needed, no game port bound):
  ./beam-p2p-agent --seed-only --key italy --p2p-port 30815 \
    --upload-bps 2000000 --download-bps 4000000
  # Players:
  ./beam-p2p-agent --name Bob --key italy --seed <vps-ip>:30815
  ```

  The seed still needs its P2P TCP port open to the internet (and its UDP port
  for hole punching/relaying real-time traffic).
* **Joiners behind NAT** do *not* need port forwarding. They dial the seed, learn
  about nearby peers through gossip, and when direct connections fail their
  traffic is relayed by the seed automatically. `--no-relay` disables this
  fallback. `--relay <ip:port>` adds extra relay endpoints.
* **Hole punching** additionally tries a direct UDP path with the seed as
  rendezvous. It needs the seed's UDP port to be reachable (`--p2p-udp-port`).
  Cone NATs generally work; symmetric NATs fall back to the relay. The
  dashboard's "UDP fast paths" and per-peer `udp` badge show the result.
* Give a busy relay seed realistic upload/download budgets, e.g.
  `--upload-bps 2000000 --download-bps 4000000` (2/4 MB/s): relayed traffic
  counts against the seed's buckets and its adaptive radii. A dedicated seed
  (`--seed-only`) is ideal.

The relay is only a fallback: peers on the same LAN or with reachable ports keep
exchanging data directly.

## Public hub on a VPS

`beam-p2p-hub` is the public companion to the agent. A single process provides:

* the **bootstrap seed and one-hop relay** (this is what `--seed` points at);
* an **HTTP bootstrap/account API** and admin toggle;
* an optional **private proxy**: players who do not want to expose their IP
  connect out to the hub, advertise **no endpoint**, and have every peer frame
  relayed through the hub.

Normal players do not need an account. Accounts gate only private-proxy mode.

```bash
cargo build --release --bin beam-p2p-hub
./target/release/beam-p2p-hub \
  --p2p-bind 0.0.0.0 --p2p-port 30815 \
  --public-endpoint 203.0.113.10:30815 \
  --public-url https://hub.example.com \
  --http-bind 127.0.0.1 --http-port 8080 \
  --state-dir /var/lib/beammo-hub \
  --key italy --map /levels/italy/info.json
```

The P2P port must be reachable from the internet. The HTTP API is meant to run
behind Caddy/nginx on HTTPS; see [`deploy/`](deploy/README.md) for a ready
Caddyfile, systemd unit, env template and firewall/TLS steps.

At startup it prints the seed endpoint, HTTP URL, account state and (when not
configured through the environment) the admin-token file path. It creates
`hub-data/admin.token` with mode `0600` on first run unless
`--admin-token`/`BEAM_HUB_ADMIN_TOKEN` is supplied.

### Bootstrap API

```bash
curl https://hub.example.com/api/bootstrap
# {"seed":"203.0.113.10:30815","p2p":"...","session":"0x...","require_accounts":true,...}
```

Players use `--seed 203.0.113.10:30815` (or `hub.example.com:30815`). The API
never returns peer IP addresses.

### Private proxy (hide my IP)

```bash
# Once: register and copy the token (shown once).
curl -X POST https://hub.example.com/api/register \
  -H 'Content-Type: application/json' -d '{"name":"alice"}'

export BEAM_HUB_TOKEN='the-token'
./target/release/beam-p2p-agent --seed hub.example.com:30815 \
  --key italy --map /levels/italy/info.json --private
```

`--private` (`--hide-ip`) does all of the following:

* binds the P2P listener to `127.0.0.1` only;
* advertises an **empty** TCP/UDP endpoint and `relay_only: true`;
* disables UDP hole punching, port forwarding and STUN;
* wraps every peer-bound frame in a `Relay` frame sent over the existing
  outbound connection to the hub;
* makes the hub relay incoming frames back over that same connection.

Other players see only an empty endpoint and the relay path; the agent's
dashboard shows the peer as **hidden**. The hub operator still sees the source
IP because it terminates the connection — trust the operator.

The token can also be passed with `--hub-token`, but the environment variable
keeps it out of `ps`/shell history.

### Account requirement toggle

By default the hub requires an account token for private mode. Open
registration is on; use `--closed-registration` and create accounts with the
admin token for an invite-only hub.

```bash
ADMIN=$(cat /var/lib/beammo-hub/admin.token)   # or your BEAM_HUB_ADMIN_TOKEN
curl -X POST https://hub.example.com/api/admin/config \
  -H "Authorization: Bearer $ADMIN" -H 'Content-Type: application/json' \
  -d '{"require_accounts":false}'
```

Turning the requirement **on** immediately evicts private peers whose tokens are
missing or revoked; turning it **off** allows anonymous `--private` peers.
Accounts and the toggle persist in `state-dir/accounts` (mode `0600`). Revoke
with `POST /api/admin/revoke {"name":"alice"}`.

### Hub API

| Method | Path | Auth | Purpose |
| --- | --- | --- | --- |
| `GET` | `/` | none | Status/registration/admin page |
| `GET` | `/api/bootstrap` | none | Seed endpoint, session, account requirement |
| `GET` | `/api/status` | none | Peer counts; no IP addresses |
| `POST` | `/api/register` | none / admin if closed | Create account, returns token once |
| `GET` | `/api/me` | account bearer | Check a token |
| `GET` | `/api/admin/accounts` | admin bearer | List account names/created times |
| `POST` | `/api/admin/config` | admin bearer | Toggle `require_accounts` |
| `POST` | `/api/admin/revoke` | admin bearer | Revoke an account |
| `GET` | `/healthz` | none | `ok` |

### Security notes

* Put the HTTP API behind HTTPS; tokens are bearer credentials.
* The P2P Hello carries the proxy token over the raw hub connection. Treat it
  like a password; a challenge/HMAC handshake is a sensible future addition.
* Open registration is convenient but can be abused; use closed registration or
  put a rate limit at the edge for a public hub.
* The hub relays already-encoded frames one hop and never decrypts game data.
* The VPS sees private players' source IPs (inherent to any proxy). Other peers
  do not.

## CLI reference

| Flag | Default | Description |
| --- | --- | --- |
| `--key <KEY>` | `italy` | Session key; must match across the swarm. |
| `--name <NAME>` | `Player` | Name shown in game (printable ASCII). |
| `--role <ROLE>` | `USER` | BeamMP role string (alphanumeric). |
| `--map <MAP>` | `/levels/italy/info.json` | BeamNG level path. |
| `--port <PORT>` | `30814` | Local TCP+UDP port the BeamMP Launcher connects to. |
| `--p2p-port <PORT>` | `41255` | TCP port for agent-to-agent traffic (`0` = random). |
| `--public-endpoint <IP:PORT>` | guessed LAN IP | Endpoint other agents should dial. |
| `--seed <IP:PORT>` | none | Bootstrap/relay endpoint of the host agent. |
| `--relay <IP:PORT>` | none | Extra relay endpoint (repeatable). |
| `--no-relay` | off | Do not fall back to seed relaying. |
| `--p2p-udp-port <PORT>` | `59076` | P2P UDP port used for the hole-punched fast path (`0` = random). |
| `--no-punch` | off | Disable UDP hole punching; relay/direct TCP only. |
| `--no-port-forward` | off | Do not attempt UPnP/NAT-PMP port mapping. |
| `--no-upnp` / `--no-nat-pmp` / `--no-stun` | off | Disable individual NAT helpers. |
| `--peer-cache <FILE>` | per-session cache | Remember peers for seedless bootstrapping. |
| `--no-peer-cache` | off | Do not read/write the peer cache. |
| `--web-port <PORT>` | `8420` | Dashboard port (`0` = ephemeral). |
| `--web-bind <ADDR>` | `127.0.0.1` | Dashboard bind address. |
| `--no-web` | off | Disable the dashboard. |
| `--host` | off | Act as bootstrap seed and relay for others (and play locally). |
| `--seed-only`, `--no-game` | off | Headless public seed/relay; binds no game port. Implies `--host`. |
| `--private`, `--hide-ip` | off | Relay every peer frame via the seed, advertise no endpoint (requires `--seed`). |
| `--hub-token <TOKEN>` | env `BEAM_HUB_TOKEN` | Private-proxy account token. Prefer the env var so it is not in `ps`. |
| `--verbose`, `-v` | off | Log peer discovery, activations and a 10 s status line. |
| `--upload-bps <BYTES/SEC>` | `262144` | Upload target; one third per upload radius. |
| `--download-bps <BYTES/SEC>` | `1048576` | Download target; one third per download radius. |
| `--bandwidth <BYTES/SEC>` | alias | Backwards-compatible alias for `--upload-bps`. |
| `--upload-radii <RT,LF,G>` | `150,650,1600` | Initial upload radii in metres. |
| `--download-radii <RT,LF,G>` | `150,650,1600` | Initial download radii in metres. |
| `--grow-ratio <0..1>` | `0.5` | Grow a band when its usage is below this fraction of its share. |
| `--shrink-ratio <0..10>` | `1.0` | Shrink a band when its usage is above this fraction of its share. |
| `--band-interval-ms <MS>` | `1000` | Minimum interval between radius adjustments. |
| `--max-radius <METRES>` | `50000` | Hard upper bound for adaptive radii. |
| `--no-band-adaptation` | off | Keep the initial radii fixed (debugging/tests). |
| `--band-adaptation` | on | Re-enable adaptive radii (default). |
| `--max-peers <N>` | `24` | Max active P2P peers. |
| `--max-players <N>` | `32` | Max players reported to the game. |
| `--radii <RT,LF,GOSSIP>` | `150,650,1600` | Initial radii for both directions. |

## Health checks

The dashboard at `http://127.0.0.1:8420/` refreshes once a second and shows:

* peers with distance, tier, active/relayed/UDP path, age and position;
* connection counts, all six radii with per-band used/budget bars, uplink
  utilisation and dropped bytes;
* the relay seed, cache path/entries and local vehicles;
* the NAT panel: UPnP/NAT-PMP result, external address and mapped ports;
* a **Bootstrap & internet** panel with:
  * your shareable `--seed` address and a copy button;
  * a field to paste another player's bootstrap address at runtime;
  * an **Open to internet** action that enables bootstrap/relay and requests
    UPnP/NAT-PMP/STUN port mapping;
* recent events (launcher, relay, promotion/demotion, fast paths, NAT, cache,
  bootstrap additions and public-mapping requests).

The same data is available as JSON at `/api/status`; `/healthz` returns `ok`.
The dashboard's bootstrap actions are plain local HTTP endpoints:

```bash
# Add a seed/peer at runtime (same key/map).
curl -X POST http://127.0.0.1:8420/api/bootstrap \
  -H 'Content-Type: application/json' \
  -d '{"address":"192.168.1.20:30815"}'

# Ask the router to expose this agent and enable bootstrap/relay.
curl -X POST http://127.0.0.1:8420/api/host/open
```

`/api/host/open` is best-effort: it uses UPnP IGD/NAT-PMP and STUN. If the
router does not support either, forward the P2P TCP port and start the agent
with `--public-endpoint <public-ip>:<port>`; the panel will then show the public
address. The dashboard itself has no authentication, so keep it on localhost.

With `--verbose` the agent also logs:

```
[p2p] discovered 3f57ad16fb7c… at 20m (tier realtime)
[p2p] 3f57ad16fb7c… connected
[p2p] 3f57ad16fb7c… activated at tier realtime
[p2p] 3f57ad16fb7c… direct UDP path established
[p2p] peers=3 active=2 rt=1 lf=1 gossip=0 relayed=1 fast=1 cached=2 up=34KiB/s down=51KiB/s sent=12KiB dropped=0KiB
[nat] TCP 81.x.x.x:30815, UDP 81.x.x.x:30816 via upnp
```

`relayed` > 0 means the seed is relaying for that peer (normal behind NAT).
`fast` > 0 means direct UDP hole punching succeeded. `up`/`down` are the summed
per-band rates. The dashboard shows each of the six radii with its measured
rate, one-third budget and utilisation bar.

## Troubleshooting

| Symptom | Likely cause / fix |
| --- | --- |
| Game says "Connection failed" | The agent is not running, or the game's Direct Connect port doesn't match `--port`. |
| "Outdated version" / version mismatch | Update the BeamMP Launcher/client mod; the agent accepts any `VC` string, but the game and mod must match. |
| Players visible but cars missing | Different `--map`, BeamNG version or installed mods. This project does not sync mods. |
| Players only appear when close | Working as designed: outside the realtime/low-frequency bands only presence/gossip is exchanged. |
| No peers at all | Check the `--key` and `--seed` endpoint; the seed must be TCP-reachable. Look for `bootstrap returned N peer(s)` in the logs. |
| Direct connections always relay | Normal behind NAT. For a direct path, forward the P2P TCP port and set `--public-endpoint`. |
| Port already in use | Another agent/BeamMP server is using `--port`, `--p2p-port`, `--p2p-udp-port` or `--web-port`; change them. To run multiple agents on one machine, pass `--p2p-port 0 --p2p-udp-port 0`. |
| Dashboard unavailable | Another agent already has port 8420, or `--no-web` is set. Use `--web-port 0`/another port. |
| No external mapping | The router may not support UPnP/NAT-PMP (common on locked-down or ISP routers). The dashboard's **Open to internet** action is best-effort; forward TCP/UDP manually and use `--public-endpoint`. STUN still shows the external IP. |
| Public address shows, but external connection times out | The router mapping exists but the **host firewall** is blocking the P2P port. With UFW: `sudo ufw allow <p2p-port>/tcp`, `sudo ufw allow <p2p-udp-port>/udp`, `sudo ufw reload`. Check with `sudo ufw status verbose`. |
| Pasted a bootstrap but no peers | Both agents need the same `--key` and `--map`; the pasted address must be the other agent's **P2P** endpoint, not its game port. Check the other agent's dashboard share address and its NAT/public reachability. |
| UDP path never establishes | Symmetric NAT, or the seed's UDP port is blocked. Relaying still works; check the dashboard's UDP badges. |
| Restart cannot find peers | The peer cache is per `--key`+map and only saves while running (every 5s). Check `PEER_CACHE=` and the dashboard cache panel. |
| Private mode cannot connect | Check `--seed` points at the hub's P2P port, the token is valid/not revoked, and the hub has `--require-accounts` handling. The hub log reports `auth rejected`. |
| Hub page unreachable | The hub's HTTP listener defaults to `127.0.0.1:8080`; expose it through Caddy/nginx. The P2P seed still uses the raw TCP port. |
| Hub hidden peer shows a stale peer | If the requirement is toggled on, the hub evicts and blocks the peer; the peer's own dashboard may show stale peers until they time out. The hub count is authoritative. |
| BeamMP Launcher won't offer Direct Connect | Launch the game through the BeamMP Launcher once so it can install/update the client mod (needs internet). |

## Scope and limitations

* **No transport encryption or signed peer identities.** The optional hub
  account token gates *private-proxy access*, but P2P frames are not encrypted
  and the session key is not a secret. Anyone who knows a swarm's seed can join.
  The hub/seed can read relayed traffic. Do not use this for competitive or
  untrusted sessions without adding TLS/Noise and signed identities.
* **Not a full BeamMP server.** No server-side mod downloads, Lua plugins,
  backend authentication, admin commands or server settings files. Everything
  that needs those features still needs a real BeamMP server.
* **TCP is the floor; UDP is optional.** Reliable control/spawns always use TCP,
  and direct position traffic can use the optional UDP fast path. When the fast
  path is unavailable (symmetric NAT, private mode) positions fall back to TCP
  or relay. Fine for normal play; a future transport could make UDP the primary
  position path.
* **One-hop relay.** A peer must be able to reach *some* seed directly. There is
  no multi-hop routing/DHT yet; the key is a session separator, not a routing
  key.
* **Trusted gossip.** A malicious peer can lie about its position/radii. The
  engine clamps radii and caps fan-out/connection counts, but there is no
  proof-of-location.
* **All players should run the same agent build.** The internal P2P wire format
  is versioned (`BMP2` / version 5); a mismatch is rejected cleanly but the
  peers will not connect.
* **The dashboard has no authentication.** It binds `127.0.0.1` by default; use
  `--web-bind 0.0.0.0` only on a trusted network.
* **Hole punching is best-effort.** It needs a reachable UDP rendezvous seed and
  a NAT that permits the punch; symmetric NATs correctly fall back to the relay.
* **Bandwidth targets shape radii, not hard per-band caps.** The upload target is
  also enforced by a token bucket; the download target works through advertised
  download radii and conservative growth. A band whose share cannot fit even one
  peer stays small/empty until the target is raised.
* **Growth is deliberately conservative.** If the nearest outside peer would
  push the band over its share, the radius does not grow (avoiding a
  shrink/grow loop); lower `--grow-ratio`/`--shrink-ratio` or raise the target
  to include more players.
* **Private proxying is only as private as the hub operator.** The hub sees the
  private player's source IP, and the P2P Hello carries the account token over
  raw TCP (use HTTPS for the HTTP API; treat the token as a password). Other
  players see no endpoint and all their traffic is one-hop relayed, adding
  latency and consuming the hub's bandwidth.
* **The hub's account gate protects the proxy, not the swarm.** Normal players
  can bootstrap and exchange data without an account; an open-registration hub
  can still be abused unless you close registration or rate-limit at the edge.
* **Port mapping is IPv4-only and best-effort.** NAT-PMP and UPnP IGD are
  supported; PCP-only routers need a manual forward. Stale mappings are left to
  their lease (the agent renews them every 30 minutes).
* **Player names are reduced to printable ASCII** (and may not contain `:` or
  `,`) because that is what BeamMP's client-side spawn/player-list parsers
  accept. Other characters become `_`.

## Mapping to the original plan

| Plan requirement | Where |
| --- | --- |
| New folder for server logic | this crate (`p2p-engine`) |
| Peers act as servers, self-managed handoffs | `Node`, `plan_connections`, directional tiers |
| Three dynamic radii | `Radii`, `Tier` |
| Six dynamic radii (upload + download) | `DynamicRadii`, `BandConfig` |
| Public webserver for a VPS | `hub`, `src/bin/beam-p2p-hub.rs` |
| Hide a player's IP / proxy traffic | `private_mode`, `PeerDescriptor::relay_only`, `Body::Relay` |
| Toggleable account requirement | `AccountStore`, `/api/admin/config` |
| Bootstrap through the web server | `/api/bootstrap`, hub seed |
| One third of bandwidth per radius | `DynamicRadii::budget_per_band` |
| Shrink to move a player outward | `farthest_in_band` + `shrink_boundary` |
| Grow to include a player | `nearest_outside_band` + projected-fit check |
| Respect other peers' radii | `min(our direction, their consent direction)` |
| All messages carry positional data | `Envelope.position`, `Envelope::encode` |
| Interchangeable connection objects | `transport::Transport`, in-memory/UDP/TCP |
| Bootstrap with one address + key | `--seed`, `session_id(key|map)` |
| Keys only separate sessions/maps | `session_id`, never sent |
| NAT resilience (needed in practice) | `Body::Relay`, `Inbound::reply`, `Transport::learn` |
| Direct path for real-time data | UDP fast path, `Body::Punch`/`UdpProbe`, fast-path stats |
| Automatic reachability | `agent::nat` (NAT-PMP, UPnP IGD, STUN) |
| Reconnect without a seed | `agent::peers` cache + cached bootstrap candidates |
| Debug/observability | `agent::web` dashboard and `/api/status` |

## Licence

AGPL-3.0-or-later, matching BeamMP-Server. The BeamMP name and protocol belong
to their respective authors; this project is an independent compatibility
implementation for research.
