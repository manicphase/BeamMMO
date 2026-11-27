# Deploying the public BeamMMO hub

The hub is one process that provides:

* the P2P bootstrap seed (players use `--seed <vps>:30815`);
* a one-hop relay for NATed peers;
* an HTTP account / bootstrap / admin API;
* the private-proxy gate: players who do not want to expose an IP connect out
  to the hub, advertise no endpoint, and have every peer frame relayed.

It does **not** need a game/BeamNG install.

## 1. Build and install

```bash
cargo build --release --bin beam-p2p-hub
sudo useradd --system --home /opt/beammo --shell /usr/sbin/nologin beammo
sudo install -d -o beammo -g beammo /opt/beammo /var/lib/beammo-hub
sudo install -m 0755 target/release/beam-p2p-hub /opt/beammo/
sudo install -m 0644 deploy/beam-hub.service /etc/systemd/system/
sudo install -d -m 0750 -o root -g root /etc/beammo
sudo install -m 0600 -o root -g root deploy/hub.env.example /etc/beammo/hub.env
sudoedit /etc/beammo/hub.env
```

Set `HUB_PUBLIC_ENDPOINT` to the VPS public IPv4 and the P2P port, for example
`203.0.113.10:30815`. Set `HUB_PUBLIC_URL` to the HTTPS site Caddy serves
(`https://hub.example.com`), `BEAM_HUB_ADMIN_TOKEN` to a long random value, and
`HUB_KEY`/`HUB_MAP`; every player must use the same key/map.

## 2. Firewall and TLS

Only two ports need to be public:

```bash
sudo ufw allow 80/tcp     # ACME / redirect
sudo ufw allow 443/tcp    # HTTPS account/bootstrap API (Caddy)
sudo ufw allow 30815/tcp  # P2P seed + private proxy relay
```

The hub's HTTP listener binds `127.0.0.1:8080`; put Caddy in front:

```bash
sudo install -m 0644 deploy/Caddyfile /etc/caddy/Caddyfile
sudoedit /etc/caddy/Caddyfile   # replace hub.example.com
sudo systemctl reload caddy
```

The P2P port stays raw TCP. It carries the relay traffic and the private
peer's connection *to the hub*; other peers never see the private peer's IP.

## 3. Start

```bash
sudo systemctl daemon-reload
sudo systemctl enable --now beam-hub
sudo journalctl -u beam-hub -f
```

At startup it prints:

```
HUB_P2P_ENDPOINT=203.0.113.10:30815
HUB_HTTP_URL=http://127.0.0.1:8080/
HUB_REQUIRE_ACCOUNTS=1
HUB_ADMIN_TOKEN_FILE=/var/lib/beammo-hub/admin.token   # only if not configured via env
```

`HUB_HTTP_URL` is the local listener; players use `https://hub.example.com`
(Caddy) and `203.0.113.10:30815` for P2P.

If `BEAM_HUB_ADMIN_TOKEN` is set in `hub.env`, the token is taken from the
environment and the file line is omitted.

## 4. Accounts and the proxy toggle

Private proxying requires an account token by default. Registration is open
unless `--closed-registration` is set.

```bash
# Bootstrap endpoint (safe to expose; no peer IPs)
curl -s https://hub.example.com/api/bootstrap

# Create an account; the token is shown once
curl -s -X POST https://hub.example.com/api/register \
  -H 'Content-Type: application/json' -d '{"name":"alice"}'

# Admin: list accounts
curl -s https://hub.example.com/api/admin/accounts \
  -H "Authorization: Bearer $BEAM_HUB_ADMIN_TOKEN"

# Admin: turn the account requirement off/on
curl -s -X POST https://hub.example.com/api/admin/config \
  -H "Authorization: Bearer $BEAM_HUB_ADMIN_TOKEN" \
  -H 'Content-Type: application/json' -d '{"require_accounts":false}'

# Admin: revoke an account (disconnects its private peer)
curl -s -X POST https://hub.example.com/api/admin/revoke \
  -H "Authorization: Bearer $BEAM_HUB_ADMIN_TOKEN" \
  -H 'Content-Type: application/json' -d '{"name":"alice"}'
```

The toggle is persisted in `/var/lib/beammo-hub/accounts`. Turning it on
immediately evicts private peers whose tokens are missing or revoked.

## 5. Player commands

Normal player (public IP not exposed only by NAT, as before):

```bash
./beam-p2p-agent --seed hub.example.com:30815 \
  --key "$HUB_KEY" --map "$HUB_MAP"
```

Private player (IP hidden from other players):

```bash
export BEAM_HUB_TOKEN='the-token-from-register'
./beam-p2p-agent --seed hub.example.com:30815 \
  --key "$HUB_KEY" --map "$HUB_MAP" --private
```

`--private` has these effects:

* P2P listener binds only `127.0.0.1`;
* no public TCP/UDP endpoint is advertised;
* UDP hole punching, UPnP/NAT-PMP and STUN are disabled;
* every peer frame is wrapped and sent through the hub;
* the hub relays frames back over the agent's outbound connection.

The hub operator can still see the private player's source IP (it terminates
the connection). Other players only see an empty endpoint and `relay_only`.

## 6. Security notes

* Use HTTPS for the HTTP API. Tokens are bearer credentials.
* The P2P Hello carries the proxy token over the raw hub connection; treat the
  token as a password. A future version can add a challenge/HMAC handshake.
* Open registration can be abused. For an invite-only hub use
  `--closed-registration` and create accounts with the admin token.
* The hub is a one-hop relay: it forwards already-encoded peer frames and
  never decrypts game data.
* Rate limiting is intentionally left to Caddy/your edge. The hub caps relay
  bytes through its normal bandwidth token bucket.
