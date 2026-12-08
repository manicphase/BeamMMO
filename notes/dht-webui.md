# DHT details in the web UI

Added a **DHT location routing** panel with:

- local 64-bit key as 12-char Base64
- announcement bursts
- Locate messages queued
- Locate messages received / forwarded
- terminal bootstrap dials
- age of last announcement
- per-peer DHT key in the peer table

API fields:

```json
"dht": {
  "location_key": "...",
  "announcements": 0,
  "locate_messages": 0,
  "received": 0,
  "forwarded": 0,
  "bootstraps": 0,
  "last_announce_age_ms": 0
}
```

Peer rows now include `location_key`.

Observed after agent restart with no game attached: Locate traffic is counted
(received/forwarded), but the local key and announcements remain empty until a
local vehicle position exists.
