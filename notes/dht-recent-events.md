# DHT updates in Recent events

Recent events now records:

```text
DHT announce <base64> -> N closest peer(s)
DHT Locate <peer> key=<base64> ttl=<n> forwarded=<n> [terminal]
DHT bootstrap -> <peer> key=<base64>
```

Sources:

- local 5 s announce: payload + number of targets
- every received `Locate`: sender, target key, TTL, forwarded count
- terminal hop: `terminal`
- successful terminal candidate/bootstrap: `DHT bootstrap`

The dashboard's existing Recent events panel renders these automatically.

A host restart can leave the game disconnected (`state: ready`, no local vehicle),
in which case local DHT announcements stop until the game reconnects.
