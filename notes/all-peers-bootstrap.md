# Every peer is bootstrap-capable

`Body::BootstrapRequest` is now answered by every peer, not only `--host` /
`--seed-only` nodes. A new player can be seeded to any normal client.

Verified with HostPlayer seeded only to random Drop3:

```text
bootstrap returned 32 peer(s)
host peers after 45s: 34
Drop peers known:     14
```

Discovery is still bounded by the existing bootstrap/gossip response limits and
the viewer's interest radii (`discoverable_for`), so one seed does not guarantee
that all 60 far-apart peers become direct connections.
