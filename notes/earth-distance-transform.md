# Earth distance and peer-position transform

BeamNG.Earth positions received from peers are in the sender's anchor frame.
The web dashboard previously showed `PeerRow.distance` from the P2P node
position, which is not anchor-transformed.

Observed mismatch:

```text
web:  54.8 m to Drop21
game: 1.67 km to Drop21
anchors: HostPlayer 58.01,-3.86; Drop21 58.00,-3.88
```

The anchor offset accounts for ~1.6 km.

Fix: dashboard peer distance and Position use the nearest remote vehicle after
`world_to_geodetic` / `geodetic_to_world` conversion between the remote and local
anchors (`geodesy::transform_world_position`). Render radius, spawn exclusion,
and visible-car calculations use the same transform.

Verified after agent restart:

```text
web Drop21 distance: 1645.7 m
game Drop21 distance: ~1.67 km
web Drop21 position: [-1884.18,-1835.72,29.97]
```
