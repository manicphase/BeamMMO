# BeamMMO Standalone

This branch packages the BeamMMO client so a separate BeamMP installation is
not required. The BeamMMO-compatible game client (including the queue fix) is
bundled with the agent and installed into BeamNG automatically.

## In-game menu

The bundled client now includes a native **BeamMMO** app. In BeamNG open the
Apps menu and add **BeamMMO**; its panel links to the local BeamMMO dashboard
at `http://127.0.0.1:8430/`.

## Build

From the repo root:

```bash
python3 standalone/scripts/install-menu-app.py
```

This injects the BeamMMO app into
`p2p-engine/assets/beammp-autoqueue.zip`, which the agent embeds and installs
on startup. No separate BeamMP install or launcher setup is needed; the
compatible client and bundled launcher ship with BeamMMO.

The current networking implementation still uses the bundled
BeamMP-compatible client. A future standalone client can replace it without
changing the BeamMMO menu entry.
