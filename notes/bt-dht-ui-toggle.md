# Mainline DHT dashboard toggle

Dashboard DHT panel now has an opt-in checkbox:

- POST `/api/dht` with `{"enabled":0|1}`
- persisted in `SavedConfig.bt_dht`
- changing it requests an agent restart
- CLI equivalents: `--bt-dht` / `--no-bt-dht`
- default: disabled

The running UI was verified to expose both the checkbox and endpoint.
