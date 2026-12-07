# Remote spawn nil retry

`BeamNG.log` showed:

```text
MissionGroup does not exist
MPVehicleGE.lua:1542: attempt to index local 'spawnedVeh' (a nil value)
```

`spawn.spawnVehicle` returned nil during a remote vehicle spawn (Drop41,
serverVehicleID 51-241). The code then called `spawnedVeh:getID()`.

Fix: if `spawnVehicle` returns nil, requeue the spawn event, mark the remote
vehicle unspawned, restart the queue, and return without indexing nil.

The native mod must be reloaded for the Lua change to take effect.
