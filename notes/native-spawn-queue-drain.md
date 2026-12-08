# Native spawn queue drain

Windows BeamNG log showed `onServerVehicleSpawned` and `Player:addVehicle`, but
no `applyVehSpawn` / `Spawning new vehicle`.

Fix: BeamMMONative now forces `enableSpawnQueue=false` every second and calls
`MPVehicleGE.applyQueuedEvents()` every second. This drains a spawn that was
queued after the one-time initialization, without changing map or protocol data.
