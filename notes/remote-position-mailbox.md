# Remote position sync: BeamMP vehicle-extension load order

## Diagnosis

Remote cars moved from control inputs but ignored absolute `Zp` positions.
The native fork moved this call:

```lua
veh:queueLuaCommand("extensions.loadModulesInDirectory('lua/vehicle/extensions/BeamMP')")
```

from after the spawned vehicle was ready to immediately after
`getObjectByID`, before the vehicle-side extensions were ready.

Result: GE control packets still moved the remote car, but the vehicle-side
position mailbox (`vehPosPckt<serverID>`) did not exist, so `positionGE.applyPos`
never applied the absolute pose.

## Fix

Restored BeamMP's original vehicle-extension load order by using the original
`MPVehicleGE.lua` in `p2p-engine/assets/beammo-native.zip`.

## Verification

After installing the corrected native mod and restarting both games, locations
synced correctly while driving.

Do not move the BeamMP vehicle-extension load before the spawned vehicle is
ready.
