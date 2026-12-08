# Map-change Os resend bug

Both agents showed `locals[].spawned=false` while positions continued.

Root cause: `BeamMMONative` scheduled an Os resend 3s after a map change, but
called `MPVehicleGE.sendVehicleSpawn`, which is a file-local function and is not
exported. The condition was always false, so the resend never ran.

The initial Os arrives early, then the agent's `BMMap` handler clears local spawn
state for the new map, leaving position-only vehicles.

Fix: call the exported `MPVehicleGE.resendLocalVehicles()` instead.
