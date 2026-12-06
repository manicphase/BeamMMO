# Incremental remote vehicle spawning

BeamNG's `spawn.spawnVehicle` / `core_vehicles.spawnNewVehicle` path is
synchronous in the game's GE Lua thread. It cannot safely be moved to a thread.

The native BeamMP spawn queue had an `applyQueuedEvents()` loop that drained
every queued spawn/edit in one frame. With many remote cars this produced the
main-thread hitch.

`MPVehicleGE.lua` now has `applyOneQueuedEvent()`. The automatic queue path in
`onPreRender` applies one queued vehicle, then waits for the next queue interval
(default `queueApplyTimeout`, capped at 0.5 s). Remaining vehicles stay queued.

This spreads synchronous model/config loads across frames. It does not make a
single vehicle load asynchronous; it prevents a burst of cars from all loading
at once.

The explicit `applyQueuedEvents()` API is retained for manual/all-at-once use.
