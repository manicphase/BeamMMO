# Late-join test: WorkLaptop 2-0 delete on Ubuntu (OPEN)

Date: 2026-12-02. Source: `47e5953` / BeamMMO 0.0.23. Windows agent installed at
`%LOCALAPPDATA%\BeamMMO\beam-p2p-agent.exe` from
`p2p-engine/target/x86_64-pc-windows-gnu/release/beam-p2p-agent.exe`.

## Symptom (do not mark fixed yet)

When Windows is already in Italy and Ubuntu late-joins, Ubuntu receives:

```
Os:USER:WorkLaptop:2-0:{...}
```

and then MPVehicleGE removes it:

```
MPVehicleGE.Vehicle:delete| Vehicle 2-0 deleted!
```

The car must survive **>10 s** and the Ubuntu `beamng.log` must show a stable
`applyVehSpawn` for `serverVehicleID 2-0`:

```
MPVehicleGE.onServerVehicleSpawned| Received a vehicle spawn for player WorkLaptop with ID 2-0
MPVehicleGE.applyVehSpawn| Spawning a vehicle from server with serverVehicleID 2-0
MPVehicleGE.applyVehSpawn| Spawning new vehicle <model> from server
```

with no later `Vehicle 2-0 deleted` until an intentional owner disconnect.
Dashboard counts alone are not evidence.

## Test setup used

- Windows: BeamNG in Italy, local player spawned, agent 0.0.23 running
  (`beam-p2p-agent.exe`, PID 22676, started 2026-12-02 11:40:32), dashboard
  `http://127.0.0.1:8420/`.
- Ubuntu: BeamNG game restarted to late-join (host log shows
  `launched BeamNG.drive: .../BinLinux/BeamNG.drive.x64`); dashboard
  `http://192.168.0.15:8430/`.
- Session `0x9f6119456029a619` (`italy_public`, `/levels/italy/main.level.json`).

## Observations

Windows-first late-join: Windows already in Italy (0.0.23 agent PID 22676,
started 2026-12-02 11:40:32, `locals=1`, `rendered=2`), then the Ubuntu game was
restarted and late-joined.

1 s sampler, 51 samples from **11:49:26 to 11:50:17** (every sample identical):

| field | value |
| --- | --- |
| Ubuntu host `beammp_state` | `game connected` |
| Ubuntu host `rendered_cars` | 1 |
| WorkLaptop vehicles / rendered | **1 / 1** |
| Ubuntu host `locals` | 1 |
| Windows `beammp_state` | `game connected` |
| Windows `rendered_cars` | 2 |
| Windows HostPlayer vehicles / rendered | 2 / 1 |

The host still reported `WorkLaptop 1/1` after the sample window: the Windows car
stayed rendered for **>50 s**, well past the 10 s requirement at the dashboard
level.

Windows `beamng.log` evidence during/after the late join (no `2-0 delete`):

```
1277 585.03037|W|GELua.MPVehicleGE.applyVehSpawn| Spawning new vehicle autobello from server
1292 585.73712|W|GELua.MPVehicleGE.applyVehSpawn| Spawned new vehicle autobello from server with id 77433
1420 841.29487|I|GELua.MPVehicleGE.onServerVehicleSpawned| Received a vehicle spawn for player HostPlayer (AI) with ID 3-2
1448 841.29513|I|GELua.MPVehicleGE.applyVehSpawn| Spawning a vehicle from server with serverVehicleID 3-2
1465 843.02512|W|GELua.MPVehicleGE.applyVehSpawn| Spawned new vehicle autobello from server with id 77576
1468 843.49952|I|GELua.MPVehicleGE.onVehicleReady| Vehicle 77576 signaled that it is ready
1469 872.72717|I|GELua.MPVehicleGE.onServerVehicleSpawned| Received a vehicle spawn for player HostPlayer with ID 2-47695
1497 872.72759|I|GELua.MPVehicleGE.applyVehSpawn| Spawning a vehicle from server with serverVehicleID 2-47695
1499 872.72922|W|GELua.MPVehicleGE.applyVehSpawn| Spawning new vehicle autobello from server
```

The only `2-0` line is `Vehicle 2-0 (HostPlayer) created` at 585.029; there is no
`Vehicle 2-0 deleted` in the Windows log.

**Caveat:** the Ubuntu `beamng.log` is not remotely readable from Windows. The
host agent dashboard (`http://192.168.0.15:8430/`) exposes only `/api/status`
(probes of `/api/log`, `/api/beamng.log`, `/beamng.log`, `/logs`, `/api/tail`
return 404). So the Ubuntu `applyVehSpawn` for `2-0` could not be confirmed
here; the known issue therefore stays **OPEN** even though the host rendered the
car for >50 s.

## Notes / hypotheses

- A Delete can arrive from a transient owner/tier transition; per the protocol
  invariants it must not remove a vehicle while a newer snapshot/spawn for the
  same entity exists.
- The host's own snapshot can be empty if its car is in `traffic_vids`; that is
  a separate host-side issue.
- Windows currently renders HostPlayer and HostPlayer (AI); confirm with `applyVehSpawn` in
  the Windows log when testing the reverse direction.

## Commands

```powershell
# Windows status
Invoke-RestMethod http://127.0.0.1:8420/api/status

# Host status (from Windows)
Invoke-RestMethod http://192.168.0.15:8430/api/status

# Windows log checks
Select-String -Path "$env:LOCALAPPDATA\BeamNG\BeamNG.drive\current\beamng.log" `
  -Pattern 'Os:USER:WorkLaptop|applyVehSpawn|Vehicle 2-0 deleted'
```

Status: **OPEN** — pending a stable Ubuntu `applyVehSpawn` and >10 s of
rendered `WorkLaptop`.
