# Remote cars stashed by missions (0.3.1)

Date: 2026-12-10. Fix in `p2p-engine/assets/beammo-native.zip`
(`lua/ge/extensions/MPVehicleGE.lua`); released as 0.3.1.

## Symptom

A remote player's car rendered as the unspawned-vehicle blob (a black
circle/box with their name tag) after a mission started on the host. The game
log showed the remote car being stashed by the mission manager:

```
Starting mission with fade.
Stashing vehicle for mission setup: 61600
Vehicle 61600 (4-46188) removed by local player
```

The car had spawned correctly (`midtruck`, `4x4_van_petrol`); BeamNG's
`missionManager.stashVehicles` collects every **active** `BeamNGVehicle`
before mission setup, including remote multiplayer cars. The native mod's
`onVehicleDestroyed` then marked the remote vehicle as removed, so
`MPVehicleGE` only drew the `enableBlobs` sphere at its last position. Later
the mission manager restored the stashed vehicle as a **local** car owned by
the host, which is the midtruck clone seen in `locals`.

## Fix

`MPVehicleGE.lua` now holds remote vehicles inactive for the mission setup:

* `onMissionStartWithFade` and `startFromWithinMissionInstant` call
  `holdRemoteVehiclesForMission()`; every spawned, non-local vehicle is
  `setActive(0)` and remembered by server vehicle id.
* The mission stash loop only considers `obj:getActive()`, so the held remote
  cars are neither stashed nor restored as local clones.
* `onAnyMissionChanged("started"|"stopped")`, `onMissionStopped`,
  `onMissionAbandoned` and `onGameplayActivityAborted` call
  `releaseRemoteVehiclesAfterMission()`, which re-activates the cars at their
  existing positions.
* `onDisconnect` clears the hold table.

The agent still installs the native mod from
`p2p-engine/assets/beammo-native.zip`; the 0.3.1 asset hash is
`92928fc2dc6b09b59c6574cf0be1cc2b97e4114cab631210ba0bae7ef637d63b`.

## Verified

In-game test on Italy with a remote midtruck (`1-46188`) and a mission start:

```
82.35070|I|...missionManager| Starting mission with fade.
82.35076|I|...MPVehicleGE.mission| Holding remote vehicle 1-46188 (game 60942) through mission setup
83.30974|D|...missionManager| Stashing vehicle for mission setup: 59528
84.38763|I|...MPVehicleGE.mission| Released remote vehicle 1-46188
```

Only the host's local vehicle (`59528`) was stashed; the remote car was held
and released, and did not become a local clone.

## Limits

* A mission that deletes all vehicles (rather than stashing them) or loads a
  new level still removes remote cars; the level-load path disconnects and the
  agent re-injects after the game reconnects. The hold above covers in-level
  mission starts, which was the reported case.
* Mission objectives are still single-player; remote cars are present but not
  part of the mission.

## 0.3.1 release build

Version bumped in `p2p-engine/Cargo.toml` (+ `Cargo.lock`),
`packaging/build-installers.sh`, `packaging/linux/control`,
`packaging/windows/BeamMMO.nsi`, `packaging/README.txt` and
`packaging/windows/BeamMMO.cmd`.

Build (same unpacked toolchain as 0.3.0):

```bash
export PATH=~/beammo-tools/bin:~/beammo-tools/root/usr/bin:$PATH
export NSISDIR=~/beammo-tools/root/usr/share/nsis
cd p2p-engine && cargo build --release
CARGO_TARGET_X86_64_PC_WINDOWS_GNU_LINKER=x86_64-w64-mingw32-gcc \
  cargo build --release --target x86_64-pc-windows-gnu --bin beam-p2p-agent
cd .. && bash packaging/build-installers.sh
```

Built 2026-12-10 22:16 UTC; the artifacts in `releases/v0.3.1` match:

    90f9ffbeb5d914d4d5df15159269e2fd86c9e217b64df1852e42c8763aa27fe9  BeamMMO-Setup-0.3.1_standalone.exe
    4cad160ad2ddaf8a057fe111db1391768809e2613d5cb24910da14abdabf513d  beammo_0.3.1_standalone_amd64.deb

The packaged `.deb` reports `Version: 0.3.1~standalone` and includes the
`postinst`/`postrm` ufw scripts. The packaged agent smoke test reports
`version 0.3.1` and the 20-map browser.
