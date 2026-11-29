BeamMMO v0.0.4
==============

BeamMMO runs BeamNG.drive through a peer-to-peer BeamMP swarm. The installer
contains the BeamMMO agent, the official BeamMP Launcher, the BeamMP client mod
(including licenses) and this guide.

Requirements
------------
- BeamNG.drive 0.40.6.0 from Steam.
- Windows 10/11 or a 64-bit Linux desktop.
- Same BeamNG version and map as the other players.
- No separate BeamMP installation is required; the launcher is included.

Quick start (host)
------------------
1. Launch BeamMMO from the Start Menu (Windows) or the Beammo app (Linux).
2. Leave the seed prompt blank and press Enter to host.
3. The dashboard opens automatically. It shows the seed and key to share.
4. Use the dashboard's Launch BeamMP button or the BeamMP Launcher shortcut.
   Both pass --no-download so the BeamMMO queue-fixed client is kept.
5. In BeamMP choose Direct Connect and enter: 127.0.0.1:30814
6. Spawn a vehicle. The dashboard's local vehicle count should be 1.

Quick start (join)
------------------
1. Launch BeamMMO.
2. Enter the host's seed, e.g. 203.0.113.10:41255, and press Enter.
3. Use the dashboard's Launch BeamMP button, or start BeamMP Launcher from the
   installed shortcut (it passes --no-download).
4. Direct Connect to 127.0.0.1:30814.
5. Spawn a vehicle.

The default public lobby is Italy, key "italy". Use the dashboard's
"Public session by level" picker to switch levels. Public sessions use the
level's own name as their key. Tick "Use a different key for a private
session" for a custom, private-by-key session.

Network ports and saved config
-----------------------------
The dashboard's Network ports panel edits the P2P TCP and UDP ports. Press
"Save & restart": the agent writes the config and restarts so the new ports
take effect. TCP and UDP must differ.

The config is stored at:
- Linux:   ~/.config/beammo/config.json
- Windows: %APPDATA%\BeamMMO\config.json

It also remembers the session key/map, bandwidth targets and render settings.
Set BEAM_CONFIG_PATH to use a different file. Command-line flags still override
the saved values.

Ports / firewall
----------------
Guests do not need any port forwarding. They connect out to the host.
Hosts should allow TCP 41255 and UDP 59076, or let UPnP map them:
  Linux (UFW): sudo ufw allow 41255/tcp; sudo ufw allow 59076/udp
  Windows: allow BeamMMO on Private networks when prompted.
If UPnP is unavailable, forward TCP 41255 and UDP 59076 to the host machine.
The game port 30814 is local only.

First load
----------
BeamNG can spend two or three minutes cooking Italy textures the first time.
Wait for the map; subsequent loads are faster.

Troubleshooting
---------------
- "Connected to server" but no map: the map is still loading, or the host's
  seed/map does not match. Check the dashboard and the host's seed.
- "Address already in use": another agent or BeamMP server is using 30814.
- Windows SmartScreen: the installer/agent is unsigned; choose More info ->
  Run anyway if you trust this build.
- The dashboard opens at http://127.0.0.1:8420/.
- Uninstall with the Windows uninstaller or:
  sudo apt remove beammo

Licenses
--------
BeamMMO is AGPL-3.0. The bundled BeamMP Launcher and client are AGPL-3.0.
See the LICENSES folder.
