BeamMMO v0.3.6_standalone
==============

BeamMMO runs BeamNG.drive through a peer-to-peer swarm. The installer contains
the BeamMMO agent, the native BeamMMO game client and this guide. BeamMP does
not need to be installed separately.

Requirements
------------
- BeamNG.drive 0.41.0.0 from Steam (the native client also accepts 0.40.6.0;
  all players must use the same version).
- Windows 10/11 or a 64-bit Linux desktop.
- Same BeamNG version and map as the other players.
- No separate BeamMP installation is required; the launcher is included.

Quick start
-----------
1. Launch BeamMMO from the Start Menu (Windows) or run `beammmo` on Linux
   (the `beammo` command is kept as an alias).
2. Leave the seed prompt blank and press Enter. The agent joins the public
   swarm for its map and relays for other players when it can.
3. The dashboard opens automatically. It shows the session key and the
   optional bootstrap address.
4. Use the dashboard's Launch BeamNG button (or start BeamNG from Steam).
   BeamNG opens with the native BeamMMO client installed; open the Apps menu
   and add the BeamMMO panel.
5. Load a map in Freeroam (BeamNG.earth also works). The native client
   connects automatically; no Direct Connect step is needed.
6. Spawn a vehicle. The dashboard's local vehicle count should be 1, and
   other players on the same map appear in the game.

Each map is its own public session (`<map>_public`, for example `italy_public`).
The map comes from the game; load another level in BeamNG to switch. Everyone
on the same map and key finds each other automatically through the Mainline
DHT, then connects directly or through a reachable player.

If Mainline DHT is blocked on your network, you can instead paste a friend's
bootstrap address at the seed prompt, or in the dashboard's Bootstrap &
internet panel. Set a different server key in the dashboard's Session and
server key panel to play only with friends on that key.

Linux installation
------------------
Download `beammo_<version>_amd64.deb` from the BeamMMO Releases page, then
install the downloaded file:

    sudo apt install ./beammo_<version>_amd64.deb

If your apt does not support installing a local .deb, use:

    sudo dpkg -i beammo_<version>_amd64.deb
    sudo apt-get install -f    # only if dpkg reports missing dependencies

Start it with:

    beammmo

`beammmo` (three m's) is the canonical command; `beammo` is kept as an alias.
The package installs the agent under /opt/beammo, adds the application-menu
entry and opens the BeamMMO P2P ranges in ufw. The dashboard is at
http://127.0.0.1:8420/ after you press Enter at the seed prompt.

Uninstall with:

    sudo apt remove beammo

Player name
-----------
The dashboard's Session panel has a Player name field. It is saved with the
config and restarts the agent so the new P2P identity and in-game roster name
are used. This is the multiplayer display name; it is not the BeamNG profile
name or a BeamMP account.

Server key
----------
The public swarm key is `<map>_<key>`; the key defaults to `public`.
Examples: `italy_public`, `gridmap_v2_public`. Change the key in the dashboard's
Session and server key panel. The native game client reports the loaded map and
the agent reconnects to the matching swarm automatically.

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
BeamMMO uses TCP 41255 and UDP 59076. If one is busy, or the router has it
mapped to another machine, the agent picks the next free port in
TCP 41200-41299 / UDP 59000-59099. Only one player of a pair needs a
reachable port; the agent asks the router (UPnP/NAT-PMP) to map it.
  Linux: the .deb allows both ranges in ufw (and removes them again on
    uninstall). Without the package:
      sudo ufw allow 41200:41299/tcp && sudo ufw allow 59000:59099/udp
    The dashboard (Router / NAT) warns when ufw would drop the ports. The
    Network ports panel then shows the exact rule in a read-only box with a
    Copy button.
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
BeamMMO is AGPL-3.0. The native client is derived from the AGPL-3.0 BeamMP
client; no BeamMP installation is required.
See the LICENSES folder.
