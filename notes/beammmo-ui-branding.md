# UI branding: BeamMMO, not BeamMP

BeamMMO's native client is BeamMP-derived, but visible branding must identify
BeamMMO so it cannot be confused with an installed BeamMP mod.

Changed visible labels:

- Chat/options window titles: `BeamMMO Chat`
- HUD app category: `BeamMMO`
- Controls category/title: `BeamMMO` / `BeamMMO Controls`
- Player role/nametags: `[BeamMMO Staff]`, `[BeamMMO Project Manager]`, `[BeamMMO Dev]`
- Mod-manager incompatibility toast: `BeamMMO has detected an incompatible mod`
- Version-check toasts: `Error loading BeamMMO`
- Settings tooltips: `Display all BeamMMO settings`, `BeamMMO's HUD apps`
- Queue hint: `BeamMMO session bar`
- Desktop entry: `BeamMMO Launcher`
- Dashboard launcher tooltip no longer says `--beammp-launcher`

Deliberately retained:

- BeamMP protocol/event names (`onBeamMP*`)
- Lua module paths (`beammp.ui.*`, `lua/vehicle/extensions/BeamMP`)
- Input action IDs / config paths (`settings/BeamMP`, `beammp_keybinds`)
- BeamMP Launcher executable name and compatibility variables
- BeamMP copyright and protocol-license notices

Those are compatibility identifiers, not visible branding.
