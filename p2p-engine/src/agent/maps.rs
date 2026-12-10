//! Built-in BeamNG map catalog for the dashboard map browser.
//!
//! Every map has a public swarm (`<level>_public`). The dashboard asks the
//! public Mainline DHT how many peers announce that swarm so players can see
//! where the other players are before loading a map.

use crate::identity::session_id;
use crate::mainline::{session_infohash, CensusTarget};

pub struct MapInfo {
    /// BeamNG level id, i.e. the `<id>` in `/levels/<id>/info.json`.
    pub id: &'static str,
    pub label: &'static str,
}

/// Maps offered in the dashboard. Ids must match the BeamNG level directory
/// names (case-sensitive on Linux). Keep this list in sync with the maps the
/// project documents as supported.
#[rustfmt::skip]
pub const MAPS: &[MapInfo] = &[
    MapInfo { id: "italy", label: "Italy" },
    MapInfo { id: "beamng_earth", label: "BeamNG.earth" },
    MapInfo { id: "gridmap_v2", label: "Gridmap v2" },
    MapInfo { id: "west_coast_usa", label: "West Coast USA" },
    MapInfo { id: "east_coast_usa", label: "East Coast USA" },
    MapInfo { id: "johnson_valley", label: "Johnson Valley" },
    MapInfo { id: "utah", label: "Utah" },
    MapInfo { id: "hirochi_raceway", label: "Hirochi Raceway" },
    MapInfo { id: "jungle_rock_island", label: "Jungle Rock Island" },
    MapInfo { id: "small_island", label: "Small Island" },
    MapInfo { id: "glow_city", label: "Glow City" },
    MapInfo { id: "derby", label: "Derby" },
    MapInfo { id: "Cliff", label: "Cliff" },
    MapInfo { id: "Industrial", label: "Industrial" },
    MapInfo { id: "automation_test_track", label: "Automation Test Track" },
    MapInfo { id: "driver_training", label: "Driver Training" },
    MapInfo { id: "garage_v2", label: "Garage v2" },
    MapInfo { id: "showroom_v2", label: "Showroom v2" },
    MapInfo { id: "smallgrid", label: "Small Grid" },
    MapInfo { id: "template", label: "Template" },
];

/// Swarm key for the public (no password) instance of a map.
pub fn public_key(id: &str) -> String {
    format!("{id}_public")
}

fn target(map: &MapInfo) -> CensusTarget {
    let key = public_key(map.id);
    let session = session_id(&key);
    CensusTarget {
        id: map.id.to_string(),
        key,
        infohash: session_infohash(session),
    }
}

/// One census target per catalog map, in [`MAPS`] order.
pub fn census_targets() -> Vec<CensusTarget> {
    MAPS.iter().map(target).collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn public_key_is_map_public() {
        assert_eq!(public_key("italy"), "italy_public");
        assert_eq!(public_key("beamng_earth"), "beamng_earth_public");
    }

    #[test]
    fn targets_match_the_wire_session_derivation() {
        let targets = census_targets();
        assert_eq!(targets.len(), MAPS.len());
        for (target, map) in targets.iter().zip(MAPS) {
            assert_eq!(target.id, map.id);
            assert_eq!(target.key, public_key(map.id));
            assert_eq!(target.infohash, session_infohash(session_id(&target.key)));
        }
    }

    #[test]
    fn catalog_ids_and_infohashes_are_unique() {
        let targets = census_targets();
        let mut ids: Vec<&str> = targets.iter().map(|t| t.id.as_str()).collect();
        ids.sort_unstable();
        ids.dedup();
        assert_eq!(ids.len(), targets.len(), "duplicate map id in MAPS");

        let mut hashes: Vec<[u8; 20]> = targets.iter().map(|t| t.infohash).collect();
        hashes.sort_unstable();
        hashes.dedup();
        assert_eq!(hashes.len(), targets.len(), "duplicate public infohash");
    }
}
