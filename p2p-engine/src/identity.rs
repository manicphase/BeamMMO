use std::fmt;

/// A 128-bit peer identifier.
///
/// In production this should be derived from the peer's public key. The engine
/// treats it as an opaque stable id; nothing else depends on how it was made.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct PeerId(pub [u8; 16]);

impl PeerId {
    pub const fn from_bytes(bytes: [u8; 16]) -> Self {
        Self(bytes)
    }

    /// Build a deterministic id from a `u64`. Convenient for tests and demos.
    pub fn from_u64(value: u64) -> Self {
        let mut out = [0u8; 16];
        // Mix the value so sequential ids don't share long prefixes.
        let mixed = value.wrapping_mul(0x9E37_79B9_7F4A_7C15);
        out[..8].copy_from_slice(&mixed.to_le_bytes());
        out[8..].copy_from_slice(&mixed.rotate_left(32).to_le_bytes());
        Self(out)
    }

    /// Derive a stable id from an arbitrary seed (e.g. a public key or name).
    pub fn from_seed(seed: &[u8]) -> Self {
        let mut out = [0u8; 16];
        let a = fnv1a64(seed, 0xcbf2_9ce4_8422_2325);
        let b = fnv1a64(seed, 0x8422_2325_cbf2_9ce4);
        out[..8].copy_from_slice(&a.to_le_bytes());
        out[8..].copy_from_slice(&b.to_le_bytes());
        Self(out)
    }

    pub fn as_bytes(&self) -> &[u8; 16] {
        &self.0
    }
}

impl fmt::Display for PeerId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        for byte in &self.0[..6] {
            write!(f, "{:02x}", byte)?;
        }
        write!(f, "…")
    }
}

impl fmt::Debug for PeerId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "PeerId(")?;
        for byte in &self.0 {
            write!(f, "{:02x}", byte)?;
        }
        write!(f, ")")
    }
}

/// FNV-1a hashing. Small, dependency-free and deterministic.
pub fn fnv1a64(data: &[u8], offset: u64) -> u64 {
    let mut hash = offset;
    for byte in data {
        hash ^= u64::from(*byte);
        hash = hash.wrapping_mul(0x0000_0100_0000_01b3);
    }
    hash
}

/// Derive the session identifier from a session/map key.
///
/// Keys exist only to keep separate sessions (different maps/servers) apart. Two
/// peers that present different keys end up with different session ids and will
/// refuse to talk to each other.
///
/// The key itself is never sent on the wire; only the derived `SessionId`.
pub fn session_id(key: &str) -> u64 {
    let mut key_bytes = Vec::with_capacity(key.len() + 7);
    key_bytes.extend_from_slice(b"BeamP2P");
    key_bytes.extend_from_slice(key.as_bytes());
    fnv1a64(&key_bytes, 0xcbf2_9ce4_8422_2325)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn session_ids_are_stable_and_keyed() {
        assert_eq!(session_id("map-a"), session_id("map-a"));
        assert_ne!(session_id("map-a"), session_id("map-b"));
    }

    #[test]
    fn peer_ids_are_deterministic() {
        assert_eq!(PeerId::from_u64(7), PeerId::from_u64(7));
        assert_ne!(PeerId::from_u64(7), PeerId::from_u64(8));
        assert_ne!(PeerId::from_seed(b"alice"), PeerId::from_seed(b"bob"));
    }
}
