//! Application messages exchanged between BeamMP bridge agents over the P2P
//! netcode engine.
//!
//! BeamMP's own game wire protocol is text based and uses *local* player ids, so
//! every agent has its own id space. These messages therefore carry the sender's
//! logical data (vehicle ids, JSON, chat) and the receiving agent rewrites player
//! ids into its local game's id space.

use crate::identity::PeerId;

const MAX_STRING: usize = 8 * 1024 * 1024;
const MAX_ENTRIES: usize = 4096;

/// Stable identity for one logical vehicle entity across peers. The BeamNG
/// `vid` is only a local game id and may be reused; it is never used as the
/// remote map key.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct EntityId([u8; 16]);

impl EntityId {
    pub fn from_bytes(bytes: [u8; 16]) -> Self {
        Self(bytes)
    }
    pub fn as_bytes(&self) -> &[u8; 16] {
        &self.0
    }
    pub fn from_parts(owner: &PeerId, serial: u64) -> Self {
        let mut bytes = *owner.as_bytes();
        let mix = serial.to_le_bytes();
        for i in 0..8 {
            bytes[8 + i] ^= mix[i];
        }
        Self(bytes)
    }
}

#[derive(Clone, Debug, PartialEq)]
pub struct VehicleSpawn {
    pub entity: EntityId,
    pub vid: u16,
    pub car: String,
}

#[derive(Clone, Debug, PartialEq)]
pub struct PositionState {
    pub entity: EntityId,
    pub vid: u16,
    /// Monotonic per-entity sequence. Every position payload is absolute; the
    /// sequence only lets receivers drop late/out-of-order frames.
    pub seq: u64,
    pub json: String,
}

#[derive(Clone, Debug, PartialEq)]
pub enum AppMsg {
    /// Small presence message so player lists can show peers even before they
    /// have spawned a vehicle.
    PlayerInfo {
        name: String,
        role: String,
    },
    /// Full state for a peer that just entered a low-frequency/realtime band.
    Snapshot {
        name: String,
        role: String,
        spawns: Vec<VehicleSpawn>,
        positions: Vec<PositionState>,
    },
    Spawn {
        name: String,
        role: String,
        entity: EntityId,
        vid: u16,
        car: String,
    },
    Delete {
        entity: EntityId,
        vid: u16,
    },
    /// A BeamMP control packet with a two-letter code (`Oc`, `Or`, `We`, `Vi`,
    /// `Yl`, `Rc`, ...). The receiver formats it with its own mapped player id.
    Control {
        code: [u8; 2],
        vid: u16,
        data: String,
    },
    /// `Om` camera switch.
    Camera {
        vid: u16,
    },
    Chat {
        name: String,
        message: String,
    },
    Event {
        name: String,
        data: String,
    },
    /// Latest vehicle positions. Sent as the payload of `Body::Update`, so it is
    /// coalesced and rate limited by the netcode engine.
    Positions {
        entries: Vec<PositionState>,
    },
    /// A peer detected another peer leaving. `target` is the P2P identity so each
    /// receiver can map it to its own local player id.
    Left {
        target: PeerId,
        name: String,
    },
    /// BeamNG.Earth floating-origin anchor for this agent's local world.
    /// Vanilla BeamNG peers never send this, so their position path is unchanged.
    Anchor {
        lat: f64,
        lon: f64,
    },
    /// Ask a newly-activated peer to replay its world state.
    RequestSnapshot,
    /// Host-side relay of another peer's application message. The original
    /// owner is preserved so receivers still attribute vehicles to the AI peer.
    Forward {
        owner: PeerId,
        payload: Vec<u8>,
    },
}

impl AppMsg {
    pub fn encode(&self) -> Vec<u8> {
        let mut w = Writer::new();
        match self {
            AppMsg::PlayerInfo { name, role } => {
                w.u8(1);
                w.string(name);
                w.string(role);
            }
            AppMsg::Snapshot {
                name,
                role,
                spawns,
                positions,
            } => {
                w.u8(2);
                w.string(name);
                w.string(role);
                w.u16_len(spawns.len());
                for s in spawns {
                    w.fixed(s.entity.as_bytes());
                    w.u16(s.vid);
                    w.string(&s.car);
                }
                w.u16_len(positions.len());
                for p in positions {
                    w.fixed(p.entity.as_bytes());
                    w.u16(p.vid);
                    w.u64(p.seq);
                    w.string(&p.json);
                }
            }
            AppMsg::Spawn {
                name,
                role,
                entity,
                vid,
                car,
            } => {
                w.u8(3);
                w.string(name);
                w.string(role);
                w.fixed(entity.as_bytes());
                w.u16(*vid);
                w.string(car);
            }
            AppMsg::Delete { entity, vid } => {
                w.u8(4);
                w.fixed(entity.as_bytes());
                w.u16(*vid);
            }
            AppMsg::Control { code, vid, data } => {
                w.u8(5);
                w.u8(code[0]);
                w.u8(code[1]);
                w.u16(*vid);
                w.string(data);
            }
            AppMsg::Camera { vid } => {
                w.u8(6);
                w.u16(*vid);
            }
            AppMsg::Chat { name, message } => {
                w.u8(7);
                w.string(name);
                w.string(message);
            }
            AppMsg::Event { name, data } => {
                w.u8(8);
                w.string(name);
                w.string(data);
            }
            AppMsg::Anchor { lat, lon } => {
                w.u8(13);
                w.u64(lat.to_bits());
                w.u64(lon.to_bits());
            }
            AppMsg::Positions { entries } => {
                w.u8(9);
                w.u16_len(entries.len());
                for p in entries {
                    w.fixed(p.entity.as_bytes());
                    w.u16(p.vid);
                    w.u64(p.seq);
                    w.string(&p.json);
                }
            }
            AppMsg::Left { target, name } => {
                w.u8(10);
                w.fixed(target.as_bytes());
                w.string(name);
            }
            AppMsg::RequestSnapshot => {
                w.u8(11);
            }
            AppMsg::Forward { owner, payload } => {
                w.u8(12);
                w.fixed(owner.as_bytes());
                w.u16_len(payload.len());
                w.fixed(payload);
            }
        }
        w.buf
    }

    pub fn decode(bytes: &[u8]) -> Option<AppMsg> {
        let mut r = Reader::new(bytes);
        Some(match r.u8()? {
            1 => AppMsg::PlayerInfo {
                name: r.string()?,
                role: r.string()?,
            },
            2 => {
                let name = r.string()?;
                let role = r.string()?;
                let spawn_count = r.u16()? as usize;
                if spawn_count > MAX_ENTRIES {
                    return None;
                }
                let mut spawns = Vec::with_capacity(spawn_count);
                for _ in 0..spawn_count {
                    let mut entity = [0u8; 16];
                    entity.copy_from_slice(r.take(16)?);
                    spawns.push(VehicleSpawn {
                        entity: EntityId::from_bytes(entity),
                        vid: r.u16()?,
                        car: r.string()?,
                    });
                }
                let pos_count = r.u16()? as usize;
                if pos_count > MAX_ENTRIES {
                    return None;
                }
                let mut positions = Vec::with_capacity(pos_count);
                for _ in 0..pos_count {
                    let mut entity = [0u8; 16];
                    entity.copy_from_slice(r.take(16)?);
                    positions.push(PositionState {
                        entity: EntityId::from_bytes(entity),
                        vid: r.u16()?,
                        seq: r.u64()?,
                        json: r.string()?,
                    });
                }
                AppMsg::Snapshot {
                    name,
                    role,
                    spawns,
                    positions,
                }
            }
            3 => {
                let name = r.string()?;
                let role = r.string()?;
                let mut entity = [0u8; 16];
                entity.copy_from_slice(r.take(16)?);
                AppMsg::Spawn {
                    name,
                    role,
                    entity: EntityId::from_bytes(entity),
                    vid: r.u16()?,
                    car: r.string()?,
                }
            }
            4 => {
                let mut entity = [0u8; 16];
                entity.copy_from_slice(r.take(16)?);
                AppMsg::Delete {
                    entity: EntityId::from_bytes(entity),
                    vid: r.u16()?,
                }
            }
            5 => AppMsg::Control {
                code: [r.u8()?, r.u8()?],
                vid: r.u16()?,
                data: r.string()?,
            },
            6 => AppMsg::Camera { vid: r.u16()? },
            7 => AppMsg::Chat {
                name: r.string()?,
                message: r.string()?,
            },
            8 => AppMsg::Event {
                name: r.string()?,
                data: r.string()?,
            },
            9 => {
                let count = r.u16()? as usize;
                if count > MAX_ENTRIES {
                    return None;
                }
                let mut entries = Vec::with_capacity(count);
                for _ in 0..count {
                    let mut entity = [0u8; 16];
                    entity.copy_from_slice(r.take(16)?);
                    entries.push(PositionState {
                        entity: EntityId::from_bytes(entity),
                        vid: r.u16()?,
                        seq: r.u64()?,
                        json: r.string()?,
                    });
                }
                AppMsg::Positions { entries }
            }
            10 => {
                let bytes = r.take(16)?;
                let mut id = [0u8; 16];
                id.copy_from_slice(bytes);
                AppMsg::Left {
                    target: PeerId::from_bytes(id),
                    name: r.string()?,
                }
            }
            11 => AppMsg::RequestSnapshot,
            12 => {
                let bytes = r.take(16)?;
                let mut id = [0u8; 16];
                id.copy_from_slice(bytes);
                let n = r.u16()? as usize;
                AppMsg::Forward {
                    owner: PeerId::from_bytes(id),
                    payload: r.take(n)?.to_vec(),
                }
            }
            13 => AppMsg::Anchor {
                lat: f64::from_bits(r.u64()?),
                lon: f64::from_bits(r.u64()?),
            },
            _ => return None,
        })
    }
}

struct Writer {
    buf: Vec<u8>,
}

impl Writer {
    fn new() -> Self {
        Self {
            buf: Vec::with_capacity(128),
        }
    }
    fn u8(&mut self, v: u8) {
        self.buf.push(v);
    }
    fn u16(&mut self, v: u16) {
        self.buf.extend_from_slice(&v.to_le_bytes());
    }

    fn u64(&mut self, v: u64) {
        self.buf.extend_from_slice(&v.to_le_bytes());
    }
    fn u16_len(&mut self, v: usize) {
        self.u16(v.min(u16::MAX as usize) as u16);
    }
    fn fixed(&mut self, b: &[u8]) {
        self.buf.extend_from_slice(b);
    }
    fn string(&mut self, s: &str) {
        let bytes = s.as_bytes();
        let n = bytes.len().min(u32::MAX as usize);
        self.buf.extend_from_slice(&(n as u32).to_le_bytes());
        self.buf.extend_from_slice(&bytes[..n]);
    }
}

struct Reader<'a> {
    buf: &'a [u8],
    pos: usize,
}

impl<'a> Reader<'a> {
    fn new(buf: &'a [u8]) -> Self {
        Self { buf, pos: 0 }
    }
    fn take(&mut self, n: usize) -> Option<&'a [u8]> {
        let end = self.pos.checked_add(n)?;
        if end > self.buf.len() {
            return None;
        }
        let s = &self.buf[self.pos..end];
        self.pos = end;
        Some(s)
    }
    fn u8(&mut self) -> Option<u8> {
        Some(self.take(1)?[0])
    }
    fn u16(&mut self) -> Option<u16> {
        let b = self.take(2)?;
        Some(u16::from_le_bytes([b[0], b[1]]))
    }
    fn u64(&mut self) -> Option<u64> {
        let b = self.take(8)?;
        Some(u64::from_le_bytes([
            b[0], b[1], b[2], b[3], b[4], b[5], b[6], b[7],
        ]))
    }
    fn string(&mut self) -> Option<String> {
        let b = self.take(4)?;
        let n = u32::from_le_bytes([b[0], b[1], b[2], b[3]]) as usize;
        if n > MAX_STRING {
            return None;
        }
        let s = self.take(n)?;
        String::from_utf8(s.to_vec()).ok()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn roundtrips() {
        let target = PeerId::from_u64(7);
        let messages = vec![
            AppMsg::PlayerInfo {
                name: "A".into(),
                role: "USER".into(),
            },
            AppMsg::Snapshot {
                name: "A".into(),
                role: "USER".into(),
                spawns: vec![VehicleSpawn {
                    entity: EntityId::from_parts(&target, 1),
                    vid: 3,
                    car: "{\"jbm\":\"covet\"}".into(),
                }],
                positions: vec![PositionState {
                    entity: EntityId::from_parts(&target, 1),
                    vid: 3,
                    seq: 1,
                    json: "{\"pos\":[1,2,3]}".into(),
                }],
            },
            AppMsg::Spawn {
                name: "A".into(),
                role: "USER".into(),
                entity: EntityId::from_parts(&target, 2),
                vid: 3,
                car: "{}".into(),
            },
            AppMsg::Delete {
                entity: EntityId::from_parts(&target, 2),
                vid: 3,
            },
            AppMsg::Control {
                code: *b"We",
                vid: 3,
                data: "{}".into(),
            },
            AppMsg::Camera { vid: 3 },
            AppMsg::Chat {
                name: "A".into(),
                message: "hello".into(),
            },
            AppMsg::Event {
                name: "x".into(),
                data: "y".into(),
            },
            AppMsg::Positions {
                entries: vec![PositionState {
                    entity: EntityId::from_parts(&target, 2),
                    vid: 3,
                    seq: 1,
                    json: "{}".into(),
                }],
            },
            AppMsg::Left {
                target,
                name: "A".into(),
            },
            AppMsg::Anchor {
                lat: 51.5,
                lon: -0.12,
            },
            AppMsg::RequestSnapshot,
        ];
        for msg in messages {
            let bytes = msg.encode();
            assert_eq!(AppMsg::decode(&bytes), Some(msg));
        }
    }

    #[test]
    fn rejects_garbage() {
        assert_eq!(AppMsg::decode(&[]), None);
        assert_eq!(AppMsg::decode(&[99]), None);
        assert_eq!(AppMsg::decode(&[9, 255, 255]), None);
    }
}
