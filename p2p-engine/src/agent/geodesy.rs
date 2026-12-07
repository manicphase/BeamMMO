//! WGS84 geodetic <-> ECEF <-> local ENU, matching BeamNG.Earth's
//! `beamngEarth/geodesy.lua` world convention. Used only when both peers
//! advertise a floating-origin anchor.

use serde_json::Value;

const A: f64 = 6_378_137.0;
const F: f64 = 1.0 / 298.257_223_563;
const E2: f64 = F * (2.0 - F);

fn rad(deg: f64) -> f64 {
    deg.to_radians()
}
fn deg(rad: f64) -> f64 {
    rad.to_degrees()
}

fn geodetic_to_ecef(lat_deg: f64, lon_deg: f64, h: f64) -> (f64, f64, f64) {
    let lat = rad(lat_deg);
    let lon = rad(lon_deg);
    let (sl, cl) = lat.sin_cos();
    let n = A / (1.0 - E2 * sl * sl).sqrt();
    let r = (n + h) * cl;
    (r * lon.cos(), r * lon.sin(), (n * (1.0 - E2) + h) * sl)
}

fn ecef_to_geodetic(x: f64, y: f64, z: f64) -> (f64, f64, f64) {
    let p = (x * x + y * y).sqrt();
    let lon = y.atan2(x);
    let mut lat = z.atan2(p * (1.0 - E2));
    for _ in 0..6 {
        let sl = lat.sin();
        let n = A / (1.0 - E2 * sl * sl).sqrt();
        lat = (z + E2 * n * sl).atan2(p);
    }
    let (sl, cl) = lat.sin_cos();
    let h = p * cl + z * sl - A * (1.0 - E2 * sl * sl).sqrt();
    (deg(lat), deg(lon), h)
}

#[derive(Clone)]
pub struct Anchor {
    pub lat: f64,
    pub lon: f64,
    ox: f64,
    oy: f64,
    oz: f64,
    ex: f64,
    ey: f64,
    ez: f64,
    nx: f64,
    ny: f64,
    nz: f64,
    ux: f64,
    uy: f64,
    uz: f64,
}

impl Anchor {
    pub fn new(lat_deg: f64, lon_deg: f64) -> Self {
        let lat = rad(lat_deg);
        let lon = rad(lon_deg);
        let (sl, cl) = lat.sin_cos();
        let (so, co) = lon.sin_cos();
        let (ox, oy, oz) = geodetic_to_ecef(lat_deg, lon_deg, 0.0);
        Self {
            lat: lat_deg,
            lon: lon_deg,
            ox,
            oy,
            oz,
            ex: -so,
            ey: co,
            ez: 0.0,
            nx: -sl * co,
            ny: -sl * so,
            nz: cl,
            ux: cl * co,
            uy: cl * so,
            uz: sl,
        }
    }

    fn ecef_to_enu(&self, x: f64, y: f64, z: f64) -> (f64, f64, f64) {
        let dx = x - self.ox;
        let dy = y - self.oy;
        let dz = z - self.oz;
        (
            self.ex * dx + self.ey * dy + self.ez * dz,
            self.nx * dx + self.ny * dy + self.nz * dz,
            self.ux * dx + self.uy * dy + self.uz * dz,
        )
    }

    fn enu_to_ecef(&self, e: f64, n: f64, u: f64) -> (f64, f64, f64) {
        (
            self.ox + self.ex * e + self.nx * n + self.ux * u,
            self.oy + self.ey * e + self.ny * n + self.uy * u,
            self.oz + self.ez * e + self.nz * n + self.uz * u,
        )
    }

    fn enu_to_geodetic(&self, e: f64, n: f64, u: f64) -> (f64, f64, f64) {
        let (x, y, z) = self.enu_to_ecef(e, n, u);
        ecef_to_geodetic(x, y, z)
    }

    fn geodetic_to_enu(&self, lat: f64, lon: f64, h: f64) -> (f64, f64, f64) {
        let (x, y, z) = geodetic_to_ecef(lat, lon, h);
        self.ecef_to_enu(x, y, z)
    }

    pub fn world_to_geodetic(&self, x: f64, y: f64, z: f64) -> (f64, f64, f64) {
        let mut qx = x;
        let mut qy = y;
        let (mut lat, mut lon, _) = self.enu_to_geodetic(qx, qy, 0.0);
        for _ in 0..2 {
            let (ex, ey, _) = self.geodetic_to_enu(lat, lon, 0.0);
            qx += x - ex;
            qy += y - ey;
            (lat, lon, _) = self.enu_to_geodetic(qx, qy, 0.0);
        }
        let (_, _, mut h) = self.enu_to_geodetic(x, y, z);
        let (sl, cl) = rad(lat).sin_cos();
        let (so, co) = rad(lon).sin_cos();
        let rate = self.ux * cl * co + self.uy * cl * so + self.uz * sl;
        for _ in 0..2 {
            let (_, _, u) = self.geodetic_to_enu(lat, lon, h);
            if rate.abs() > 1e-12 {
                h += (z - u) / rate;
            }
        }
        (lat, lon, h)
    }

    pub fn geodetic_to_world(&self, lat: f64, lon: f64, h: f64) -> (f64, f64, f64) {
        let (x, y, _) = self.geodetic_to_enu(lat, lon, 0.0);
        let (_, _, z) = self.geodetic_to_enu(lat, lon, h);
        (x, y, z)
    }

    fn transform_to(&self, other: &Anchor) -> ([f64; 9], [f64; 3]) {
        let ea = [
            [self.ex, self.ey, self.ez],
            [self.nx, self.ny, self.nz],
            [self.ux, self.uy, self.uz],
        ];
        let eb = [
            [other.ex, other.ey, other.ez],
            [other.nx, other.ny, other.nz],
            [other.ux, other.uy, other.uz],
        ];
        let mut r = [0.0; 9];
        for i in 0..3 {
            for j in 0..3 {
                r[i * 3 + j] = (0..3).map(|k| eb[i][k] * ea[j][k]).sum();
            }
        }
        let dx = self.ox - other.ox;
        let dy = self.oy - other.oy;
        let dz = self.oz - other.oz;
        let t = [
            eb[0][0] * dx + eb[0][1] * dy + eb[0][2] * dz,
            eb[1][0] * dx + eb[1][1] * dy + eb[1][2] * dz,
            eb[2][0] * dx + eb[2][1] * dy + eb[2][2] * dz,
        ];
        (r, t)
    }
}

fn mat_to_quat(r: &[f64; 9]) -> (f64, f64, f64, f64) {
    let tr = r[0] + r[4] + r[8];
    let (mut x, mut y, mut z, mut w);
    if tr > 0.0 {
        let s = (tr + 1.0).sqrt() * 2.0;
        w = 0.25 * s;
        x = (r[7] - r[5]) / s;
        y = (r[2] - r[6]) / s;
        z = (r[3] - r[1]) / s;
    } else if r[0] > r[4] && r[0] > r[8] {
        let s = (1.0 + r[0] - r[4] - r[8]).sqrt() * 2.0;
        w = (r[7] - r[5]) / s;
        x = 0.25 * s;
        y = (r[1] + r[3]) / s;
        z = (r[2] + r[6]) / s;
    } else if r[4] > r[8] {
        let s = (1.0 + r[4] - r[0] - r[8]).sqrt() * 2.0;
        w = (r[2] - r[6]) / s;
        x = (r[1] + r[3]) / s;
        y = 0.25 * s;
        z = (r[5] + r[7]) / s;
    } else {
        let s = (1.0 + r[8] - r[0] - r[4]).sqrt() * 2.0;
        w = (r[3] - r[1]) / s;
        x = (r[2] + r[6]) / s;
        y = (r[5] + r[7]) / s;
        z = 0.25 * s;
    }
    let n = (x * x + y * y + z * z + w * w).sqrt();
    if n > 0.0 {
        x /= n;
        y /= n;
        z /= n;
        w /= n;
    }
    (x, y, z, w)
}

fn quat_mul(a: (f64, f64, f64, f64), b: (f64, f64, f64, f64)) -> (f64, f64, f64, f64) {
    let (ax, ay, az, aw) = a;
    let (bx, by, bz, bw) = b;
    (
        aw * bx + ax * bw + ay * bz - az * by,
        aw * by - ax * bz + ay * bw + az * bx,
        aw * bz + ax * by - ay * bx + az * bw,
        aw * bw - ax * bx - ay * by - az * bz,
    )
}

/// Transform a local world position from one anchor frame into another.
pub fn transform_world_position(
    x: f64,
    y: f64,
    z: f64,
    from_lat: f64,
    from_lon: f64,
    to_lat: f64,
    to_lon: f64,
) -> (f64, f64, f64) {
    let from = Anchor::new(from_lat, from_lon);
    let to = Anchor::new(to_lat, to_lon);
    let (lat, lon, h) = from.world_to_geodetic(x, y, z);
    to.geodetic_to_world(lat, lon, h)
}

/// Transform an `Os` car JSON position/rotation from one anchor frame to another.
pub fn transform_spawn_car(
    car: &str,
    from_lat: f64,
    from_lon: f64,
    to_lat: f64,
    to_lon: f64,
) -> Option<String> {
    let mut value: Value = serde_json::from_str(car).ok()?;
    let from = Anchor::new(from_lat, from_lon);
    let to = Anchor::new(to_lat, to_lon);
    if let Some(pos) = value.get_mut("pos").and_then(Value::as_array_mut) {
        if pos.len() >= 3 {
            let x = pos[0].as_f64()?;
            let y = pos[1].as_f64()?;
            let z = pos[2].as_f64()?;
            let (lat, lon, h) = from.world_to_geodetic(x, y, z);
            let (nx, ny, nz) = to.geodetic_to_world(lat, lon, h);
            pos[0] = Value::from(nx);
            pos[1] = Value::from(ny);
            pos[2] = Value::from(nz);
        }
    }
    if let Some(rot) = value.get_mut("rot").and_then(Value::as_array_mut) {
        if rot.len() >= 4 {
            let q = quat_mul(
                (
                    rot[0].as_f64()?,
                    rot[1].as_f64()?,
                    rot[2].as_f64()?,
                    rot[3].as_f64()?,
                ),
                mat_to_quat(&from.transform_to(&to).0),
            );
            rot[0] = Value::from(q.0);
            rot[1] = Value::from(q.1);
            rot[2] = Value::from(q.2);
            rot[3] = Value::from(q.3);
        }
    }
    serde_json::to_string(&value).ok()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn world_geodetic_roundtrip() {
        let a = Anchor::new(51.5, -0.12);
        let (x, y, z) = (1234.5, -678.9, 42.0);
        let (lat, lon, h) = a.world_to_geodetic(x, y, z);
        let (nx, ny, nz) = a.geodetic_to_world(lat, lon, h);
        assert!((nx - x).abs() < 0.01, "x {nx} vs {x}");
        assert!((ny - y).abs() < 0.01, "y {ny} vs {y}");
        assert!((nz - z).abs() < 0.01, "z {nz} vs {z}");
    }

    #[test]
    fn same_anchor_spawn_is_identity() {
        let car = r#"{"pos":[100,200,10],"rot":[0,0,0.2,0.98]}"#;
        let out = transform_spawn_car(car, 51.5, -0.12, 51.5, -0.12).unwrap();
        let v: Value = serde_json::from_str(&out).unwrap();
        let p = v["pos"].as_array().unwrap();
        assert!((p[0].as_f64().unwrap() - 100.0).abs() < 0.001);
        assert!((p[1].as_f64().unwrap() - 200.0).abs() < 0.001);
    }

    #[test]
    fn world_position_between_anchors_is_identity() {
        let (x, y, z) = transform_world_position(100.0, 200.0, 10.0, 58.0, -3.88, 58.0, -3.88);
        assert!((x - 100.0).abs() < 0.01);
        assert!((y - 200.0).abs() < 0.01);
        assert!((z - 10.0).abs() < 0.01);
    }

    #[test]
    fn different_anchor_spawn_moves() {
        let car = r#"{"pos":[100,200,10],"rot":[0,0,1,0]}"#;
        let out = transform_spawn_car(car, 51.5, -0.12, 51.5001, -0.1199).unwrap();
        let v: Value = serde_json::from_str(&out).unwrap();
        let p = v["pos"].as_array().unwrap();
        assert!((p[0].as_f64().unwrap() - 100.0).abs() > 0.1);
    }
}
