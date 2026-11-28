#!/usr/bin/env bash
set -euo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
VERSION="0.0.3"
OUT="$ROOT/dist/installers"
GUEST="$ROOT/dist/BeamMMO-Guest"
STAGE="$OUT/stage"
rm -rf "$OUT"
mkdir -p "$STAGE/windows" "$STAGE/linux/opt/beammo" "$STAGE/linux/DEBIAN" \
         "$STAGE/linux/usr/bin" "$STAGE/linux/usr/share/applications" \
         "$STAGE/linux/usr/share/doc/beammo"

# --- Windows installer ---
cp "$ROOT/p2p-engine/target/x86_64-pc-windows-gnu/release/beam-p2p-agent.exe" "$STAGE/windows/"
cp "$GUEST/windows/BeamMP-Launcher.exe" "$STAGE/windows/"
cp "$ROOT/packaging/windows/BeamMMO.cmd" "$STAGE/windows/"
cp "$GUEST/beammp.zip" "$STAGE/windows/"
cp "$ROOT/packaging/README.txt" "$STAGE/windows/README.txt"
cp -r "$GUEST/LICENSES" "$STAGE/windows/LICENSES"
cp "$ROOT/packaging/windows/BeamMMO.nsi" "$STAGE/windows/"
# Prefer a portable extracted NSIS if present, otherwise require makensis on PATH.
if [ -x /tmp/nsis/usr/bin/makensis ]; then
  export NSISDIR=/tmp/nsis/usr/share/nsis
  MAKENSIS=/tmp/nsis/usr/bin/makensis
else
  MAKENSIS="$(command -v makensis || true)"
fi
[ -n "$MAKENSIS" ] || { echo "makensis not found" >&2; exit 1; }
( cd "$STAGE/windows" && "$MAKENSIS" BeamMMO.nsi )
mv "$STAGE/windows/BeamMMO-Setup-$VERSION.exe" "$OUT/BeamMMO-Setup-$VERSION.exe"

# --- Linux .deb ---
cp "$ROOT/p2p-engine/target/release/beam-p2p-agent" "$STAGE/linux/opt/beammo/"
cp "$GUEST/linux/BeamMP-Launcher" "$STAGE/linux/opt/beammo/"
cp "$ROOT/packaging/linux/start-agent.sh" "$STAGE/linux/opt/beammo/start-agent.sh"
cp "$GUEST/beammp.zip" "$STAGE/linux/opt/beammo/"
cp "$ROOT/packaging/README.txt" "$STAGE/linux/opt/beammo/README.txt"
cp -r "$GUEST/LICENSES" "$STAGE/linux/opt/beammo/LICENSES"
cp "$ROOT/packaging/README.txt" "$STAGE/linux/usr/share/doc/beammo/README.txt"
cp "$ROOT/packaging/linux/beammo.desktop" "$STAGE/linux/usr/share/applications/"
cp "$ROOT/packaging/linux/beammp-launcher.desktop" "$STAGE/linux/usr/share/applications/"
ln -s /opt/beammo/start-agent.sh "$STAGE/linux/usr/bin/beammo"
chmod 755 "$STAGE/linux/opt/beammo/beam-p2p-agent" "$STAGE/linux/opt/beammo/BeamMP-Launcher" "$STAGE/linux/opt/beammo/start-agent.sh"
cp "$ROOT/packaging/linux/control" "$STAGE/linux/DEBIAN/control"
chmod 644 "$STAGE/linux/DEBIAN/control"
dpkg-deb --build --root-owner-group "$STAGE/linux" "$OUT/beammo_${VERSION}_amd64.deb"

rm -rf "$STAGE"
ls -lh "$OUT"
