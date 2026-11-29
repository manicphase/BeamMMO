#!/usr/bin/env bash
set -euo pipefail
cd /opt/beammo
NAME="${USER:-Player}"
SEED="${1:-}"
if [ -z "$SEED" ]; then
  read -r -p "Host seed (blank = host the Italy lobby): " SEED
fi
if [ -z "$SEED" ]; then
  echo "Starting BeamMMO host..."
  exec ./beam-p2p-agent --host --name "$NAME" --port 30814 \
    --web-port 8420 --verbose
else
  echo "Joining $SEED..."
  exec ./beam-p2p-agent --name "$NAME" --seed "$SEED" --port 30814 \
    --p2p-port 0 --p2p-udp-port 0 --web-port 8420 \
    --no-port-forward --verbose
fi
