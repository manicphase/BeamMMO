#!/usr/bin/env bash
set -euo pipefail
cd /opt/beammo
SEED="${1:-}"
if [ -z "$SEED" ]; then
  read -r -p "Host seed (blank = join the public swarm): " SEED
fi
if [ -z "$SEED" ]; then
  echo "Starting BeamMMO..."
  exec ./beam-p2p-agent --host --port 30814 \
    --web-port 8420 --verbose
else
  echo "Joining $SEED..."
  # Default P2P ports (TCP 41255, UDP 59076): inside the ranges the package
  # allows in ufw. If one is busy the agent takes the next free port in its
  # range, and if the router has it mapped to another machine it moves too.
  # UPnP/NAT-PMP is on, so other players can reach this machine directly.
  exec ./beam-p2p-agent --seed "$SEED" --port 30814 \
    --web-port 8420 --verbose
fi
