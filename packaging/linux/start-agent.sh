#!/usr/bin/env bash
# Usage: beammmo [--no-browser] [other agent flags...] [host:port seed]
#   --no-browser   do not open the dashboard in a web browser
# Stop BeamMMO with the dashboard's Quit button (or Ctrl+C here).
set -euo pipefail
cd /opt/beammo
SEED=""
EXTRA=()
for arg in "$@"; do
  case "$arg" in
    -*) EXTRA+=("$arg") ;;
    *) SEED="$arg" ;;
  esac
done
if [ -z "$SEED" ] && [ -t 0 ]; then
  read -r -p "Host seed (blank = join the public swarm): " SEED
fi
if [ -z "$SEED" ]; then
  echo "Starting BeamMMO... (Quit button on the dashboard or Ctrl+C to stop)"
  exec ./beam-p2p-agent --host --port 30814 \
    --web-port 8420 --verbose "${EXTRA[@]}"
else
  echo "Joining $SEED... (Quit button on the dashboard or Ctrl+C to stop)"
  # Default P2P ports (TCP 41255, UDP 59076): inside the ranges the package
  # allows in ufw. If one is busy the agent takes the next free port in its
  # range, and if the router has it mapped to another machine it moves too.
  # UPnP/NAT-PMP is on, so other players can reach this machine directly.
  exec ./beam-p2p-agent --seed "$SEED" --port 30814 \
    --web-port 8420 --verbose "${EXTRA[@]}"
fi
