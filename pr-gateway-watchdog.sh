#!/usr/bin/env bash
# pr-gateway-watchdog.sh — vérifie que pr-gateway tourne, la relance si nécessaire
set -euo pipefail

GATEWAY_DIR="/opt/data/oss/hermes-pr-gateway"
CTL="$GATEWAY_DIR/pr-gateway-ctl.sh"
PORT="${PR_GATEWAY_PORT:-8645}"

# Vérifie si la gateway répond
if curl -sf "http://localhost:${PORT}/health" >/dev/null 2>&1; then
    # Tout va bien, silence
    exit 0
fi

# Elle ne répond pas — on relance
echo "$(date -Iseconds) pr-gateway down, restarting..."
"$CTL" stop 2>/dev/null || true
sleep 1
"$CTL" start
echo "$(date -Iseconds) pr-gateway restarted (pid=$(cat "$GATEWAY_DIR/pr-gateway.pid"))"
