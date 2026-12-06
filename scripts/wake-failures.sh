#!/usr/bin/env sh
# Fails if the engine recorded any actor wake failure: a start that errored or timed out, or a
# fired alarm the actor never acknowledged (protocol v11). Run after the probes.
set -eu
NAME="${RIVET_ENGINE_NAME:-rivet-engine}"
IP=$(docker inspect "$NAME" --format '{{range .NetworkSettings.Networks}}{{.IPAddress}}{{end}}')
FAILURES=$(curl -sf "http://$IP:6430/metrics" | grep '^rivet_pegboard_actor_wake_failures_total' || true)
if [ -n "$FAILURES" ]; then
  echo "engine recorded actor wake failures:" >&2
  echo "$FAILURES" >&2
  exit 1
fi
echo "no actor wake failures"
