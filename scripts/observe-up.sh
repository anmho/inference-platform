#!/usr/bin/env bash
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "${ROOT}"

if docker info >/dev/null 2>&1; then
  exec docker compose -f docker-compose.observe.yml up -d
fi

echo "docker is not running; starting Prometheus and Grafana on the host" >&2
exec ./scripts/observe-host.sh up
