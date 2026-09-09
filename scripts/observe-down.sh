#!/usr/bin/env bash
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "${ROOT}"

if docker info >/dev/null 2>&1 && docker compose -f docker-compose.observe.yml ps -q 2>/dev/null | grep -q .; then
  docker compose -f docker-compose.observe.yml down
fi

./scripts/observe-host.sh down
