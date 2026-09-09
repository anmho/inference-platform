#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
DIAGRAM_DIR="$ROOT_DIR/docs/diagrams"

export LC_ALL=C
export TZ=UTC

if [[ ! -x "$DIAGRAM_DIR/node_modules/.bin/mmdc" ]]; then
  npm ci --prefix "$DIAGRAM_DIR"
fi

diagrams=(
  architecture
  generate
  resume
  reclaim
  lifecycle
  budget-quota
  local-topology
)

for diagram in "${diagrams[@]}"; do
  "$DIAGRAM_DIR/node_modules/.bin/mmdc" \
    --input "$DIAGRAM_DIR/$diagram.mmd" \
    --output "$DIAGRAM_DIR/$diagram.svg" \
    --configFile "$DIAGRAM_DIR/mermaid.config.json" \
    --backgroundColor transparent \
    --quiet
done
