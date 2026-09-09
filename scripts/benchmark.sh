#!/usr/bin/env bash
set -euo pipefail

# Single-model load. The configured model is the only one exercised.
source ./scripts/load-config.sh

BASE_URL="${BASE_URL:-http://127.0.0.1:8080}"
API_KEY="${API_KEY:-dev-key}"
MODEL="${MODEL:-${MODEL_ID:-synthetic-fast-001}}"
BENCHMARK_DIR="${BENCHMARK_DIR:-benchmarks}"
BENCHMARK_ID="${BENCHMARK_ID:-$(date -u +%Y%m%dT%H%M%SZ)-$(echo "${MODEL}" | tr '/:' '--')}"
GRAFANA_URL="${GRAFANA_URL:-http://127.0.0.1:3000/d/inference-core/inference-health-and-throughput}"

if ! curl -fsS "${BASE_URL}/healthz" >/dev/null; then
  echo "frontend is not healthy at ${BASE_URL}" >&2
  echo "start it first: CONFIG_FILE=${CONFIG_FILE:-./config/synthetic.yaml} cargo run -p inference-frontend --bin inference-frontend" >&2
  exit 1
fi

if ! command -v k6 >/dev/null 2>&1; then
  echo "k6 is required (brew install k6)" >&2
  exit 1
fi

mkdir -p "${BENCHMARK_DIR}"
echo "benchmark model=${MODEL} url=${BASE_URL}"
echo "dashboard ${GRAFANA_URL}?from=now-15m&to=now"

env -u K6_DURATION -u K6_VUS -u K6_ITERATIONS -u K6_STAGES \
GENERATE_VUS="${GENERATE_VUS:-${K6_GENERATE_VUS:-8}}" \
STREAM_VUS="${STREAM_VUS:-${K6_STREAM_VUS:-4}}" \
DURATION="${DURATION:-${K6_DURATION:-30s}}" \
REQUEST_TIMEOUT="${REQUEST_TIMEOUT:-${K6_REQUEST_TIMEOUT:-30s}}" \
BASE_URL="${BASE_URL}" \
API_KEY="${API_KEY}" \
MODEL="${MODEL}" \
k6 run \
  --summary-export "${BENCHMARK_DIR}/${BENCHMARK_ID}-summary.json" \
  scripts/k6-connect.js | tee "${BENCHMARK_DIR}/${BENCHMARK_ID}.txt"

echo
echo "wrote ${BENCHMARK_DIR}/${BENCHMARK_ID}.txt"
echo "grafana ${GRAFANA_URL}"
