#!/usr/bin/env bash
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
CACHE="${OBSERVE_CACHE:-${ROOT}/.cache/observability}"
PROM_VERSION="${PROM_VERSION:-2.54.1}"
GRAFANA_VERSION="${GRAFANA_VERSION:-11.1.4}"
PROM_PORT="${PROM_PORT:-9090}"
GRAFANA_PORT="${GRAFANA_PORT:-3000}"

os="$(uname -s | tr '[:upper:]' '[:lower:]')"
arch="$(uname -m)"
case "${arch}" in
  arm64|aarch64) arch="arm64" ;;
  x86_64|amd64) arch="amd64" ;;
  *) echo "unsupported arch ${arch}" >&2; exit 1 ;;
esac

pid_dir="${CACHE}/pids"
log_dir="${CACHE}/logs"

fetch_tar() {
  local url="$1"
  local marker="$2"
  if compgen -G "${marker}" >/dev/null; then
    return 0
  fi
  mkdir -p "${CACHE}"
  local tmp
  tmp="$(mktemp "${CACHE}/download.XXXXXX.tar.gz")"
  echo "downloading ${url}" >&2
  curl -fsSL "${url}" -o "${tmp}"
  tar -xzf "${tmp}" -C "${CACHE}"
  rm -f "${tmp}"
}

resolve_dir() {
  local pattern="$1"
  local match
  match="$(compgen -G "${pattern}" | head -n 1 || true)"
  if [[ -z "${match}" || ! -d "${match}" ]]; then
    echo "missing directory ${pattern}" >&2
    exit 1
  fi
  echo "${match}"
}

up() {
  mkdir -p "${pid_dir}" "${log_dir}" "${CACHE}/grafana-data"

  fetch_tar \
    "https://github.com/prometheus/prometheus/releases/download/v${PROM_VERSION}/prometheus-${PROM_VERSION}.${os}-${arch}.tar.gz" \
    "${CACHE}/prometheus-${PROM_VERSION}.${os}-${arch}"
  fetch_tar \
    "https://dl.grafana.com/oss/release/grafana-${GRAFANA_VERSION}.${os}-${arch}.tar.gz" \
    "${CACHE}/grafana*${GRAFANA_VERSION}"
  local prom_dir grafana_dir
  prom_dir="$(resolve_dir "${CACHE}/prometheus-${PROM_VERSION}.${os}-${arch}")"
  grafana_dir="$(resolve_dir "${CACHE}/grafana*${GRAFANA_VERSION}")"

  if [[ ! -x "${prom_dir}/prometheus" ]]; then
    echo "prometheus binary missing in ${prom_dir}" >&2
    exit 1
  fi
  if [[ ! -x "${grafana_dir}/bin/grafana" && ! -x "${grafana_dir}/bin/grafana-server" ]]; then
    echo "grafana binary missing in ${grafana_dir}" >&2
    exit 1
  fi

  if ! curl -fsS "http://127.0.0.1:8080/metrics" >/dev/null; then
    echo "frontend /metrics is not reachable on :8080; start the data plane first" >&2
  fi

  if ! curl -fsS "http://127.0.0.1:${PROM_PORT}/-/ready" >/dev/null 2>&1; then
    nohup "${prom_dir}/prometheus" \
      --config.file="${ROOT}/ops/prometheus/prometheus-native.yml" \
      --storage.tsdb.path="${CACHE}/prometheus-data" \
      --web.listen-address="127.0.0.1:${PROM_PORT}" \
      --web.enable-lifecycle \
      >"${log_dir}/prometheus.log" 2>&1 &
    echo $! >"${pid_dir}/prometheus.pid"
    disown || true
  fi

  export PROM_URL="http://127.0.0.1:${PROM_PORT}"
  export GRAFANA_DASHBOARDS="${ROOT}/ops/grafana/dashboards"
  export GF_AUTH_ANONYMOUS_ENABLED=true
  export GF_AUTH_ANONYMOUS_ORG_ROLE=Admin
  export GF_AUTH_DISABLE_LOGIN_FORM=true
  export GF_USERS_DEFAULT_THEME=dark
  export GF_SERVER_HTTP_ADDR=127.0.0.1
  export GF_SERVER_HTTP_PORT="${GRAFANA_PORT}"
  export GF_PATHS_PROVISIONING="${ROOT}/ops/grafana/provisioning"
  export GF_PATHS_DATA="${CACHE}/grafana-data"
  export GF_PATHS_LOGS="${log_dir}"
  export GF_ANALYTICS_REPORTING_ENABLED=false
  export GF_ANALYTICS_CHECK_FOR_UPDATES=false

  if ! curl -fsS "http://127.0.0.1:${GRAFANA_PORT}/api/health" >/dev/null 2>&1; then
    local grafana_bin="${grafana_dir}/bin/grafana"
    if [[ -x "${grafana_bin}" ]]; then
      nohup "${grafana_bin}" server --homepath "${grafana_dir}" \
        >"${log_dir}/grafana.log" 2>&1 &
    else
      nohup "${grafana_dir}/bin/grafana-server" --homepath "${grafana_dir}" \
        >"${log_dir}/grafana.log" 2>&1 &
    fi
    echo $! >"${pid_dir}/grafana.pid"
    disown || true
  fi

  for _ in $(seq 1 60); do
    if curl -fsS "http://127.0.0.1:${PROM_PORT}/-/ready" >/dev/null 2>&1 \
      && curl -fsS "http://127.0.0.1:${GRAFANA_PORT}/api/health" >/dev/null 2>&1; then
      echo "prometheus http://127.0.0.1:${PROM_PORT}"
      echo "grafana    http://127.0.0.1:${GRAFANA_PORT}/d/inference-core"
      return 0
    fi
    sleep 1
  done
  echo "observability processes started but health checks timed out; see ${log_dir}" >&2
  exit 1
}

down() {
  for name in grafana prometheus; do
    local pid_file="${pid_dir}/${name}.pid"
    if [[ -f "${pid_file}" ]]; then
      local pid
      pid="$(cat "${pid_file}")"
      if kill -0 "${pid}" 2>/dev/null; then
        kill "${pid}" 2>/dev/null || true
      fi
      rm -f "${pid_file}"
    fi
  done
}

case "${1:-up}" in
  up) up ;;
  down) down ;;
  *) echo "usage: $0 up|down" >&2; exit 1 ;;
esac
