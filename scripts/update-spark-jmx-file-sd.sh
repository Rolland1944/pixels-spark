#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
export PIXELS_SPARK_CONFIG="${PIXELS_SPARK_CONFIG:-${ROOT_DIR}/etc/pixels-spark.properties}"
source "${ROOT_DIR}/scripts/lib/pixels-config.sh"

PROFILE="${PROFILE:-final}"
OUTPUT_FILE="${OUTPUT_FILE:-${ROOT_DIR}/tmp/prometheus/spark-jmx-targets.json}"
WATCH="${WATCH:-false}"
INTERVAL="${INTERVAL:-15}"
RESOLVE_TO_IP="${RESOLVE_TO_IP:-false}"
JMX_BASE_PORT="${JMX_BASE_PORT:-9404}"

LOG_DIR="${LOG_DIR:-${ROOT_DIR}/tmp/hudi_hybench_final_cdc_logs}"

mkdir -p "$(dirname "${OUTPUT_FILE}")"

log() {
  printf '[%s] %s\n' "$(date -u +%Y-%m-%dT%H:%M:%SZ)" "$*"
}

jmx_port_for() {
  case "$1" in
    customer) printf '%s' "$((JMX_BASE_PORT + 0))" ;;
    company) printf '%s' "$((JMX_BASE_PORT + 1))" ;;
    savingaccount) printf '%s' "$((JMX_BASE_PORT + 2))" ;;
    checkingaccount) printf '%s' "$((JMX_BASE_PORT + 3))" ;;
    transfer) printf '%s' "$((JMX_BASE_PORT + 4))" ;;
    checking) printf '%s' "$((JMX_BASE_PORT + 5))" ;;
    loanapps) printf '%s' "$((JMX_BASE_PORT + 6))" ;;
    loantrans) printf '%s' "$((JMX_BASE_PORT + 7))" ;;
    *) return 1 ;;
  esac
}

extract_app_id() {
  local log_file="$1"
  local line
  line="$(
    grep -E 'tracking URL: https?://.*/proxy/application_[0-9_]+/' "${log_file}" 2>/dev/null | tail -n 1 || true
  )"
  if [[ -z "${line}" ]]; then
    return 1
  fi
  printf '%s' "${line}" | sed -E 's#.*tracking URL: https?://[^/]+/proxy/(application_[0-9_]+)/.*#\1#'
}

tracking_host_for_app() {
  local app_id="$1"
  local tracking_url
  tracking_url="$(
    yarn application -status "${app_id}" 2>/dev/null \
      | awk -F': ' '/Tracking-URL/ {print $2; exit}'
  )"
  if [[ -z "${tracking_url}" || "${tracking_url}" == "N/A" ]]; then
    return 1
  fi

  printf '%s' "${tracking_url}" \
    | sed -E 's#^[[:space:]]+##; s#^https?://##; s#/.*$##; s#:[0-9]+$##'
}

maybe_resolve_host() {
  local host="$1"
  if [[ "${RESOLVE_TO_IP}" != "true" ]]; then
    printf '%s' "${host}"
    return 0
  fi

  local resolved
  resolved="$(getent ahostsv4 "${host}" 2>/dev/null | awk 'NR==1 {print $1}')"
  if [[ -n "${resolved}" ]]; then
    printf '%s' "${resolved}"
  else
    printf '%s' "${host}"
  fi
}

discover_writer_logs() {
  [[ -d "${LOG_DIR}" ]] || return 0
  find "${LOG_DIR}" -maxdepth 1 -type f -name '*.log' ! -name 'compactor-*.log' | sort
}

write_targets() {
  declare -A targets=()
  declare -A labels=()

  local log_file table app_id host resolved_host port
  while IFS= read -r log_file; do
    [[ -n "${log_file}" ]] || continue
    table="$(basename "${log_file}" .log)"
    port="$(jmx_port_for "${table}")" || continue
    app_id="$(extract_app_id "${log_file}")" || continue
    host="$(tracking_host_for_app "${app_id}")" || continue
    resolved_host="$(maybe_resolve_host "${host}")"
    targets["${table}"]="${resolved_host}:${port}"
    labels["${table}"]="${app_id}|${host}"
  done < <(discover_writer_logs)

  {
    printf '[\n'
    local first=1
    local table target label_data app_id host
    while IFS= read -r table; do
      [[ -n "${table}" ]] || continue
      target="${targets[$table]}"
      label_data="${labels[$table]}"
      app_id="${label_data%%|*}"
      host="${label_data#*|}"
      if [[ "${first}" -eq 0 ]]; then
        printf ',\n'
      fi
      first=0
      printf '  {\n'
      printf '    "targets": ["%s"],\n' "${target}"
      printf '    "labels": {\n'
      printf '      "job": "pixels-spark-jmx",\n'
      printf '      "profile": "%s",\n' "${PROFILE}"
      printf '      "table": "%s",\n' "${table}"
      printf '      "role": "writer",\n'
      printf '      "app": "%s",\n' "${app_id}"
      printf '      "spark_driver_host": "%s"\n' "${host}"
      printf '    }\n'
      printf '  }'
    done < <(printf '%s\n' "${!targets[@]}" | sort)
    printf '\n]\n'
  } > "${OUTPUT_FILE}.tmp"

  mv "${OUTPUT_FILE}.tmp" "${OUTPUT_FILE}"
  log "wrote ${OUTPUT_FILE}"
}

usage() {
  cat <<'EOF'
Usage:
  scripts/update-spark-jmx-file-sd.sh [--watch] [--interval SEC]

Optional env:
  PROFILE         label value, default final
  LOG_DIR         writer log directory
  OUTPUT_FILE     file_sd JSON output path
  JMX_BASE_PORT   base port for customer/company/... mapping, default 9404
  RESOLVE_TO_IP   true to resolve Spark driver hostnames to IPv4 addresses
  WATCH           true to keep updating the file
  INTERVAL        seconds between updates in watch mode
EOF
}

while [[ $# -gt 0 ]]; do
  case "$1" in
    --watch)
      WATCH="true"
      shift
      ;;
    --interval)
      INTERVAL="${2:-15}"
      shift 2
      ;;
    -h|--help)
      usage
      exit 0
      ;;
    *)
      echo "Unknown argument: $1" >&2
      usage >&2
      exit 1
      ;;
  esac
done

if [[ "${WATCH}" == "true" ]]; then
  while true; do
    write_targets
    sleep "${INTERVAL}"
  done
else
  write_targets
fi
