#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
export PIXELS_SPARK_CONFIG="${PIXELS_SPARK_CONFIG:-${ROOT_DIR}/etc/pixels-spark.properties}"
source "${ROOT_DIR}/scripts/lib/pixels-config.sh"

OUTPUT_FILE="${OUTPUT_FILE:-${ROOT_DIR}/tmp/prometheus/spark-ui-targets.json}"
INCLUDE_COMPACTORS="${INCLUDE_COMPACTORS:-false}"
WATCH="${WATCH:-false}"
INTERVAL="${INTERVAL:-15}"

DEFAULT_LOG_DIRS=(
  "${ROOT_DIR}/tmp/hudi_hybench_final_cdc_logs"
)

if [[ -n "${SPARK_UI_LOG_DIRS:-}" ]]; then
  IFS=',' read -r -a LOG_DIRS <<< "${SPARK_UI_LOG_DIRS}"
else
  LOG_DIRS=("${DEFAULT_LOG_DIRS[@]}")
fi

mkdir -p "$(dirname "${OUTPUT_FILE}")"

log() {
  printf '[%s] %s\n' "$(date -u +%Y-%m-%dT%H:%M:%SZ)" "$*"
}

profile_from_dir() {
  local dir_name
  dir_name="$(basename "$1")"
  printf '%s' "${dir_name#hybench_}" | sed -E 's/_cdc_logs$//; s/_hudi_cdc_logs$//; s/_logs$//'
}

extract_tracking_info() {
  local log_file="$1"
  local line
  line="$(
    grep -E 'tracking URL: https?://' "${log_file}" 2>/dev/null | tail -n 1 || true
  )"
  if [[ -z "${line}" ]]; then
    return 1
  fi

  local tracking_url app_id
  tracking_url="$(printf '%s' "${line}" | sed -E 's#.*tracking URL: (https?://[^[:space:]]+).*#\1#')"
  app_id="$(
    grep -E 'Application report for application_[0-9_]+' "${log_file}" 2>/dev/null | tail -n 1 \
      | sed -E 's#.*Application report for (application_[0-9_]+).*#\1#' || true
  )"
  if [[ -z "${app_id}" ]]; then
    app_id="$(printf '%s' "${tracking_url}" | sed -nE 's#.*(/proxy/)?(application_[0-9_]+).*#\2#p')"
  fi

  if [[ -z "${tracking_url}" || "${tracking_url}" == "${line}" ]]; then
    return 1
  fi

  printf '%s\t%s\n' "${tracking_url}" "${app_id}"
}

query_yarn_tracking_info() {
  local app_id="$1"
  local report
  report="$(yarn application -status "${app_id}" 2>/dev/null || true)"
  [[ -n "${report}" ]] || return 1

  local state tracking_url
  state="$(printf '%s\n' "${report}" | awk -F': ' '/State[[:space:]]*:/ {print $2; exit}')"
  tracking_url="$(printf '%s\n' "${report}" | awk -F': ' '/Tracking-URL[[:space:]]*:/ {print $2; exit}')"
  state="$(printf '%s' "${state}" | sed -E 's#^[[:space:]]+##; s#[[:space:]]+$##')"
  tracking_url="$(printf '%s' "${tracking_url}" | sed -E 's#^[[:space:]]+##; s#[[:space:]]+$##')"

  if [[ -z "${state}" || -z "${tracking_url}" || "${tracking_url}" == "N/A" ]]; then
    return 1
  fi

  printf '%s\t%s\n' "${state}" "${tracking_url}"
}

discover_logs() {
  local dir
  for dir in "${LOG_DIRS[@]}"; do
    [[ -d "${dir}" ]] || continue
    find "${dir}" -maxdepth 1 -type f -name '*.log' | sort
  done
}

write_targets() {
  declare -A best_file=()
  declare -A best_mtime=()
  declare -A best_profile=()
  declare -A best_role=()
  declare -A best_table=()

  local log_file basename role table profile key mtime
  while IFS= read -r log_file; do
    [[ -n "${log_file}" ]] || continue
    basename="$(basename "${log_file}" .log)"
    role="writer"
    table="${basename}"
    if [[ "${basename}" == compactor-* ]]; then
      role="compactor"
      table="${basename#compactor-}"
      [[ "${INCLUDE_COMPACTORS}" == "true" ]] || continue
    fi

    profile="$(profile_from_dir "$(dirname "${log_file}")")"
    key="${profile}|${role}|${table}"
    mtime="$(stat -c '%Y' "${log_file}" 2>/dev/null || echo 0)"

    if [[ -z "${best_mtime[$key]:-}" || "${mtime}" -ge "${best_mtime[$key]}" ]]; then
      best_mtime["${key}"]="${mtime}"
      best_file["${key}"]="${log_file}"
      best_profile["${key}"]="${profile}"
      best_role["${key}"]="${role}"
      best_table["${key}"]="${table}"
    fi
  done < <(discover_logs)

  {
    printf '[\n'
    local first=1
    local key info tracking_url app_id hostport metrics_path scheme yarn_info app_state
    while IFS= read -r key; do
      [[ -n "${key}" ]] || continue
      info="$(extract_tracking_info "${best_file[$key]}")" || continue
      tracking_url="${info%%$'\t'*}"
      app_id="${info#*$'\t'}"
      if [[ -n "${app_id}" ]]; then
        yarn_info="$(query_yarn_tracking_info "${app_id}")" || continue
        app_state="${yarn_info%%$'\t'*}"
        tracking_url="${yarn_info#*$'\t'}"
        if [[ "${app_state}" != "RUNNING" ]]; then
          continue
        fi
      fi
      scheme="http"
      if [[ "${tracking_url}" == https://* ]]; then
        scheme="https"
      fi
      hostport="${tracking_url#http://}"
      hostport="${hostport#https://}"
      hostport="${hostport%%/*}"
      metrics_path="/metrics/executors/prometheus"

      if [[ "${first}" -eq 0 ]]; then
        printf ',\n'
      fi
      first=0
      printf '  {\n'
      printf '    "targets": ["%s"],\n' "${hostport}"
      printf '    "labels": {\n'
      printf '      "__scheme__": "%s",\n' "${scheme}"
      printf '      "__metrics_path__": "%s",\n' "${metrics_path}"
      printf '      "job": "pixels-spark-executor-metrics",\n'
      printf '      "profile": "%s",\n' "${best_profile[$key]}"
      printf '      "table": "%s",\n' "${best_table[$key]}"
      printf '      "role": "%s",\n' "${best_role[$key]}"
      printf '      "app": "%s"\n' "${app_id}"
      printf '    }\n'
      printf '  }'
    done < <(printf '%s\n' "${!best_file[@]}" | sort)
    printf '\n]\n'
  } > "${OUTPUT_FILE}.tmp"

  mv "${OUTPUT_FILE}.tmp" "${OUTPUT_FILE}"
  log "wrote ${OUTPUT_FILE}"
}

usage() {
  cat <<'EOF'
Usage:
  scripts/update-spark-ui-file-sd.sh [--watch] [--interval SEC]

Optional env:
  OUTPUT_FILE         file_sd JSON output path
  SPARK_UI_LOG_DIRS   comma-separated log directories to scan
  INCLUDE_COMPACTORS  true to include compactor logs
  WATCH               true to keep updating the file
  INTERVAL            seconds between updates in watch mode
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
