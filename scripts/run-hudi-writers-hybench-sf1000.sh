#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"

DATABASE="${DATABASE:-pixels_bench}"
TARGET_ROOT="${TARGET_ROOT:-s3://home-haoyue/hudi/hudi_hybench_sf1333_2.db.bak}"
RPC_HOST="${RPC_HOST:-172.31.42.68}"
RPC_PORT="${RPC_PORT:-9091}"
PRECOMBINE_FIELD="${PRECOMBINE_FIELD:-freshness_ts}"
HUDI_TABLE_TYPE="${HUDI_TABLE_TYPE:-MERGE_ON_READ}"
HUDI_INDEX_TYPE="${HUDI_INDEX_TYPE:-RECORD_INDEX}"
HUDI_LOWERCASE_COLUMNS="${HUDI_LOWERCASE_COLUMNS:-true}"
LOG_DIR="${LOG_DIR:-${ROOT_DIR}/logs_hudi_writers_sf1000}"
PID_DIR="${PID_DIR:-${LOG_DIR}/pids}"
JMX_EXPORTER_JAR="${JMX_EXPORTER_JAR:-/opt/jmx_exporter/jmx_prometheus_javaagent.jar}"
JMX_EXPORTER_CONFIG="${JMX_EXPORTER_CONFIG:-${ROOT_DIR}/etc/jvm.yml}"
JMX_BASE_PORT="${JMX_BASE_PORT:-9404}"
SPARK_MASTER="${SPARK_MASTER:-local[*]}"

TABLES=(
  customer
  company
  savingaccount
  checkingaccount
  transfer
  checking
  loanapps
  loantrans
)

mkdir -p "${LOG_DIR}" "${PID_DIR}"

target_table_for() {
  case "$1" in
    transfer) printf 'transferFinal' ;;
    *) printf '%s' "$1" ;;
  esac
}

record_key_for() {
  case "$1" in
    customer) printf 'custid' ;;
    company) printf 'companyid' ;;
    savingaccount|checkingaccount) printf 'accountid' ;;
    transfer|checking|loanapps|loantrans) printf 'id' ;;
    *)
      echo "Unknown table: $1" >&2
      return 1
      ;;
  esac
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
    *)
      echo "Unknown table: $1" >&2
      return 1
      ;;
  esac
}

log() {
  printf '[%s] %s\n' "$(date -u +%Y-%m-%dT%H:%M:%SZ)" "$*"
}

start_writer() {
  local source_table="$1"
  local target_table
  local record_key
  local jmx_port
  local log_file
  local pid_file

  target_table="$(target_table_for "${source_table}")"
  record_key="$(record_key_for "${source_table}")"
  jmx_port="$(jmx_port_for "${source_table}")"
  log_file="${LOG_DIR}/${source_table}.log"
  pid_file="${PID_DIR}/${source_table}.pid"

  if [[ -f "${pid_file}" ]]; then
    local old_pid
    old_pid="$(cat "${pid_file}" 2>/dev/null || true)"
    if [[ -n "${old_pid}" ]] && kill -0 "${old_pid}" 2>/dev/null; then
      log "skip table=${source_table} reason=already-running pid=${old_pid}"
      return 0
    fi
  fi

  log "start table=${source_table} target=${TARGET_ROOT}/${target_table} recordKey=${record_key} jmxPort=${jmx_port} log=${log_file}"
  (
    cd "${ROOT_DIR}"

    export SPARK_SUBMIT_EXTRA_ARGS="\
  --master ${SPARK_MASTER} \
  --driver-java-options -javaagent:${JMX_EXPORTER_JAR}=0.0.0.0:${jmx_port}:${JMX_EXPORTER_CONFIG}"

    exec scripts/run-hudi-writer.sh \
      --database "${DATABASE}" \
      --table "${source_table}" \
      --target-path "${TARGET_ROOT}/${target_table}" \
      --rpc-host "${RPC_HOST}" \
      --rpc-port "${RPC_PORT}" \
      --recordkey-field "${record_key}" \
      --precombine-field "${PRECOMBINE_FIELD}" \
      --hudi-table-type "${HUDI_TABLE_TYPE}" \
      --hudi-index-type "${HUDI_INDEX_TYPE}" \
      --hudi-lowercase-columns "${HUDI_LOWERCASE_COLUMNS}"
  ) >"${log_file}" 2>&1 &

  printf '%s\n' "$!" > "${pid_file}"
  log "started table=${source_table} pid=$(cat "${pid_file}")"
}

stop_started_writers() {
  local table_name
  for table_name in "${TABLES[@]}"; do
    local pid_file="${PID_DIR}/${table_name}.pid"
    if [[ -f "${pid_file}" ]]; then
      local pid
      pid="$(cat "${pid_file}" 2>/dev/null || true)"
      if [[ -n "${pid}" ]] && kill -0 "${pid}" 2>/dev/null; then
        log "stop table=${table_name} pid=${pid}"
        kill "${pid}" 2>/dev/null || true
      fi
    fi
  done
}

if [[ "${1:-}" == "stop" ]]; then
  stop_started_writers
  exit 0
fi

if [[ "${1:-}" == "status" ]]; then
  printf '%-18s %-10s %-8s %s\n' "table" "status" "pid" "log"
  for table_name in "${TABLES[@]}"; do
    pid_file="${PID_DIR}/${table_name}.pid"
    pid="-"
    status="stopped"
    if [[ -f "${pid_file}" ]]; then
      pid="$(cat "${pid_file}" 2>/dev/null || true)"
      if [[ -n "${pid}" ]] && kill -0 "${pid}" 2>/dev/null; then
        status="running"
      else
        pid="-"
      fi
    fi
    printf '%-18s %-10s %-8s %s\n' "${table_name}" "${status}" "${pid}" "${LOG_DIR}/${table_name}.log"
  done
  exit 0
fi

trap stop_started_writers INT TERM

for table_name in "${TABLES[@]}"; do
  start_writer "${table_name}"
done

log "all hudi writers started; logs=${LOG_DIR} pids=${PID_DIR}"
wait
