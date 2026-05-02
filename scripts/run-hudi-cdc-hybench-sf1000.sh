#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
export PIXELS_SPARK_CONFIG="${PIXELS_SPARK_CONFIG:-${ROOT_DIR}/etc/pixels-spark.properties}"
source "${ROOT_DIR}/scripts/lib/pixels-config.sh"

PROFILE="sf1000"
UNIT_PREFIX="${UNIT_PREFIX:-pixels-hudi-cdc-${PROFILE}}"
COMPACTOR_UNIT_PREFIX="${COMPACTOR_UNIT_PREFIX:-pixels-hudi-compactor-${PROFILE}}"
STATE_DIR="${STATE_DIR:-$(pixels_get_property pixels.cdc.hybench.${PROFILE}.state-dir /home/hadoop/pixels-spark/tmp/hybench_sf1000_hudi_cdc_state)}"
LOG_DIR="${LOG_DIR:-$(pixels_get_property pixels.cdc.hybench.${PROFILE}.log-dir /home/hadoop/pixels-spark/tmp/hybench_sf1000_hudi_cdc_logs)}"
CKPT_ROOT="${CKPT_ROOT:-$(pixels_get_property pixels.cdc.hybench.${PROFILE}.checkpoint-root /home/hadoop/pixels-spark/tmp/hybench_sf1000_hudi_cdc_ckpt)}"
METRICS_DIR="${METRICS_DIR:-$(pixels_get_property pixels.cdc.hybench.${PROFILE}.metrics-dir /home/hadoop/pixels-spark/tmp/hybench_sf1000_hudi_cdc_metrics)}"
RESOURCE_DIR="${RESOURCE_DIR:-$(pixels_get_property pixels.cdc.hybench.${PROFILE}.resource-dir ${ROOT_DIR}/data/hybench/sf1000/resource)}"
SPARK_EVENTS_DIR="${SPARK_EVENTS_DIR:-$(pixels_get_property pixels.spark.event-log.dir /home/hadoop/pixels-spark/tmp/spark-events)}"
TARGET_ROOT="${TARGET_ROOT:-s3a://home-haoyue/hudi/hudi_hybench_sf1333_2.db.bak}"
DATABASE="${DATABASE:-$(pixels_get_property pixels.cdc.hybench.${PROFILE}.database "$(pixels_get_property pixels.cdc.database pixels_bench)")}"
CDC_BENCHMARK="${CDC_BENCHMARK:-$(pixels_get_property pixels.cdc.hybench.${PROFILE}.benchmark hybench)}"
RPC_HOST="${RPC_HOST:-172.31.42.68}"
RPC_PORT="${RPC_PORT:-$(pixels_get_property pixels.spark.rpc.port 9091)}"
METADATA_HOST="${METADATA_HOST:-$(pixels_get_property pixels.spark.metadata.host 127.0.0.1)}"
METADATA_PORT="${METADATA_PORT:-$(pixels_get_property pixels.spark.metadata.port 18888)}"
SPARK_MASTER="${SPARK_MASTER:-$(pixels_get_property pixels.spark.master local[2])}"
JMX_EXPORTER_JAR="${JMX_EXPORTER_JAR:-/opt/jmx_exporter/jmx_prometheus_javaagent.jar}"
JMX_EXPORTER_CONFIG="${JMX_EXPORTER_CONFIG:-${ROOT_DIR}/etc/jvm.yml}"
JMX_BASE_PORT="${JMX_BASE_PORT:-9504}"
MODE="${MODE:-polling}"
TRIGGER_MODE="${TRIGGER_MODE:-$(pixels_get_property pixels.spark.delta.trigger.mode processing-time)}"
TRIGGER_INTERVAL="${TRIGGER_INTERVAL:-$(pixels_get_property pixels.spark.delta.trigger.interval 10 seconds)}"
DELETE_MODE="${DELETE_MODE:-hard}"
SINK_MODE="hudi"
HUDI_TABLE_TYPE="${HUDI_TABLE_TYPE:-MERGE_ON_READ}"
HUDI_INDEX_TYPE="${HUDI_INDEX_TYPE:-RECORD_INDEX}"
HUDI_KEYGENERATOR_CLASS="${HUDI_KEYGENERATOR_CLASS:-org.apache.hudi.keygen.NonpartitionedAvroKeyGenerator}"
HUDI_LOWERCASE_COLUMNS="${HUDI_LOWERCASE_COLUMNS:-true}"
HUDI_PRECOMBINE_FIELD="${HUDI_PRECOMBINE_FIELD:-freshness_ts}"
HUDI_COMPACT_INLINE="${HUDI_COMPACT_INLINE:-false}"
HUDI_COMPACT_SCHEDULE_INLINE="${HUDI_COMPACT_SCHEDULE_INLINE:-false}"
HUDI_COMPACTION_ASYNC_ENABLE="${HUDI_COMPACTION_ASYNC_ENABLE:-false}"
HUDI_STREAMING_DISABLE_COMPACTION="${HUDI_STREAMING_DISABLE_COMPACTION:-true}"
START_COMPACTORS="${START_COMPACTORS:-true}"
TABLES=()
pixels_split_csv_property "$(pixels_get_property pixels.cdc.hybench.${PROFILE}.tables "$(pixels_get_property pixels.cdc.tables customer,company,savingaccount,checkingaccount,transfer,checking,loanapps,loantrans)")" TABLES

mkdir -p "${STATE_DIR}" "${LOG_DIR}" "${CKPT_ROOT}" "${METRICS_DIR}" "${RESOURCE_DIR}" "${SPARK_EVENTS_DIR}"

# if [[ -f /home/hadoop/pixels-spark/opt/conf/pixels-delta-env.sh ]]; then
#   source /home/hadoop/pixels-spark/opt/conf/pixels-delta-env.sh
#   if [[ -n "${JAVA17_HOME:-}" ]]; then
#     export JAVA_HOME="${JAVA17_HOME}"
#   fi
# fi

if [[ -f /home/hadoop/.aws/credentials ]]; then
  export AWS_ACCESS_KEY_ID="${AWS_ACCESS_KEY_ID:-$(awk -F= '/aws_access_key_id/ {gsub(/^[ \t]+|[ \t]+$/, "", $2); print $2; exit}' /home/hadoop/.aws/credentials)}"
  export AWS_SECRET_ACCESS_KEY="${AWS_SECRET_ACCESS_KEY:-$(awk -F= '/aws_secret_access_key/ {gsub(/^[ \t]+|[ \t]+$/, "", $2); print $2; exit}' /home/hadoop/.aws/credentials)}"
fi
export AWS_REGION="${AWS_REGION:-us-east-2}"

log() {
  printf '[%s] %s\n' "$(date -u +%Y-%m-%dT%H:%M:%SZ)" "$*"
}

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
    *) printf 'id' ;;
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
    *) printf '%s' "$JMX_BASE_PORT" ;;
  esac
}

is_port_open() {
  nc -z "$1" "$2" >/dev/null 2>&1
}

ensure_ready() {
  if ! is_port_open "$1" "$2"; then
    log "$3 is unavailable on $1:$2"
    exit 1
  fi
}

start_writer() {
  local source_table="$1"
  local target_table
  local record_key
  local jmx_port
  target_table="$(target_table_for "${source_table}")"
  record_key="$(record_key_for "${source_table}")"
  jmx_port="$(jmx_port_for "${source_table}")"

  log "start writer source=${source_table} target=${TARGET_ROOT}/${target_table} recordKey=${record_key} jmxPort=${jmx_port}"
  STATE_DIR="${STATE_DIR}" \
  LOG_DIR="${LOG_DIR}" \
  CKPT_ROOT="${CKPT_ROOT}" \
  TARGET_ROOT="${TARGET_ROOT}" \
  METRICS_DIR="${METRICS_DIR}" \
  RESOURCE_DIR="${RESOURCE_DIR}" \
  SPARK_EVENTS_DIR="${SPARK_EVENTS_DIR}" \
  DATABASE="${DATABASE}" \
  CDC_BENCHMARK="${CDC_BENCHMARK}" \
  RPC_HOST="${RPC_HOST}" \
  RPC_PORT="${RPC_PORT}" \
  METADATA_HOST="${METADATA_HOST}" \
  METADATA_PORT="${METADATA_PORT}" \
  SPARK_MASTER="${SPARK_MASTER}" \
  JMX_EXPORTER_JAR="${JMX_EXPORTER_JAR}" \
  JMX_EXPORTER_CONFIG="${JMX_EXPORTER_CONFIG}" \
  SPARK_DRIVER_JMX_EXPORTER_PORT="${jmx_port}" \
  MODE="${MODE}" \
  TRIGGER_MODE="${TRIGGER_MODE}" \
  TRIGGER_INTERVAL="${TRIGGER_INTERVAL}" \
  DELETE_MODE="${DELETE_MODE}" \
  SINK_MODE="${SINK_MODE}" \
  UNIT_PREFIX="${UNIT_PREFIX}" \
  HUDI_TARGET_TABLE="${target_table}" \
  HUDI_RECORDKEY_FIELD="${record_key}" \
  HUDI_PRECOMBINE_FIELD="${HUDI_PRECOMBINE_FIELD}" \
  HUDI_TABLE_TYPE="${HUDI_TABLE_TYPE}" \
  HUDI_INDEX_TYPE="${HUDI_INDEX_TYPE}" \
  HUDI_KEYGENERATOR_CLASS="${HUDI_KEYGENERATOR_CLASS}" \
  HUDI_LOWERCASE_COLUMNS="${HUDI_LOWERCASE_COLUMNS}" \
  HUDI_COMPACT_INLINE="${HUDI_COMPACT_INLINE}" \
  HUDI_COMPACT_SCHEDULE_INLINE="${HUDI_COMPACT_SCHEDULE_INLINE}" \
  HUDI_COMPACTION_ASYNC_ENABLE="${HUDI_COMPACTION_ASYNC_ENABLE}" \
  HUDI_STREAMING_DISABLE_COMPACTION="${HUDI_STREAMING_DISABLE_COMPACTION}" \
  "${ROOT_DIR}/scripts/start-single-cdc-job.sh" "${source_table}" >/dev/null
  log "started writer source=${source_table} pid=$(cat "${STATE_DIR}/${source_table}.pid") log=${LOG_DIR}/${source_table}.log"
}

start_compactor() {
  local source_table="$1"
  local target_table
  local unit_name
  local log_file
  target_table="$(target_table_for "${source_table}")"
  unit_name="${COMPACTOR_UNIT_PREFIX}-${target_table}"
  log_file="${LOG_DIR}/compactor-${target_table}.log"

  systemctl --user stop "${unit_name}.service" >/dev/null 2>&1 || true
  log "start compactor table=${target_table} target=${TARGET_ROOT}/${target_table}"
  systemd-run \
    --user \
    --unit "${unit_name}" \
    --same-dir \
    --collect \
    --setenv=HUDI_SPARK_JAR="${HUDI_SPARK_JAR:-}" \
    --setenv=HUDI_UTILITIES_JAR="${HUDI_UTILITIES_JAR:-}" \
    --setenv=HUDI_COMPACTOR_MIN_INTERVAL_SEC="${HUDI_COMPACTOR_MIN_INTERVAL_SEC:-300}" \
    --setenv=HUDI_COMPACTOR_PARALLELISM="${HUDI_COMPACTOR_PARALLELISM:-200}" \
    --property=WorkingDirectory="${ROOT_DIR}" \
    --property=StandardOutput=append:"${log_file}" \
    --property=StandardError=append:"${log_file}" \
    "${ROOT_DIR}/scripts/run-hudi-compactor.sh" "${TARGET_ROOT}/${target_table}" "${target_table}" >/dev/null
  log "started compactor table=${target_table} unit=${unit_name} log=${log_file}"
}

main() {
  ensure_ready "${RPC_HOST}" "${RPC_PORT}" "Pixels RPC"
  ensure_ready "${METADATA_HOST}" "${METADATA_PORT}" "Pixels metadata"

  local table_name
  for table_name in "${TABLES[@]}"; do
    start_writer "${table_name}"
  done

  if [[ "${START_COMPACTORS}" == "true" ]]; then
    for table_name in "${TABLES[@]}"; do
      start_compactor "${table_name}"
    done
  fi

  log "all hudi table jobs submitted profile=${PROFILE} writers=${#TABLES[@]} compactors=${START_COMPACTORS}"
}

main "$@"
