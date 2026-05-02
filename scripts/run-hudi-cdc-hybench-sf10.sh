#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
export PIXELS_SPARK_CONFIG="${PIXELS_SPARK_CONFIG:-${ROOT_DIR}/etc/pixels-spark.properties}"
source "${ROOT_DIR}/scripts/lib/pixels-config.sh"

PROFILE="sf10"
UNIT_PREFIX="${UNIT_PREFIX:-pixels-hudi-cdc-${PROFILE}}"
COMPACTOR_UNIT_PREFIX="${COMPACTOR_UNIT_PREFIX:-pixels-hudi-compactor-${PROFILE}}"
STATE_DIR="${STATE_DIR:-$(pixels_get_property pixels.cdc.hybench.${PROFILE}.state-dir /home/hadoop/pixels-spark/tmp/hybench_sf10_hudi_cdc_state)}"
LOG_DIR="${LOG_DIR:-$(pixels_get_property pixels.cdc.hybench.${PROFILE}.log-dir /home/hadoop/pixels-spark/tmp/hybench_sf10_hudi_cdc_logs)}"
CKPT_ROOT="${CKPT_ROOT:-$(pixels_get_property pixels.cdc.hybench.${PROFILE}.checkpoint-root /home/hadoop/pixels-spark/tmp/hybench_sf10_hudi_cdc_ckpt)}"
METRICS_DIR="${METRICS_DIR:-$(pixels_get_property pixels.cdc.hybench.${PROFILE}.metrics-dir /home/hadoop/pixels-spark/tmp/hybench_sf10_hudi_cdc_metrics)}"
RESOURCE_DIR="${RESOURCE_DIR:-$(pixels_get_property pixels.cdc.hybench.${PROFILE}.resource-dir ${ROOT_DIR}/data/hybench/sf10/resource)}"
SPARK_EVENTS_DIR="${SPARK_EVENTS_DIR:-$(pixels_get_property pixels.spark.event-log.dir /home/hadoop/pixels-spark/tmp/spark-events)}"
TARGET_ROOT="${TARGET_ROOT:-$(pixels_get_property pixels.cdc.hybench.${PROFILE}.target-root s3a://home-haoyue/hudi/hybench_sf10.db)}"
DATABASE="${DATABASE:-$(pixels_get_property pixels.cdc.hybench.${PROFILE}.database "$(pixels_get_property pixels.cdc.database pixels_bench)")}"
CDC_BENCHMARK="${CDC_BENCHMARK:-$(pixels_get_property pixels.cdc.hybench.${PROFILE}.benchmark hybench)}"
RPC_HOST="${RPC_HOST:-$(pixels_get_property pixels.spark.rpc.host 127.0.0.1)}"
RPC_PORT="${RPC_PORT:-$(pixels_get_property pixels.spark.rpc.port 9091)}"
METADATA_HOST="${METADATA_HOST:-$(pixels_get_property pixels.spark.metadata.host 127.0.0.1)}"
METADATA_PORT="${METADATA_PORT:-$(pixels_get_property pixels.spark.metadata.port 18888)}"
PIXELS_BUCKETS="${PIXELS_BUCKETS:-$(pixels_get_property pixels.cdc.hybench.${PROFILE}.buckets "")}"
SPARK_MASTER="${SPARK_MASTER:-yarn}"
SPARK_SUBMIT_BIN="${SPARK_SUBMIT_BIN:-$(command -v spark-submit || true)}"
JMX_EXPORTER_JAR="${JMX_EXPORTER_JAR:-/opt/jmx_exporter/jmx_prometheus_javaagent.jar}"
JMX_EXPORTER_CONFIG="${JMX_EXPORTER_CONFIG:-${ROOT_DIR}/etc/jvm.yml}"
JMX_BASE_PORT="${JMX_BASE_PORT:-9404}"
MODE="${MODE:-polling}"
TRIGGER_MODE="${TRIGGER_MODE:-$(pixels_get_property pixels.spark.delta.trigger.mode processing-time)}"
TRIGGER_INTERVAL="${TRIGGER_INTERVAL:-$(pixels_get_property pixels.spark.delta.trigger.interval 10 seconds)}"
DELETE_MODE="${DELETE_MODE:-hard}"
SINK_MODE="hudi"
HUDI_SPARK_JAR="${HUDI_SPARK_JAR:-/lib/spark/connector/lib/hudi-spark3.5-bundle_2.12-1.1.1.jar}"
HUDI_UTILITIES_JAR="${HUDI_UTILITIES_JAR:-${HOME}/hudi-cli-bundle_2.12-1.1.1.jar}"
HUDI_TABLE_TYPE="${HUDI_TABLE_TYPE:-MERGE_ON_READ}"
HUDI_INDEX_TYPE="${HUDI_INDEX_TYPE:-GLOBAL_RECORD_LEVEL_INDEX}"
HUDI_KEYGENERATOR_CLASS="${HUDI_KEYGENERATOR_CLASS:-org.apache.hudi.keygen.NonpartitionedKeyGenerator}"
HUDI_LOWERCASE_COLUMNS="${HUDI_LOWERCASE_COLUMNS:-false}"
HUDI_PRECOMBINE_FIELD="${HUDI_PRECOMBINE_FIELD:-freshness_ts}"
HUDI_COMPACT_INLINE="${HUDI_COMPACT_INLINE:-false}"
HUDI_COMPACT_SCHEDULE_INLINE="${HUDI_COMPACT_SCHEDULE_INLINE:-false}"
HUDI_COMPACT_INLINE_TRIGGER_STRATEGY="${HUDI_COMPACT_INLINE_TRIGGER_STRATEGY:-NUM_COMMITS}"
HUDI_COMPACT_INLINE_MAX_DELTA_COMMITS="${HUDI_COMPACT_INLINE_MAX_DELTA_COMMITS:-10}"
HUDI_COMPACTION_ASYNC_ENABLE="${HUDI_COMPACTION_ASYNC_ENABLE:-false}"
HUDI_STREAMING_DISABLE_COMPACTION="${HUDI_STREAMING_DISABLE_COMPACTION:-true}"
START_COMPACTORS="${START_COMPACTORS:-true}"
SPARK_DRIVER_MEMORY="${SPARK_DRIVER_MEMORY:-8g}"
SPARK_EXECUTOR_INSTANCES="${SPARK_EXECUTOR_INSTANCES:-4}"
SPARK_EXECUTOR_CORES="${SPARK_EXECUTOR_CORES:-8}"
SPARK_EXECUTOR_MEMORY="${SPARK_EXECUTOR_MEMORY:-24g}"
SPARK_EXECUTOR_MEMORY_OVERHEAD="${SPARK_EXECUTOR_MEMORY_OVERHEAD:-4g}"
SPARK_SHUFFLE_PARTITIONS="${SPARK_SHUFFLE_PARTITIONS:-256}"
SPARK_DEFAULT_PARALLELISM="${SPARK_DEFAULT_PARALLELISM:-256}"
HUDI_COMPACTOR_MIN_INTERVAL_SEC="${HUDI_COMPACTOR_MIN_INTERVAL_SEC:-60}"
HUDI_COMPACTOR_PARALLELISM="${HUDI_COMPACTOR_PARALLELISM:-256}"
COMPACTOR_SPARK_DRIVER_MEMORY="${COMPACTOR_SPARK_DRIVER_MEMORY:-4g}"
COMPACTOR_SPARK_EXECUTOR_INSTANCES="${COMPACTOR_SPARK_EXECUTOR_INSTANCES:-1}"
COMPACTOR_SPARK_EXECUTOR_CORES="${COMPACTOR_SPARK_EXECUTOR_CORES:-2}"
COMPACTOR_SPARK_EXECUTOR_MEMORY="${COMPACTOR_SPARK_EXECUTOR_MEMORY:-8g}"
COMPACTOR_SPARK_EXECUTOR_MEMORY_OVERHEAD="${COMPACTOR_SPARK_EXECUTOR_MEMORY_OVERHEAD:-2g}"
TABLES=()
pixels_split_csv_property "${TABLES_OVERRIDE:-$(pixels_get_property pixels.cdc.hybench.${PROFILE}.tables "$(pixels_get_property pixels.cdc.tables customer,company,savingaccount,checkingaccount,transfer,checking,loanapps,loantrans)")}" TABLES

mkdir -p "${STATE_DIR}" "${LOG_DIR}" "${CKPT_ROOT}" "${METRICS_DIR}" "${RESOURCE_DIR}" "${SPARK_EVENTS_DIR}"

if [[ -f /home/hadoop/.aws/credentials ]]; then
  export AWS_ACCESS_KEY_ID="${AWS_ACCESS_KEY_ID:-$(awk -F= '/aws_access_key_id/ {gsub(/^[ \t]+|[ \t]+$/, "", $2); print $2; exit}' /home/hadoop/.aws/credentials)}"
  export AWS_SECRET_ACCESS_KEY="${AWS_SECRET_ACCESS_KEY:-$(awk -F= '/aws_secret_access_key/ {gsub(/^[ \t]+|[ \t]+$/, "", $2); print $2; exit}' /home/hadoop/.aws/credentials)}"
fi
export AWS_REGION="${AWS_REGION:-us-east-2}"

log() {
  printf '[%s] %s\n' "$(date -u +%Y-%m-%dT%H:%M:%SZ)" "$*"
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
  local table_name="$1"
  local record_key
  local jmx_port
  record_key="$(record_key_for "${table_name}")"
  jmx_port="$(jmx_port_for "${table_name}")"

  log "start writer table=${table_name} target=${TARGET_ROOT}/${table_name} recordKey=${record_key} jmxPort=${jmx_port}"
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
  PIXELS_BUCKETS="${PIXELS_BUCKETS}" \
  SPARK_MASTER="${SPARK_MASTER}" \
  SPARK_SUBMIT_BIN="${SPARK_SUBMIT_BIN}" \
  JMX_EXPORTER_JAR="${JMX_EXPORTER_JAR}" \
  JMX_EXPORTER_CONFIG="${JMX_EXPORTER_CONFIG}" \
  SPARK_DRIVER_JMX_EXPORTER_PORT="${jmx_port}" \
  SPARK_DRIVER_MEMORY="${SPARK_DRIVER_MEMORY}" \
  SPARK_EXECUTOR_INSTANCES="${SPARK_EXECUTOR_INSTANCES}" \
  SPARK_EXECUTOR_CORES="${SPARK_EXECUTOR_CORES}" \
  SPARK_EXECUTOR_MEMORY="${SPARK_EXECUTOR_MEMORY}" \
  SPARK_EXECUTOR_MEMORY_OVERHEAD="${SPARK_EXECUTOR_MEMORY_OVERHEAD}" \
  SPARK_SHUFFLE_PARTITIONS="${SPARK_SHUFFLE_PARTITIONS}" \
  SPARK_DEFAULT_PARALLELISM="${SPARK_DEFAULT_PARALLELISM}" \
  MODE="${MODE}" \
  TRIGGER_MODE="${TRIGGER_MODE}" \
  TRIGGER_INTERVAL="${TRIGGER_INTERVAL}" \
  DELETE_MODE="${DELETE_MODE}" \
  SINK_MODE="${SINK_MODE}" \
  UNIT_PREFIX="${UNIT_PREFIX}" \
  HUDI_SPARK_JAR="${HUDI_SPARK_JAR}" \
  HUDI_TARGET_TABLE="${table_name}" \
  HUDI_RECORDKEY_FIELD="${record_key}" \
  HUDI_PRECOMBINE_FIELD="${HUDI_PRECOMBINE_FIELD}" \
  HUDI_TABLE_TYPE="${HUDI_TABLE_TYPE}" \
  HUDI_INDEX_TYPE="${HUDI_INDEX_TYPE}" \
  HUDI_KEYGENERATOR_CLASS="${HUDI_KEYGENERATOR_CLASS}" \
  HUDI_LOWERCASE_COLUMNS="${HUDI_LOWERCASE_COLUMNS}" \
  HUDI_COMPACT_INLINE="${HUDI_COMPACT_INLINE}" \
  HUDI_COMPACT_SCHEDULE_INLINE="${HUDI_COMPACT_SCHEDULE_INLINE}" \
  HUDI_COMPACT_INLINE_TRIGGER_STRATEGY="${HUDI_COMPACT_INLINE_TRIGGER_STRATEGY}" \
  HUDI_COMPACT_INLINE_MAX_DELTA_COMMITS="${HUDI_COMPACT_INLINE_MAX_DELTA_COMMITS}" \
  HUDI_COMPACTION_ASYNC_ENABLE="${HUDI_COMPACTION_ASYNC_ENABLE}" \
  HUDI_STREAMING_DISABLE_COMPACTION="${HUDI_STREAMING_DISABLE_COMPACTION}" \
  "${ROOT_DIR}/scripts/start-single-cdc-job.sh" "${table_name}" >/dev/null
  log "started writer table=${table_name} pid=$(cat "${STATE_DIR}/${table_name}.pid") log=${LOG_DIR}/${table_name}.log"
}

start_compactor() {
  local table_name="$1"
  local unit_name="${COMPACTOR_UNIT_PREFIX}-${table_name}"
  local log_file="${LOG_DIR}/compactor-${table_name}.log"

  systemctl --user stop "${unit_name}.service" >/dev/null 2>&1 || true
  log "start compactor table=${table_name} target=${TARGET_ROOT}/${table_name}"
  systemd-run \
    --user \
    --unit "${unit_name}" \
    --same-dir \
    --collect \
    --setenv=HUDI_SPARK_JAR="${HUDI_SPARK_JAR}" \
    --setenv=HUDI_UTILITIES_JAR="${HUDI_UTILITIES_JAR}" \
    --setenv=HUDI_COMPACTOR_MIN_INTERVAL_SEC="${HUDI_COMPACTOR_MIN_INTERVAL_SEC}" \
    --setenv=HUDI_COMPACTOR_PARALLELISM="${HUDI_COMPACTOR_PARALLELISM}" \
    --setenv=SPARK_MASTER="${SPARK_MASTER}" \
    --setenv=SPARK_SUBMIT_BIN="${SPARK_SUBMIT_BIN}" \
    --setenv=SPARK_DRIVER_MEMORY="${COMPACTOR_SPARK_DRIVER_MEMORY}" \
    --property=WorkingDirectory="${ROOT_DIR}" \
    --property=StandardOutput=append:"${log_file}" \
    --property=StandardError=append:"${log_file}" \
    "${ROOT_DIR}/scripts/run-hudi-compactor.sh" "${TARGET_ROOT}/${table_name}" "${table_name}" \
      --conf spark.executor.instances="${COMPACTOR_SPARK_EXECUTOR_INSTANCES}" \
      --conf spark.executor.cores="${COMPACTOR_SPARK_EXECUTOR_CORES}" \
      --conf spark.executor.memory="${COMPACTOR_SPARK_EXECUTOR_MEMORY}" \
      --conf spark.executor.memoryOverhead="${COMPACTOR_SPARK_EXECUTOR_MEMORY_OVERHEAD}" >/dev/null
  log "started compactor table=${table_name} unit=${unit_name} log=${log_file}"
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

  log "all hudi table jobs submitted profile=${PROFILE} tables=${#TABLES[@]} compactors=${START_COMPACTORS}"
}

main "$@"
