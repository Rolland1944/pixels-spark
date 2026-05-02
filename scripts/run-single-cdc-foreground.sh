#!/usr/bin/env bash
set -euo pipefail

if [[ $# -lt 1 ]]; then
  echo "Usage: $0 <table-name>" >&2
  exit 1
fi

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
TABLE_NAME="$1"
DEFAULT_PIXELS_SPARK_CONFIG="${ROOT_DIR}/etc/pixels-spark.properties"
export PIXELS_SPARK_CONFIG="${PIXELS_SPARK_CONFIG:-${DEFAULT_PIXELS_SPARK_CONFIG}}"
source "${ROOT_DIR}/scripts/lib/pixels-config.sh"

STATE_DIR="${STATE_DIR:-$(pixels_get_property pixels.cdc.state-dir /home/hadoop/pixels-spark/tmp/hybench_sf10_cdc_state)}"
LOG_DIR="${LOG_DIR:-$(pixels_get_property pixels.cdc.log-dir /home/hadoop/pixels-spark/tmp/hybench_sf10_cdc_logs)}"
CKPT_ROOT="${CKPT_ROOT:-$(pixels_get_property pixels.cdc.checkpoint-root /home/hadoop/pixels-spark/tmp/hybench_sf10_cdc_ckpt)}"
SPARK_EVENTS_DIR="${SPARK_EVENTS_DIR:-$(pixels_get_property pixels.spark.event-log.dir /home/hadoop/pixels-spark/tmp/spark-events)}"
TARGET_ROOT="${TARGET_ROOT:-$(pixels_get_property pixels.spark.delta.target.path s3a://home-zinuo/deltalake/hybench_sf10)}"
DATABASE="${DATABASE:-$(pixels_get_property pixels.cdc.database pixels_bench)}"
CDC_BENCHMARK="${CDC_BENCHMARK:-$(pixels_get_property pixels.cdc.benchmark hybench)}"
RPC_HOST="${RPC_HOST:-$(pixels_get_property pixels.spark.rpc.host 127.0.0.1)}"
RPC_PORT="${RPC_PORT:-$(pixels_get_property pixels.spark.rpc.port 9091)}"
METADATA_HOST="${METADATA_HOST:-$(pixels_get_property pixels.spark.metadata.host 127.0.0.1)}"
METADATA_PORT="${METADATA_PORT:-$(pixels_get_property pixels.spark.metadata.port 18888)}"
PIXELS_BUCKETS="${PIXELS_BUCKETS:-$(pixels_get_property pixels.spark.delta.buckets "")}"
SPARK_MASTER="${SPARK_MASTER:-$(pixels_get_property pixels.spark.master local[2])}"
MODE="${MODE:-$(pixels_get_property pixels.spark.delta.mode polling)}"
TRIGGER_MODE="${TRIGGER_MODE:-$(pixels_get_property pixels.spark.delta.trigger.mode processing-time)}"
TRIGGER_INTERVAL="${TRIGGER_INTERVAL:-$(pixels_get_property pixels.spark.delta.trigger.interval 10 seconds)}"
DELETE_MODE="${DELETE_MODE:-$(pixels_get_property pixels.spark.delta.delete.mode hard)}"
SINK_MODE="${SINK_MODE:-$(pixels_get_property pixels.spark.delta.sink-mode delta)}"
NOOP_BUCKETS="${NOOP_BUCKETS:-$(pixels_get_property pixels.spark.delta.noop-buckets "")}"
SPARK_DRIVER_MEMORY="${SPARK_DRIVER_MEMORY:-$(pixels_get_property pixels.spark.driver.memory 8g)}"
SPARK_EXECUTOR_INSTANCES="${SPARK_EXECUTOR_INSTANCES:-$(pixels_get_property pixels.spark.executor.instances "")}"
SPARK_DYNAMIC_ALLOCATION_ENABLED="${SPARK_DYNAMIC_ALLOCATION_ENABLED:-$(pixels_get_property pixels.spark.dynamicAllocation.enabled "")}"
SPARK_DYNAMIC_ALLOCATION_MIN_EXECUTORS="${SPARK_DYNAMIC_ALLOCATION_MIN_EXECUTORS:-$(pixels_get_property pixels.spark.dynamicAllocation.minExecutors "")}"
SPARK_DYNAMIC_ALLOCATION_MAX_EXECUTORS="${SPARK_DYNAMIC_ALLOCATION_MAX_EXECUTORS:-$(pixels_get_property pixels.spark.dynamicAllocation.maxExecutors "")}"
SPARK_DYNAMIC_ALLOCATION_INITIAL_EXECUTORS="${SPARK_DYNAMIC_ALLOCATION_INITIAL_EXECUTORS:-$(pixels_get_property pixels.spark.dynamicAllocation.initialExecutors "")}"
SPARK_EXECUTOR_CORES="${SPARK_EXECUTOR_CORES:-$(pixels_get_property pixels.spark.executor.cores "")}"
SPARK_EXECUTOR_MEMORY="${SPARK_EXECUTOR_MEMORY:-$(pixels_get_property pixels.spark.executor.memory "")}"
SPARK_EXECUTOR_MEMORY_OVERHEAD="${SPARK_EXECUTOR_MEMORY_OVERHEAD:-$(pixels_get_property pixels.spark.executor.memory-overhead "")}"
SPARK_LOCAL_PARALLELISM="${SPARK_LOCAL_PARALLELISM:-}"
SPARK_SHUFFLE_PARTITIONS="${SPARK_SHUFFLE_PARTITIONS:-$(pixels_get_property pixels.spark.shuffle.partitions "")}"
SPARK_DEFAULT_PARALLELISM="${SPARK_DEFAULT_PARALLELISM:-$(pixels_get_property pixels.spark.default.parallelism "")}"
SPARK_SQL_FILES_MAX_PARTITION_BYTES="${SPARK_SQL_FILES_MAX_PARTITION_BYTES:-$(pixels_get_property pixels.spark.sql.files.max-partition-bytes 268435456)}"
SPARK_STREAMING_METRICS_ENABLED="${SPARK_STREAMING_METRICS_ENABLED:-$(pixels_get_property pixels.spark.streaming.metrics.enabled true)}"
HUDI_TARGET_TABLE="${HUDI_TARGET_TABLE:-${TABLE_NAME}}"
HUDI_RECORDKEY_FIELD="${HUDI_RECORDKEY_FIELD:-$(pixels_get_property pixels.spark.hudi.recordkey.field "")}"
HUDI_PRECOMBINE_FIELD="${HUDI_PRECOMBINE_FIELD:-$(pixels_get_property pixels.spark.hudi.precombine.field freshness_ts)}"
HUDI_TABLE_TYPE="${HUDI_TABLE_TYPE:-$(pixels_get_property pixels.spark.hudi.table.type MERGE_ON_READ)}"
HUDI_INDEX_TYPE="${HUDI_INDEX_TYPE:-$(pixels_get_property pixels.spark.hudi.index.type RECORD_INDEX)}"
HUDI_KEYGENERATOR_CLASS="${HUDI_KEYGENERATOR_CLASS:-$(pixels_get_property pixels.spark.hudi.keygenerator.class org.apache.hudi.keygen.NonpartitionedKeyGenerator)}"
HUDI_LOWERCASE_COLUMNS="${HUDI_LOWERCASE_COLUMNS:-$(pixels_get_property pixels.spark.hudi.lowercase.columns false)}"
HUDI_COMPACT_INLINE="${HUDI_COMPACT_INLINE:-$(pixels_get_property pixels.spark.hudi.compact.inline false)}"
HUDI_COMPACT_SCHEDULE_INLINE="${HUDI_COMPACT_SCHEDULE_INLINE:-$(pixels_get_property pixels.spark.hudi.compact.schedule.inline false)}"
HUDI_COMPACT_INLINE_TRIGGER_STRATEGY="${HUDI_COMPACT_INLINE_TRIGGER_STRATEGY:-$(pixels_get_property pixels.spark.hudi.compact.inline.trigger.strategy NUM_COMMITS)}"
HUDI_COMPACT_INLINE_MAX_DELTA_COMMITS="${HUDI_COMPACT_INLINE_MAX_DELTA_COMMITS:-$(pixels_get_property pixels.spark.hudi.compact.inline.max.delta.commits 10)}"
HUDI_COMPACTION_ASYNC_ENABLE="${HUDI_COMPACTION_ASYNC_ENABLE:-$(pixels_get_property pixels.spark.hudi.compaction.async.enable false)}"
HUDI_STREAMING_DISABLE_COMPACTION="${HUDI_STREAMING_DISABLE_COMPACTION:-$(pixels_get_property pixels.spark.hudi.streaming.disable.compaction true)}"
JMX_EXPORTER_JAR="${JMX_EXPORTER_JAR:-}"
JMX_EXPORTER_CONFIG="${JMX_EXPORTER_CONFIG:-${ROOT_DIR}/etc/jvm.yml}"
SPARK_DRIVER_JMX_EXPORTER_PORT="${SPARK_DRIVER_JMX_EXPORTER_PORT:-}"

if [[ -z "${SPARK_LOCAL_PARALLELISM}" ]]; then
  SPARK_LOCAL_PARALLELISM="$(infer_local_parallelism "${SPARK_MASTER}")"
fi
if [[ -z "${SPARK_SHUFFLE_PARTITIONS}" ]]; then
  SPARK_SHUFFLE_PARTITIONS="${SPARK_LOCAL_PARALLELISM}"
fi
if [[ -z "${SPARK_DEFAULT_PARALLELISM}" ]]; then
  SPARK_DEFAULT_PARALLELISM="${SPARK_LOCAL_PARALLELISM}"
fi

mkdir -p "${STATE_DIR}" "${LOG_DIR}" "${CKPT_ROOT}" "${SPARK_EVENTS_DIR}"

source /home/hadoop/pixels-spark/etc/pixels-delta-env.sh
SPARK_HOME="${EMR_SPARK_HOME:-/usr/lib/spark}"
SPARK_SUBMIT_BIN="${SPARK_SUBMIT_BIN:-/usr/bin/spark-submit}"
if [[ -d /usr/lib/jvm/java-17 ]]; then
  JAVA_HOME="${JAVA_HOME:-/usr/lib/jvm/java-17}"
elif [[ -n "${JAVA17_HOME:-}" && -d "${JAVA17_HOME}" ]]; then
  JAVA_HOME="${JAVA_HOME:-${JAVA17_HOME}}"
fi
export SPARK_HOME SPARK_SUBMIT_BIN JAVA_HOME
export PIXELS_HOME="${PIXELS_HOME:-/home/hadoop/pixels}"
export PIXELS_CONFIG="${PIXELS_CONFIG:-${PIXELS_HOME}/etc/pixels.properties}"
AWS_CREDENTIALS_PROVIDER="${AWS_CREDENTIALS_PROVIDER:-com.amazonaws.auth.DefaultAWSCredentialsProviderChain}"
if [[ -f /home/hadoop/.aws/credentials ]]; then
  export AWS_ACCESS_KEY_ID
  AWS_ACCESS_KEY_ID="${AWS_ACCESS_KEY_ID:-$(trim "$(awk -F= '/aws_access_key_id/ {print $2; exit}' /home/hadoop/.aws/credentials)")}"
  export AWS_SECRET_ACCESS_KEY
  AWS_SECRET_ACCESS_KEY="${AWS_SECRET_ACCESS_KEY:-$(trim "$(awk -F= '/aws_secret_access_key/ {print $2; exit}' /home/hadoop/.aws/credentials)")}"
  AWS_CREDENTIALS_PROVIDER="${AWS_CREDENTIALS_PROVIDER:-com.amazonaws.auth.EnvironmentVariableCredentialsProvider}"
fi
export AWS_REGION="${AWS_REGION:-us-east-2}"

echo "$$" > "${STATE_DIR}/${TABLE_NAME}.pid"
cleanup() {
  rm -f "${STATE_DIR}/${TABLE_NAME}.pid"
}
trap cleanup EXIT

submit_args="--conf spark.eventLog.enabled=true"
submit_args+=" --driver-memory ${SPARK_DRIVER_MEMORY}"
if [[ -n "${SPARK_EXECUTOR_INSTANCES}" ]]; then
  submit_args+=" --num-executors ${SPARK_EXECUTOR_INSTANCES}"
fi
if [[ -n "${SPARK_DYNAMIC_ALLOCATION_ENABLED}" ]]; then
  submit_args+=" --conf spark.dynamicAllocation.enabled=${SPARK_DYNAMIC_ALLOCATION_ENABLED}"
fi
if [[ -n "${SPARK_DYNAMIC_ALLOCATION_MIN_EXECUTORS}" ]]; then
  submit_args+=" --conf spark.dynamicAllocation.minExecutors=${SPARK_DYNAMIC_ALLOCATION_MIN_EXECUTORS}"
fi
if [[ -n "${SPARK_DYNAMIC_ALLOCATION_MAX_EXECUTORS}" ]]; then
  submit_args+=" --conf spark.dynamicAllocation.maxExecutors=${SPARK_DYNAMIC_ALLOCATION_MAX_EXECUTORS}"
fi
if [[ -n "${SPARK_DYNAMIC_ALLOCATION_INITIAL_EXECUTORS}" ]]; then
  submit_args+=" --conf spark.dynamicAllocation.initialExecutors=${SPARK_DYNAMIC_ALLOCATION_INITIAL_EXECUTORS}"
fi
if [[ -n "${SPARK_EXECUTOR_CORES}" ]]; then
  submit_args+=" --executor-cores ${SPARK_EXECUTOR_CORES}"
fi
if [[ -n "${SPARK_EXECUTOR_MEMORY}" ]]; then
  submit_args+=" --executor-memory ${SPARK_EXECUTOR_MEMORY}"
fi
if [[ -n "${SPARK_EXECUTOR_MEMORY_OVERHEAD}" ]]; then
  submit_args+=" --conf spark.executor.memoryOverhead=${SPARK_EXECUTOR_MEMORY_OVERHEAD}"
fi
submit_args+=" --conf spark.eventLog.dir=file://${SPARK_EVENTS_DIR}"
submit_args+=" --conf spark.sql.streaming.metricsEnabled=${SPARK_STREAMING_METRICS_ENABLED}"
submit_args+=" --conf spark.ui.prometheus.enabled=true"
submit_args+=" --conf spark.executor.processTreeMetrics.enabled=true"
submit_args+=" --conf spark.sql.shuffle.partitions=${SPARK_SHUFFLE_PARTITIONS}"
submit_args+=" --conf spark.default.parallelism=${SPARK_DEFAULT_PARALLELISM}"
submit_args+=" --conf spark.sql.files.maxPartitionBytes=${SPARK_SQL_FILES_MAX_PARTITION_BYTES}"
submit_args+=" --conf spark.hadoop.fs.s3a.impl=org.apache.hadoop.fs.s3a.S3AFileSystem"
submit_args+=" --conf spark.hadoop.fs.s3a.aws.credentials.provider=${AWS_CREDENTIALS_PROVIDER}"
submit_args+=" --conf spark.hadoop.fs.s3a.endpoint=s3.us-east-2.amazonaws.com"
submit_args+=" --conf spark.hadoop.fs.s3a.connection.ssl.enabled=true"
submit_args+=" --conf spark.hadoop.fs.s3a.path.style.access=false"
if [[ -n "${JMX_EXPORTER_JAR}" && -n "${JMX_EXPORTER_CONFIG}" && -n "${SPARK_DRIVER_JMX_EXPORTER_PORT}" ]]; then
  submit_args+=" --driver-java-options -javaagent:${JMX_EXPORTER_JAR}=0.0.0.0:${SPARK_DRIVER_JMX_EXPORTER_PORT}:${JMX_EXPORTER_CONFIG}"
fi

export SPARK_SUBMIT_EXTRA_ARGS="${submit_args}"

exec "${ROOT_DIR}/scripts/run-delta-merge.sh" \
  --spark-master "${SPARK_MASTER}" \
  --mode "${MODE}" \
  --database "${DATABASE}" \
  --table "${TABLE_NAME}" \
  --benchmark "${CDC_BENCHMARK}" \
  --rpc-host "${RPC_HOST}" \
  --rpc-port "${RPC_PORT}" \
	  --metadata-host "${METADATA_HOST}" \
	  --metadata-port "${METADATA_PORT}" \
	  ${PIXELS_BUCKETS:+--buckets "${PIXELS_BUCKETS}"} \
	  --target-path "${TARGET_ROOT}/${HUDI_TARGET_TABLE}" \
  --checkpoint-location "${CKPT_ROOT}/${TABLE_NAME}" \
  --trigger-mode "${TRIGGER_MODE}" \
  --trigger-interval "${TRIGGER_INTERVAL}" \
  --sink-mode "${SINK_MODE}" \
  ${NOOP_BUCKETS:+--noop-buckets "${NOOP_BUCKETS}"} \
  --delete-mode "${DELETE_MODE}" \
  --auto-create-table true \
  --hudi-table-name "${HUDI_TARGET_TABLE}" \
  ${HUDI_RECORDKEY_FIELD:+--recordkey-field "${HUDI_RECORDKEY_FIELD}"} \
  --precombine-field "${HUDI_PRECOMBINE_FIELD}" \
  --hudi-table-type "${HUDI_TABLE_TYPE}" \
  --hudi-index-type "${HUDI_INDEX_TYPE}" \
  --hudi-keygenerator-class "${HUDI_KEYGENERATOR_CLASS}" \
  --hudi-lowercase-columns "${HUDI_LOWERCASE_COLUMNS}" \
  --hudi-compact-inline "${HUDI_COMPACT_INLINE}" \
  --hudi-compact-schedule-inline "${HUDI_COMPACT_SCHEDULE_INLINE}" \
  --hudi-compact-inline-trigger-strategy "${HUDI_COMPACT_INLINE_TRIGGER_STRATEGY}" \
  --hudi-compact-inline-max-delta-commits "${HUDI_COMPACT_INLINE_MAX_DELTA_COMMITS}" \
  --hudi-compaction-async-enable "${HUDI_COMPACTION_ASYNC_ENABLE}" \
  --hudi-streaming-disable-compaction "${HUDI_STREAMING_DISABLE_COMPACTION}"
