#!/usr/bin/env bash
set -euo pipefail

if [[ $# -lt 2 ]]; then
  cat >&2 <<'EOF'
Usage:
  scripts/run-hudi-compactor.sh <table-path> <table-name> [spark-submit extra args...]

Example:
  scripts/run-hudi-compactor.sh \
    s3a://bucket/hudi/pixels_bench.db/savingaccount \
    savingaccount \
    --master yarn

Optional env:
  HUDI_SPARK_BUNDLE                 default org.apache.hudi:hudi-spark3.5-bundle_2.12:1.1.1
  HUDI_UTILITIES_BUNDLE             default org.apache.hudi:hudi-utilities-slim-bundle_2.12:1.1.1
  HUDI_SPARK_JAR                    local hudi-spark3.5-bundle jar path
  HUDI_UTILITIES_JAR                local hudi-utilities-slim-bundle jar path
  SPARK_HOME or SPARK_SUBMIT_BIN
  SPARK_MASTER                      default local[2]
  SPARK_DRIVER_MEMORY               default 4g
  HUDI_COMPACTOR_MIN_INTERVAL_SEC   default 300
  HUDI_COMPACTOR_PARALLELISM        default 200
  HUDI_COMPACTOR_ONCE               true to run one compaction cycle and exit
  HUDI_COMPACTOR_EXTRA_ARGS         extra HoodieCompactor args
EOF
  exit 1
fi

TABLE_PATH="$1"
TABLE_NAME="$2"
shift 2

if [[ -n "${SPARK_SUBMIT_BIN:-}" ]]; then
  :
elif [[ -n "${SPARK_HOME:-}" ]]; then
  SPARK_SUBMIT_BIN="${SPARK_HOME}/bin/spark-submit"
else
  SPARK_SUBMIT_BIN="spark-submit"
fi

if ! command -v "${SPARK_SUBMIT_BIN}" >/dev/null 2>&1 && [[ ! -x "${SPARK_SUBMIT_BIN}" ]]; then
  echo "spark-submit not found. Set SPARK_HOME or SPARK_SUBMIT_BIN." >&2
  exit 1
fi

HUDI_SPARK_JAR="${HUDI_SPARK_JAR:-/lib/spark/connector/lib/hudi-spark3.5-bundle_2.12-1.1.1.jar}"
HUDI_SPARK_BUNDLE="${HUDI_SPARK_BUNDLE:-org.apache.hudi:hudi-spark3.5-bundle_2.12:1.1.1}"
HUDI_UTILITIES_BUNDLE="${HUDI_UTILITIES_BUNDLE:-org.apache.hudi:hudi-utilities-slim-bundle_2.12:1.1.1}"
HUDI_UTILITIES_JAR="${HUDI_UTILITIES_JAR:-${HOME}/hudi-cli-bundle_2.12-1.1.1.jar}"
HUDI_COMPACTOR_EXTRA_JARS="${HUDI_COMPACTOR_EXTRA_JARS:-${HOME}/.m2/repository/com/beust/jcommander/1.72/jcommander-1.72.jar}"
HUDI_COMPACTOR_EXTRA_CLASSPATH="${HUDI_COMPACTOR_EXTRA_CLASSPATH:-/usr/lib/hadoop/hadoop-aws.jar:/usr/share/aws/aws-java-sdk/*:/usr/share/aws/aws-java-sdk-v2/*}"
SPARK_MASTER="${SPARK_MASTER:-local[2]}"
SPARK_DRIVER_MEMORY="${SPARK_DRIVER_MEMORY:-4g}"
HUDI_COMPACTOR_MIN_INTERVAL_SEC="${HUDI_COMPACTOR_MIN_INTERVAL_SEC:-300}"
HUDI_COMPACTOR_PARALLELISM="${HUDI_COMPACTOR_PARALLELISM:-200}"
HUDI_COMPACTOR_ONCE="${HUDI_COMPACTOR_ONCE:-false}"
EXTRA_COMPACTOR_ARGS=()

if [[ -n "${HUDI_COMPACTOR_EXTRA_ARGS:-}" ]]; then
  # Keep this interface simple: whitespace-delimited HoodieCompactor flags only.
  read -r -a EXTRA_COMPACTOR_ARGS <<< "${HUDI_COMPACTOR_EXTRA_ARGS}"
fi

if [[ ! -f "${HUDI_UTILITIES_JAR}" ]]; then
  echo "Missing Hudi utilities jar: ${HUDI_UTILITIES_JAR}" >&2
  echo "Set HUDI_UTILITIES_JAR to a local Hudi 1.1.1 utilities or cli bundle jar path." >&2
  exit 1
fi

if [[ ! -f "${HUDI_SPARK_JAR}" ]]; then
  echo "Missing Hudi Spark bundle jar: ${HUDI_SPARK_JAR}" >&2
  echo "Set HUDI_SPARK_JAR to the local hudi-spark3.5-bundle_2.12-1.1.1 jar path." >&2
  exit 1
fi

COMPACTOR_JARS="${HUDI_SPARK_JAR}"
COMPACTOR_CLASSPATH="${HUDI_SPARK_JAR}:${HUDI_COMPACTOR_EXTRA_CLASSPATH}"
if [[ -n "${HUDI_COMPACTOR_EXTRA_JARS}" ]]; then
  IFS=',' read -r -a extra_jars <<< "${HUDI_COMPACTOR_EXTRA_JARS}"
  for extra_jar in "${extra_jars[@]}"; do
    if [[ -f "${extra_jar}" ]]; then
      COMPACTOR_JARS+=",${extra_jar}"
      COMPACTOR_CLASSPATH+=":${extra_jar}"
    fi
  done
fi

run_compaction_once() {
  "${SPARK_SUBMIT_BIN}" \
    "$@" \
    --master "${SPARK_MASTER}" \
    --driver-memory "${SPARK_DRIVER_MEMORY}" \
    --jars "${COMPACTOR_JARS}" \
    --driver-class-path "${COMPACTOR_CLASSPATH}" \
    --conf spark.serializer=org.apache.spark.serializer.KryoSerializer \
    --conf spark.executor.extraClassPath="${COMPACTOR_CLASSPATH}" \
    --conf spark.hadoop.fs.s3a.impl=org.apache.hadoop.fs.s3a.S3AFileSystem \
    --conf spark.hadoop.fs.s3a.aws.credentials.provider=com.amazonaws.auth.DefaultAWSCredentialsProviderChain \
    --conf spark.hadoop.fs.s3a.endpoint=s3.us-east-2.amazonaws.com \
    --conf spark.hadoop.fs.s3a.connection.ssl.enabled=true \
    --conf spark.hadoop.fs.s3a.path.style.access=false \
    --conf spark.sql.extensions=org.apache.spark.sql.hudi.HoodieSparkSessionExtension \
    --conf spark.sql.catalog.spark_catalog=org.apache.spark.sql.hudi.catalog.HoodieCatalog \
    --class org.apache.hudi.utilities.HoodieCompactor \
    "${HUDI_UTILITIES_JAR}" \
    --base-path "${TABLE_PATH}" \
    --table-name "${TABLE_NAME}" \
    --mode scheduleAndExecute \
    --parallelism "${HUDI_COMPACTOR_PARALLELISM}" \
    "${EXTRA_COMPACTOR_ARGS[@]}"
}

if [[ "${HUDI_COMPACTOR_ONCE}" == "true" ]]; then
  run_compaction_once "$@"
  exit $?
fi

while true; do
  if ! run_compaction_once "$@"; then
    echo "compaction cycle failed; retrying after ${HUDI_COMPACTOR_MIN_INTERVAL_SEC}s" >&2
  fi
  sleep "${HUDI_COMPACTOR_MIN_INTERVAL_SEC}"
done
