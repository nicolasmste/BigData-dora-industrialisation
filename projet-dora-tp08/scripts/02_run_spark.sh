#!/usr/bin/env bash
set -euo pipefail

PROJECT_DIR="${1:-$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)}"
HDFS_USER="${HDFS_USER:-$(whoami)}"
BASE_PATH="/user/${HDFS_USER}/datalake"
OUTPUT_FORMAT="${OUTPUT_FORMAT:-parquet}"
DEPLOY_MODE="${SPARK_DEPLOY_MODE:-client}"
DRIVER_MEMORY="${SPARK_DRIVER_MEMORY:-512m}"
EXECUTOR_MEMORY="${SPARK_EXECUTOR_MEMORY:-512m}"
EXECUTOR_INSTANCES="${SPARK_EXECUTOR_INSTANCES:-1}"

echo "[SPARK] Running unit tests..."
PY4J_ZIP=$(ls "${SPARK_HOME}/python/lib/"py4j-*-src.zip | head -n 1)
PYTHONPATH="${PROJECT_DIR}/spark/src:${SPARK_HOME}/python:${PY4J_ZIP}" python3 -m unittest discover -s "${PROJECT_DIR}/spark/tests" -v

echo "[SPARK] Packaging dora_pipeline.zip..."
(
  cd "${PROJECT_DIR}/spark/src"
  python3 -m zipfile -c "${PROJECT_DIR}/spark/dora_pipeline.zip" dora_pipeline
)

echo "[SPARK] Submitting dora_pipeline_job.py on YARN (${DEPLOY_MODE}, instances=${EXECUTOR_INSTANCES}, executor_mem=${EXECUTOR_MEMORY})..."
spark-submit \
  --master yarn \
  --deploy-mode "${DEPLOY_MODE}" \
  --conf "spark.driver.memory=${DRIVER_MEMORY}" \
  --conf "spark.executor.memory=${EXECUTOR_MEMORY}" \
  --conf "spark.executor.instances=${EXECUTOR_INSTANCES}" \
  --conf spark.executor.cores=1 \
  --py-files "${PROJECT_DIR}/spark/dora_pipeline.zip" \
  "${PROJECT_DIR}/spark/jobs/dora_pipeline_job.py" \
  --base-path "${BASE_PATH}" \
  --output-format "${OUTPUT_FORMAT}"

echo "[SPARK] Verifying HDFS outputs..."
hdfs dfs -ls "${BASE_PATH}/processed"
hdfs dfs -ls "${BASE_PATH}/audit/spark"
echo "[SPARK] Pipeline completed."
