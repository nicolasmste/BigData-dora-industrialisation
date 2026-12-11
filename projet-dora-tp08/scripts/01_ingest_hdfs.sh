#!/usr/bin/env bash
set -euo pipefail

PROJECT_DIR="${1:-$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)}"
HDFS_USER="${HDFS_USER:-$(whoami)}"
BASE_PATH="/user/${HDFS_USER}/datalake"

if hdfs dfsadmin -safemode get 2>/dev/null | grep -q "ON"; then
  hdfs dfsadmin -safemode leave
fi

echo "[HDFS] Creating Data Lake zones under ${BASE_PATH}..."
hdfs dfs -mkdir -p \
  "${BASE_PATH}/raw" \
  "${BASE_PATH}/reference" \
  "${BASE_PATH}/processed/logs" \
  "${BASE_PATH}/processed/metrics" \
  "${BASE_PATH}/processed/incidents" \
  "${BASE_PATH}/processed/hbase_export" \
  "${BASE_PATH}/audit/spark" \
  "${BASE_PATH}/audit/hive/checks" \
  "/user/${HDFS_USER}/hive/dora_prod.db"

echo "[HDFS] Uploading raw/application_logs and reference/..."
hdfs dfs -put -f "${PROJECT_DIR}/datalake/raw/application_logs" "${BASE_PATH}/raw/"
hdfs dfs -put -f "${PROJECT_DIR}/datalake/reference/"* "${BASE_PATH}/reference/"

echo "[HDFS] Verifying layout..."
hdfs dfs -ls "${BASE_PATH}"
hdfs dfs -du -h "${BASE_PATH}/raw" "${BASE_PATH}/reference"
echo "[HDFS] Ingestion completed."
