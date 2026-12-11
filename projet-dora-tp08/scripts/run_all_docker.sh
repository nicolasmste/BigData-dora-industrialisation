#!/usr/bin/env bash
set -euo pipefail

PROJECT_DIR="${1:-$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)}"

echo "=== TP 08 DORA - Full End-to-End Execution ==="
"${PROJECT_DIR}/scripts/01_ingest_hdfs.sh" "${PROJECT_DIR}"
"${PROJECT_DIR}/scripts/02_run_spark.sh" "${PROJECT_DIR}"
"${PROJECT_DIR}/scripts/03_setup_hive.sh" "${PROJECT_DIR}"
"${PROJECT_DIR}/scripts/04_load_hbase.sh" "${PROJECT_DIR}"
echo "=== TP 08 DORA - All Steps Completed Successfully ==="
