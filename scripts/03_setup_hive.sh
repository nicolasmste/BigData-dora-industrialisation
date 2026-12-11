#!/usr/bin/env bash
set -euo pipefail

PROJECT_DIR="${1:-$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)}"
HDFS_USER="${HDFS_USER:-$(whoami)}"
JDBC_URL="${HIVE_JDBC_URL:-jdbc:hive2://localhost:10000/default;auth=noSasl}"
# Un nom de base Hive n'accepte que lettres, chiffres et "_" :
# "marie-sainte.nicolas" devient "dora_prod_marie_sainte_nicolas" ("hadoop" reste "dora_prod_hadoop").
HIVE_DB="${HIVE_DB:-dora_prod_$(printf '%s' "${HDFS_USER}" | tr -c 'a-zA-Z0-9_' '_')}"
echo "[HIVE] Database: ${HIVE_DB}"

echo "[HIVE] Creating external tables and repairing partitions..."
beeline -u "${JDBC_URL}" -n "${HDFS_USER}" --hivevar "HIVE_USER=${HDFS_USER}" --hivevar "HIVE_DB=${HIVE_DB}" -f "${PROJECT_DIR}/hive/01_ddl_external_tables.hql"

echo "[HIVE] Recording Hive audit check..."
CHECK_DATE=$(date -u +%Y-%m-%d)
CHECK_TS=$(date -u +%Y-%m-%dT%H:%M:%SZ)
RAW_HDFS_PART_COUNT=$(hdfs dfs -ls -d "/user/${HDFS_USER}/datalake/raw/application_logs/year=*/month=*/day=*" | wc -l)
RAW_HIVE_PART_COUNT=$(
  beeline -u "${JDBC_URL}" -n "${HDFS_USER}" --silent=true --showHeader=false --outputformat=tsv2 \
    -e "USE ${HIVE_DB}; SHOW PARTITIONS raw_application_logs;" \
  | grep -c '^year=' || true
)

if [ "${RAW_HDFS_PART_COUNT}" -eq "${RAW_HIVE_PART_COUNT}" ] && [ "${RAW_HIVE_PART_COUNT}" -gt 0 ]; then
  CHECK_STATUS="OK"
  CHECK_COMMENT="hdfs=${RAW_HDFS_PART_COUNT} matches hive=${RAW_HIVE_PART_COUNT}"
else
  CHECK_STATUS="FAIL"
  CHECK_COMMENT="mismatch hdfs=${RAW_HDFS_PART_COUNT} vs hive=${RAW_HIVE_PART_COUNT}"
fi

TMP_AUDIT="/tmp/hive_audit_check_${CHECK_DATE}.csv"
echo "${CHECK_TS},partition_sync_raw,raw_application_logs,all_90_days,${RAW_HIVE_PART_COUNT},${CHECK_STATUS},${CHECK_COMMENT}" > "${TMP_AUDIT}"
hdfs dfs -mkdir -p "/user/${HDFS_USER}/datalake/audit/hive/checks/check_date=${CHECK_DATE}"
hdfs dfs -put -f "${TMP_AUDIT}" "/user/${HDFS_USER}/datalake/audit/hive/checks/check_date=${CHECK_DATE}/"
rm -f "${TMP_AUDIT}"

beeline -u "${JDBC_URL}" -n "${HDFS_USER}" --hivevar "HIVE_USER=${HDFS_USER}" --hivevar "HIVE_DB=${HIVE_DB}" -e "USE ${HIVE_DB}; MSCK REPAIR TABLE audit_hive_checks; SELECT * FROM audit_hive_checks;"
if [ "${CHECK_STATUS}" != "OK" ]; then
  echo "[HIVE] ERROR: ${CHECK_COMMENT}" >&2
  exit 1
fi

echo "[HIVE] Running DORA analytical queries..."
beeline -u "${JDBC_URL}" -n "${HDFS_USER}" --hivevar "HIVE_USER=${HDFS_USER}" --hivevar "HIVE_DB=${HIVE_DB}" -f "${PROJECT_DIR}/hive/02_queries_dora.hql"
echo "[HIVE] Completed."
