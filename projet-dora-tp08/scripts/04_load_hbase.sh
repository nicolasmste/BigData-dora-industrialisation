#!/usr/bin/env bash
set -euo pipefail
exec < /dev/null

PROJECT_DIR="${1:-$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)}"
HDFS_USER="${HDFS_USER:-$(whoami)}"
BASE_PATH="/user/${HDFS_USER}/datalake"
# Un namespace HBase n'accepte que lettres, chiffres et "_" (même règle que la base Hive).
HBASE_NS="${HBASE_NS:-dora_$(printf '%s' "${HDFS_USER}" | tr -c 'a-zA-Z0-9_' '_')}"
WORK_DIR="/tmp/tp08-hbase"

mkdir -p "${WORK_DIR}"

echo "[HBASE] Preparing HBase schema for namespace ${HBASE_NS}..."
sed "s/__HBASE_NS__/${HBASE_NS}/g" "${PROJECT_DIR}/hbase/01_schema.hbase" > "${WORK_DIR}/01_schema_resolved.hbase"

# Idempotent reset if tables already exist
cat > "${WORK_DIR}/00_reset_if_exists.hbase" <<EOF
list_namespace_tables '${HBASE_NS}'
EOF

if hbase shell -n "${WORK_DIR}/00_reset_if_exists.hbase" >/dev/null 2>&1; then
  echo "[HBASE] Namespace ${HBASE_NS} exists; resetting tables non-interactively..."
  cat > "${WORK_DIR}/00_drop.hbase" <<EOF
disable '${HBASE_NS}:app_latest_status'
drop '${HBASE_NS}:app_latest_status'
disable '${HBASE_NS}:incidents'
drop '${HBASE_NS}:incidents'
disable '${HBASE_NS}:recent_sla_breaches'
drop '${HBASE_NS}:recent_sla_breaches'
disable '${HBASE_NS}:request_lookup'
drop '${HBASE_NS}:request_lookup'
disable '${HBASE_NS}:audit_index'
drop '${HBASE_NS}:audit_index'
drop_namespace '${HBASE_NS}'
EOF
  hbase shell -n "${WORK_DIR}/00_drop.hbase"
fi

hbase shell -n "${WORK_DIR}/01_schema_resolved.hbase"

echo "[HBASE] Exporting Spark summaries & critical events for HBase..."
# Ce petit export rassemble les lignes sur le driver puis écrit des fichiers locaux
# (commandes HBase et TSV) : le driver doit donc tourner sur la machine de lancement.
# Sur le cluster du cours, le mode client YARN ne fonctionne pas depuis la gateway :
# on y utilise HBASE_EXPORT_MASTER=local[2] (lecture HDFS directe, quelques milliers de lignes).
spark-submit \
  --master "${HBASE_EXPORT_MASTER:-yarn}" \
  --deploy-mode client \
  --conf spark.driver.memory=512m \
  --conf spark.executor.memory=512m \
  "${PROJECT_DIR}/hbase/02_load_from_spark.py" \
  --base-path "${BASE_PATH}" \
  --namespace "${HBASE_NS}" \
  --output-dir "${WORK_DIR}"

echo "[HBASE] Loading app_latest_status, incidents, and audit_index via hbase shell..."
hbase shell -n "${WORK_DIR}/load_small_tables.hbase"

echo "[HBASE] Uploading TSV files to HDFS for ImportTsv..."
hdfs dfs -mkdir -p "/user/${HDFS_USER}/tp08/hbase-import"
hdfs dfs -put -f "${WORK_DIR}/recent_sla_breaches.tsv" "/user/${HDFS_USER}/tp08/hbase-import/"
hdfs dfs -put -f "${WORK_DIR}/request_lookup.tsv" "/user/${HDFS_USER}/tp08/hbase-import/"

echo "[HBASE] Bulk loading recent_sla_breaches via ImportTsv..."
hbase org.apache.hadoop.hbase.mapreduce.ImportTsv \
  -Dimporttsv.separator=$'\t' \
  -Dimporttsv.columns=HBASE_ROW_KEY,event:severity,event:status_code,event:response_time_ms,event:error_code,event:endpoint,tech:deployment_id,tech:build_version,tech:source_file,audit:ingestion_run_id \
  "${HBASE_NS}:recent_sla_breaches" \
  "/user/${HDFS_USER}/tp08/hbase-import/recent_sla_breaches.tsv"

echo "[HBASE] Bulk loading request_lookup via ImportTsv..."
hbase org.apache.hadoop.hbase.mapreduce.ImportTsv \
  -Dimporttsv.separator=$'\t' \
  -Dimporttsv.columns=HBASE_ROW_KEY,ref:app_id,ref:event_date,ref:event_ts,ref:severity,ref:status_code,ref:response_time_ms,ref:event_rowkey,ref:hdfs_processed_path \
  "${HBASE_NS}:request_lookup" \
  "/user/${HDFS_USER}/tp08/hbase-import/request_lookup.tsv"

SAMPLE_INCIDENT=$(grep -o "'INC-[^']*'" "${WORK_DIR}/load_small_tables.hbase" | tail -n 1 | tr -d "'")
SAMPLE_REQUEST=$(head -n 1 "${WORK_DIR}/request_lookup.tsv" | cut -f1)
SAMPLE_RUN=$(grep -o "'run-[^']*'" "${WORK_DIR}/load_small_tables.hbase" | head -n 1 | tr -d "'")

sed \
  -e "s/__HBASE_NS__/${HBASE_NS}/g" \
  -e "s/__SAMPLE_INCIDENT__/${SAMPLE_INCIDENT}/g" \
  -e "s/__SAMPLE_REQUEST__/${SAMPLE_REQUEST}/g" \
  -e "s/__SAMPLE_RUN__/${SAMPLE_RUN}/g" \
  "${PROJECT_DIR}/hbase/03_queries_demo.hbase" > "${WORK_DIR}/03_queries_resolved.hbase"

echo "[HBASE] Running fast-access demo queries..."
hbase shell -n "${WORK_DIR}/03_queries_resolved.hbase"
echo "[HBASE] Completed."
