-- TP 08 DORA - Création de la base et des tables externes Hive
-- Exécution : beeline -u 'jdbc:hive2://localhost:10000/default;auth=noSasl' -n "$USER" --hivevar HIVE_USER="$USER" --hivevar HIVE_DB="dora_prod_$(whoami | tr -c 'a-zA-Z0-9_\n' '_')" -f 01_ddl_external_tables.hql

CREATE DATABASE IF NOT EXISTS ${hivevar:HIVE_DB}
COMMENT 'Data Warehouse Hive DORA - TP 08 Industrialisation'
LOCATION '/user/${hivevar:HIVE_USER}/hive/dora_prod.db';

USE ${hivevar:HIVE_DB};

-- ============================================================================
-- 1. ZONE RAW (logs bruts partitionnés par year / month / day)
-- ============================================================================
CREATE EXTERNAL TABLE IF NOT EXISTS raw_application_logs (
  event_id STRING,
  event_ts STRING,
  event_date STRING,
  event_hour INT,
  app_id STRING,
  team_id STRING,
  service_name STRING,
  environment STRING,
  region STRING,
  endpoint STRING,
  event_type STRING,
  severity STRING,
  status_code INT,
  response_time_ms INT,
  bytes_in BIGINT,
  bytes_out BIGINT,
  request_id STRING,
  trace_id STRING,
  session_id STRING,
  user_type STRING,
  channel STRING,
  dependency STRING,
  deployment_id STRING,
  build_version STRING,
  host STRING,
  pod_name STRING,
  retry_count INT,
  error_code STRING,
  is_sla_breach BOOLEAN,
  message STRING
)
PARTITIONED BY (
  year STRING,
  month STRING,
  day STRING
)
ROW FORMAT DELIMITED
FIELDS TERMINATED BY ','
STORED AS TEXTFILE
LOCATION '/user/${hivevar:HIVE_USER}/datalake/raw/application_logs'
TBLPROPERTIES ('skip.header.line.count'='1');

-- ============================================================================
-- 2. ZONE REFERENCE (6 tables externes)
-- ============================================================================
CREATE EXTERNAL TABLE IF NOT EXISTS ref_applications (
  app_id STRING,
  app_name STRING,
  team_id STRING,
  criticality STRING,
  runtime STRING,
  tier STRING,
  primary_region STRING
)
ROW FORMAT DELIMITED FIELDS TERMINATED BY ','
STORED AS TEXTFILE
LOCATION '/user/${hivevar:HIVE_USER}/datalake/reference/applications'
TBLPROPERTIES ('skip.header.line.count'='1');

CREATE EXTERNAL TABLE IF NOT EXISTS ref_teams (
  team_id STRING,
  team_name STRING,
  domain STRING,
  location STRING
)
ROW FORMAT DELIMITED FIELDS TERMINATED BY ','
STORED AS TEXTFILE
LOCATION '/user/${hivevar:HIVE_USER}/datalake/reference/teams'
TBLPROPERTIES ('skip.header.line.count'='1');

CREATE EXTERNAL TABLE IF NOT EXISTS ref_team_budgets (
  team_id STRING,
  budget_year INT,
  currency STRING,
  annual_budget BIGINT,
  cloud_budget BIGINT,
  run_budget BIGINT,
  compliance_budget BIGINT,
  run_budget_ratio DOUBLE,
  budget_domain STRING
)
ROW FORMAT DELIMITED FIELDS TERMINATED BY ','
STORED AS TEXTFILE
LOCATION '/user/${hivevar:HIVE_USER}/datalake/reference/team_budgets'
TBLPROPERTIES ('skip.header.line.count'='1');

CREATE EXTERNAL TABLE IF NOT EXISTS ref_services (
  service_name STRING,
  app_id STRING,
  endpoint STRING,
  audience STRING,
  criticality STRING
)
ROW FORMAT DELIMITED FIELDS TERMINATED BY ','
STORED AS TEXTFILE
LOCATION '/user/${hivevar:HIVE_USER}/datalake/reference/services'
TBLPROPERTIES ('skip.header.line.count'='1');

CREATE EXTERNAL TABLE IF NOT EXISTS ref_sla_contracts (
  app_id STRING,
  sla_ms INT,
  availability_target DOUBLE,
  rto_minutes INT,
  rpo_minutes INT
)
ROW FORMAT DELIMITED FIELDS TERMINATED BY ','
STORED AS TEXTFILE
LOCATION '/user/${hivevar:HIVE_USER}/datalake/reference/sla_contracts'
TBLPROPERTIES ('skip.header.line.count'='1');

CREATE EXTERNAL TABLE IF NOT EXISTS ref_deployments (
  deployment_id STRING,
  app_id STRING,
  build_version STRING,
  deployed_at STRING,
  strategy STRING
)
ROW FORMAT DELIMITED FIELDS TERMINATED BY ','
STORED AS TEXTFILE
LOCATION '/user/${hivevar:HIVE_USER}/datalake/reference/deployments'
TBLPROPERTIES ('skip.header.line.count'='1');

-- ============================================================================
-- 3. ZONE PROCESSED (résultats Parquet produits par Spark)
-- ============================================================================
DROP TABLE IF EXISTS processed_enriched_events;
CREATE EXTERNAL TABLE processed_enriched_events (
  deployment_id STRING,
  service_name STRING,
  app_id STRING,
  team_id STRING,
  event_id STRING,
  event_ts STRING,
  event_hour INT,
  environment STRING,
  region STRING,
  endpoint STRING,
  event_type STRING,
  severity STRING,
  status_code INT,
  response_time_ms INT,
  bytes_in BIGINT,
  bytes_out BIGINT,
  request_id STRING,
  trace_id STRING,
  session_id STRING,
  user_type STRING,
  channel STRING,
  dependency STRING,
  build_version STRING,
  host STRING,
  pod_name STRING,
  retry_count INT,
  error_code STRING,
  is_sla_breach BOOLEAN,
  message STRING,
  source_file STRING,
  event_timestamp TIMESTAMP,
  is_error BOOLEAN,
  is_warning BOOLEAN,
  is_http_5xx BOOLEAN,
  is_http_4xx BOOLEAN,
  total_bytes BIGINT,
  latency_bucket STRING,
  ingestion_run_id STRING,
  processed_ts STRING,
  app_name STRING,
  ref_team_id STRING,
  criticality STRING,
  runtime STRING,
  tier STRING,
  primary_region STRING,
  team_name STRING,
  domain STRING,
  location STRING,
  budget_year INT,
  currency STRING,
  annual_budget BIGINT,
  cloud_budget BIGINT,
  run_budget BIGINT,
  compliance_budget BIGINT,
  run_budget_ratio DOUBLE,
  budget_domain STRING,
  ref_endpoint STRING,
  audience STRING,
  service_criticality STRING,
  sla_ms INT,
  availability_target DOUBLE,
  rto_minutes INT,
  rpo_minutes INT,
  dep_app_id STRING,
  ref_build_version STRING,
  deployed_at STRING,
  strategy STRING,
  computed_sla_breach BOOLEAN,
  sla_breach_mismatch BOOLEAN,
  team_ref_mismatch BOOLEAN
)
PARTITIONED BY (
  event_date STRING
)
STORED AS PARQUET
LOCATION '/user/${hivevar:HIVE_USER}/datalake/processed/logs/enriched_events_parquet';

CREATE EXTERNAL TABLE IF NOT EXISTS processed_daily_app_metrics (
  app_id STRING,
  app_name STRING,
  team_id STRING,
  team_name STRING,
  criticality STRING,
  tier STRING,
  runtime STRING,
  sla_ms INT,
  availability_target DOUBLE,
  rto_minutes INT,
  rpo_minutes INT,
  event_count BIGINT,
  error_count BIGINT,
  warning_count BIGINT,
  http_5xx_count BIGINT,
  http_4xx_count BIGINT,
  avg_response_time_ms DOUBLE,
  p95_response_time_ms DOUBLE,
  max_response_time_ms INT,
  sla_breach_count BIGINT,
  total_bytes_in BIGINT,
  total_bytes_out BIGINT,
  total_retries BIGINT,
  error_rate DOUBLE,
  sla_breach_rate DOUBLE,
  observed_availability_pct DOUBLE,
  meets_availability_target BOOLEAN
)
PARTITIONED BY (
  event_date STRING
)
STORED AS PARQUET
LOCATION '/user/${hivevar:HIVE_USER}/datalake/processed/metrics/daily_app_metrics_parquet';

CREATE EXTERNAL TABLE IF NOT EXISTS processed_daily_team_metrics (
  team_id STRING,
  team_name STRING,
  domain STRING,
  location STRING,
  budget_year INT,
  currency STRING,
  annual_budget BIGINT,
  cloud_budget BIGINT,
  run_budget BIGINT,
  compliance_budget BIGINT,
  run_budget_ratio DOUBLE,
  event_count BIGINT,
  application_count BIGINT,
  error_count BIGINT,
  warning_count BIGINT,
  sla_breach_count BIGINT,
  avg_response_time_ms DOUBLE,
  total_bytes_transferred BIGINT,
  error_rate DOUBLE,
  sla_breach_rate DOUBLE
)
PARTITIONED BY (
  event_date STRING
)
STORED AS PARQUET
LOCATION '/user/${hivevar:HIVE_USER}/datalake/processed/metrics/daily_team_metrics_parquet';

DROP TABLE IF EXISTS processed_daily_incidents;
CREATE EXTERNAL TABLE processed_daily_incidents (
  app_id STRING,
  app_name STRING,
  team_id STRING,
  team_name STRING,
  criticality STRING,
  tier STRING,
  runtime STRING,
  sla_ms INT,
  availability_target DOUBLE,
  rto_minutes INT,
  rpo_minutes INT,
  event_count BIGINT,
  error_count BIGINT,
  warning_count BIGINT,
  http_5xx_count BIGINT,
  http_4xx_count BIGINT,
  avg_response_time_ms DOUBLE,
  p95_response_time_ms DOUBLE,
  max_response_time_ms INT,
  sla_breach_count BIGINT,
  total_bytes_in BIGINT,
  total_bytes_out BIGINT,
  total_retries BIGINT,
  error_rate DOUBLE,
  sla_breach_rate DOUBLE,
  observed_availability_pct DOUBLE,
  meets_availability_target BOOLEAN,
  baseline_days BIGINT,
  mean_error_rate DOUBLE,
  stddev_error_rate DOUBLE,
  mean_sla_breach_rate DOUBLE,
  stddev_sla_breach_rate DOUBLE,
  mean_p95_ms DOUBLE,
  stddev_p95_ms DOUBLE,
  error_z_score DOUBLE,
  sla_z_score DOUBLE,
  latency_z_score DOUBLE,
  dominant_error_code STRING,
  sample_request_id STRING,
  sample_deployment_id STRING,
  sample_build_version STRING,
  incident_id STRING,
  incident_severity STRING,
  trigger_reason STRING,
  hdfs_evidence_path STRING
)
PARTITIONED BY (
  event_date STRING
)
STORED AS PARQUET
LOCATION '/user/${hivevar:HIVE_USER}/datalake/processed/incidents/daily_incidents_parquet';

-- ============================================================================
-- 4. ZONE AUDIT (rejets, exécutions Spark, contrôles Hive)
-- ============================================================================
CREATE EXTERNAL TABLE IF NOT EXISTS audit_rejected_logs (
  deployment_id STRING,
  app_id STRING,
  service_name STRING,
  team_id STRING,
  event_id STRING,
  event_ts STRING,
  event_hour INT,
  environment STRING,
  region STRING,
  endpoint STRING,
  event_type STRING,
  severity STRING,
  status_code INT,
  response_time_ms INT,
  bytes_in BIGINT,
  bytes_out BIGINT,
  request_id STRING,
  trace_id STRING,
  session_id STRING,
  user_type STRING,
  channel STRING,
  dependency STRING,
  build_version STRING,
  host STRING,
  pod_name STRING,
  retry_count INT,
  error_code STRING,
  is_sla_breach BOOLEAN,
  message STRING,
  source_file STRING,
  event_timestamp TIMESTAMP,
  is_error BOOLEAN,
  is_warning BOOLEAN,
  is_http_5xx BOOLEAN,
  is_http_4xx BOOLEAN,
  total_bytes BIGINT,
  latency_bucket STRING,
  ingestion_run_id STRING,
  processed_ts STRING,
  app_name STRING,
  ref_team_id STRING,
  criticality STRING,
  runtime STRING,
  tier STRING,
  primary_region STRING,
  team_name STRING,
  domain STRING,
  location STRING,
  budget_year INT,
  currency STRING,
  annual_budget BIGINT,
  cloud_budget BIGINT,
  run_budget BIGINT,
  compliance_budget BIGINT,
  run_budget_ratio DOUBLE,
  budget_domain STRING,
  ref_endpoint STRING,
  audience STRING,
  service_criticality STRING,
  sla_ms INT,
  availability_target DOUBLE,
  rto_minutes INT,
  rpo_minutes INT,
  dep_app_id STRING,
  ref_build_version STRING,
  deployed_at STRING,
  strategy STRING,
  computed_sla_breach BOOLEAN,
  sla_breach_mismatch BOOLEAN,
  team_ref_mismatch BOOLEAN,
  rejection_reason STRING
)
PARTITIONED BY (
  event_date STRING
)
STORED AS PARQUET
LOCATION '/user/${hivevar:HIVE_USER}/datalake/audit/spark/rejected_logs_parquet';

CREATE EXTERNAL TABLE IF NOT EXISTS audit_execution_summary (
  run_id STRING,
  spark_app_id STRING,
  started_at STRING,
  finished_at STRING,
  duration_seconds DOUBLE,
  base_path STRING,
  scope STRING,
  output_format STRING,
  raw_count BIGINT,
  valid_count BIGINT,
  rejected_count BIGINT,
  sla_mismatch_count BIGINT,
  incidents_detected_count BIGINT,
  critical_events_indexed_count BIGINT,
  status STRING
)
STORED AS PARQUET
LOCATION '/user/${hivevar:HIVE_USER}/datalake/audit/spark/execution_summary_parquet';

CREATE EXTERNAL TABLE IF NOT EXISTS audit_quality_checks (
  run_id STRING,
  check_ts STRING,
  check_name STRING,
  observed_value BIGINT,
  threshold INT,
  status STRING,
  details STRING
)
STORED AS PARQUET
LOCATION '/user/${hivevar:HIVE_USER}/datalake/audit/spark/quality_checks_parquet';

CREATE EXTERNAL TABLE IF NOT EXISTS audit_hive_checks (
  check_ts STRING,
  check_name STRING,
  table_name STRING,
  partition_filter STRING,
  row_count BIGINT,
  status STRING,
  comment STRING
)
PARTITIONED BY (
  check_date STRING
)
ROW FORMAT DELIMITED FIELDS TERMINATED BY ','
STORED AS TEXTFILE
LOCATION '/user/${hivevar:HIVE_USER}/datalake/audit/hive/checks';

-- ============================================================================
-- 5. SYNCHRONISATION DES PARTITIONS AVEC HDFS
-- ============================================================================
MSCK REPAIR TABLE raw_application_logs;
MSCK REPAIR TABLE processed_enriched_events;
MSCK REPAIR TABLE processed_daily_app_metrics;
MSCK REPAIR TABLE processed_daily_team_metrics;
MSCK REPAIR TABLE processed_daily_incidents;
MSCK REPAIR TABLE audit_rejected_logs;
MSCK REPAIR TABLE audit_hive_checks;

SHOW TABLES;
SHOW PARTITIONS raw_application_logs;
SHOW PARTITIONS processed_daily_app_metrics;
