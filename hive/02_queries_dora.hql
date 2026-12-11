-- TP 08 DORA - Requêtes analytiques HiveQL
-- Exécution : beeline -u 'jdbc:hive2://localhost:10000/default;auth=noSasl' -n "$USER" --hivevar HIVE_USER="$USER" --hivevar HIVE_DB="dora_prod_$(whoami | tr -c 'a-zA-Z0-9_\n' '_')" -f 02_queries_dora.hql

SET hive.auto.convert.join=false;

USE ${hivevar:HIVE_DB};

-- 1. Volume d'événements par jour sur les 90 jours (table processed)
SELECT
  event_date,
  SUM(event_count) AS total_events,
  SUM(error_count) AS total_errors,
  SUM(sla_breach_count) AS total_sla_breaches,
  ROUND(SUM(error_count) * 100.0 / SUM(event_count), 2) AS error_rate_pct
FROM processed_daily_app_metrics
GROUP BY event_date
ORDER BY event_date;

-- 1b. Volume quotidien directement sur les logs bruts partitionnés (90 partitions HDFS)
SELECT
  year,
  month,
  day,
  COUNT(*) AS raw_events
FROM raw_application_logs
GROUP BY year, month, day
ORDER BY year, month, day;

-- 2. Applications les plus en erreur (classement global sur la période)
SELECT
  app_id,
  app_name,
  criticality,
  SUM(event_count) AS total_events,
  SUM(error_count) AS total_errors,
  ROUND(SUM(error_count) * 100.0 / SUM(event_count), 2) AS error_rate_pct,
  ROUND(AVG(avg_response_time_ms), 2) AS avg_latency_ms
FROM processed_daily_app_metrics
GROUP BY app_id, app_name, criticality
ORDER BY total_errors DESC;

-- 3. Dépassements de SLA et conformité de disponibilité (vs référentiel sla_contracts)
SELECT
  m.app_id,
  s.sla_ms,
  s.availability_target,
  SUM(m.event_count) AS total_events,
  SUM(m.sla_breach_count) AS total_sla_breaches,
  ROUND(SUM(m.sla_breach_count) * 100.0 / SUM(m.event_count), 2) AS sla_breach_rate_pct,
  ROUND(AVG(m.observed_availability_pct), 2) AS avg_observed_availability_pct,
  SUM(CASE WHEN m.meets_availability_target = false THEN 1 ELSE 0 END) AS days_below_target
FROM processed_daily_app_metrics m
JOIN ref_sla_contracts s ON m.app_id = s.app_id
GROUP BY m.app_id, s.sla_ms, s.availability_target
ORDER BY sla_breach_rate_pct DESC;

-- 4. Indicateurs par équipe et contexte budgétaire DORA (team_budgets + teams)
SELECT
  t.team_id,
  t.team_name,
  t.domain,
  t.location,
  b.annual_budget,
  b.compliance_budget,
  b.run_budget_ratio,
  SUM(tm.event_count) AS total_events,
  SUM(tm.error_count) AS total_errors,
  SUM(tm.sla_breach_count) AS total_sla_breaches,
  ROUND(SUM(tm.error_count) * 100.0 / SUM(tm.event_count), 2) AS error_rate_pct,
  ROUND(AVG(tm.avg_response_time_ms), 2) AS avg_latency_ms
FROM processed_daily_team_metrics tm
JOIN ref_teams t ON tm.team_id = t.team_id
JOIN ref_team_budgets b ON tm.team_id = b.team_id
GROUP BY t.team_id, t.team_name, t.domain, t.location, b.annual_budget, b.compliance_budget, b.run_budget_ratio
ORDER BY total_sla_breaches DESC;

-- 5. Incidents statistiques détectés (top 20 par sévérité et date)
SELECT
  event_date,
  incident_id,
  app_id,
  incident_severity,
  trigger_reason,
  dominant_error_code,
  error_rate,
  mean_error_rate,
  error_z_score,
  sla_breach_rate,
  sla_z_score
FROM processed_daily_incidents
ORDER BY incident_severity ASC, event_date DESC
LIMIT 20;

-- 6. Résumé d'audit et contrôles qualité Spark
SELECT * FROM audit_execution_summary;
SELECT * FROM audit_quality_checks;

-- 7. Comparaison EXPLAIN : requête filtrée par partition vs requête non filtrée
-- 7a. Requête avec partition pruning sur raw_application_logs (lit 1 seule partition sur 90)
EXPLAIN
SELECT app_id, COUNT(*) AS error_count
FROM raw_application_logs
WHERE year = '2026'
  AND month = '01'
  AND day = '15'
  AND severity = 'ERROR'
GROUP BY app_id;

-- 7b. Requête sans filtre de partition (scan complet des 90 partitions)
EXPLAIN
SELECT app_id, COUNT(*) AS error_count
FROM raw_application_logs
WHERE severity = 'ERROR'
GROUP BY app_id;

-- 7c. Requête avec partition pruning sur event_date + predicate pushdown Parquet sur app_id (tri interne)
EXPLAIN
SELECT severity, status_code, COUNT(*) AS cnt
FROM processed_enriched_events
WHERE event_date = '2026-01-15'
  AND app_id = 'payment-api'
GROUP BY severity, status_code;

-- 7d. Preuve du mapping entre une partition Hive et son répertoire HDFS exact
DESCRIBE FORMATTED raw_application_logs PARTITION (year='2026', month='01', day='15');
