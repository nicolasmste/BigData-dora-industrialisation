"""Export Spark processed/audit datasets from HDFS into HBase shell scripts & ImportTsv files."""

import argparse
from datetime import datetime
from pathlib import Path

from pyspark.sql import SparkSession


MAX_EPOCH_SECONDS = 9999999999


def hbase_escape(value):
    if value is None:
        return ""
    return str(value).replace("'", "\\'").replace("\n", " ").replace("\r", " ")


def to_reverse_ts(event_ts_str):
    dt = datetime.fromisoformat(event_ts_str)
    epoch = int(dt.timestamp())
    return f"{MAX_EPOCH_SECONDS - epoch:010d}"


def parse_args():
    parser = argparse.ArgumentParser(description="Prepare HBase loads from Spark Parquet outputs")
    parser.add_argument("--base-path", required=True, help="HDFS base path, e.g. /user/hadoop/datalake")
    parser.add_argument("--namespace", required=True, help="HBase namespace, e.g. dora_hadoop")
    parser.add_argument("--output-dir", required=True, help="Local directory for generated .hbase and .tsv files")
    return parser.parse_args()


def main():
    args = parse_args()
    out_dir = Path(args.output_dir)
    out_dir.mkdir(parents=True, exist_ok=True)
    ns = args.namespace

    spark = (
        SparkSession.builder
        .appName("tp08-dora-hbase-export")
        .getOrCreate()
    )

    app_status_rows = spark.read.parquet(f"{args.base_path}/processed/hbase_export/app_latest_status_parquet").collect()
    incident_rows = spark.read.parquet(f"{args.base_path}/processed/incidents/daily_incidents_parquet").collect()
    critical_rows = spark.read.parquet(f"{args.base_path}/processed/hbase_export/critical_sla_events_parquet").collect()
    audit_rows = spark.read.parquet(f"{args.base_path}/audit/spark/execution_summary_parquet").collect()

    hbase_cmds = []

    # 1. Populate app_latest_status (12 apps)
    for r in app_status_rows:
        rk = hbase_escape(r["app_id"])
        tbl = f"{ns}:app_latest_status"
        puts = [
            ("meta:app_name", r["app_name"]),
            ("meta:team_id", r["team_id"]),
            ("meta:criticality", r["criticality"]),
            ("meta:tier", r["tier"]),
            ("meta:sla_ms", r["sla_ms"]),
            ("meta:availability_target", r["availability_target"]),
            ("status:last_event_date", r["event_date"]),
            ("status:error_rate", r["error_rate"]),
            ("status:sla_breach_rate", r["sla_breach_rate"]),
            ("status:observed_availability_pct", r["observed_availability_pct"]),
            ("status:health_status", r["health_status"]),
            ("status:last_incident_id", r["last_incident_id"] or "NONE"),
            ("links:hdfs_metrics_path", f"{args.base_path}/processed/metrics/daily_app_metrics_parquet/event_date={r['event_date']}"),
            ("links:hive_table", "processed_daily_app_metrics"),
        ]
        for col, val in puts:
            hbase_cmds.append(f"put '{tbl}', '{rk}', '{col}', '{hbase_escape(val)}'")

    # 2. Populate incidents (only detected incident episodes)
    for r in incident_rows:
        rk = hbase_escape(r["incident_id"])
        tbl = f"{ns}:incidents"
        puts = [
            ("identity:app_id", r["app_id"]),
            ("identity:team_id", r["team_id"]),
            ("identity:criticality", r["criticality"]),
            ("identity:severity", r["incident_severity"]),
            ("identity:event_date", r["event_date"]),
            ("state:status", "OPEN"),
            ("state:trigger_reason", r["trigger_reason"]),
            ("state:dominant_error_code", r["dominant_error_code"] or "NONE"),
            ("metrics:event_count", r["event_count"]),
            ("metrics:error_count", r["error_count"]),
            ("metrics:sla_breach_count", r["sla_breach_count"]),
            ("metrics:observed_availability_pct", r["observed_availability_pct"]),
            ("links:sample_request_id", r["sample_request_id"] or ""),
            ("links:sample_deployment_id", r["sample_deployment_id"] or ""),
            ("links:hdfs_evidence_path", r["hdfs_evidence_path"]),
            ("audit:source", "spark-tp08-incident-detector"),
        ]
        for col, val in puts:
            hbase_cmds.append(f"put '{tbl}', '{rk}', '{col}', '{hbase_escape(val)}'")

    # 3. Populate audit_index (execution summaries)
    for r in audit_rows:
        rk = hbase_escape(r["run_id"])
        tbl = f"{ns}:audit_index"
        puts = [
            ("run:spark_app_id", r["spark_app_id"]),
            ("run:started_at", r["started_at"]),
            ("run:finished_at", r["finished_at"]),
            ("run:status", r["status"]),
            ("run:scope", r["scope"]),
            ("counts:raw_count", r["raw_count"]),
            ("counts:valid_count", r["valid_count"]),
            ("counts:rejected_count", r["rejected_count"]),
            ("counts:incidents_detected_count", r["incidents_detected_count"]),
            ("paths:base_path", r["base_path"]),
            ("paths:execution_summary_hdfs", f"{args.base_path}/audit/spark/execution_summary_parquet"),
            ("paths:quality_checks_hdfs", f"{args.base_path}/audit/spark/quality_checks_parquet"),
        ]
        for col, val in puts:
            hbase_cmds.append(f"put '{tbl}', '{rk}', '{col}', '{hbase_escape(val)}'")

    # Simulate an operational lifecycle (OPEN -> INVESTIGATING -> RESOLVED) on one sample incident
    # so HBase multi-version history (VERSIONS => 5) can be demonstrated during the defense.
    if incident_rows:
        sample_inc = sorted([r["incident_id"] for r in incident_rows])[-1]
        hbase_cmds.append(f"put '{ns}:incidents', '{hbase_escape(sample_inc)}', 'state:status', 'INVESTIGATING'")
        hbase_cmds.append(f"put '{ns}:incidents', '{hbase_escape(sample_inc)}', 'audit:source', 'soc-analyst-triage'")
        hbase_cmds.append(f"put '{ns}:incidents', '{hbase_escape(sample_inc)}', 'state:status', 'RESOLVED'")
        hbase_cmds.append(f"put '{ns}:incidents', '{hbase_escape(sample_inc)}', 'audit:source', 'mitigation-verified'")

    (out_dir / "load_small_tables.hbase").write_text("\n".join(hbase_cmds) + "\n", encoding="utf-8")

    # 4 & 5. Generate TSV files for bulk ImportTsv into recent_sla_breaches & request_lookup
    recent_tsv = out_dir / "recent_sla_breaches.tsv"
    request_tsv = out_dir / "request_lookup.tsv"
    with recent_tsv.open("w", encoding="utf-8") as f_rec, request_tsv.open("w", encoding="utf-8") as f_req:
        for r in critical_rows:
            compact_date = r["event_date"].replace("-", "")
            rev_ts = to_reverse_ts(r["event_ts"])
            event_rk = f"{r['app_id']}#{compact_date}#{rev_ts}#{r['request_id']}"
            f_rec.write(
                "\t".join([
                    event_rk,
                    str(r["severity"]),
                    str(r["status_code"]),
                    str(r["response_time_ms"]),
                    str(r["error_code"] or "NONE"),
                    str(r["endpoint"]),
                    str(r["deployment_id"]),
                    str(r["build_version"]),
                    str(r["source_file"]),
                    str(r["ingestion_run_id"]),
                ]) + "\n"
            )
            f_req.write(
                "\t".join([
                    str(r["request_id"]),
                    str(r["app_id"]),
                    str(r["event_date"]),
                    str(r["event_ts"]),
                    str(r["severity"]),
                    str(r["status_code"]),
                    str(r["response_time_ms"]),
                    event_rk,
                    f"{args.base_path}/processed/logs/enriched_events_parquet/event_date={r['event_date']}",
                ]) + "\n"
            )

    print(f"Generated HBase load artifacts in {out_dir}:")
    print(f"  app_latest_status rows: {len(app_status_rows)}")
    print(f"  incidents rows:         {len(incident_rows)}")
    print(f"  audit_index rows:       {len(audit_rows)}")
    print(f"  critical_sla_events:    {len(critical_rows)}")

    spark.stop()


if __name__ == "__main__":
    main()
