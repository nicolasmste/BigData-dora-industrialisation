"""Main Spark entry point for the DORA Industrialization pipeline (TP 08)."""

import argparse
from datetime import datetime, timezone
import time

from pyspark import StorageLevel
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from dora_pipeline.audit import build_execution_summary_df, build_quality_checks_df
from dora_pipeline.io import (
    read_application_logs,
    read_referentials,
    resolve_partition_overwrite_mode,
    write_dataset,
)
from dora_pipeline.metrics import (
    build_app_latest_status,
    build_critical_sla_events,
    build_daily_app_metrics,
    build_daily_incidents,
    build_daily_team_metrics,
)
from dora_pipeline.quality import split_valid_and_rejected
from dora_pipeline.transforms import enrich_raw_logs, join_referentials


def parse_args():
    parser = argparse.ArgumentParser(description="DORA Cold Storage & Analytics Spark Pipeline")
    parser.add_argument("--base-path", required=True, help="HDFS base path, e.g. /user/hadoop/datalake")
    parser.add_argument("--process-date", default=None, help="Single date YYYY-MM-DD (optional)")
    parser.add_argument("--year-month", default=None, help="Month filter YYYY-MM (optional)")
    parser.add_argument(
        "--output-format",
        choices=["parquet", "orc"],
        default="parquet",
        help="Columnar output format (Hive DDL targets *_parquet; orc is CLI-only/experimental)",
    )
    parser.add_argument("--hbase-lookback-days", type=int, default=7, help="Lookback days for HBase critical events")
    parser.add_argument("--z-threshold", type=float, default=2.0, help="Z-score threshold for statistical incident detection")
    parser.add_argument("--run-id", default=None, help="Optional explicit run identifier")
    return parser.parse_args()


def main():
    args = parse_args()
    started_dt = datetime.now(timezone.utc)
    started_monotonic = time.monotonic()
    run_id = args.run_id or started_dt.strftime("run-%Y%m%dT%H%M%SZ")
    started_at = started_dt.isoformat(timespec="seconds")

    spark = (
        SparkSession.builder
        .appName("tp08-dora-industrialisation")
        .config("spark.sql.adaptive.enabled", "true")
        .config("spark.sql.shuffle.partitions", "24")
        .config("spark.sql.parquet.writeLegacyFormat", "true")
        .config("spark.sql.sources.partitionOverwriteMode", "dynamic")
        .getOrCreate()
    )

    sc = spark.sparkContext
    spark_app_id = sc.applicationId

    scope = args.process_date or args.year_month or "ALL"
    spark.conf.set("spark.sql.sources.partitionOverwriteMode", resolve_partition_overwrite_mode(scope))

    raw_logs = read_application_logs(
        spark=spark,
        base_path=args.base_path,
        process_date=args.process_date,
        year_month=args.year_month,
    )
    raw_count = raw_logs.count()
    refs = read_referentials(spark=spark, base_path=args.base_path)

    enriched = enrich_raw_logs(raw_logs, run_id=run_id, processed_ts=started_at)
    joined = join_referentials(enriched, refs)
    valid_logs, rejected_logs = split_valid_and_rejected(joined)

    valid_logs = valid_logs.persist(StorageLevel.MEMORY_AND_DISK)
    rejected_logs = rejected_logs.persist(StorageLevel.MEMORY_AND_DISK)

    valid_count = valid_logs.count()
    rejected_count = rejected_logs.count()
    sla_mismatch_count = valid_logs.filter(F.col("sla_breach_mismatch")).count()

    daily_app_metrics = build_daily_app_metrics(valid_logs).persist(StorageLevel.MEMORY_AND_DISK)
    daily_team_metrics = build_daily_team_metrics(valid_logs)
    daily_incidents = build_daily_incidents(
        valid_logs,
        daily_app_metrics,
        args.base_path,
        z_threshold=args.z_threshold,
    ).persist(StorageLevel.MEMORY_AND_DISK)
    critical_sla_events = build_critical_sla_events(valid_logs, lookback_days=args.hbase_lookback_days).persist(
        StorageLevel.MEMORY_AND_DISK
    )
    app_latest_status = build_app_latest_status(daily_app_metrics, daily_incidents)

    incidents_count = daily_incidents.count()
    critical_events_count = critical_sla_events.count()

    fmt = args.output_format
    write_dataset(
        df=valid_logs,
        path=f"{args.base_path}/processed/logs/enriched_events_{fmt}",
        output_format=fmt,
        partition_columns=["event_date"],
        repartition_columns=["event_date"],
        # event_date en tête : sinon Spark remplace ce tri par le sien
        # (tri sur la colonne de partition) au moment de l'écriture.
        sort_columns=["event_date", "app_id", "event_ts"],
    )
    write_dataset(
        df=daily_app_metrics,
        path=f"{args.base_path}/processed/metrics/daily_app_metrics_{fmt}",
        output_format=fmt,
        partition_columns=["event_date"],
        repartition_columns=["event_date"],
    )
    write_dataset(
        df=daily_team_metrics,
        path=f"{args.base_path}/processed/metrics/daily_team_metrics_{fmt}",
        output_format=fmt,
        partition_columns=["event_date"],
        repartition_columns=["event_date"],
    )
    write_dataset(
        df=daily_incidents,
        path=f"{args.base_path}/processed/incidents/daily_incidents_{fmt}",
        output_format=fmt,
        partition_columns=["event_date"],
        repartition_columns=["event_date"],
    )
    write_dataset(
        df=critical_sla_events,
        path=f"{args.base_path}/processed/hbase_export/critical_sla_events_{fmt}",
        output_format=fmt,
        num_files=1,
    )
    write_dataset(
        df=app_latest_status,
        path=f"{args.base_path}/processed/hbase_export/app_latest_status_{fmt}",
        output_format=fmt,
        num_files=1,
    )
    write_dataset(
        df=rejected_logs,
        path=f"{args.base_path}/audit/spark/rejected_logs_{fmt}",
        output_format=fmt,
        partition_columns=["event_date"],
        num_files=1,
    )

    finished_dt = datetime.now(timezone.utc)
    finished_at = finished_dt.isoformat(timespec="seconds")
    duration_seconds = round(time.monotonic() - started_monotonic, 2)

    summary = {
        "run_id": run_id,
        "spark_app_id": spark_app_id,
        "started_at": started_at,
        "finished_at": finished_at,
        "duration_seconds": duration_seconds,
        "base_path": args.base_path,
        "scope": scope,
        "output_format": fmt,
        "raw_count": raw_count,
        "valid_count": valid_count,
        "rejected_count": rejected_count,
        "sla_mismatch_count": sla_mismatch_count,
        "incidents_detected_count": incidents_count,
        "critical_events_indexed_count": critical_events_count,
        "status": "SUCCESS",
    }

    summary_df = build_execution_summary_df(spark, summary)
    quality_df = build_quality_checks_df(
        spark=spark,
        run_id=run_id,
        check_ts=finished_at,
        raw_count=raw_count,
        valid_count=valid_count,
        rejected_count=rejected_count,
        sla_mismatch_count=sla_mismatch_count,
        incidents_count=incidents_count,
    )

    summary_df.coalesce(1).write.mode("append").parquet(f"{args.base_path}/audit/spark/execution_summary_parquet")
    quality_df.coalesce(1).write.mode("append").parquet(f"{args.base_path}/audit/spark/quality_checks_parquet")

    valid_logs.unpersist()
    rejected_logs.unpersist()
    daily_app_metrics.unpersist()
    daily_incidents.unpersist()
    critical_sla_events.unpersist()

    print("=== DORA PIPELINE SUMMARY ===")
    for k, v in summary.items():
        print(f"{k}: {v}")

    spark.stop()


if __name__ == "__main__":
    main()
