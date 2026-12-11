"""Operational KPIs, statistical incident detection, and HBase index projections for DORA."""

from pyspark.sql import Window
from pyspark.sql import functions as F


def build_daily_app_metrics(valid_logs):
    """Compute daily operational and SLA compliance KPIs per application."""
    return (
        valid_logs
        .groupBy(
            "event_date",
            "app_id",
            "app_name",
            "team_id",
            "team_name",
            "criticality",
            "tier",
            "runtime",
            "sla_ms",
            "availability_target",
            "rto_minutes",
            "rpo_minutes",
        )
        .agg(
            F.count("*").alias("event_count"),
            F.sum(F.col("is_error").cast("long")).alias("error_count"),
            F.sum(F.col("is_warning").cast("long")).alias("warning_count"),
            F.sum(F.col("is_http_5xx").cast("long")).alias("http_5xx_count"),
            F.sum(F.col("is_http_4xx").cast("long")).alias("http_4xx_count"),
            F.round(F.avg("response_time_ms"), 2).alias("avg_response_time_ms"),
            F.expr("percentile_approx(response_time_ms, 0.95)").cast("double").alias("p95_response_time_ms"),
            F.max("response_time_ms").alias("max_response_time_ms"),
            F.sum(F.col("computed_sla_breach").cast("long")).alias("sla_breach_count"),
            F.sum("bytes_in").alias("total_bytes_in"),
            F.sum("bytes_out").alias("total_bytes_out"),
            F.sum("retry_count").alias("total_retries"),
        )
        .withColumn("error_rate", F.round(F.col("error_count") / F.col("event_count"), 4))
        .withColumn("sla_breach_rate", F.round(F.col("sla_breach_count") / F.col("event_count"), 4))
        .withColumn(
            "observed_availability_pct",
            F.round((F.lit(1.0) - (F.col("http_5xx_count") / F.col("event_count"))) * 100.0, 2),
        )
        .withColumn(
            "meets_availability_target",
            F.col("observed_availability_pct") >= F.col("availability_target"),
        )
    )


def build_daily_team_metrics(valid_logs):
    """Compute daily operational KPIs per team enriched with annual/compliance budgets."""
    return (
        valid_logs
        .groupBy(
            "event_date",
            "team_id",
            "team_name",
            "domain",
            "location",
            "budget_year",
            "currency",
            "annual_budget",
            "cloud_budget",
            "run_budget",
            "compliance_budget",
            "run_budget_ratio",
        )
        .agg(
            F.count("*").alias("event_count"),
            F.countDistinct("app_id").alias("application_count"),
            F.sum(F.col("is_error").cast("long")).alias("error_count"),
            F.sum(F.col("is_warning").cast("long")).alias("warning_count"),
            F.sum(F.col("computed_sla_breach").cast("long")).alias("sla_breach_count"),
            F.round(F.avg("response_time_ms"), 2).alias("avg_response_time_ms"),
            F.sum("total_bytes").alias("total_bytes_transferred"),
        )
        .withColumn("error_rate", F.round(F.col("error_count") / F.col("event_count"), 4))
        .withColumn("sla_breach_rate", F.round(F.col("sla_breach_count") / F.col("event_count"), 4))
    )


def build_daily_incidents(valid_logs, daily_app_metrics, base_path, z_threshold=2.0):
    """Detect statistically abnormal operational/DORA incidents requiring investigation.

    Instead of static thresholds that fire on every app/day when baseline error
    rates are elevated, compares each day against the application's own historical
    baseline (mean + z_threshold * stddev across observed days) for:
    - error_rate
    - sla_breach_rate
    - p95_response_time_ms

    Falls back to elevated severity thresholds when fewer than 3 days are present
    in the current batch (e.g. single-date incremental --process-date execution).
    """
    app_window = Window.partitionBy("app_id")
    with_baseline = (
        daily_app_metrics
        .withColumn("baseline_days", F.count("*").over(app_window))
        .withColumn("mean_error_rate", F.round(F.avg("error_rate").over(app_window), 4))
        .withColumn("stddev_error_rate", F.round(F.coalesce(F.stddev_samp("error_rate").over(app_window), F.lit(0.0)), 4))
        .withColumn("mean_sla_breach_rate", F.round(F.avg("sla_breach_rate").over(app_window), 4))
        .withColumn("stddev_sla_breach_rate", F.round(F.coalesce(F.stddev_samp("sla_breach_rate").over(app_window), F.lit(0.0)), 4))
        .withColumn("mean_p95_ms", F.round(F.avg("p95_response_time_ms").over(app_window), 2))
        .withColumn("stddev_p95_ms", F.round(F.coalesce(F.stddev_samp("p95_response_time_ms").over(app_window), F.lit(0.0)), 2))
        .withColumn(
            "error_z_score",
            F.when(F.col("stddev_error_rate") > 0, F.round((F.col("error_rate") - F.col("mean_error_rate")) / F.col("stddev_error_rate"), 2))
            .otherwise(F.lit(0.0)),
        )
        .withColumn(
            "sla_z_score",
            F.when(F.col("stddev_sla_breach_rate") > 0, F.round((F.col("sla_breach_rate") - F.col("mean_sla_breach_rate")) / F.col("stddev_sla_breach_rate"), 2))
            .otherwise(F.lit(0.0)),
        )
        .withColumn(
            "latency_z_score",
            F.when(F.col("stddev_p95_ms") > 0, F.round((F.col("p95_response_time_ms") - F.col("mean_p95_ms")) / F.col("stddev_p95_ms"), 2))
            .otherwise(F.lit(0.0)),
        )
    )

    statistical_anomaly = (
        (F.col("baseline_days") >= 3)
        & (
            (F.col("error_z_score") >= z_threshold)
            | (F.col("sla_z_score") >= z_threshold)
            | (F.col("latency_z_score") >= z_threshold)
        )
    )
    single_day_fallback = (
        (F.col("baseline_days") < 3)
        & ((~F.col("meets_availability_target")) & ((F.col("error_rate") >= 0.12) | (F.col("sla_breach_rate") >= 0.40)))
    )

    error_stats = (
        valid_logs
        .filter(F.col("error_code").isNotNull() & (F.length(F.col("error_code")) > 0))
        .groupBy("event_date", "app_id", "error_code")
        .agg(F.count("*").alias("err_code_count"))
    )
    err_window = Window.partitionBy("event_date", "app_id").orderBy(F.desc("err_code_count"), F.asc("error_code"))
    top_error_code = (
        error_stats
        .withColumn("rn", F.row_number().over(err_window))
        .filter(F.col("rn") == 1)
        .select("event_date", "app_id", F.col("error_code").alias("dominant_error_code"))
    )

    sample_err_window = Window.partitionBy("event_date", "app_id").orderBy(
        F.desc("is_http_5xx"), F.desc("response_time_ms"), F.asc("request_id")
    )
    sample_error_event = (
        valid_logs
        .filter(F.col("is_error") | F.col("computed_sla_breach"))
        .withColumn("rn", F.row_number().over(sample_err_window))
        .filter(F.col("rn") == 1)
        .select(
            "event_date",
            "app_id",
            F.col("request_id").alias("sample_request_id"),
            F.col("deployment_id").alias("sample_deployment_id"),
            F.col("build_version").alias("sample_build_version"),
        )
    )

    incident_candidates = (
        with_baseline
        .filter(statistical_anomaly | single_day_fallback)
        .join(top_error_code, on=["event_date", "app_id"], how="left")
        .join(sample_error_event, on=["event_date", "app_id"], how="left")
    )

    compact_date = F.regexp_replace(F.col("event_date"), "-", "")

    return (
        incident_candidates
        .withColumn("incident_id", F.concat(F.lit("INC-"), compact_date, F.lit("-"), F.col("app_id")))
        .withColumn(
            "incident_severity",
            F.when((F.col("criticality") == "critical") & ((F.col("error_z_score") >= z_threshold) | (F.col("sla_z_score") >= z_threshold)), F.lit("SEV1"))
            .when((F.col("error_z_score") >= z_threshold) | (F.col("sla_z_score") >= z_threshold), F.lit("SEV2"))
            .otherwise(F.lit("SEV3")),
        )
        .withColumn(
            "trigger_reason",
            F.when(F.col("error_z_score") >= z_threshold, F.lit("STATISTICAL_ERROR_SPIKE"))
            .when(F.col("sla_z_score") >= z_threshold, F.lit("STATISTICAL_SLA_SPIKE"))
            .when(F.col("latency_z_score") >= z_threshold, F.lit("STATISTICAL_LATENCY_SPIKE"))
            .otherwise(F.lit("SINGLE_DAY_THRESHOLD_BREACH")),
        )
        .withColumn(
            "hdfs_evidence_path",
            F.concat(
                F.lit(f"{base_path}/processed/logs/enriched_events_parquet/event_date="),
                F.col("event_date"),
            ),
        )
    )


def build_critical_sla_events(valid_logs, lookback_days=7):
    """Select recent ERROR + SLA breach events for fast operational lookup in HBase."""
    max_date_row = valid_logs.agg(F.max("event_date").alias("max_date")).first()
    if max_date_row is None or max_date_row["max_date"] is None:
        return valid_logs.limit(0)

    max_date_lit = F.lit(max_date_row["max_date"])
    cutoff_date = F.date_sub(F.to_date(max_date_lit), lookback_days - 1)

    return (
        valid_logs
        .filter(
            (F.to_date("event_date") >= cutoff_date)
            & F.col("is_error")
            & F.col("computed_sla_breach")
        )
        .select(
            "event_id",
            "event_ts",
            "event_date",
            "app_id",
            "team_id",
            "service_name",
            "environment",
            "region",
            "endpoint",
            "severity",
            "status_code",
            "response_time_ms",
            "sla_ms",
            "request_id",
            "deployment_id",
            "build_version",
            "error_code",
            "source_file",
            "ingestion_run_id",
        )
    )


def build_app_latest_status(daily_app_metrics, daily_incidents):
    """Build latest daily operational status per application for HBase fast lookup."""
    latest_window = Window.partitionBy("app_id").orderBy(F.desc("event_date"))
    latest_metrics = (
        daily_app_metrics
        .withColumn("rn", F.row_number().over(latest_window))
        .filter(F.col("rn") == 1)
        .drop("rn")
    )

    latest_inc_window = Window.partitionBy("app_id").orderBy(F.desc("event_date"))
    latest_incidents = (
        daily_incidents
        .withColumn("rn", F.row_number().over(latest_inc_window))
        .filter(F.col("rn") == 1)
        .select("app_id", F.col("incident_id").alias("last_incident_id"), F.col("event_date").alias("last_incident_date"))
    )

    return (
        latest_metrics
        .join(latest_incidents, on="app_id", how="left")
        .withColumn(
            "health_status",
            F.when(~F.col("meets_availability_target"), F.lit("DEGRADED"))
            .when(F.col("sla_breach_rate") >= 0.30, F.lit("WARNING"))
            .otherwise(F.lit("HEALTHY")),
        )
    )
