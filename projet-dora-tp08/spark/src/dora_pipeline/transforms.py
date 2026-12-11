"""Transformations, derived indicators, and broadcast joins with DORA referentials."""

from pyspark.sql import functions as F


def enrich_raw_logs(logs, run_id, processed_ts):
    """Parse timestamps, compute operational flags, and attach execution lineage."""
    return (
        logs
        .withColumn("event_timestamp", F.to_timestamp("event_ts"))
        .withColumn("is_error", F.col("severity") == F.lit("ERROR"))
        .withColumn("is_warning", F.col("severity") == F.lit("WARN"))
        .withColumn("is_http_5xx", (F.col("status_code") >= 500) & (F.col("status_code") < 600))
        .withColumn("is_http_4xx", (F.col("status_code") >= 400) & (F.col("status_code") < 500))
        .withColumn("total_bytes", F.col("bytes_in") + F.col("bytes_out"))
        .withColumn(
            "latency_bucket",
            F.when(F.col("response_time_ms") < 250, F.lit("fast"))
            .when(F.col("response_time_ms") < 500, F.lit("normal"))
            .when(F.col("response_time_ms") < 1000, F.lit("slow"))
            .otherwise(F.lit("critical")),
        )
        .withColumn("ingestion_run_id", F.lit(run_id))
        .withColumn("processed_ts", F.lit(processed_ts))
    )


def join_referentials(logs, refs):
    """Enrich logs via broadcast left joins with all six reference tables."""
    apps_df = refs["applications"].select(
        "app_id",
        "app_name",
        F.col("team_id").alias("ref_team_id"),
        "criticality",
        "runtime",
        "tier",
        "primary_region",
    )
    teams_df = refs["teams"].select(
        "team_id",
        "team_name",
        "domain",
        "location",
    )
    budgets_df = refs["team_budgets"].select(
        "team_id",
        "budget_year",
        "currency",
        "annual_budget",
        "cloud_budget",
        "run_budget",
        "compliance_budget",
        "run_budget_ratio",
        "budget_domain",
    )
    services_df = refs["services"].select(
        "service_name",
        "app_id",
        F.col("endpoint").alias("ref_endpoint"),
        "audience",
        F.col("criticality").alias("service_criticality"),
    )
    sla_df = refs["sla_contracts"].select(
        "app_id",
        "sla_ms",
        "availability_target",
        "rto_minutes",
        "rpo_minutes",
    )
    deployments_df = refs["deployments"].select(
        "deployment_id",
        F.col("app_id").alias("dep_app_id"),
        F.col("build_version").alias("ref_build_version"),
        "deployed_at",
        "strategy",
    )

    joined = (
        logs
        .join(F.broadcast(apps_df), on="app_id", how="left")
        .join(F.broadcast(teams_df), on="team_id", how="left")
        .join(F.broadcast(budgets_df), on="team_id", how="left")
        .join(F.broadcast(services_df), on=["app_id", "service_name"], how="left")
        .join(F.broadcast(sla_df), on="app_id", how="left")
        .join(F.broadcast(deployments_df), on="deployment_id", how="left")
    )

    return (
        joined
        .withColumn("computed_sla_breach", F.col("response_time_ms") > F.col("sla_ms"))
        .withColumn(
            "sla_breach_mismatch",
            F.col("is_sla_breach").isNotNull()
            & F.col("computed_sla_breach").isNotNull()
            & (F.col("is_sla_breach") != F.col("computed_sla_breach")),
        )
        .withColumn(
            "team_ref_mismatch",
            F.col("ref_team_id").isNotNull() & (F.col("team_id") != F.col("ref_team_id")),
        )
    )
