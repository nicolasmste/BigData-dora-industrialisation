"""Explicit Spark schemas for DORA raw logs and reference datasets."""

from pyspark.sql.types import (
    BooleanType,
    DoubleType,
    IntegerType,
    LongType,
    StringType,
    StructField,
    StructType,
)

APPLICATION_LOGS_SCHEMA = StructType([
    StructField("event_id", StringType(), True),
    StructField("event_ts", StringType(), True),
    StructField("event_date", StringType(), True),
    StructField("event_hour", IntegerType(), True),
    StructField("app_id", StringType(), True),
    StructField("team_id", StringType(), True),
    StructField("service_name", StringType(), True),
    StructField("environment", StringType(), True),
    StructField("region", StringType(), True),
    StructField("endpoint", StringType(), True),
    StructField("event_type", StringType(), True),
    StructField("severity", StringType(), True),
    StructField("status_code", IntegerType(), True),
    StructField("response_time_ms", IntegerType(), True),
    StructField("bytes_in", LongType(), True),
    StructField("bytes_out", LongType(), True),
    StructField("request_id", StringType(), True),
    StructField("trace_id", StringType(), True),
    StructField("session_id", StringType(), True),
    StructField("user_type", StringType(), True),
    StructField("channel", StringType(), True),
    StructField("dependency", StringType(), True),
    StructField("deployment_id", StringType(), True),
    StructField("build_version", StringType(), True),
    StructField("host", StringType(), True),
    StructField("pod_name", StringType(), True),
    StructField("retry_count", IntegerType(), True),
    StructField("error_code", StringType(), True),
    StructField("is_sla_breach", BooleanType(), True),
    StructField("message", StringType(), True),
])

APPLICATIONS_SCHEMA = StructType([
    StructField("app_id", StringType(), True),
    StructField("app_name", StringType(), True),
    StructField("team_id", StringType(), True),
    StructField("criticality", StringType(), True),
    StructField("runtime", StringType(), True),
    StructField("tier", StringType(), True),
    StructField("primary_region", StringType(), True),
])

TEAMS_SCHEMA = StructType([
    StructField("team_id", StringType(), True),
    StructField("team_name", StringType(), True),
    StructField("domain", StringType(), True),
    StructField("location", StringType(), True),
])

TEAM_BUDGETS_SCHEMA = StructType([
    StructField("team_id", StringType(), True),
    StructField("budget_year", IntegerType(), True),
    StructField("currency", StringType(), True),
    StructField("annual_budget", LongType(), True),
    StructField("cloud_budget", LongType(), True),
    StructField("run_budget", LongType(), True),
    StructField("compliance_budget", LongType(), True),
    StructField("run_budget_ratio", DoubleType(), True),
    StructField("budget_domain", StringType(), True),
])

SERVICES_SCHEMA = StructType([
    StructField("service_name", StringType(), True),
    StructField("app_id", StringType(), True),
    StructField("endpoint", StringType(), True),
    StructField("audience", StringType(), True),
    StructField("criticality", StringType(), True),
])

SLA_CONTRACTS_SCHEMA = StructType([
    StructField("app_id", StringType(), True),
    StructField("sla_ms", IntegerType(), True),
    StructField("availability_target", DoubleType(), True),
    StructField("rto_minutes", IntegerType(), True),
    StructField("rpo_minutes", IntegerType(), True),
])

DEPLOYMENTS_SCHEMA = StructType([
    StructField("deployment_id", StringType(), True),
    StructField("app_id", StringType(), True),
    StructField("build_version", StringType(), True),
    StructField("deployed_at", StringType(), True),
    StructField("strategy", StringType(), True),
])
