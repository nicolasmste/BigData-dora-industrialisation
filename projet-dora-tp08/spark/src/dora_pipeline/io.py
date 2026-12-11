"""HDFS input/output helpers for the DORA Spark pipeline."""

from pyspark.sql import functions as F

from dora_pipeline.schemas import (
    APPLICATION_LOGS_SCHEMA,
    APPLICATIONS_SCHEMA,
    DEPLOYMENTS_SCHEMA,
    SERVICES_SCHEMA,
    SLA_CONTRACTS_SCHEMA,
    TEAM_BUDGETS_SCHEMA,
    TEAMS_SCHEMA,
)


def read_application_logs(spark, base_path, process_date=None, year_month=None):
    """Read raw partitioned application logs with explicit schema and optional date pruning."""
    raw_root = f"{base_path}/raw/application_logs"
    if process_date:
        year, month, day = process_date.split("-")
        input_path = f"{raw_root}/year={year}/month={month}/day={day}"
    elif year_month:
        year, month = year_month.split("-")
        input_path = f"{raw_root}/year={year}/month={month}"
    else:
        input_path = raw_root

    return (
        spark.read
        .option("header", True)
        .option("basePath", raw_root)
        .option("mode", "PERMISSIVE")
        .schema(APPLICATION_LOGS_SCHEMA)
        .csv(input_path)
        .withColumn("source_file", F.input_file_name())
    )


def read_referentials(spark, base_path):
    """Load all six DORA reference CSV datasets using explicit schemas."""
    ref_root = f"{base_path}/reference"
    specs = {
        "applications": (f"{ref_root}/applications/applications.csv", APPLICATIONS_SCHEMA),
        "teams": (f"{ref_root}/teams/teams.csv", TEAMS_SCHEMA),
        "team_budgets": (f"{ref_root}/team_budgets/team_budgets.csv", TEAM_BUDGETS_SCHEMA),
        "services": (f"{ref_root}/services/services.csv", SERVICES_SCHEMA),
        "sla_contracts": (f"{ref_root}/sla_contracts/sla_contracts.csv", SLA_CONTRACTS_SCHEMA),
        "deployments": (f"{ref_root}/deployments/deployments.csv", DEPLOYMENTS_SCHEMA),
    }
    return {
        name: (
            spark.read
            .option("header", True)
            .schema(schema)
            .csv(path)
        )
        for name, (path, schema) in specs.items()
    }


def resolve_partition_overwrite_mode(scope):
    """Return 'static' for full backfills so stale partitions are purged, and 'dynamic' for scoped runs."""
    return "static" if scope == "ALL" else "dynamic"


def write_dataset(
    df,
    path,
    output_format="parquet",
    partition_columns=None,
    repartition_columns=None,
    sort_columns=None,
    num_files=None,
):
    """Write a DataFrame to HDFS in Parquet or ORC with controlled file counts and sorting."""
    prepared = df
    if repartition_columns:
        prepared = prepared.repartition(*repartition_columns)
    elif num_files is not None:
        prepared = prepared.coalesce(num_files)

    if sort_columns:
        prepared = prepared.sortWithinPartitions(*sort_columns)

    writer = prepared.write.mode("overwrite")
    if partition_columns:
        writer = writer.partitionBy(*partition_columns)

    if output_format == "orc":
        writer.orc(path)
    else:
        writer.parquet(path)
