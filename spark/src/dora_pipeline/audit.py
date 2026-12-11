"""Execution audit trail and quality check summaries for DORA compliance."""

from pyspark.sql import Row
from pyspark.sql.types import (
    IntegerType,
    LongType,
    StringType,
    StructField,
    StructType,
    DoubleType,
)

EXECUTION_SUMMARY_SCHEMA = StructType([
    StructField("run_id", StringType(), False),
    StructField("spark_app_id", StringType(), True),
    StructField("started_at", StringType(), False),
    StructField("finished_at", StringType(), False),
    StructField("duration_seconds", DoubleType(), False),
    StructField("base_path", StringType(), False),
    StructField("scope", StringType(), False),
    StructField("output_format", StringType(), False),
    StructField("raw_count", LongType(), False),
    StructField("valid_count", LongType(), False),
    StructField("rejected_count", LongType(), False),
    StructField("sla_mismatch_count", LongType(), False),
    StructField("incidents_detected_count", LongType(), False),
    StructField("critical_events_indexed_count", LongType(), False),
    StructField("status", StringType(), False),
])

QUALITY_CHECK_SCHEMA = StructType([
    StructField("run_id", StringType(), False),
    StructField("check_ts", StringType(), False),
    StructField("check_name", StringType(), False),
    StructField("observed_value", LongType(), False),
    StructField("threshold", IntegerType(), False),
    StructField("status", StringType(), False),
    StructField("details", StringType(), False),
])


def build_execution_summary_df(spark, summary_dict):
    """Create a 1-row DataFrame documenting a pipeline run for HDFS audit zone."""
    row = Row(**summary_dict)
    return spark.createDataFrame([row], schema=EXECUTION_SUMMARY_SCHEMA)


def build_quality_checks_df(spark, run_id, check_ts, raw_count, valid_count, rejected_count, sla_mismatch_count, incidents_count):
    """Create structured quality control records for audit traceability."""
    checks = [
        Row(
            run_id=run_id,
            check_ts=check_ts,
            check_name="raw_non_empty",
            observed_value=int(raw_count),
            threshold=1,
            status="PASS" if raw_count > 0 else "FAIL",
            details="Verify raw application logs input contains records",
        ),
        Row(
            run_id=run_id,
            check_ts=check_ts,
            check_name="row_conservation_raw_eq_valid_plus_rejected",
            observed_value=int(valid_count + rejected_count - raw_count),
            threshold=0,
            status="PASS" if (valid_count + rejected_count) == raw_count else "FAIL",
            details=f"raw={raw_count}, valid={valid_count}, rejected={rejected_count}",
        ),
        Row(
            run_id=run_id,
            check_ts=check_ts,
            check_name="rejected_rows_count",
            observed_value=int(rejected_count),
            threshold=0,
            status="PASS" if rejected_count == 0 else "WARN",
            details="Malformed or unmapped records routed to audit/spark/rejected_logs",
        ),
        Row(
            run_id=run_id,
            check_ts=check_ts,
            check_name="sla_breach_formula_consistency",
            observed_value=int(sla_mismatch_count),
            threshold=0,
            status="PASS" if sla_mismatch_count == 0 else "WARN",
            details="Compare raw is_sla_breach flag against response_time_ms > sla_contracts.sla_ms",
        ),
        Row(
            run_id=run_id,
            check_ts=check_ts,
            check_name="incidents_detected",
            observed_value=int(incidents_count),
            threshold=0,
            status="INFO",
            details="Daily app episodes breaching availability target or error/SLA thresholds",
        ),
    ]
    return spark.createDataFrame(checks, schema=QUALITY_CHECK_SCHEMA)
