"""Data quality validation and rejection routing for DORA logs."""

from pyspark.sql import functions as F

VALID_SEVERITIES = ["INFO", "WARN", "ERROR"]


def split_valid_and_rejected(joined_logs):
    """Split enriched logs into valid records and rejected records with explicit reasons.

    Uses F.coalesce(..., False) so any NULL column never evaluates the filter
    predicate to UNKNOWN/NULL and silently drops rows between valid and rejected.
    """
    raw_valid_condition = (
        F.col("event_id").isNotNull()
        & (F.length(F.trim(F.col("event_id"))) > 0)
        & F.col("event_timestamp").isNotNull()
        & F.col("event_date").isNotNull()
        & F.col("app_id").isNotNull()
        & F.col("team_id").isNotNull()
        & F.col("request_id").isNotNull()
        & F.col("severity").isNotNull()
        & F.col("severity").isin(VALID_SEVERITIES)
        & F.col("status_code").isNotNull()
        & F.col("status_code").between(100, 599)
        & F.col("response_time_ms").isNotNull()
        & (F.col("response_time_ms") >= 0)
        & F.col("bytes_in").isNotNull()
        & (F.col("bytes_in") >= 0)
        & F.col("bytes_out").isNotNull()
        & (F.col("bytes_out") >= 0)
        & F.col("retry_count").isNotNull()
        & (F.col("retry_count") >= 0)
        & F.col("app_name").isNotNull()
        & F.col("team_name").isNotNull()
        & F.col("sla_ms").isNotNull()
        & F.col("audience").isNotNull()
        & F.col("strategy").isNotNull()
        & (~F.coalesce(F.col("team_ref_mismatch"), F.lit(False)))
    )

    is_valid = F.coalesce(raw_valid_condition, F.lit(False))

    rejection_reason = (
        F.when(F.col("event_id").isNull() | (F.length(F.trim(F.col("event_id"))) == 0), F.lit("missing_event_id"))
        .when(F.col("event_timestamp").isNull() | F.col("event_date").isNull(), F.lit("invalid_event_timestamp"))
        .when(F.col("app_id").isNull(), F.lit("missing_app_id"))
        .when(F.col("team_id").isNull(), F.lit("missing_team_id"))
        .when(F.col("request_id").isNull(), F.lit("missing_request_id"))
        .when(F.col("severity").isNull() | (~F.col("severity").isin(VALID_SEVERITIES)), F.lit("invalid_severity"))
        .when(F.col("status_code").isNull() | (~F.col("status_code").between(100, 599)), F.lit("invalid_status_code"))
        .when(F.col("response_time_ms").isNull() | (F.col("response_time_ms") < 0), F.lit("invalid_response_time_ms"))
        .when(
            F.col("bytes_in").isNull() | (F.col("bytes_in") < 0) | F.col("bytes_out").isNull() | (F.col("bytes_out") < 0),
            F.lit("invalid_bytes"),
        )
        .when(F.col("retry_count").isNull() | (F.col("retry_count") < 0), F.lit("invalid_retry_count"))
        .when(F.col("app_name").isNull(), F.lit("unknown_app_id"))
        .when(F.col("team_name").isNull(), F.lit("unknown_team_id"))
        .when(F.col("sla_ms").isNull(), F.lit("missing_sla_contract"))
        .when(F.col("audience").isNull(), F.lit("unknown_service"))
        .when(F.col("strategy").isNull(), F.lit("unknown_deployment"))
        .when(F.coalesce(F.col("team_ref_mismatch"), F.lit(False)), F.lit("team_app_mismatch"))
        .otherwise(F.lit("unknown_quality_error"))
    )

    valid_logs = joined_logs.filter(is_valid)
    rejected_logs = (
        joined_logs
        .filter(~is_valid)
        .withColumn("rejection_reason", rejection_reason)
    )

    return valid_logs, rejected_logs
