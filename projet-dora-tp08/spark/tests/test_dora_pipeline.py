"""Unit tests for DORA Spark transformations, data quality rules, dynamic overwrite, and incident detection."""

import tempfile
import unittest

from pyspark.sql import SparkSession

from dora_pipeline.io import resolve_partition_overwrite_mode, write_dataset
from dora_pipeline.metrics import build_daily_app_metrics, build_daily_incidents
from dora_pipeline.quality import split_valid_and_rejected
from dora_pipeline.schemas import (
    APPLICATION_LOGS_SCHEMA,
    APPLICATIONS_SCHEMA,
    DEPLOYMENTS_SCHEMA,
    SERVICES_SCHEMA,
    SLA_CONTRACTS_SCHEMA,
    TEAM_BUDGETS_SCHEMA,
    TEAMS_SCHEMA,
)
from dora_pipeline.transforms import enrich_raw_logs, join_referentials


class DoraPipelineTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.spark = (
            SparkSession.builder
            .master("local[2]")
            # Le cluster du cours impose deployMode=cluster dans spark-defaults.conf,
            # incompatible avec local[2] : on force le mode client pour les tests.
            .config("spark.submit.deployMode", "client")
            .appName("tp08-dora-unit-tests")
            .config("spark.sql.sources.partitionOverwriteMode", "dynamic")
            .getOrCreate()
        )
        cls.spark.sparkContext.setLogLevel("ERROR")

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()

    def _build_refs(self):
        return {
            "applications": self.spark.createDataFrame(
                [("payment-api", "Payment API", "team_payments", "critical", "java", "tier_1", "eu-central-1")],
                schema=APPLICATIONS_SCHEMA,
            ),
            "teams": self.spark.createDataFrame(
                [("team_payments", "Payments", "finance", "Paris")],
                schema=TEAMS_SCHEMA,
            ),
            "team_budgets": self.spark.createDataFrame(
                [("team_payments", 2026, "EUR", 1250000, 380000, 420000, 180000, 0.336, "finance")],
                schema=TEAM_BUDGETS_SCHEMA,
            ),
            "services": self.spark.createDataFrame(
                [("checkout", "payment-api", "/checkout", "customer", "critical")],
                schema=SERVICES_SCHEMA,
            ),
            "sla_contracts": self.spark.createDataFrame(
                [("payment-api", 250, 99.5, 60, 15)],
                schema=SLA_CONTRACTS_SCHEMA,
            ),
            "deployments": self.spark.createDataFrame(
                [("dep-payment-api-001", "payment-api", "v1.0.1", "2026-01-05T09:00:00", "blue_green")],
                schema=DEPLOYMENTS_SCHEMA,
            ),
        }

    def _make_log_row(self, event_id, event_date="2026-01-15", severity="INFO", status_code=200, latency=120, app_id="payment-api"):
        return (
            event_id, f"{event_date}T10:00:00", event_date, 10, app_id, "team_payments",
            "checkout", "prod", "eu-central-1", "/checkout", "http_request", severity, status_code, latency,
            500, 1000, f"req-{event_id}", "trace-1", "sess-1", "customer", "web", "postgres",
            "dep-payment-api-001", "v1.0.1", "host-001", "pod-1", 0, "HTTP_500" if status_code >= 500 else "",
            latency > 250, "msg",
        )

    def test_quality_never_drops_null_severity_or_invalid_rows(self):
        rows = [
            self._make_log_row("evt-valid", severity="INFO", status_code=200, latency=120),
            self._make_log_row("evt-null-sev", severity=None, status_code=200, latency=120),
            self._make_log_row("evt-neg-lat", severity="INFO", status_code=200, latency=-5),
            self._make_log_row("evt-unknown-app", severity="INFO", status_code=200, latency=120, app_id="ghost-app"),
        ]
        raw_df = self.spark.createDataFrame(rows, schema=APPLICATION_LOGS_SCHEMA)
        refs = self._build_refs()

        enriched = enrich_raw_logs(raw_df, run_id="test-run", processed_ts="2026-01-15T12:00:00Z")
        joined = join_referentials(enriched, refs)
        valid, rejected = split_valid_and_rejected(joined)

        raw_count = raw_df.count()
        valid_count = valid.count()
        rejected_count = rejected.count()

        self.assertEqual(raw_count, 4)
        self.assertEqual(valid_count, 1)
        self.assertEqual(rejected_count, 3)
        self.assertEqual(valid_count + rejected_count, raw_count)

        reasons = {r["event_id"]: r["rejection_reason"] for r in rejected.collect()}
        self.assertEqual(reasons["evt-null-sev"], "invalid_severity")
        self.assertEqual(reasons["evt-neg-lat"], "invalid_response_time_ms")
        self.assertEqual(reasons["evt-unknown-app"], "unknown_app_id")

    def test_statistical_incident_detection_flags_only_spike_day(self):
        rows = []
        # 5 baseline days with 10% error rate (1 error out of 10 events)
        for day_num in range(1, 6):
            d = f"2026-01-0{day_num}"
            for idx in range(9):
                rows.append(self._make_log_row(f"d{day_num}-ok-{idx}", event_date=d, severity="INFO", status_code=200, latency=100))
            rows.append(self._make_log_row(f"d{day_num}-err", event_date=d, severity="ERROR", status_code=500, latency=150))

        # Day 6 spike: 80% error rate (8 errors out of 10 events)
        for idx in range(2):
            rows.append(self._make_log_row(f"d6-ok-{idx}", event_date="2026-01-06", severity="INFO", status_code=200, latency=100))
        for idx in range(8):
            rows.append(self._make_log_row(f"d6-err-{idx}", event_date="2026-01-06", severity="ERROR", status_code=500, latency=600))

        raw_df = self.spark.createDataFrame(rows, schema=APPLICATION_LOGS_SCHEMA)
        refs = self._build_refs()
        enriched = enrich_raw_logs(raw_df, run_id="test-run", processed_ts="2026-01-06T12:00:00Z")
        joined = join_referentials(enriched, refs)
        valid, _ = split_valid_and_rejected(joined)

        app_metrics = build_daily_app_metrics(valid)
        incidents = build_daily_incidents(valid, app_metrics, "/user/hadoop/datalake", z_threshold=2.0)

        inc_rows = incidents.collect()
        self.assertEqual(len(inc_rows), 1)
        self.assertEqual(inc_rows[0]["incident_id"], "INC-20260106-payment-api")
        self.assertEqual(inc_rows[0]["incident_severity"], "SEV1")
        self.assertEqual(inc_rows[0]["trigger_reason"], "STATISTICAL_ERROR_SPIKE")

    def test_dynamic_partition_overwrite_preserves_other_dates(self):
        refs = self._build_refs()
        day1_df = self.spark.createDataFrame(
            [self._make_log_row("d1-1", event_date="2026-01-01")],
            schema=APPLICATION_LOGS_SCHEMA,
        )
        day2_df = self.spark.createDataFrame(
            [self._make_log_row("d2-1", event_date="2026-01-02")],
            schema=APPLICATION_LOGS_SCHEMA,
        )

        with tempfile.TemporaryDirectory() as tmpdir:
            out_path = f"{tmpdir}/enriched_events_parquet"
            v1, _ = split_valid_and_rejected(join_referentials(enrich_raw_logs(day1_df, "r1", "t1"), refs))
            write_dataset(v1, out_path, output_format="parquet", partition_columns=["event_date"], repartition_columns=["event_date"], sort_columns=["app_id", "event_ts"])

            v2, _ = split_valid_and_rejected(join_referentials(enrich_raw_logs(day2_df, "r2", "t2"), refs))
            write_dataset(v2, out_path, output_format="parquet", partition_columns=["event_date"], repartition_columns=["event_date"], sort_columns=["app_id", "event_ts"])

            read_back = self.spark.read.parquet(out_path)
            dates = sorted([str(r["event_date"]) for r in read_back.select("event_date").distinct().collect()])
            self.assertEqual(dates, ["2026-01-01", "2026-01-02"])

    def test_full_scope_static_overwrite_removes_stale_incident_partitions(self):
        self.assertEqual(resolve_partition_overwrite_mode("ALL"), "static")
        self.assertEqual(resolve_partition_overwrite_mode("2026-01-02"), "dynamic")
        self.assertEqual(resolve_partition_overwrite_mode("2026-01"), "dynamic")

        refs = self._build_refs()
        day1_df = self.spark.createDataFrame(
            [self._make_log_row("d1-1", event_date="2026-01-01")],
            schema=APPLICATION_LOGS_SCHEMA,
        )
        day2_df = self.spark.createDataFrame(
            [self._make_log_row("d2-1", event_date="2026-01-02")],
            schema=APPLICATION_LOGS_SCHEMA,
        )

        with tempfile.TemporaryDirectory() as tmpdir:
            out_path = f"{tmpdir}/daily_incidents_parquet"
            try:
                self.spark.conf.set("spark.sql.sources.partitionOverwriteMode", resolve_partition_overwrite_mode("2026-01-01"))
                v1, _ = split_valid_and_rejected(join_referentials(enrich_raw_logs(day1_df, "r1", "t1"), refs))
                write_dataset(v1, out_path, output_format="parquet", partition_columns=["event_date"], repartition_columns=["event_date"])

                self.spark.conf.set("spark.sql.sources.partitionOverwriteMode", resolve_partition_overwrite_mode("ALL"))
                v2, _ = split_valid_and_rejected(join_referentials(enrich_raw_logs(day2_df, "r2", "t2"), refs))
                write_dataset(v2, out_path, output_format="parquet", partition_columns=["event_date"], repartition_columns=["event_date"])

                read_back = self.spark.read.parquet(out_path)
                dates = sorted([str(r["event_date"]) for r in read_back.select("event_date").distinct().collect()])
                self.assertEqual(dates, ["2026-01-02"])
            finally:
                self.spark.conf.set("spark.sql.sources.partitionOverwriteMode", "dynamic")


if __name__ == "__main__":
    unittest.main()
