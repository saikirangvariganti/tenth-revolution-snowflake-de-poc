"""
Unit tests for SnowflakeQualityFramework.
Uses mock Snowflake connection — no live credentials required.
"""
import pytest
from unittest.mock import MagicMock, patch, call
from data_quality.framework import SnowflakeQualityFramework, CheckResult, QualityReport


@pytest.fixture
def mock_conn():
    conn = MagicMock()
    cursor = MagicMock()
    conn.cursor.return_value = cursor
    conn.is_closed.return_value = False
    return conn, cursor


@pytest.fixture
def framework(mock_conn):
    conn, cursor = mock_conn
    with patch("snowflake.connector.connect", return_value=conn):
        fw = SnowflakeQualityFramework(
            conn_params={"account": "test", "user": "test", "password": "test"},
            max_failure_pct=1.0
        )
        fw._conn = conn
        return fw, cursor


class TestNotNull:
    def test_passes_when_no_nulls(self, framework):
        fw, cursor = framework
        cursor.fetchall.side_effect = [[(1000,)], [(0,)]]
        result = fw.check_not_null("mart.fact_orders", "order_id")
        assert result.passed is True
        assert result.rows_failed == 0
        assert result.failure_pct == 0.0

    def test_fails_when_nulls_exceed_threshold(self, framework):
        fw, cursor = framework
        cursor.fetchall.side_effect = [[(1000,)], [(50,)]]  # 5% nulls
        result = fw.check_not_null("mart.fact_orders", "order_id")
        assert result.passed is False
        assert result.rows_failed == 50
        assert result.failure_pct == 5.0

    def test_passes_within_threshold(self, framework):
        fw, cursor = framework
        cursor.fetchall.side_effect = [[(1000,)], [(9,)]]  # 0.9% — under 1%
        result = fw.check_not_null("mart.fact_orders", "customer_key")
        assert result.passed is True


class TestUnique:
    def test_passes_when_unique(self, framework):
        fw, cursor = framework
        cursor.fetchall.side_effect = [[(5000,)], [(0,)]]
        result = fw.check_unique("mart.dim_customers", "customer_id")
        assert result.passed is True
        assert result.rows_failed == 0

    def test_fails_when_duplicates_exist(self, framework):
        fw, cursor = framework
        cursor.fetchall.side_effect = [[(5000,)], [(3,)]]
        result = fw.check_unique("mart.dim_customers", "customer_id")
        assert result.passed is False
        assert result.rows_failed == 3


class TestAcceptedValues:
    def test_passes_for_valid_statuses(self, framework):
        fw, cursor = framework
        cursor.fetchall.side_effect = [[(2000,)], [(0,)]]
        result = fw.check_accepted_values(
            "mart.fact_orders", "status",
            ["PENDING", "SHIPPED", "DELIVERED", "CANCELLED"]
        )
        assert result.passed is True

    def test_fails_for_invalid_values(self, framework):
        fw, cursor = framework
        cursor.fetchall.side_effect = [[(2000,)], [(25,)]]
        result = fw.check_accepted_values(
            "mart.fact_orders", "status",
            ["PENDING", "SHIPPED", "DELIVERED", "CANCELLED"]
        )
        assert result.passed is False


class TestFreshness:
    def test_passes_when_fresh(self, framework):
        fw, cursor = framework
        cursor.fetchall.side_effect = [[(2,)]]  # 2 hours old
        result = fw.check_freshness("mart.fact_orders", "ingested_at", max_age_hours=4)
        assert result.passed is True

    def test_fails_when_stale(self, framework):
        fw, cursor = framework
        cursor.fetchall.side_effect = [[(10,)]]  # 10 hours old
        result = fw.check_freshness("mart.fact_orders", "ingested_at", max_age_hours=4)
        assert result.passed is False


class TestQualityReport:
    def test_pass_rate_calculation(self):
        results = [
            CheckResult("check1", "t", "c", True,  100, 0,   0.0),
            CheckResult("check2", "t", "c", True,  100, 0,   0.0),
            CheckResult("check3", "t", "c", False, 100, 10, 10.0),
            CheckResult("check4", "t", "c", True,  100, 0,   0.0),
        ]
        report = QualityReport(results=results)
        assert report.pass_rate == 75.0
        assert len(report.passed) == 3
        assert len(report.failed) == 1

    def test_empty_report(self):
        report = QualityReport()
        assert report.pass_rate == 0.0
        assert report.passed == []
        assert report.failed == []

    def test_run_all_aggregates_results(self, framework):
        fw, cursor = framework
        cursor.fetchall.side_effect = [
            [(1000,)], [(0,)],   # check 1: not null
            [(1000,)], [(0,)],   # check 2: unique
        ]
        checks = [
            lambda: fw.check_not_null("mart.fact_orders", "order_id"),
            lambda: fw.check_unique("mart.dim_customers", "customer_id"),
        ]
        report = fw.run_all(checks)
        assert len(report.results) == 2
        assert report.pass_rate == 100.0
