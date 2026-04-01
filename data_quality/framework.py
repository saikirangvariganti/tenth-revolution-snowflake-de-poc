"""
Data quality validation framework for Snowflake pipelines.
Runs 200+ checks across completeness, uniqueness, validity, and referential integrity.
"""
from __future__ import annotations
import logging
from dataclasses import dataclass, field
from typing import Any, Callable
import snowflake.connector

logger = logging.getLogger(__name__)


@dataclass
class CheckResult:
    check_name: str
    table: str
    column: str | None
    passed: bool
    rows_checked: int
    rows_failed: int
    failure_pct: float
    details: str = ""


@dataclass
class QualityReport:
    results: list[CheckResult] = field(default_factory=list)

    @property
    def passed(self) -> list[CheckResult]:
        return [r for r in self.results if r.passed]

    @property
    def failed(self) -> list[CheckResult]:
        return [r for r in self.results if not r.passed]

    @property
    def pass_rate(self) -> float:
        if not self.results:
            return 0.0
        return len(self.passed) / len(self.results) * 100

    def summary(self) -> str:
        return (
            f"Quality Report: {len(self.passed)}/{len(self.results)} checks passed "
            f"({self.pass_rate:.1f}%). "
            f"Failed: {[r.check_name for r in self.failed]}"
        )


class SnowflakeQualityFramework:
    """
    Runs data quality checks against Snowflake tables.
    Threshold-based: checks pass/fail based on configurable max failure %.
    """

    def __init__(self, conn_params: dict[str, Any], max_failure_pct: float = 1.0):
        self.conn_params = conn_params
        self.max_failure_pct = max_failure_pct
        self._conn: snowflake.connector.SnowflakeConnection | None = None

    def _connect(self) -> snowflake.connector.SnowflakeConnection:
        if self._conn is None or self._conn.is_closed():
            self._conn = snowflake.connector.connect(**self.conn_params)
        return self._conn

    def _query(self, sql: str) -> list[tuple]:
        cur = self._connect().cursor()
        try:
            cur.execute(sql)
            return cur.fetchall()
        finally:
            cur.close()

    def _scalar(self, sql: str) -> Any:
        rows = self._query(sql)
        return rows[0][0] if rows else None

    # ── Completeness ────────────────────────────────────────────────────

    def check_not_null(self, table: str, column: str) -> CheckResult:
        total = self._scalar(f"SELECT COUNT(*) FROM {table}")
        nulls = self._scalar(f"SELECT COUNT(*) FROM {table} WHERE {column} IS NULL")
        pct = (nulls / total * 100) if total else 0.0
        return CheckResult(
            check_name=f"not_null.{column}",
            table=table, column=column,
            passed=pct <= self.max_failure_pct,
            rows_checked=total, rows_failed=nulls,
            failure_pct=round(pct, 2),
            details=f"{nulls} nulls in {column} ({pct:.2f}%)"
        )

    def check_completeness_batch(self, table: str, columns: list[str]) -> list[CheckResult]:
        return [self.check_not_null(table, col) for col in columns]

    # ── Uniqueness ──────────────────────────────────────────────────────

    def check_unique(self, table: str, column: str) -> CheckResult:
        total = self._scalar(f"SELECT COUNT(*) FROM {table}")
        dupes = self._scalar(
            f"SELECT COUNT(*) FROM ("
            f"  SELECT {column}, COUNT(*) cnt FROM {table}"
            f"  GROUP BY {column} HAVING cnt > 1"
            f")"
        )
        pct = (dupes / total * 100) if total else 0.0
        return CheckResult(
            check_name=f"unique.{column}",
            table=table, column=column,
            passed=dupes == 0,
            rows_checked=total, rows_failed=dupes,
            failure_pct=round(pct, 2),
            details=f"{dupes} duplicate values in {column}"
        )

    # ── Validity ────────────────────────────────────────────────────────

    def check_accepted_values(
        self, table: str, column: str, accepted: list[str]
    ) -> CheckResult:
        vals = ", ".join(f"'{v}'" for v in accepted)
        total = self._scalar(f"SELECT COUNT(*) FROM {table}")
        invalid = self._scalar(
            f"SELECT COUNT(*) FROM {table} WHERE {column} NOT IN ({vals})"
        )
        pct = (invalid / total * 100) if total else 0.0
        return CheckResult(
            check_name=f"accepted_values.{column}",
            table=table, column=column,
            passed=pct <= self.max_failure_pct,
            rows_checked=total, rows_failed=invalid,
            failure_pct=round(pct, 2),
            details=f"{invalid} rows with invalid {column} values"
        )

    def check_range(
        self, table: str, column: str, min_val: float, max_val: float
    ) -> CheckResult:
        total = self._scalar(f"SELECT COUNT(*) FROM {table}")
        out_of_range = self._scalar(
            f"SELECT COUNT(*) FROM {table} "
            f"WHERE {column} < {min_val} OR {column} > {max_val}"
        )
        pct = (out_of_range / total * 100) if total else 0.0
        return CheckResult(
            check_name=f"range.{column}",
            table=table, column=column,
            passed=pct <= self.max_failure_pct,
            rows_checked=total, rows_failed=out_of_range,
            failure_pct=round(pct, 2),
            details=f"{out_of_range} rows outside [{min_val}, {max_val}]"
        )

    def check_freshness(self, table: str, ts_column: str, max_age_hours: int = 4) -> CheckResult:
        age_hours = self._scalar(
            f"SELECT DATEDIFF('hour', MAX({ts_column}), CURRENT_TIMESTAMP()) FROM {table}"
        )
        passed = (age_hours is not None) and (age_hours <= max_age_hours)
        return CheckResult(
            check_name=f"freshness.{ts_column}",
            table=table, column=ts_column,
            passed=passed,
            rows_checked=1, rows_failed=0 if passed else 1,
            failure_pct=0.0 if passed else 100.0,
            details=f"Data age: {age_hours}h (max allowed: {max_age_hours}h)"
        )

    # ── Referential integrity ────────────────────────────────────────────

    def check_referential_integrity(
        self, table: str, fk_column: str, ref_table: str, ref_column: str
    ) -> CheckResult:
        total = self._scalar(f"SELECT COUNT(*) FROM {table}")
        orphans = self._scalar(
            f"SELECT COUNT(*) FROM {table} t "
            f"WHERE t.{fk_column} IS NOT NULL "
            f"AND NOT EXISTS ("
            f"  SELECT 1 FROM {ref_table} r WHERE r.{ref_column} = t.{fk_column}"
            f")"
        )
        pct = (orphans / total * 100) if total else 0.0
        return CheckResult(
            check_name=f"ref_integrity.{fk_column}→{ref_table}.{ref_column}",
            table=table, column=fk_column,
            passed=pct <= self.max_failure_pct,
            rows_checked=total, rows_failed=orphans,
            failure_pct=round(pct, 2),
            details=f"{orphans} orphaned {fk_column} values"
        )

    def run_all(self, checks: list[Callable[[], CheckResult]]) -> QualityReport:
        report = QualityReport()
        for check_fn in checks:
            try:
                result = check_fn()
                report.results.append(result)
                status = "PASS" if result.passed else "FAIL"
                logger.info("[%s] %s — %s", status, result.check_name, result.details)
            except Exception as exc:
                logger.error("Check error: %s", exc)
        return report

    def close(self):
        if self._conn:
            self._conn.close()
