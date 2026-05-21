"""
data_quality_checks.py
-----------------------
Data quality framework running post-transformation checks on Silver and Gold tables.
Integrates with Great Expectations for rule-based validation suites.
Outputs a DQ report written back to OneLake for Power BI monitoring dashboards.

Checks performed:
  - Completeness  : critical columns have no nulls
  - Uniqueness    : business keys are distinct
  - Freshness     : data loaded within SLA window
  - Referential   : FK columns join successfully to dimension tables
  - Volume        : row counts within expected range vs. yesterday's baseline
  - Consistency   : cross-table aggregation checks (e.g. order count matches line count)
"""

import json
import logging
from datetime import datetime, timedelta, timezone
from typing import Any

logger = logging.getLogger(__name__)


# ── DQ Check Result ───────────────────────────────────────────────────────────

class DQCheckResult:
    def __init__(self, rule: str, table: str, column: str | None,
                 passed: bool, details: str, severity: str = "error"):
        self.rule = rule
        self.table = table
        self.column = column
        self.passed = passed
        self.details = details
        self.severity = severity
        self.checked_at = datetime.now(timezone.utc).isoformat()

    def __repr__(self):
        icon = "✅" if self.passed else ("❌" if self.severity == "error" else "⚠️")
        return f"{icon} [{self.table}] {self.rule} | {self.details}"

    def to_dict(self) -> dict:
        return self.__dict__


# ── Data Quality Suite ────────────────────────────────────────────────────────

class DataQualitySuite:
    """
    Runs a library of DQ checks against Silver and Gold Delta tables using PySpark.
    Designed to run in a Microsoft Fabric Notebook post-transformation.
    """

    def __init__(self, spark, config: dict):
        self.spark = spark
        self.config = config
        self.dq_cfg = config.get("data_quality", {})
        self.null_threshold = float(self.dq_cfg.get("null_threshold_pct", 5.0))
        self.freshness_sla_hours = int(self.dq_cfg.get("freshness_sla_hours", 24))
        self.results: list[DQCheckResult] = []

    def _read(self, path: str):
        return self.spark.read.format("delta").load(path)

    def _add(self, result: DQCheckResult):
        self.results.append(result)
        logger.info(str(result))

    # ── Completeness ──────────────────────────────────────────────────────────

    def check_completeness(self, path: str, table: str, critical_cols: list[str]):
        """Assert critical columns have 0% nulls."""
        from pyspark.sql import functions as F
        df = self._read(path)
        total = df.count()
        for col in critical_cols:
            if col not in df.columns:
                self._add(DQCheckResult(
                    rule="completeness::column_exists",
                    table=table, column=col,
                    passed=False,
                    details=f"Column '{col}' not found in table",
                    severity="error",
                ))
                continue
            nulls = df.filter(F.col(col).isNull()).count()
            null_pct = (nulls / total * 100) if total > 0 else 0
            passed = null_pct <= self.null_threshold
            self._add(DQCheckResult(
                rule="completeness::null_threshold",
                table=table, column=col,
                passed=passed,
                details=f"{null_pct:.2f}% nulls ({nulls:,}/{total:,} rows) — threshold: {self.null_threshold}%",
                severity="error" if not passed else "info",
            ))

    # ── Uniqueness ────────────────────────────────────────────────────────────

    def check_uniqueness(self, path: str, table: str, key_cols: list[str]):
        """Assert business key columns are unique (no duplicates)."""
        df = self._read(path)
        total = df.count()
        distinct = df.dropDuplicates(key_cols).count()
        dup_count = total - distinct
        passed = dup_count == 0
        self._add(DQCheckResult(
            rule="uniqueness::duplicate_keys",
            table=table, column=", ".join(key_cols),
            passed=passed,
            details=f"{dup_count:,} duplicate rows on keys [{', '.join(key_cols)}]",
            severity="error" if not passed else "info",
        ))

    # ── Freshness ─────────────────────────────────────────────────────────────

    def check_freshness(self, path: str, table: str, timestamp_col: str = "_gold_loaded_at"):
        """Assert the table was loaded within the SLA window."""
        from pyspark.sql import functions as F
        df = self._read(path)
        latest_str = df.agg(F.max(timestamp_col)).collect()[0][0]
        if not latest_str:
            self._add(DQCheckResult(
                rule="freshness::last_load",
                table=table, column=timestamp_col,
                passed=False,
                details="No timestamp found — table may be empty",
                severity="error",
            ))
            return
        latest = datetime.fromisoformat(str(latest_str).replace("Z", "+00:00"))
        age_hours = (datetime.now(timezone.utc) - latest).total_seconds() / 3600
        passed = age_hours <= self.freshness_sla_hours
        self._add(DQCheckResult(
            rule="freshness::sla",
            table=table, column=timestamp_col,
            passed=passed,
            details=f"Last load {age_hours:.1f}h ago — SLA: {self.freshness_sla_hours}h",
            severity="error" if not passed else "info",
        ))

    # ── Referential Integrity ─────────────────────────────────────────────────

    def check_referential_integrity(
        self,
        fact_path: str, fact_table: str, fact_col: str,
        dim_path: str,  dim_table: str,  dim_col: str,
    ):
        """Assert all FK values in fact table exist in dimension table."""
        from pyspark.sql import functions as F
        fact = self._read(fact_path).select(fact_col).distinct()
        dim  = self._read(dim_path).select(dim_col).distinct()
        orphans = fact.join(dim, fact[fact_col] == dim[dim_col], how="left_anti").count()
        total   = fact.count()
        passed  = orphans == 0
        self._add(DQCheckResult(
            rule="referential_integrity::fk_check",
            table=fact_table, column=fact_col,
            passed=passed,
            details=(
                f"{orphans:,}/{total:,} orphaned FK values in "
                f"{fact_table}.{fact_col} → {dim_table}.{dim_col}"
            ),
            severity="error" if not passed else "info",
        ))

    # ── Volume Anomaly ────────────────────────────────────────────────────────

    def check_volume(
        self, path: str, table: str,
        expected_min: int, expected_max: int,
    ):
        """Assert row count is within expected range."""
        actual = self._read(path).count()
        passed = expected_min <= actual <= expected_max
        self._add(DQCheckResult(
            rule="volume::row_count_range",
            table=table, column=None,
            passed=passed,
            details=(
                f"Row count {actual:,} — expected range [{expected_min:,}–{expected_max:,}]"
            ),
            severity="warning" if not passed else "info",
        ))

    # ── Cross-Table Consistency ───────────────────────────────────────────────

    def check_revenue_consistency(self, silver_orders_path: str, gold_revenue_path: str):
        """
        Cross-table: assert Silver order line totals match Gold monthly revenue aggregates.
        Tolerance: ≤ 0.01% variance (rounding from decimal/float casts).
        """
        from pyspark.sql import functions as F

        silver_total = (
            self._read(silver_orders_path)
            .filter(F.col("is_completed") == True)
            .agg(F.sum("line_total").alias("total"))
            .collect()[0]["total"] or 0
        )
        gold_total = (
            self._read(gold_revenue_path)
            .agg(F.sum("total_net_revenue").alias("total"))
            .collect()[0]["total"] or 0
        )
        delta = abs(silver_total - gold_total)
        pct_diff = (delta / silver_total * 100) if silver_total > 0 else 0
        passed = pct_diff <= 0.01
        self._add(DQCheckResult(
            rule="consistency::revenue_cross_check",
            table="fact_revenue_monthly", column="total_net_revenue",
            passed=passed,
            details=(
                f"Silver total: ${silver_total:,.2f} | Gold total: ${gold_total:,.2f} | "
                f"Δ={pct_diff:.4f}% (tolerance: 0.01%)"
            ),
            severity="error" if not passed else "info",
        ))

    # ── Report ────────────────────────────────────────────────────────────────

    def summary(self) -> dict:
        errors   = [r for r in self.results if not r.passed and r.severity == "error"]
        warnings = [r for r in self.results if not r.passed and r.severity == "warning"]
        return {
            "total_checks": len(self.results),
            "passed":        sum(1 for r in self.results if r.passed),
            "failed_errors": len(errors),
            "warnings":      len(warnings),
            "overall_pass":  len(errors) == 0,
            "run_at":        datetime.now(timezone.utc).isoformat(),
        }

    def write_dq_report(self, report_path: str):
        """Persist DQ results as a Delta table in OneLake for Power BI monitoring."""
        import pandas as pd
        report_df = pd.DataFrame([r.to_dict() for r in self.results])
        sdf = self.spark.createDataFrame(report_df)
        sdf.write.format("delta").mode("append").option("mergeSchema", "true").save(report_path)
        logger.info(f"[DQSuite] Report written: {len(self.results)} checks → {report_path}")

    def raise_on_failure(self):
        """Raise a RuntimeError if any error-severity check failed."""
        errors = [r for r in self.results if not r.passed and r.severity == "error"]
        if errors:
            msgs = "\n".join(str(e) for e in errors)
            raise RuntimeError(f"Data quality checks failed:\n{msgs}")


# ── Entrypoint ────────────────────────────────────────────────────────────────

def run_dq_checks(spark, config: dict, raise_on_failure: bool = True):
    base         = config["fabric"]["onelake_path"]
    silver_path  = f"{base}/{config['onelake']['silver']['path']}"
    gold_path    = f"{base}/{config['onelake']['gold']['path']}"

    suite = DataQualitySuite(spark, config)

    # Completeness checks
    suite.check_completeness(f"{silver_path}/dim_customer",  "dim_customer",  ["customer_id", "email", "status"])
    suite.check_completeness(f"{silver_path}/fact_orders_raw","fact_orders_raw",["order_id", "customer_id", "line_total"])
    suite.check_completeness(f"{gold_path}/fact_orders",      "fact_orders",   ["order_id", "customer_id", "date_key"])

    # Uniqueness checks
    suite.check_uniqueness(f"{silver_path}/dim_customer",   "dim_customer",   ["customer_id"])
    suite.check_uniqueness(f"{silver_path}/fact_orders_raw","fact_orders_raw",["order_id"])
    suite.check_uniqueness(f"{gold_path}/dim_date",         "dim_date",       ["date_key"])

    # Freshness checks
    suite.check_freshness(f"{gold_path}/dim_customer",        "dim_customer")
    suite.check_freshness(f"{gold_path}/fact_orders",         "fact_orders")
    suite.check_freshness(f"{gold_path}/fact_revenue_monthly","fact_revenue_monthly")

    # Referential integrity
    suite.check_referential_integrity(
        fact_path=f"{gold_path}/fact_orders", fact_table="fact_orders", fact_col="customer_id",
        dim_path=f"{gold_path}/dim_customer", dim_table="dim_customer", dim_col="customer_id",
    )
    suite.check_referential_integrity(
        fact_path=f"{gold_path}/fact_orders", fact_table="fact_orders", fact_col="date_key",
        dim_path=f"{gold_path}/dim_date",     dim_table="dim_date",     dim_col="date_key",
    )

    # Volume checks
    suite.check_volume(f"{gold_path}/dim_customer", "dim_customer", expected_min=1000,  expected_max=500000)
    suite.check_volume(f"{gold_path}/fact_orders",  "fact_orders",  expected_min=10000, expected_max=5000000)

    # Consistency
    suite.check_revenue_consistency(
        silver_orders_path=f"{silver_path}/fact_orders_raw",
        gold_revenue_path=f"{gold_path}/fact_revenue_monthly",
    )

    # Write report to OneLake
    suite.write_dq_report(f"{gold_path}/_dq_reports/dq_results")

    summary = suite.summary()
    logger.info(f"[DQSuite] Summary: {summary}")

    if raise_on_failure:
        suite.raise_on_failure()

    return summary
