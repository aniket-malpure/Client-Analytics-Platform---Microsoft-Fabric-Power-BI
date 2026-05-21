"""
schema_validator.py
--------------------
Enforces schema contracts on ingested DataFrames before OneLake Bronze writes.
Uses pandera for column-level validation and jsonschema for structural contracts.
Violations surface as structured ValidationResult objects — never silent failures.

Covers:
  - Required columns presence
  - Data type enforcement
  - Null threshold checks per critical column
  - Referential integrity (allowed values / FK sets)
  - Duplicate detection on business keys
  - Row count anomaly detection (vs. historical baseline)
"""

import hashlib
import json
import logging
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Any, Optional

import pandas as pd
import pandera as pa
from pandera import Column, DataFrameSchema, Check

logger = logging.getLogger(__name__)


# ── Result Models ─────────────────────────────────────────────────────────────

@dataclass
class ValidationViolation:
    check_name: str
    column: Optional[str]
    severity: str               # "error" | "warning"
    message: str
    failing_rows: int = 0


@dataclass
class ValidationResult:
    source_name: str
    table_name: str
    row_count: int
    passed: bool
    violations: list[ValidationViolation] = field(default_factory=list)
    validated_at: str = field(default_factory=lambda: datetime.now(timezone.utc).isoformat())

    @property
    def error_count(self) -> int:
        return sum(1 for v in self.violations if v.severity == "error")

    @property
    def warning_count(self) -> int:
        return sum(1 for v in self.violations if v.severity == "warning")

    def summary(self) -> str:
        status = "✅ PASSED" if self.passed else "❌ FAILED"
        return (
            f"{status} | {self.source_name}.{self.table_name} | "
            f"{self.row_count:,} rows | "
            f"{self.error_count} errors, {self.warning_count} warnings"
        )

    def to_dict(self) -> dict:
        return {
            "source_name": self.source_name,
            "table_name": self.table_name,
            "row_count": self.row_count,
            "passed": self.passed,
            "error_count": self.error_count,
            "warning_count": self.warning_count,
            "violations": [v.__dict__ for v in self.violations],
            "validated_at": self.validated_at,
        }


# ── Schema Contracts (per source) ─────────────────────────────────────────────

# Each contract defines expected columns, types, nullable flag, and checks.
# Add new source schemas here as new connectors are onboarded.

SCHEMA_CONTRACTS: dict[str, DataFrameSchema] = {

    "mysql_crm__customers": DataFrameSchema(
        columns={
            "customer_id":   Column(int,    nullable=False, checks=Check.greater_than(0)),
            "email":         Column(str,    nullable=False, checks=Check.str_matches(r".+@.+\..+")),
            "full_name":     Column(str,    nullable=False),
            "created_at":    Column(str,    nullable=False),
            "status":        Column(str,    nullable=True,
                                   checks=Check.isin(["active", "inactive", "churned"])),
            "region":        Column(str,    nullable=True),
        },
        strict=False,       # allow extra audit columns added by connectors
        coerce=True,
    ),

    "mysql_crm__opportunities": DataFrameSchema(
        columns={
            "opportunity_id": Column(int,   nullable=False, checks=Check.greater_than(0)),
            "customer_id":    Column(int,   nullable=False, checks=Check.greater_than(0)),
            "stage":          Column(str,   nullable=False,
                                    checks=Check.isin(["prospecting", "qualification",
                                                       "proposal", "closed_won", "closed_lost"])),
            "amount":         Column(float, nullable=True,  checks=Check.greater_than_or_equal_to(0)),
            "close_date":     Column(str,   nullable=True),
        },
        strict=False,
        coerce=True,
    ),

    "rest_api_sales__orders": DataFrameSchema(
        columns={
            "order_id":       Column(str,   nullable=False),
            "customer_id":    Column(str,   nullable=False),
            "product_id":     Column(str,   nullable=False),
            "quantity":       Column(int,   nullable=False, checks=Check.greater_than(0)),
            "unit_price":     Column(float, nullable=False, checks=Check.greater_than(0)),
            "order_date":     Column(str,   nullable=False),
            "status":         Column(str,   nullable=True,
                                    checks=Check.isin(["pending", "shipped", "delivered",
                                                       "cancelled", "returned"])),
        },
        strict=False,
        coerce=True,
    ),
}


# ── Validator ─────────────────────────────────────────────────────────────────

class SchemaValidator:
    """
    Validates a DataFrame against a registered schema contract.

    Usage:
        validator = SchemaValidator(config)
        result = validator.validate(df, source_name="mysql_crm", table_name="customers")
        if not result.passed:
            raise ValueError(result.summary())
    """

    def __init__(self, config: dict):
        self.config = config
        self.dq_cfg = config.get("data_quality", {})
        self._null_threshold = float(self.dq_cfg.get("null_threshold_pct", 5.0))
        self._check_duplicates = bool(self.dq_cfg.get("duplicate_check", True))

    # ── Core Validate ──────────────────────────────────────────────────────────

    def validate(
        self,
        df: pd.DataFrame,
        source_name: str,
        table_name: str,
        business_keys: list[str] | None = None,
        row_count_baseline: int | None = None,
        row_count_tolerance_pct: float = 30.0,
    ) -> ValidationResult:
        violations: list[ValidationViolation] = []
        contract_key = f"{source_name}__{table_name}"

        logger.info(f"[SchemaValidator] Validating '{contract_key}' ({len(df):,} rows)")

        # 1. Row count anomaly check
        if row_count_baseline:
            violations += self._check_row_count(
                df, row_count_baseline, row_count_tolerance_pct
            )

        # 2. Empty DataFrame guard
        if df.empty:
            violations.append(ValidationViolation(
                check_name="not_empty",
                column=None,
                severity="warning",
                message="DataFrame is empty — no rows to validate",
            ))
            return ValidationResult(
                source_name=source_name,
                table_name=table_name,
                row_count=0,
                passed=len([v for v in violations if v.severity == "error"]) == 0,
                violations=violations,
            )

        # 3. Pandera schema contract
        schema = SCHEMA_CONTRACTS.get(contract_key)
        if schema:
            violations += self._run_pandera(df, schema, contract_key)
        else:
            logger.warning(f"[SchemaValidator] No registered schema for '{contract_key}' — skipping pandera check")
            violations.append(ValidationViolation(
                check_name="schema_registered",
                column=None,
                severity="warning",
                message=f"No schema contract registered for '{contract_key}'",
            ))

        # 4. Null threshold checks (critical columns only — non-audit)
        violations += self._check_nulls(df)

        # 5. Duplicate detection
        if self._check_duplicates and business_keys:
            violations += self._check_duplicates_on_keys(df, business_keys)

        passed = all(v.severity != "error" for v in violations)
        result = ValidationResult(
            source_name=source_name,
            table_name=table_name,
            row_count=len(df),
            passed=passed,
            violations=violations,
        )
        logger.info(f"[SchemaValidator] {result.summary()}")
        return result

    # ── Individual Checks ─────────────────────────────────────────────────────

    def _run_pandera(self, df: pd.DataFrame, schema: DataFrameSchema,
                     contract_key: str) -> list[ValidationViolation]:
        violations = []
        try:
            schema.validate(df, lazy=True)
        except pa.errors.SchemaErrors as exc:
            for _, row in exc.failure_cases.iterrows():
                violations.append(ValidationViolation(
                    check_name=f"pandera::{row.get('check', 'unknown')}",
                    column=row.get("column"),
                    severity="error",
                    message=str(row.get("failure_case")),
                    failing_rows=1,
                ))
        return violations

    def _check_nulls(self, df: pd.DataFrame) -> list[ValidationViolation]:
        violations = []
        audit_cols = {"_source_name", "_ingestion_timestamp", "_ingestion_date", "_record_hash",
                      "_source_table", "_source_filename", "_source_endpoint"}
        for col in df.columns:
            if col in audit_cols:
                continue
            null_pct = df[col].isnull().mean() * 100
            if null_pct > self._null_threshold:
                violations.append(ValidationViolation(
                    check_name="null_threshold",
                    column=col,
                    severity="error",
                    message=f"Column '{col}' has {null_pct:.1f}% nulls (threshold: {self._null_threshold}%)",
                    failing_rows=int(df[col].isnull().sum()),
                ))
        return violations

    def _check_duplicates_on_keys(self, df: pd.DataFrame,
                                   business_keys: list[str]) -> list[ValidationViolation]:
        violations = []
        available_keys = [k for k in business_keys if k in df.columns]
        if not available_keys:
            return violations
        dup_count = df.duplicated(subset=available_keys).sum()
        if dup_count > 0:
            violations.append(ValidationViolation(
                check_name="duplicate_keys",
                column=", ".join(available_keys),
                severity="error",
                message=f"{dup_count:,} duplicate rows detected on keys: {available_keys}",
                failing_rows=dup_count,
            ))
        return violations

    def _check_row_count(self, df: pd.DataFrame, baseline: int,
                          tolerance_pct: float) -> list[ValidationViolation]:
        violations = []
        actual = len(df)
        lower = baseline * (1 - tolerance_pct / 100)
        upper = baseline * (1 + tolerance_pct / 100)
        if not (lower <= actual <= upper):
            violations.append(ValidationViolation(
                check_name="row_count_anomaly",
                column=None,
                severity="warning",
                message=(
                    f"Row count {actual:,} is outside expected range "
                    f"[{int(lower):,} – {int(upper):,}] (baseline={baseline:,}, "
                    f"tolerance=±{tolerance_pct}%)"
                ),
                failing_rows=0,
            ))
        return violations

    # ── Batch Validate ────────────────────────────────────────────────────────

    def validate_batch(
        self,
        batches: list[dict[str, Any]],
    ) -> dict[str, ValidationResult]:
        """
        Validate multiple DataFrames in sequence.

        Args:
            batches: list of dicts with keys: df, source_name, table_name,
                     and optionally business_keys, row_count_baseline

        Returns:
            dict mapping "{source_name}__{table_name}" → ValidationResult
        """
        results = {}
        for b in batches:
            result = self.validate(
                df=b["df"],
                source_name=b["source_name"],
                table_name=b["table_name"],
                business_keys=b.get("business_keys"),
                row_count_baseline=b.get("row_count_baseline"),
            )
            results[f"{b['source_name']}__{b['table_name']}"] = result
        return results
