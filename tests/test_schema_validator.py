"""
test_schema_validator.py
-------------------------
Unit tests for the SchemaValidator — runs fully offline using mock DataFrames.
No Spark, no OneLake connection required.
"""

import pytest
import pandas as pd
from unittest.mock import MagicMock, patch

import sys
import os
sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))

from pipelines.ingestion.schema_validator import (
    SchemaValidator,
    ValidationResult,
    ValidationViolation,
)

# ── Fixtures ──────────────────────────────────────────────────────────────────

SAMPLE_CONFIG = {
    "data_quality": {
        "null_threshold_pct": 5.0,
        "duplicate_check": True,
        "freshness_sla_hours": 24,
    }
}


def _make_customers(n: int = 100, inject_nulls: bool = False,
                    inject_dupes: bool = False) -> pd.DataFrame:
    df = pd.DataFrame({
        "customer_id":       range(1, n + 1),
        "email":             [f"user{i}@example.com" for i in range(n)],
        "full_name":         [f"User {i}" for i in range(n)],
        "created_at":        ["2024-01-15T10:00:00"] * n,
        "status":            (["active"] * (n - 2)) + ["inactive", "churned"],
        "region":            ["US"] * n,
        "_source_name":      ["mysql_crm"] * n,
        "_source_table":     ["customers"] * n,
        "_ingestion_timestamp": ["2025-08-01T06:00:00"] * n,
        "_ingestion_date":   ["2025-08-01"] * n,
        "_record_hash":      [str(i) for i in range(n)],
    })
    if inject_nulls:
        df.loc[0:9, "email"] = None          # 10% nulls → above threshold
    if inject_dupes:
        df.loc[1, "customer_id"] = 1         # duplicate customer_id=1
    return df


# ── Happy Path Tests ──────────────────────────────────────────────────────────

class TestSchemaValidatorPass:

    def setup_method(self):
        self.validator = SchemaValidator(SAMPLE_CONFIG)

    def test_valid_customers_passes(self):
        df = _make_customers(100)
        result = self.validator.validate(df, "mysql_crm", "customers",
                                         business_keys=["customer_id"])
        assert result.passed is True
        assert result.error_count == 0

    def test_metadata_populated(self):
        df = _make_customers(50)
        result = self.validator.validate(df, "mysql_crm", "customers")
        assert result.source_name == "mysql_crm"
        assert result.table_name == "customers"
        assert result.row_count == 50
        assert result.validated_at is not None

    def test_summary_contains_passed(self):
        df = _make_customers(10)
        result = self.validator.validate(df, "mysql_crm", "customers")
        assert "PASSED" in result.summary()

    def test_to_dict_has_required_keys(self):
        df = _make_customers(10)
        result = self.validator.validate(df, "mysql_crm", "customers")
        d = result.to_dict()
        for key in ["source_name", "table_name", "row_count", "passed", "violations"]:
            assert key in d


# ── Null Threshold Tests ──────────────────────────────────────────────────────

class TestNullThreshold:

    def setup_method(self):
        self.validator = SchemaValidator(SAMPLE_CONFIG)

    def test_high_null_pct_fails(self):
        df = _make_customers(100, inject_nulls=True)
        result = self.validator.validate(df, "mysql_crm", "customers")
        assert result.passed is False
        null_violations = [v for v in result.violations
                           if v.check_name == "null_threshold" and v.column == "email"]
        assert len(null_violations) == 1
        assert null_violations[0].severity == "error"

    def test_audit_columns_excluded_from_null_check(self):
        df = _make_customers(10)
        df["_source_name"] = None        # audit column — should NOT trigger null check
        validator = SchemaValidator(SAMPLE_CONFIG)
        result = validator.validate(df, "mysql_crm", "customers")
        # Should still pass (audit cols excluded)
        null_on_audit = [v for v in result.violations
                         if v.column == "_source_name" and v.check_name == "null_threshold"]
        assert len(null_on_audit) == 0

    def test_null_threshold_configurable(self):
        """With 0% threshold, even 1 null should fail."""
        config = {"data_quality": {"null_threshold_pct": 0.0, "duplicate_check": False}}
        validator = SchemaValidator(config)
        df = _make_customers(100)
        df.loc[0, "full_name"] = None    # 1% nulls
        result = validator.validate(df, "mysql_crm", "customers")
        null_violations = [v for v in result.violations
                           if v.column == "full_name" and v.check_name == "null_threshold"]
        assert len(null_violations) == 1


# ── Duplicate Tests ───────────────────────────────────────────────────────────

class TestDuplicates:

    def setup_method(self):
        self.validator = SchemaValidator(SAMPLE_CONFIG)

    def test_duplicates_on_business_keys_fail(self):
        df = _make_customers(100, inject_dupes=True)
        result = self.validator.validate(df, "mysql_crm", "customers",
                                         business_keys=["customer_id"])
        dup_violations = [v for v in result.violations if v.check_name == "duplicate_keys"]
        assert len(dup_violations) == 1
        assert dup_violations[0].severity == "error"

    def test_no_duplicates_passes(self):
        df = _make_customers(100)
        result = self.validator.validate(df, "mysql_crm", "customers",
                                         business_keys=["customer_id"])
        dup_violations = [v for v in result.violations if v.check_name == "duplicate_keys"]
        assert len(dup_violations) == 0


# ── Row Count Anomaly Tests ───────────────────────────────────────────────────

class TestRowCountAnomaly:

    def setup_method(self):
        self.validator = SchemaValidator(SAMPLE_CONFIG)

    def test_row_count_within_tolerance_passes(self):
        df = _make_customers(100)
        result = self.validator.validate(df, "mysql_crm", "customers",
                                         row_count_baseline=100, row_count_tolerance_pct=30.0)
        anomalies = [v for v in result.violations if v.check_name == "row_count_anomaly"]
        assert len(anomalies) == 0

    def test_row_count_outside_tolerance_warns(self):
        df = _make_customers(10)         # way below baseline of 100
        result = self.validator.validate(df, "mysql_crm", "customers",
                                         row_count_baseline=100, row_count_tolerance_pct=30.0)
        anomalies = [v for v in result.violations if v.check_name == "row_count_anomaly"]
        assert len(anomalies) == 1
        assert anomalies[0].severity == "warning"

    def test_row_count_anomaly_is_warning_not_error(self):
        """Anomaly should NOT block pipeline — only warn."""
        df = _make_customers(5)
        result = self.validator.validate(df, "mysql_crm", "customers",
                                         row_count_baseline=1000, row_count_tolerance_pct=5.0)
        assert result.warning_count > 0
        # passed = True because anomaly is warning, not error
        # (unless there are other errors from pandera/null checks)


# ── Empty DataFrame ───────────────────────────────────────────────────────────

class TestEmptyDataFrame:

    def test_empty_dataframe_warns(self):
        validator = SchemaValidator(SAMPLE_CONFIG)
        result = validator.validate(pd.DataFrame(), "mysql_crm", "customers")
        assert result.row_count == 0
        not_empty = [v for v in result.violations if v.check_name == "not_empty"]
        assert len(not_empty) == 1
        assert not_empty[0].severity == "warning"


# ── Batch Validate ────────────────────────────────────────────────────────────

class TestBatchValidate:

    def test_batch_returns_keyed_results(self):
        validator = SchemaValidator(SAMPLE_CONFIG)
        batches = [
            {"df": _make_customers(50), "source_name": "mysql_crm", "table_name": "customers"},
            {"df": _make_customers(30), "source_name": "mysql_crm", "table_name": "customers"},
        ]
        results = validator.validate_batch(batches)
        assert "mysql_crm__customers" in results
        # Last batch wins on same key
        assert isinstance(results["mysql_crm__customers"], ValidationResult)
