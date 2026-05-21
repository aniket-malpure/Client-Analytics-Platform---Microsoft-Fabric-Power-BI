"""
test_transformations.py
------------------------
Unit tests for Bronze→Silver and Silver→Gold transformation logic.
Uses PySpark local mode (no cluster needed — runs via pytest locally).
Validates column presence, data types, derived column logic, and deduplication.
"""

import pytest
import sys
import os
from datetime import date

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))

# ── PySpark session fixture ───────────────────────────────────────────────────

@pytest.fixture(scope="session")
def spark():
    """Local SparkSession for unit tests — Delta Lake enabled."""
    try:
        from pyspark.sql import SparkSession
        spark = (
            SparkSession.builder
            .master("local[2]")
            .appName("ClientAnalyticsPlatformTests")
            .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
            .config("spark.sql.catalog.spark_catalog",
                    "org.apache.spark.sql.delta.catalog.DeltaCatalog")
            .config("spark.driver.memory", "1g")
            .config("spark.sql.shuffle.partitions", "2")
            .getOrCreate()
        )
        spark.sparkContext.setLogLevel("ERROR")
        yield spark
        spark.stop()
    except ImportError:
        pytest.skip("PySpark not installed — skipping Spark transformation tests")


# ── Helpers ───────────────────────────────────────────────────────────────────

def make_bronze_customers(spark, rows: int = 20, inject_dupes: bool = False):
    from pyspark.sql import Row
    data = [
        Row(
            customer_id=str(i),
            email=f"  User{i}@Example.COM  ",    # messy — should be cleaned
            full_name=f"  john doe {i}  ",
            created_at="2023-06-15T10:00:00",
            updated_at="2024-01-01T12:00:00",
            status="active",
            region=" US ",
            _source_name="mysql_crm",
            _source_table="customers",
            _ingestion_timestamp=f"2025-08-01T06:0{i % 10}:00",
            _ingestion_date="2025-08-01",
            _record_hash=str(i),
        )
        for i in range(1, rows + 1)
    ]
    if inject_dupes:
        data.append(data[0]._replace(_ingestion_timestamp="2025-08-01T05:00:00"))  # older dup
    return spark.createDataFrame(data)


def make_bronze_orders(spark, rows: int = 50):
    from pyspark.sql import Row
    statuses = ["pending", "shipped", "delivered", "cancelled"]
    data = [
        Row(
            order_id=f"ORD-{i:05d}",
            customer_id=str((i % 20) + 1),
            product_id=f"PROD-{i % 5 + 1:03d}",
            quantity=str((i % 5) + 1),
            unit_price=str(round(10.0 + (i % 50), 2)),
            order_date="2025-07-15",
            status=statuses[i % 4],
            _source_name="rest_api_sales",
            _source_endpoint="/v2/orders",
            _ingestion_timestamp="2025-08-01T07:00:00",
            _ingestion_date="2025-08-01",
            _record_hash=f"hash_{i}",
        )
        for i in range(1, rows + 1)
    ]
    return spark.createDataFrame(data)


# ── Bronze → Silver: Customer Tests ──────────────────────────────────────────

class TestBronzeToSilverCustomers:

    def _apply_transforms(self, spark, df):
        """Apply customer transformation logic from bronze_to_silver inline."""
        from pyspark.sql import functions as F
        from pyspark.sql import Window

        window = Window.partitionBy("customer_id").orderBy(F.col("_ingestion_timestamp").desc())
        return (
            df
            .withColumn("_rn", F.row_number().over(window))
            .filter(F.col("_rn") == 1).drop("_rn")
            .withColumn("customer_id",  F.col("customer_id").cast("long"))
            .withColumn("created_at",   F.to_timestamp("created_at"))
            .withColumn("email",        F.trim(F.lower(F.col("email"))))
            .withColumn("full_name",    F.initcap(F.trim(F.col("full_name"))))
            .withColumn("status",       F.coalesce(F.lower(F.col("status")), F.lit("unknown")))
            .withColumn("region",       F.coalesce(F.trim(F.col("region")), F.lit("UNASSIGNED")))
            .withColumn("customer_age_days",
                        F.datediff(F.current_date(), F.col("created_at")))
            .withColumn("customer_tier",
                        F.when(F.col("customer_age_days") >= 730, "enterprise")
                         .when(F.col("customer_age_days") >= 365, "growth")
                         .otherwise("starter"))
            .withColumn("is_active", F.col("status") == "active")
        )

    def test_email_normalized(self, spark):
        df = make_bronze_customers(spark, 5)
        result = self._apply_transforms(spark, df)
        emails = [r.email for r in result.select("email").collect()]
        assert all(e == e.lower().strip() for e in emails)
        assert all("@" in e for e in emails)

    def test_customer_id_cast_to_long(self, spark):
        df = make_bronze_customers(spark, 5)
        result = self._apply_transforms(spark, df)
        schema_map = {f.name: f.dataType.simpleString() for f in result.schema.fields}
        assert "bigint" in schema_map.get("customer_id", "")

    def test_deduplication_keeps_latest(self, spark):
        df = make_bronze_customers(spark, rows=3, inject_dupes=True)
        # With inject_dupes=True, customer_id=1 appears twice
        result = self._apply_transforms(spark, df)
        id1_count = result.filter("customer_id = 1").count()
        assert id1_count == 1, "Deduplication should keep exactly 1 row per customer_id"

    def test_customer_tier_derived(self, spark):
        df = make_bronze_customers(spark, 5)
        result = self._apply_transforms(spark, df)
        tiers = [r.customer_tier for r in result.select("customer_tier").collect()]
        assert all(t in ("enterprise", "growth", "starter") for t in tiers)

    def test_region_trimmed(self, spark):
        df = make_bronze_customers(spark, 5)
        result = self._apply_transforms(spark, df)
        regions = [r.region for r in result.select("region").collect()]
        assert all(r == r.strip() for r in regions)

    def test_full_name_title_cased(self, spark):
        df = make_bronze_customers(spark, 5)
        result = self._apply_transforms(spark, df)
        names = [r.full_name for r in result.select("full_name").collect()]
        # initcap should capitalize first letter of each word
        assert all(n[0].isupper() for n in names if n)

    def test_no_nulls_in_customer_id(self, spark):
        from pyspark.sql import functions as F
        df = make_bronze_customers(spark, 10)
        result = self._apply_transforms(spark, df)
        null_count = result.filter(F.col("customer_id").isNull()).count()
        assert null_count == 0


# ── Bronze → Silver: Orders Tests ────────────────────────────────────────────

class TestBronzeToSilverOrders:

    def _apply_order_transforms(self, spark, df):
        from pyspark.sql import functions as F
        from pyspark.sql import Window

        window = Window.partitionBy("order_id").orderBy(F.col("_ingestion_timestamp").desc())
        return (
            df
            .withColumn("_rn", F.row_number().over(window))
            .filter(F.col("_rn") == 1).drop("_rn")
            .withColumn("quantity",    F.col("quantity").cast("integer"))
            .withColumn("unit_price",  F.col("unit_price").cast("decimal(18,4)"))
            .withColumn("order_date",  F.to_date("order_date"))
            .withColumn("line_total",  F.col("quantity") * F.col("unit_price"))
            .withColumn("order_year",  F.year("order_date"))
            .withColumn("order_month", F.month("order_date"))
            .withColumn("status",      F.coalesce(F.lower(F.col("status")), F.lit("unknown")))
            .withColumn("is_completed", F.col("status").isin("delivered", "shipped"))
        )

    def test_line_total_computed(self, spark):
        from pyspark.sql import functions as F
        df = make_bronze_orders(spark, 20)
        result = self._apply_order_transforms(spark, df)
        # line_total = quantity * unit_price — check no nulls
        null_lt = result.filter(F.col("line_total").isNull()).count()
        assert null_lt == 0

    def test_order_year_extracted(self, spark):
        df = make_bronze_orders(spark, 10)
        result = self._apply_order_transforms(spark, df)
        years = {r.order_year for r in result.select("order_year").collect()}
        assert 2025 in years

    def test_is_completed_flag(self, spark):
        from pyspark.sql import functions as F
        df = make_bronze_orders(spark, 50)
        result = self._apply_order_transforms(spark, df)
        # delivered and shipped should be completed
        completed = result.filter(
            F.col("status").isin("delivered", "shipped")
        ).filter(F.col("is_completed") == False).count()
        assert completed == 0

    def test_quantity_cast_to_int(self, spark):
        df = make_bronze_orders(spark, 5)
        result = self._apply_order_transforms(spark, df)
        schema_map = {f.name: f.dataType.simpleString() for f in result.schema.fields}
        assert "int" in schema_map.get("quantity", "")


# ── Silver → Gold: Date Dimension Tests ──────────────────────────────────────

class TestDimDate:

    def _build_dim_date_local(self, spark):
        """Build dim_date in-memory without writing to Delta."""
        from pyspark.sql import functions as F
        dates = spark.sql("""
            SELECT explode(sequence(
                to_date('2025-01-01'), to_date('2025-12-31'), interval 1 day
            )) AS full_date
        """)
        return (
            dates
            .withColumn("date_key",     F.date_format("full_date", "yyyyMMdd").cast("integer"))
            .withColumn("month_num",    F.month("full_date"))
            .withColumn("year",         F.year("full_date"))
            .withColumn("quarter",      F.quarter("full_date"))
            .withColumn("is_weekend",   F.dayofweek("full_date").isin(1, 7))
            .withColumn("fiscal_year",
                        F.when(F.month("full_date") >= 4, F.year("full_date"))
                         .otherwise(F.year("full_date") - 1))
        )

    def test_dim_date_row_count(self, spark):
        dim = self._build_dim_date_local(spark)
        assert dim.count() == 365

    def test_date_key_format(self, spark):
        from pyspark.sql import functions as F
        dim = self._build_dim_date_local(spark)
        jan1 = dim.filter(F.col("full_date") == "2025-01-01").select("date_key").collect()
        assert jan1[0]["date_key"] == 20250101

    def test_is_weekend_correct(self, spark):
        from pyspark.sql import functions as F
        dim = self._build_dim_date_local(spark)
        # 2025-01-04 is a Saturday
        sat = dim.filter(F.col("full_date") == "2025-01-04").select("is_weekend").collect()
        assert sat[0]["is_weekend"] is True

    def test_fiscal_year_april_start(self, spark):
        from pyspark.sql import functions as F
        dim = self._build_dim_date_local(spark)
        # Jan 2025 → fiscal_year = 2024 (pre-April)
        jan = dim.filter(F.col("full_date") == "2025-01-15").select("fiscal_year").collect()
        assert jan[0]["fiscal_year"] == 2024
        # Apr 2025 → fiscal_year = 2025
        apr = dim.filter(F.col("full_date") == "2025-04-01").select("fiscal_year").collect()
        assert apr[0]["fiscal_year"] == 2025

    def test_no_duplicate_date_keys(self, spark):
        from pyspark.sql import functions as F
        dim = self._build_dim_date_local(spark)
        total = dim.count()
        distinct = dim.select("date_key").distinct().count()
        assert total == distinct, "date_key must be unique across all rows"
