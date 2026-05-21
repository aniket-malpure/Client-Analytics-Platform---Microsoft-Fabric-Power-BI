"""
bronze_to_silver.py
--------------------
Bronze → Silver transformation layer for the Client Analytics Platform.
Runs as a Microsoft Fabric PySpark Notebook or standalone PySpark job.

Transformations applied:
  - Deduplication on business keys
  - Data type standardization and casting
  - String normalization (trim, lower, null-coalesce)
  - Date / timestamp parsing to ISO-8601
  - Derived columns (age, tenure, tier classification)
  - Soft-delete flagging
  - Slowly Changing Dimension (SCD Type 1) merge into Silver Delta tables
"""

import logging
from datetime import datetime, timezone

logger = logging.getLogger(__name__)


def get_spark():
    """Return the active or new Spark session with Delta extensions."""
    from pyspark.sql import SparkSession
    spark = SparkSession.getActiveSession()
    if spark:
        return spark
    return (
        SparkSession.builder
        .appName("BronzeToSilver")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog",
                "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .getOrCreate()
    )


# ── Customer Transformation ───────────────────────────────────────────────────

def transform_customers(spark, bronze_path: str, silver_path: str, run_date: str) -> dict:
    """
    Cleanse and standardize the CRM customers Bronze table → Silver.
    Returns write metadata dict.
    """
    from pyspark.sql import functions as F
    from delta.tables import DeltaTable

    df = spark.read.format("delta").load(f"{bronze_path}/customers")

    # Filter to today's ingestion partition only (incremental)
    df = df.filter(F.col("_ingestion_date") == run_date)

    silver = (
        df
        # Dedup: keep latest record per customer_id
        .withColumn("_rn", F.row_number().over(
            __window("customer_id", order_by="_ingestion_timestamp", desc=True)
        ))
        .filter(F.col("_rn") == 1)
        .drop("_rn")

        # Type casting
        .withColumn("customer_id",  F.col("customer_id").cast("long"))
        .withColumn("created_at",   F.to_timestamp("created_at"))
        .withColumn("updated_at",   F.to_timestamp("updated_at"))

        # String normalization
        .withColumn("email",        F.trim(F.lower(F.col("email"))))
        .withColumn("full_name",    F.initcap(F.trim(F.col("full_name"))))
        .withColumn("status",       F.coalesce(F.lower(F.col("status")), F.lit("unknown")))
        .withColumn("region",       F.coalesce(F.trim(F.col("region")),  F.lit("UNASSIGNED")))

        # Derived columns
        .withColumn("customer_age_days",
                    F.datediff(F.current_date(), F.col("created_at")))
        .withColumn("customer_tier",
                    F.when(F.col("customer_age_days") >= 730, "enterprise")
                     .when(F.col("customer_age_days") >= 365, "growth")
                     .otherwise("starter"))
        .withColumn("is_active",    F.col("status") == "active")
        .withColumn("_silver_loaded_at", F.lit(datetime.now(timezone.utc).isoformat()))
    )

    row_count = silver.count()

    # SCD Type 1 merge into Silver
    target_path = f"{silver_path}/dim_customer"
    if DeltaTable.isDeltaTable(spark, target_path):
        delta_tbl = DeltaTable.forPath(spark, target_path)
        (delta_tbl.alias("tgt")
         .merge(silver.alias("src"), "tgt.customer_id = src.customer_id")
         .whenMatchedUpdateAll()
         .whenNotMatchedInsertAll()
         .execute())
    else:
        silver.write.format("delta").partitionBy("region").mode("overwrite").save(target_path)

    logger.info(f"[BronzeToSilver] dim_customer: {row_count:,} rows upserted → {target_path}")
    return {"table": "dim_customer", "rows": row_count, "path": target_path}


# ── Orders Transformation ─────────────────────────────────────────────────────

def transform_orders(spark, bronze_path: str, silver_path: str, run_date: str) -> dict:
    """
    Cleanse and standardize the Sales API orders Bronze table → Silver.
    Computes line_total, applies status normalization.
    """
    from pyspark.sql import functions as F
    from delta.tables import DeltaTable

    df = spark.read.format("delta").load(f"{bronze_path}/orders")
    df = df.filter(F.col("_ingestion_date") == run_date)

    silver = (
        df
        .withColumn("_rn", F.row_number().over(
            __window("order_id", order_by="_ingestion_timestamp", desc=True)
        ))
        .filter(F.col("_rn") == 1)
        .drop("_rn")

        # Type casting
        .withColumn("quantity",    F.col("quantity").cast("integer"))
        .withColumn("unit_price",  F.col("unit_price").cast("decimal(18,4)"))
        .withColumn("order_date",  F.to_date("order_date"))

        # Derived columns
        .withColumn("line_total",  F.col("quantity") * F.col("unit_price"))
        .withColumn("order_year",  F.year("order_date"))
        .withColumn("order_month", F.month("order_date"))
        .withColumn("status",      F.coalesce(F.lower(F.col("status")), F.lit("unknown")))
        .withColumn("is_completed",
                    F.col("status").isin("delivered", "shipped"))
        .withColumn("_silver_loaded_at", F.lit(datetime.now(timezone.utc).isoformat()))
    )

    row_count = silver.count()
    target_path = f"{silver_path}/fact_orders_raw"

    if DeltaTable.isDeltaTable(spark, target_path):
        delta_tbl = DeltaTable.forPath(spark, target_path)
        (delta_tbl.alias("tgt")
         .merge(silver.alias("src"), "tgt.order_id = src.order_id")
         .whenMatchedUpdateAll()
         .whenNotMatchedInsertAll()
         .execute())
    else:
        silver.write.format("delta").partitionBy("order_year", "order_month").mode("overwrite").save(target_path)

    logger.info(f"[BronzeToSilver] fact_orders_raw: {row_count:,} rows → {target_path}")
    return {"table": "fact_orders_raw", "rows": row_count, "path": target_path}


# ── Finance Transformation ────────────────────────────────────────────────────

def transform_finance(spark, bronze_path: str, silver_path: str, run_date: str) -> dict:
    """
    Cleanse SharePoint finance files.
    Standardizes column names, parses amounts, normalizes cost centers.
    """
    from pyspark.sql import functions as F

    df = spark.read.format("delta").load(f"{bronze_path}/finance_raw")
    df = df.filter(F.col("_ingestion_date") == run_date)

    # Normalize column names to snake_case
    silver = df
    for col_name in df.columns:
        normalized = (
            col_name.strip()
            .lower()
            .replace(" ", "_")
            .replace("-", "_")
            .replace("(", "")
            .replace(")", "")
        )
        if col_name != normalized:
            silver = silver.withColumnRenamed(col_name, normalized)

    silver = (
        silver
        .withColumn("amount",       F.col("amount").cast("decimal(18,2)"))
        .withColumn("report_date",  F.to_date("report_date"))
        .withColumn("cost_center",  F.coalesce(F.upper(F.trim(F.col("cost_center"))), F.lit("UNKNOWN")))
        .withColumn("_silver_loaded_at", F.lit(datetime.now(timezone.utc).isoformat()))
    )

    row_count = silver.count()
    target_path = f"{silver_path}/finance_ledger"
    silver.write.format("delta").mode("append").option("mergeSchema", "true").save(target_path)

    logger.info(f"[BronzeToSilver] finance_ledger: {row_count:,} rows → {target_path}")
    return {"table": "finance_ledger", "rows": row_count, "path": target_path}


# ── Helpers ───────────────────────────────────────────────────────────────────

def __window(partition_col: str, order_by: str, desc: bool = True):
    from pyspark.sql import Window
    from pyspark.sql import functions as F
    order_expr = F.col(order_by).desc() if desc else F.col(order_by).asc()
    return Window.partitionBy(partition_col).orderBy(order_expr)


# ── Orchestrated Run ──────────────────────────────────────────────────────────

def run_bronze_to_silver(config: dict, run_date: str | None = None) -> list[dict]:
    spark = get_spark()
    run_date = run_date or datetime.now(timezone.utc).strftime("%Y-%m-%d")
    base = config["fabric"]["onelake_path"]
    bronze_path = f"{base}/{config['onelake']['bronze']['path']}"
    silver_path  = f"{base}/{config['onelake']['silver']['path']}"

    logger.info(f"[BronzeToSilver] Run date: {run_date}")
    results = []

    results.append(transform_customers(spark, bronze_path, silver_path, run_date))
    results.append(transform_orders(spark, bronze_path, silver_path, run_date))
    results.append(transform_finance(spark, bronze_path, silver_path, run_date))

    logger.info(f"[BronzeToSilver] Complete. Tables processed: {len(results)}")
    return results


if __name__ == "__main__":
    import yaml, os
    logging.basicConfig(level=logging.INFO)
    with open("config/config.yaml") as f:
        config = yaml.safe_load(f)
    results = run_bronze_to_silver(config)
    for r in results:
        print(r)
