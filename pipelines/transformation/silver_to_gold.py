"""
silver_to_gold.py
------------------
Silver → Gold aggregation layer.
Builds dimensional models and aggregated fact tables ready for Power BI.

Outputs:
  - dim_date            : Date dimension (2020–2030 pre-populated)
  - dim_customer_gold   : Enriched customer dimension with lifetime metrics
  - dim_product         : Product dimension from API catalog
  - fact_orders         : Conformed order fact with FK references to all dims
  - fact_revenue_monthly: Pre-aggregated monthly revenue rollup (materialized)

All Gold tables are partitioned by reporting_month and optimized for
Power BI DirectQuery and Import modes.
"""

import logging
from datetime import datetime, timezone

logger = logging.getLogger(__name__)


def get_spark():
    from pyspark.sql import SparkSession
    spark = SparkSession.getActiveSession()
    if spark:
        return spark
    return (
        SparkSession.builder
        .appName("SilverToGold")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog",
                "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .getOrCreate()
    )


# ── dim_date ──────────────────────────────────────────────────────────────────

def build_dim_date(spark, gold_path: str) -> dict:
    """
    Generate a comprehensive date dimension covering 2020–2030.
    Includes fiscal year, quarter, week, and business day flags.
    """
    from pyspark.sql import functions as F
    from pyspark.sql.types import DateType

    dates = spark.sql("""
        SELECT explode(sequence(
            to_date('2020-01-01'), to_date('2030-12-31'), interval 1 day
        )) AS full_date
    """)

    dim_date = (
        dates
        .withColumn("date_key",          F.date_format("full_date", "yyyyMMdd").cast("integer"))
        .withColumn("day_of_week",        F.dayofweek("full_date"))
        .withColumn("day_name",           F.date_format("full_date", "EEEE"))
        .withColumn("day_of_month",       F.dayofmonth("full_date"))
        .withColumn("day_of_year",        F.dayofyear("full_date"))
        .withColumn("week_of_year",       F.weekofyear("full_date"))
        .withColumn("month_num",          F.month("full_date"))
        .withColumn("month_name",         F.date_format("full_date", "MMMM"))
        .withColumn("month_short",        F.date_format("full_date", "MMM"))
        .withColumn("quarter",            F.quarter("full_date"))
        .withColumn("quarter_label",      F.concat(F.lit("Q"), F.quarter("full_date")))
        .withColumn("year",               F.year("full_date"))
        .withColumn("year_month",         F.date_format("full_date", "yyyy-MM"))
        .withColumn("is_weekend",         F.dayofweek("full_date").isin(1, 7))
        .withColumn("is_business_day",    ~F.dayofweek("full_date").isin(1, 7))
        # Fiscal year: April start (common for enterprise clients)
        .withColumn("fiscal_year",
                    F.when(F.month("full_date") >= 4, F.year("full_date"))
                     .otherwise(F.year("full_date") - 1))
        .withColumn("fiscal_quarter",
                    F.when(F.month("full_date").isin(4, 5, 6),   F.lit("FQ1"))
                     .when(F.month("full_date").isin(7, 8, 9),   F.lit("FQ2"))
                     .when(F.month("full_date").isin(10, 11, 12), F.lit("FQ3"))
                     .otherwise(F.lit("FQ4")))
        .withColumn("_gold_loaded_at", F.lit(datetime.now(timezone.utc).isoformat()))
    )

    path = f"{gold_path}/dim_date"
    dim_date.write.format("delta").mode("overwrite").option("overwriteSchema", "true").save(path)
    rows = dim_date.count()
    logger.info(f"[SilverToGold] dim_date: {rows:,} rows → {path}")
    return {"table": "dim_date", "rows": rows, "path": path}


# ── dim_customer_gold ─────────────────────────────────────────────────────────

def build_dim_customer(spark, silver_path: str, gold_path: str) -> dict:
    """
    Enrich Silver customer dimension with lifetime order value and segment.
    Joins dim_customer (Silver) with fact_orders_raw (Silver) for LTV metrics.
    """
    from pyspark.sql import functions as F

    customers = spark.read.format("delta").load(f"{silver_path}/dim_customer")
    orders    = spark.read.format("delta").load(f"{silver_path}/fact_orders_raw")

    order_metrics = (
        orders.filter(F.col("is_completed") == True)
        .groupBy("customer_id")
        .agg(
            F.count("order_id").alias("total_orders"),
            F.sum("line_total").alias("lifetime_value"),
            F.avg("line_total").alias("avg_order_value"),
            F.max("order_date").alias("last_order_date"),
            F.min("order_date").alias("first_order_date"),
        )
    )

    gold = (
        customers
        .join(order_metrics, on="customer_id", how="left")
        .withColumn("lifetime_value",  F.coalesce("lifetime_value",  F.lit(0.0)))
        .withColumn("total_orders",    F.coalesce("total_orders",    F.lit(0)))
        .withColumn("days_since_last_order",
                    F.datediff(F.current_date(), F.col("last_order_date")))
        .withColumn("customer_segment",
                    F.when(F.col("lifetime_value") >= 50000, "Platinum")
                     .when(F.col("lifetime_value") >= 10000, "Gold")
                     .when(F.col("lifetime_value") >= 1000,  "Silver")
                     .otherwise("Bronze"))
        .withColumn("is_at_risk",
                    (F.col("days_since_last_order") > 90) & (F.col("is_active") == True))
        .withColumn("reporting_month", F.date_format(F.current_date(), "yyyy-MM"))
        .withColumn("_gold_loaded_at", F.lit(datetime.now(timezone.utc).isoformat()))
    )

    path = f"{gold_path}/dim_customer"
    gold.write.format("delta").partitionBy("customer_segment").mode("overwrite").save(path)
    rows = gold.count()
    logger.info(f"[SilverToGold] dim_customer: {rows:,} rows → {path}")
    return {"table": "dim_customer", "rows": rows, "path": path}


# ── fact_orders ───────────────────────────────────────────────────────────────

def build_fact_orders(spark, silver_path: str, gold_path: str) -> dict:
    """
    Conformed fact table joining Silver orders with date and customer dimension keys.
    Adds surrogate FK columns for Power BI star schema joins.
    """
    from pyspark.sql import functions as F

    orders   = spark.read.format("delta").load(f"{silver_path}/fact_orders_raw")
    dim_date = spark.read.format("delta").load(f"{gold_path}/dim_date")

    fact = (
        orders
        .join(dim_date.select("full_date", "date_key", "fiscal_year", "fiscal_quarter"),
              orders.order_date == dim_date.full_date, how="left")
        .drop("full_date")
        .withColumn("reporting_month",  F.date_format("order_date", "yyyy-MM"))
        .withColumn("revenue",          F.col("line_total"))
        .withColumn("discount_amount",  F.lit(0.0).cast("decimal(18,4)"))   # placeholder for discount join
        .withColumn("net_revenue",      F.col("revenue") - F.col("discount_amount"))
        .withColumn("_gold_loaded_at",  F.lit(datetime.now(timezone.utc).isoformat()))
    )

    path = f"{gold_path}/fact_orders"
    fact.write.format("delta").partitionBy("reporting_month").mode("overwrite").save(path)
    rows = fact.count()
    logger.info(f"[SilverToGold] fact_orders: {rows:,} rows → {path}")
    return {"table": "fact_orders", "rows": rows, "path": path}


# ── fact_revenue_monthly (materialized rollup) ────────────────────────────────

def build_fact_revenue_monthly(spark, gold_path: str) -> dict:
    """
    Pre-aggregated monthly revenue rollup materialized in Gold.
    Power BI Import mode connects here for Executive KPI Dashboard.
    """
    from pyspark.sql import functions as F

    fact_orders = spark.read.format("delta").load(f"{gold_path}/fact_orders")
    dim_customer = spark.read.format("delta").load(f"{gold_path}/dim_customer")

    monthly = (
        fact_orders
        .join(dim_customer.select("customer_id", "customer_segment", "region"),
              on="customer_id", how="left")
        .groupBy("reporting_month", "customer_segment", "region", "fiscal_year", "fiscal_quarter")
        .agg(
            F.count("order_id").alias("order_count"),
            F.sum("net_revenue").alias("total_net_revenue"),
            F.avg("net_revenue").alias("avg_order_revenue"),
            F.countDistinct("customer_id").alias("active_customers"),
        )
        .withColumn("revenue_per_customer",
                    F.col("total_net_revenue") / F.col("active_customers"))
        .withColumn("_gold_loaded_at", F.lit(datetime.now(timezone.utc).isoformat()))
    )

    path = f"{gold_path}/fact_revenue_monthly"
    monthly.write.format("delta").partitionBy("reporting_month").mode("overwrite").save(path)
    rows = monthly.count()
    logger.info(f"[SilverToGold] fact_revenue_monthly: {rows:,} rows → {path}")
    return {"table": "fact_revenue_monthly", "rows": rows, "path": path}


# ── Orchestrated Run ──────────────────────────────────────────────────────────

def run_silver_to_gold(config: dict) -> list[dict]:
    spark = get_spark()
    base         = config["fabric"]["onelake_path"]
    silver_path  = f"{base}/{config['onelake']['silver']['path']}"
    gold_path    = f"{base}/{config['onelake']['gold']['path']}"

    logger.info("[SilverToGold] Starting Gold layer build...")
    results = []

    results.append(build_dim_date(spark, gold_path))
    results.append(build_dim_customer(spark, silver_path, gold_path))
    results.append(build_fact_orders(spark, silver_path, gold_path))
    results.append(build_fact_revenue_monthly(spark, gold_path))

    logger.info(f"[SilverToGold] Complete. Tables built: {len(results)}")
    return results


if __name__ == "__main__":
    import yaml
    import logging
    logging.basicConfig(level=logging.INFO)
    with open("config/config.yaml") as f:
        config = yaml.safe_load(f)
    results = run_silver_to_gold(config)
    for r in results:
        print(r)
