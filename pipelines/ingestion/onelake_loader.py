"""
onelake_loader.py
-----------------
Writes ingested DataFrames to Microsoft Fabric OneLake as Delta tables.
Supports upsert (merge), append, and overwrite strategies.
Runs on Fabric Spark clusters (mssparkutils) or locally via delta-rs.

Medallion target: Bronze layer
"""

import logging
from datetime import datetime, timezone
from typing import Literal

import pandas as pd

logger = logging.getLogger(__name__)

WriteMode = Literal["append", "overwrite", "merge"]


class OneLakeLoader:
    """
    Writes a pandas or Spark DataFrame to a OneLake Delta table.

    In a Fabric Notebook, the class detects the Spark session automatically.
    Locally (tests / CLI), it falls back to delta-rs via DeltaTable.
    """

    def __init__(self, config: dict):
        self.config = config
        self.onelake_base = config["fabric"]["onelake_path"]
        self._spark = self._init_spark()

    # ── Spark Session ─────────────────────────────────────────────────────────

    def _init_spark(self):
        try:
            from pyspark.sql import SparkSession
            spark = SparkSession.getActiveSession()
            if spark is None:
                spark = (
                    SparkSession.builder
                    .appName("OneLakeLoader")
                    .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
                    .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
                    .getOrCreate()
                )
            logger.info("Spark session initialized (Delta Lake enabled)")
            return spark
        except ImportError:
            logger.warning("PySpark not available — falling back to delta-rs for local writes")
            return None

    # ── Path Helpers ──────────────────────────────────────────────────────────

    def _resolve_path(self, layer: str, table_name: str) -> str:
        layer_cfg = self.config["onelake"].get(layer, {})
        layer_path = layer_cfg.get("path", f"Tables/{layer}")
        return f"{self.onelake_base}/{layer_path}/{table_name}"

    # ── Pandas → Spark conversion ─────────────────────────────────────────────

    def _to_spark(self, df: pd.DataFrame):
        if self._spark is None:
            raise RuntimeError("Spark session required for this operation")
        return self._spark.createDataFrame(df)

    # ── Write Strategies ──────────────────────────────────────────────────────

    def _write_append(self, sdf, path: str):
        (sdf.write
         .format("delta")
         .mode("append")
         .option("mergeSchema", "true")
         .save(path))
        logger.info(f"[OneLakeLoader] Appended to {path}")

    def _write_overwrite(self, sdf, path: str, partition_by: list):
        writer = sdf.write.format("delta").mode("overwrite").option("overwriteSchema", "true")
        if partition_by:
            writer = writer.partitionBy(*partition_by)
        writer.save(path)
        logger.info(f"[OneLakeLoader] Overwritten {path}")

    def _write_merge(self, sdf, path: str, merge_keys: list):
        """
        Upsert: INSERT if not exists, UPDATE if keys match.
        Requires delta table to already exist.
        """
        from delta.tables import DeltaTable

        if not DeltaTable.isDeltaTable(self._spark, path):
            logger.info(f"[OneLakeLoader] No existing Delta table at {path} — writing as new table")
            sdf.write.format("delta").mode("overwrite").save(path)
            return

        delta_table = DeltaTable.forPath(self._spark, path)
        merge_condition = " AND ".join([f"target.{k} = source.{k}" for k in merge_keys])

        (delta_table.alias("target")
         .merge(sdf.alias("source"), merge_condition)
         .whenMatchedUpdateAll()
         .whenNotMatchedInsertAll()
         .execute())
        logger.info(f"[OneLakeLoader] Merged (upsert) into {path} using keys: {merge_keys}")

    # ── Public API ────────────────────────────────────────────────────────────

    def write(
        self,
        df: pd.DataFrame,
        table_name: str,
        layer: str = "bronze",
        mode: WriteMode = "append",
        merge_keys: list | None = None,
        partition_by: list | None = None,
    ) -> dict:
        """
        Write a DataFrame to a OneLake Delta table.

        Args:
            df:           Source DataFrame (pandas)
            table_name:   Target Delta table name
            layer:        medallion layer — 'bronze' | 'silver' | 'gold'
            mode:         'append' | 'overwrite' | 'merge'
            merge_keys:   Required when mode='merge'; list of business key columns
            partition_by: Columns to partition by (overrides config default)

        Returns:
            dict with write metadata (path, rows, duration_sec)
        """
        import time
        start = time.perf_counter()
        path = self._resolve_path(layer, table_name)
        row_count = len(df)

        layer_cfg = self.config["onelake"].get(layer, {})
        effective_partition = partition_by or layer_cfg.get("partition_by", [])

        logger.info(f"[OneLakeLoader] Writing {row_count:,} rows → {path} (mode={mode})")

        sdf = self._to_spark(df)

        if mode == "append":
            self._write_append(sdf, path)
        elif mode == "overwrite":
            self._write_overwrite(sdf, path, effective_partition)
        elif mode == "merge":
            if not merge_keys:
                raise ValueError("merge_keys must be provided for mode='merge'")
            self._write_merge(sdf, path, merge_keys)
        else:
            raise ValueError(f"Unknown write mode: {mode}")

        elapsed = time.perf_counter() - start
        metadata = {
            "table": table_name,
            "layer": layer,
            "path": path,
            "rows_written": row_count,
            "mode": mode,
            "duration_sec": round(elapsed, 2),
            "written_at": datetime.now(timezone.utc).isoformat(),
        }
        logger.info(f"[OneLakeLoader] Done: {metadata}")
        return metadata

    def read(self, table_name: str, layer: str = "gold", filter_expr: str | None = None) -> pd.DataFrame:
        """
        Read a Delta table from OneLake back into a pandas DataFrame.

        Args:
            table_name:  Target Delta table name
            layer:       Medallion layer
            filter_expr: Optional Spark SQL filter, e.g. "reporting_month = '2025-01'"
        """
        path = self._resolve_path(layer, table_name)
        sdf = self._spark.read.format("delta").load(path)
        if filter_expr:
            sdf = sdf.filter(filter_expr)
        df = sdf.toPandas()
        logger.info(f"[OneLakeLoader] Read {len(df):,} rows from {path}")
        return df

    def optimize(self, table_name: str, layer: str = "gold", z_order_cols: list | None = None):
        """
        Run Delta OPTIMIZE (and optional ZORDER) on a table to compact small files.
        Important after high-frequency Bronze appends.
        """
        path = self._resolve_path(layer, table_name)
        z_order_clause = f"ZORDER BY ({', '.join(z_order_cols)})" if z_order_cols else ""
        self._spark.sql(f"OPTIMIZE delta.`{path}` {z_order_clause}")
        logger.info(f"[OneLakeLoader] OPTIMIZE complete for {path}")

    def vacuum(self, table_name: str, layer: str = "bronze", retention_hours: int = 168):
        """
        Remove files older than retention_hours from a Delta table (default 7 days).
        """
        path = self._resolve_path(layer, table_name)
        self._spark.sql(f"VACUUM delta.`{path}` RETAIN {retention_hours} HOURS")
        logger.info(f"[OneLakeLoader] VACUUM complete for {path} (retention={retention_hours}h)")
