"""
pipeline_orchestrator.py
-------------------------
End-to-end orchestration for the Client Analytics Platform.
Runs Bronze ingestion → Silver transformation → Gold modeling → DQ checks
in sequence with error handling, retry logic, and structured logging.

Usage:
    python pipelines/orchestration/pipeline_orchestrator.py --env prod --layer all
    python pipelines/orchestration/pipeline_orchestrator.py --env dev  --layer bronze
    python pipelines/orchestration/pipeline_orchestrator.py --env prod --layer silver gold
"""

import argparse
import json
import logging
import os
import sys
import time
import traceback
from datetime import datetime, timezone
from pathlib import Path

import yaml

# Ensure project root is on path
sys.path.insert(0, str(Path(__file__).resolve().parents[2]))

from pipelines.ingestion.source_connectors import ConnectorFactory, load_config
from pipelines.ingestion.onelake_loader import OneLakeLoader
from pipelines.ingestion.schema_validator import SchemaValidator
from pipelines.transformation.bronze_to_silver import run_bronze_to_silver
from pipelines.transformation.silver_to_gold import run_silver_to_gold
from pipelines.transformation.data_quality_checks import run_dq_checks

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
    datefmt="%Y-%m-%dT%H:%M:%S",
)
logger = logging.getLogger("orchestrator")

# Source → Bronze table mapping
INGESTION_MAP = [
    {"source": "mysql_crm",          "tables": ["customers", "opportunities", "interactions"]},
    {"source": "rest_api_sales",      "tables": ["orders", "products"]},
    {"source": "sharepoint_finance",  "tables": ["finance_raw"]},
    {"source": "flat_files",          "tables": ["flat_file_raw"]},
]


# ── Run Context ───────────────────────────────────────────────────────────────

class PipelineRun:
    def __init__(self, env: str, layers: list[str], config: dict):
        self.env = env
        self.layers = layers
        self.config = config
        self.run_id = f"run_{datetime.now(timezone.utc).strftime('%Y%m%d_%H%M%S')}"
        self.start_time = time.perf_counter()
        self.results: list[dict] = []
        self.status = "running"

    def record(self, layer: str, table: str, rows: int, duration_sec: float, success: bool, error: str = ""):
        self.results.append({
            "run_id": self.run_id,
            "env": self.env,
            "layer": layer,
            "table": table,
            "rows": rows,
            "duration_sec": duration_sec,
            "success": success,
            "error": error,
            "recorded_at": datetime.now(timezone.utc).isoformat(),
        })

    def elapsed(self) -> float:
        return round(time.perf_counter() - self.start_time, 2)

    def finalize(self, status: str = "success"):
        self.status = status
        total_rows = sum(r["rows"] for r in self.results)
        failures   = [r for r in self.results if not r["success"]]
        logger.info(
            f"[Orchestrator] Run {self.run_id} complete | "
            f"status={status} | elapsed={self.elapsed()}s | "
            f"tables={len(self.results)} | rows={total_rows:,} | failures={len(failures)}"
        )
        return {
            "run_id": self.run_id,
            "status": status,
            "elapsed_sec": self.elapsed(),
            "tables_processed": len(self.results),
            "total_rows": total_rows,
            "failures": len(failures),
        }


# ── Retry Decorator ───────────────────────────────────────────────────────────

def with_retry(fn, max_retries: int = 2, backoff: float = 5.0, label: str = ""):
    for attempt in range(max_retries + 1):
        try:
            return fn()
        except Exception as exc:
            if attempt == max_retries:
                logger.error(f"[{label}] Failed after {max_retries + 1} attempts: {exc}")
                raise
            wait = backoff * (2 ** attempt)
            logger.warning(f"[{label}] Attempt {attempt + 1} failed — retrying in {wait}s: {exc}")
            time.sleep(wait)


# ── Bronze Layer ──────────────────────────────────────────────────────────────

def run_bronze_layer(run: PipelineRun):
    logger.info("[Orchestrator] ── Bronze ingestion starting ──")
    loader    = OneLakeLoader(run.config)
    validator = SchemaValidator(run.config)
    run_date  = datetime.now(timezone.utc).strftime("%Y-%m-%d")

    for job in INGESTION_MAP:
        source_name = job["source"]
        try:
            connector = ConnectorFactory.get(source_name, run.config)
        except Exception as exc:
            logger.error(f"[Bronze] Failed to init connector '{source_name}': {exc}")
            run.record("bronze", source_name, 0, 0, False, str(exc))
            continue

        def _ingest():
            t0 = time.perf_counter()
            df = connector.run()

            # Validate before writing
            result = validator.validate(df, source_name=source_name, table_name="raw")
            if not result.passed:
                raise ValueError(f"Schema validation failed: {result.summary()}")

            meta = loader.write(
                df, table_name=f"{source_name}_raw",
                layer="bronze", mode="append",
            )
            return meta, time.perf_counter() - t0

        try:
            meta, duration = with_retry(
                _ingest, max_retries=2, backoff=5.0, label=f"bronze::{source_name}"
            )
            run.record("bronze", source_name, meta["rows_written"], duration, True)
        except Exception as exc:
            logger.error(f"[Bronze] {source_name} failed: {traceback.format_exc()}")
            run.record("bronze", source_name, 0, 0, False, str(exc))

    logger.info("[Orchestrator] ── Bronze ingestion complete ──")


# ── Silver Layer ──────────────────────────────────────────────────────────────

def run_silver_layer(run: PipelineRun):
    logger.info("[Orchestrator] ── Silver transformation starting ──")

    def _transform():
        t0 = time.perf_counter()
        results = run_bronze_to_silver(run.config)
        return results, time.perf_counter() - t0

    try:
        results, duration = with_retry(_transform, max_retries=1, label="silver::transform")
        for r in results:
            run.record("silver", r["table"], r["rows"], duration / len(results), True)
    except Exception as exc:
        logger.error(f"[Silver] Transformation failed: {traceback.format_exc()}")
        run.record("silver", "ALL", 0, 0, False, str(exc))

    logger.info("[Orchestrator] ── Silver transformation complete ──")


# ── Gold Layer ────────────────────────────────────────────────────────────────

def run_gold_layer(run: PipelineRun):
    logger.info("[Orchestrator] ── Gold modeling starting ──")

    def _model():
        t0 = time.perf_counter()
        results = run_silver_to_gold(run.config)
        return results, time.perf_counter() - t0

    try:
        results, duration = with_retry(_model, max_retries=1, label="gold::model")
        for r in results:
            run.record("gold", r["table"], r["rows"], duration / len(results), True)
    except Exception as exc:
        logger.error(f"[Gold] Modeling failed: {traceback.format_exc()}")
        run.record("gold", "ALL", 0, 0, False, str(exc))

    logger.info("[Orchestrator] ── Gold modeling complete ──")


# ── DQ Layer ─────────────────────────────────────────────────────────────────

def run_dq_layer(run: PipelineRun):
    logger.info("[Orchestrator] ── Data quality checks starting ──")
    try:
        from pyspark.sql import SparkSession
        spark = SparkSession.getActiveSession() or SparkSession.builder.getOrCreate()
        t0 = time.perf_counter()
        summary = run_dq_checks(spark, run.config, raise_on_failure=False)
        duration = time.perf_counter() - t0
        run.record("dq", "all_checks", summary["total_checks"], duration,
                   summary["overall_pass"],
                   "" if summary["overall_pass"] else f"{summary['failed_errors']} errors")
    except Exception as exc:
        logger.error(f"[DQ] Checks failed: {traceback.format_exc()}")
        run.record("dq", "all_checks", 0, 0, False, str(exc))

    logger.info("[Orchestrator] ── Data quality checks complete ──")


# ── Main Orchestrator ─────────────────────────────────────────────────────────

def orchestrate(env: str, layers: list[str], config_path: str = "config/config.yaml"):
    config = load_config(config_path)
    config["environment"] = env

    run = PipelineRun(env=env, layers=layers, config=config)
    logger.info(f"[Orchestrator] Starting run {run.run_id} | env={env} | layers={layers}")

    LAYER_RUNNERS = {
        "bronze": run_bronze_layer,
        "silver": run_silver_layer,
        "gold":   run_gold_layer,
        "dq":     run_dq_layer,
    }

    effective_layers = ["bronze", "silver", "gold", "dq"] if "all" in layers else layers
    overall_status = "success"

    for layer in effective_layers:
        runner = LAYER_RUNNERS.get(layer)
        if not runner:
            logger.warning(f"[Orchestrator] Unknown layer '{layer}' — skipping")
            continue
        try:
            runner(run)
        except Exception:
            overall_status = "partial_failure"
            logger.error(f"[Orchestrator] Layer '{layer}' raised an unhandled exception")

    return run.finalize(status=overall_status)


# ── CLI ───────────────────────────────────────────────────────────────────────

if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Client Analytics Platform Orchestrator")
    parser.add_argument("--env",    default="dev",  help="Environment: dev | staging | prod")
    parser.add_argument("--layer",  nargs="+", default=["all"],
                        help="Layers to run: bronze silver gold dq all")
    parser.add_argument("--config", default="config/config.yaml", help="Config file path")
    args = parser.parse_args()

    summary = orchestrate(env=args.env, layers=args.layer, config_path=args.config)
    print("\n" + json.dumps(summary, indent=2))
    sys.exit(0 if summary["status"] == "success" else 1)
