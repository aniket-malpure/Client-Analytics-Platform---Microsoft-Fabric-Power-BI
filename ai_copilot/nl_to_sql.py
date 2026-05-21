"""
nl_to_sql.py
-------------
Standalone Natural Language → SQL translation service for the Client Analytics Platform.
Exposes a simple API that non-technical analysts can call from Fabric Notebooks
or via the Power BI Q&A integration to query Gold layer tables in plain English.

Features:
  - Schema-aware prompt construction (auto-reads Gold table schemas)
  - Query validation before execution (EXPLAIN plan check)
  - Result caching (in-memory, TTL-based) to avoid redundant Spark queries
  - Query audit logging to OneLake for usage analytics
"""

import hashlib
import json
import logging
import time
from datetime import datetime, timezone
from typing import Optional

import pandas as pd
import requests

logger = logging.getLogger(__name__)

# ── Gold Schema Context (embedded — keep in sync with gold_schema.sql) ─────────

GOLD_SCHEMA_CONTEXT = """
Available Gold layer tables in Microsoft Fabric Lakehouse:

1. gold.dim_customer
   Columns: customer_id (BIGINT), email, full_name, status, region,
            customer_tier (enterprise|growth|starter), customer_segment (Platinum|Gold|Silver|Bronze),
            customer_age_days, is_active (BOOL), is_at_risk (BOOL),
            total_orders, lifetime_value (DECIMAL), avg_order_value,
            first_order_date, last_order_date, days_since_last_order, reporting_month

2. gold.dim_product
   Columns: product_id, product_name, category, sub_category,
            unit_cost (DECIMAL), unit_price (DECIMAL), margin_pct (DECIMAL),
            is_active (BOOL), launched_date

3. gold.dim_date
   Columns: date_key (INT YYYYMMDD), full_date (DATE), day_of_week, day_name,
            day_of_month, week_of_year, month_num, month_name, quarter, quarter_label,
            year, year_month (yyyy-MM), is_weekend, is_business_day,
            fiscal_year, fiscal_quarter (FQ1–FQ4)

4. gold.fact_orders
   Columns: order_id, customer_id (FK→dim_customer), product_id (FK→dim_product),
            date_key (FK→dim_date), order_date, quantity, unit_price,
            line_total, discount_amount, net_revenue, status, is_completed,
            fiscal_year, fiscal_quarter, reporting_month

5. gold.fact_revenue_monthly (pre-aggregated rollup)
   Columns: reporting_month (yyyy-MM), customer_segment, region, fiscal_year,
            fiscal_quarter, order_count, total_net_revenue, avg_order_revenue,
            active_customers, revenue_per_customer

6. gold._dq_reports__dq_results (pipeline monitoring)
   Columns: rule, table, column, passed (BOOL), details, severity, checked_at
"""

NL_TO_SQL_SYSTEM_PROMPT = f"""
You are a Spark SQL expert for a Microsoft Fabric Lakehouse analytics platform.
Your job is to translate business questions into accurate, efficient Spark SQL queries.

{GOLD_SCHEMA_CONTEXT}

RULES:
- Use Spark SQL syntax only (no T-SQL, no BigQuery SQL)
- Always qualify table names with schema prefix (e.g. gold.fact_orders)
- For monetary columns, use ROUND(..., 2)
- For percentage calculations, multiply by 100.0 and round to 1 decimal
- Use LIMIT 100 on exploratory queries unless the user asks for all rows
- Prefer fact_revenue_monthly for aggregated revenue queries (faster than scanning fact_orders)
- Always include an ORDER BY clause for ranked/top-N queries
- Use WITH (CTE) for multi-step calculations
- Output ONLY a JSON object: {{"sql": "<query>", "explanation": "<1-sentence plain English summary>", "confidence": <0.0-1.0>}}
""".strip()


class NLToSQLService:
    """
    Natural language to Spark SQL translation service.
    Designed to run inside Microsoft Fabric Notebooks or as a REST microservice.
    """

    CACHE_TTL_SECONDS = 300     # Cache query results for 5 minutes

    def __init__(self, config: dict, spark=None):
        self.config = config
        self.spark  = spark
        ai_cfg = config.get("ai_copilot", {})
        self.endpoint   = ai_cfg.get("azure_openai_endpoint")
        self.api_key    = ai_cfg.get("azure_openai_key")
        self.deployment = ai_cfg.get("deployment_name", "gpt-4o")
        self.max_tokens = int(ai_cfg.get("max_tokens", 800))
        self._cache: dict[str, dict] = {}   # {hash: {result, expires_at}}
        self._audit_log: list[dict] = []

    # ── Cache ──────────────────────────────────────────────────────────────────

    def _cache_key(self, question: str) -> str:
        return hashlib.md5(question.strip().lower().encode()).hexdigest()

    def _cache_get(self, key: str) -> Optional[dict]:
        entry = self._cache.get(key)
        if entry and entry["expires_at"] > time.time():
            logger.debug(f"[NLtoSQL] Cache hit: {key}")
            return entry["result"]
        return None

    def _cache_set(self, key: str, result: dict):
        self._cache[key] = {
            "result":     result,
            "expires_at": time.time() + self.CACHE_TTL_SECONDS,
        }

    # ── AOAI Call ─────────────────────────────────────────────────────────────

    def _translate(self, question: str, extra_context: str = "") -> dict:
        user_msg = f"Question: {question}"
        if extra_context:
            user_msg += f"\n\nAdditional context: {extra_context}"

        headers = {
            "Content-Type": "application/json",
            "api-key": self.api_key,
        }
        payload = {
            "messages": [
                {"role": "system", "content": NL_TO_SQL_SYSTEM_PROMPT},
                {"role": "user",   "content": user_msg},
            ],
            "max_tokens": self.max_tokens,
            "temperature": 0.0,
        }
        url = (
            f"{self.endpoint}/openai/deployments/{self.deployment}"
            f"/chat/completions?api-version=2024-02-01"
        )
        resp = requests.post(url, headers=headers, json=payload, timeout=45)
        resp.raise_for_status()
        raw = resp.json()["choices"][0]["message"]["content"].strip()

        try:
            parsed = json.loads(raw.replace("```json", "").replace("```", "").strip())
        except json.JSONDecodeError:
            logger.warning("[NLtoSQL] LLM did not return valid JSON; treating raw output as SQL")
            parsed = {"sql": raw, "explanation": "", "confidence": 0.5}

        return parsed

    # ── Query Validation ──────────────────────────────────────────────────────

    def _validate_sql(self, sql: str) -> tuple[bool, str]:
        """Run EXPLAIN on the generated SQL to catch syntax errors before execution."""
        if not self.spark:
            return True, ""
        try:
            self.spark.sql(f"EXPLAIN {sql}")
            return True, ""
        except Exception as exc:
            return False, str(exc)

    # ── Main Query Method ─────────────────────────────────────────────────────

    def query(
        self,
        question: str,
        extra_context: str = "",
        execute: bool = True,
        max_rows: int = 500,
    ) -> dict:
        """
        Translate a plain-English question to SQL and optionally execute it.

        Args:
            question:      Business question (e.g. "What are top 5 regions by revenue this month?")
            extra_context: Optional additional context to inject into prompt
            execute:       Run the SQL against the Gold lakehouse if Spark is available
            max_rows:      Max rows to return in result DataFrame

        Returns:
            dict: sql, explanation, confidence, result_df (if executed), error (if any)
        """
        cache_key = self._cache_key(question + extra_context)
        cached = self._cache_get(cache_key)
        if cached and not execute:
            return cached

        start = time.perf_counter()

        # Translate
        parsed = self._translate(question, extra_context)
        sql         = parsed.get("sql", "")
        explanation = parsed.get("explanation", "")
        confidence  = float(parsed.get("confidence", 0.5))

        result = {
            "question":    question,
            "sql":         sql,
            "explanation": explanation,
            "confidence":  confidence,
            "executed":    False,
            "result_df":   None,
            "error":       None,
        }

        # Validate
        valid, err = self._validate_sql(sql)
        if not valid:
            result["error"] = f"SQL validation failed: {err}"
            logger.warning(f"[NLtoSQL] Invalid SQL generated: {err}")
            self._audit(question, sql, success=False, error=err, duration=time.perf_counter() - start)
            return result

        # Execute
        if execute and self.spark and sql:
            try:
                df = self.spark.sql(sql).limit(max_rows).toPandas()
                result["result_df"] = df
                result["executed"]  = True
                result["row_count"] = len(df)
                logger.info(f"[NLtoSQL] Executed — {len(df)} rows returned")
            except Exception as exc:
                result["error"] = str(exc)
                logger.error(f"[NLtoSQL] Execution error: {exc}")

        duration = time.perf_counter() - start
        result["duration_sec"] = round(duration, 3)

        self._cache_set(cache_key, result)
        self._audit(question, sql, success=result["error"] is None, duration=duration)

        return result

    # ── Bulk Q&A ──────────────────────────────────────────────────────────────

    def batch_query(self, questions: list[str]) -> list[dict]:
        """Run multiple questions sequentially and return all results."""
        return [self.query(q) for q in questions]

    # ── Audit Logging ─────────────────────────────────────────────────────────

    def _audit(self, question: str, sql: str, success: bool, duration: float, error: str = ""):
        entry = {
            "question":    question[:500],
            "sql":         sql[:2000],
            "success":     success,
            "error":       error[:500] if error else "",
            "duration_sec": round(duration, 3),
            "queried_at":  datetime.now(timezone.utc).isoformat(),
        }
        self._audit_log.append(entry)

    def flush_audit_log(self, onelake_path: str):
        """Persist the in-memory audit log to a Delta table in OneLake."""
        if not self.spark or not self._audit_log:
            return
        df = pd.DataFrame(self._audit_log)
        sdf = self.spark.createDataFrame(df)
        sdf.write.format("delta").mode("append").option("mergeSchema", "true").save(
            f"{onelake_path}/gold/_nl_to_sql_audit"
        )
        logger.info(f"[NLtoSQL] Flushed {len(self._audit_log)} audit entries")
        self._audit_log.clear()

    # ── Interactive Helper ────────────────────────────────────────────────────

    def explain_result(self, question: str, result_df: pd.DataFrame) -> str:
        """Generate a plain-English summary of a query result using AOAI."""
        sample = result_df.head(20).to_markdown(index=False)
        headers = {
            "Content-Type": "application/json",
            "api-key": self.api_key,
        }
        payload = {
            "messages": [
                {"role": "system", "content": NL_TO_SQL_SYSTEM_PROMPT},
                {
                    "role": "user",
                    "content": (
                        f"Question asked: {question}\n\n"
                        f"Query result (first 20 rows):\n{sample}\n\n"
                        "Summarize the key insight in 2-3 sentences for a business executive. "
                        "Be specific — include numbers."
                    ),
                },
            ],
            "max_tokens": 300,
            "temperature": 0.2,
        }
        url = (
            f"{self.endpoint}/openai/deployments/{self.deployment}"
            f"/chat/completions?api-version=2024-02-01"
        )
        resp = requests.post(url, headers=headers, json=payload, timeout=30)
        resp.raise_for_status()
        return resp.json()["choices"][0]["message"]["content"].strip()


# ── Convenience wrapper for Fabric Notebooks ──────────────────────────────────

def ask(question: str, config_path: str = "config/config.yaml") -> pd.DataFrame:
    """
    One-liner for Fabric Notebook use:
        from ai_copilot.nl_to_sql import ask
        df = ask("What are the top 10 customers by revenue this quarter?")
    """
    import yaml
    from pyspark.sql import SparkSession

    with open(config_path) as f:
        config = yaml.safe_load(f)

    spark = SparkSession.getActiveSession()
    service = NLToSQLService(config, spark=spark)
    result = service.query(question)

    if result.get("error"):
        raise RuntimeError(f"Query failed: {result['error']}\nSQL: {result['sql']}")

    print(f"📝 SQL:\n{result['sql']}\n")
    print(f"💡 {result['explanation']}\n")
    return result.get("result_df", pd.DataFrame())
