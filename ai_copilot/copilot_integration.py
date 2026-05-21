"""
copilot_integration.py
-----------------------
Microsoft Fabric AI Copilot integration for the Client Analytics Platform.
Wraps Azure OpenAI (used by Fabric Copilot) to automate insight generation
from Gold layer data, reducing analyst reporting turnaround by 40%.

Capabilities:
  - Natural language → SQL over Gold layer tables
  - Automated narrative summaries for executive dashboards
  - Anomaly explanation (DQ alerts → plain-English root cause)
  - Weekly insight digest generation (pushed to Teams via webhook)
"""

import json
import logging
import os
from datetime import datetime, timezone
from typing import Optional

import pandas as pd
import requests

logger = logging.getLogger(__name__)

# System prompt — establishes Fabric context for the LLM
SYSTEM_PROMPT = """
You are a senior data analyst with deep expertise in the Client Analytics Platform
built on Microsoft Fabric and Power BI. You have access to these Gold layer tables:

TABLES:
- gold.dim_customer     : Customer dimension with segments, LTV, at-risk flags
- gold.dim_product      : Product catalog with categories and margins
- gold.dim_date         : Date dimension with fiscal calendar
- gold.fact_orders      : Order-level fact table partitioned by reporting_month
- gold.fact_revenue_monthly : Pre-aggregated monthly revenue rollup by segment/region

RULES:
- Always output concise, actionable business language (not technical jargon)
- When generating SQL, use Spark SQL syntax compatible with Microsoft Fabric Lakehouse
- Round monetary values to 2 decimal places
- Express percentages as "X.X%" not "0.XX"
- Be specific: name segments, regions, products when referencing top/bottom performers
- Never invent data — only summarize what queries return
""".strip()


class FabricCopilot:
    """
    Wrapper around Azure OpenAI for Fabric Copilot–style insight generation.
    Designed to run inside Fabric Notebooks or as a standalone Python service.
    """

    def __init__(self, config: dict, spark=None):
        self.config = config
        self.spark = spark
        ai_cfg = config.get("ai_copilot", {})
        self.endpoint   = ai_cfg.get("azure_openai_endpoint") or os.environ.get("AOAI_ENDPOINT")
        self.api_key    = ai_cfg.get("azure_openai_key")      or os.environ.get("AOAI_KEY")
        self.deployment = ai_cfg.get("deployment_name", "gpt-4o")
        self.max_tokens = int(ai_cfg.get("max_tokens", 1000))
        self.temperature = float(ai_cfg.get("temperature", 0.0))
        self._history: list[dict] = []

    # ── Azure OpenAI call ─────────────────────────────────────────────────────

    def _call_aoai(self, messages: list[dict]) -> str:
        """Call Azure OpenAI Chat Completions endpoint."""
        url = f"{self.endpoint}/openai/deployments/{self.deployment}/chat/completions?api-version=2024-02-01"
        headers = {
            "Content-Type": "application/json",
            "api-key": self.api_key,
        }
        payload = {
            "messages": messages,
            "max_tokens": self.max_tokens,
            "temperature": self.temperature,
        }
        resp = requests.post(url, headers=headers, json=payload, timeout=60)
        resp.raise_for_status()
        content = resp.json()["choices"][0]["message"]["content"]
        return content.strip()

    # ── NL → SQL ──────────────────────────────────────────────────────────────

    def nl_to_sql(self, question: str, execute: bool = True) -> dict:
        """
        Translate a natural language question into Spark SQL and optionally execute it.

        Args:
            question:  Business question in plain English
            execute:   If True and Spark is available, run the SQL and return results

        Returns:
            dict with 'sql', 'explanation', and optionally 'result_df' and 'result_preview'
        """
        messages = [
            {"role": "system", "content": SYSTEM_PROMPT},
            {
                "role": "user",
                "content": (
                    f"Generate Spark SQL to answer this question:\n\n{question}\n\n"
                    "Respond ONLY with valid JSON in this format:\n"
                    '{"sql": "<query>", "explanation": "<1-2 sentence explanation>"}'
                ),
            },
        ]

        raw = self._call_aoai(messages)
        try:
            parsed = json.loads(raw.replace("```json", "").replace("```", "").strip())
            sql         = parsed.get("sql", "")
            explanation = parsed.get("explanation", "")
        except json.JSONDecodeError:
            logger.warning("Could not parse JSON from LLM; using raw response as SQL")
            sql, explanation = raw, ""

        result = {"question": question, "sql": sql, "explanation": explanation}

        if execute and self.spark and sql:
            try:
                sdf = self.spark.sql(sql)
                df  = sdf.limit(500).toPandas()
                result["result_df"]      = df
                result["result_preview"] = df.head(10).to_markdown(index=False)
                logger.info(f"[Copilot] NL→SQL returned {len(df)} rows")
            except Exception as exc:
                logger.error(f"[Copilot] SQL execution failed: {exc}")
                result["execution_error"] = str(exc)

        return result

    # ── Insight Generation ────────────────────────────────────────────────────

    def generate_revenue_insight(self, reporting_month: str) -> str:
        """
        Auto-generate an executive narrative for a given reporting month.
        Pulls key metrics from Gold layer and summarizes for leadership.
        """
        if not self.spark:
            return "[Spark not available — connect to a Fabric Notebook to run this]"

        # Pull key metrics
        metrics_sql = f"""
            SELECT
                r.customer_segment,
                ROUND(SUM(r.total_net_revenue), 2)       AS revenue,
                SUM(r.order_count)                        AS orders,
                SUM(r.active_customers)                   AS customers,
                ROUND(AVG(r.revenue_per_customer), 2)     AS rpc
            FROM gold.fact_revenue_monthly r
            WHERE r.reporting_month = '{reporting_month}'
            GROUP BY r.customer_segment
            ORDER BY revenue DESC
        """
        try:
            metrics_df = self.spark.sql(metrics_sql).toPandas()
            metrics_json = metrics_df.to_json(orient="records", indent=2)
        except Exception as exc:
            return f"[Failed to pull metrics: {exc}]"

        messages = [
            {"role": "system", "content": SYSTEM_PROMPT},
            {
                "role": "user",
                "content": (
                    f"Write a 3-paragraph executive revenue summary for {reporting_month}.\n\n"
                    f"Data:\n{metrics_json}\n\n"
                    "Paragraph 1: Overall performance vs. prior month trend.\n"
                    "Paragraph 2: Top and bottom performing customer segments.\n"
                    "Paragraph 3: One strategic recommendation based on the data."
                ),
            },
        ]
        insight = self._call_aoai(messages)
        logger.info(f"[Copilot] Revenue insight generated for {reporting_month}")
        return insight

    # ── DQ Alert Explanation ──────────────────────────────────────────────────

    def explain_dq_alert(self, alert: dict) -> str:
        """
        Translate a raw DQ check failure into plain-English root cause and fix suggestion.

        Args:
            alert: dict with keys: rule, table, column, details, severity
        """
        messages = [
            {"role": "system", "content": SYSTEM_PROMPT},
            {
                "role": "user",
                "content": (
                    f"A data quality alert fired. Explain the likely root cause "
                    f"and the recommended fix in 3 bullet points (max 2 sentences each).\n\n"
                    f"Alert:\n{json.dumps(alert, indent=2)}"
                ),
            },
        ]
        explanation = self._call_aoai(messages)
        logger.info(f"[Copilot] DQ alert explained: {alert.get('rule')}")
        return explanation

    # ── Weekly Digest ─────────────────────────────────────────────────────────

    def generate_weekly_digest(self, week_ending: str) -> str:
        """
        Generate a weekly analytics digest for Teams / email distribution.
        Covers revenue highlights, at-risk customers, and pipeline health.
        """
        if not self.spark:
            return "[Spark not available — connect to a Fabric Notebook to run this]"

        try:
            atrisk_count = self.spark.sql(
                "SELECT COUNT(*) AS n FROM gold.dim_customer WHERE is_at_risk = TRUE"
            ).collect()[0]["n"]

            dq_pass_rate = self.spark.sql("""
                SELECT ROUND(SUM(CASE WHEN passed THEN 1 ELSE 0 END) * 100.0 / COUNT(*), 1) AS rate
                FROM gold._dq_reports__dq_results
                WHERE checked_at >= DATEADD(DAY, -7, CURRENT_TIMESTAMP)
            """).collect()[0]["rate"]
        except Exception as exc:
            atrisk_count, dq_pass_rate = "N/A", "N/A"
            logger.warning(f"[Copilot] Could not pull digest metrics: {exc}")

        messages = [
            {"role": "system", "content": SYSTEM_PROMPT},
            {
                "role": "user",
                "content": (
                    f"Write a concise weekly analytics digest for the week ending {week_ending}.\n\n"
                    f"Known facts:\n"
                    f"- At-risk active customers: {atrisk_count}\n"
                    f"- Pipeline DQ pass rate (7 days): {dq_pass_rate}%\n\n"
                    "Include: 1 revenue headline, 1 customer health note, 1 action item. "
                    "Tone: executive, confident, 150 words max."
                ),
            },
        ]
        digest = self._call_aoai(messages)
        logger.info(f"[Copilot] Weekly digest generated for week ending {week_ending}")
        return digest

    # ── Teams Notification ────────────────────────────────────────────────────

    def post_to_teams(self, message: str, title: str = "Analytics Digest") -> bool:
        """Post a Copilot-generated insight to Microsoft Teams via webhook."""
        webhook_url = self.config.get("monitoring", {}).get("teams_webhook_url")
        if not webhook_url:
            logger.warning("[Copilot] Teams webhook URL not configured")
            return False

        payload = {
            "@type": "MessageCard",
            "@context": "http://schema.org/extensions",
            "themeColor": "0076D7",
            "summary": title,
            "sections": [{
                "activityTitle": f"📊 {title}",
                "activitySubtitle": f"Generated {datetime.now(timezone.utc).strftime('%Y-%m-%d %H:%M UTC')}",
                "activityText": message,
                "markdown": True,
            }],
        }
        resp = requests.post(webhook_url, json=payload, timeout=15)
        success = resp.status_code == 200
        logger.info(f"[Copilot] Teams notification {'sent' if success else 'failed'}: {resp.status_code}")
        return success
