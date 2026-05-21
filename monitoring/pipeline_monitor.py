"""
pipeline_monitor.py
--------------------
Pipeline health monitoring for the Client Analytics Platform.
Tracks SLA compliance, data freshness, and pipeline run metrics.
Sends alerts to Microsoft Teams and email when SLAs are breached.
Exposes Prometheus metrics for optional Grafana dashboards.
"""

import json
import logging
import smtplib
import time
from datetime import datetime, timedelta, timezone
from email.mime.text import MIMEText
from typing import Optional

import requests

logger = logging.getLogger(__name__)


class PipelineMonitor:
    """
    Monitors pipeline run results and data freshness SLAs.
    Designed to run post-orchestration or on a schedule inside Fabric.
    """

    def __init__(self, config: dict, spark=None):
        self.config = config
        self.spark  = spark
        self.mon_cfg = config.get("monitoring", {})
        self.dq_cfg  = config.get("data_quality", {})
        self.sla_minutes = int(self.mon_cfg.get("pipeline_sla_minutes", 60))
        self.freshness_hours = int(self.dq_cfg.get("freshness_sla_hours", 24))
        self._alerts: list[dict] = []

    # ── Freshness Check ───────────────────────────────────────────────────────

    def check_table_freshness(self, table_path: str, table_name: str,
                               timestamp_col: str = "_gold_loaded_at") -> dict:
        """
        Check if a Gold table was refreshed within the SLA window.
        Returns a dict with status, age_hours, and breach flag.
        """
        if not self.spark:
            return {"table": table_name, "status": "unknown", "reason": "No Spark session"}

        from pyspark.sql import functions as F
        df = self.spark.read.format("delta").load(table_path)
        latest_row = df.agg(F.max(timestamp_col).alias("latest")).collect()[0]
        latest_str = latest_row["latest"]

        if not latest_str:
            result = {
                "table": table_name,
                "status": "stale",
                "age_hours": None,
                "sla_hours": self.freshness_hours,
                "breach": True,
                "reason": "No timestamp found — table may be empty",
            }
        else:
            latest_dt = datetime.fromisoformat(str(latest_str).replace("Z", "+00:00"))
            age_hours = (datetime.now(timezone.utc) - latest_dt).total_seconds() / 3600
            breach    = age_hours > self.freshness_hours
            result = {
                "table":       table_name,
                "status":      "stale" if breach else "fresh",
                "age_hours":   round(age_hours, 2),
                "sla_hours":   self.freshness_hours,
                "breach":      breach,
                "last_loaded": latest_dt.isoformat(),
            }

        if result.get("breach"):
            self._alerts.append({
                "type":    "freshness_breach",
                "table":   table_name,
                "details": result,
                "fired_at": datetime.now(timezone.utc).isoformat(),
            })

        return result

    # ── Pipeline Run SLA Check ────────────────────────────────────────────────

    def check_run_sla(self, run_summary: dict) -> dict:
        """
        Evaluate whether a pipeline run completed within the SLA window.

        Args:
            run_summary: dict from PipelineRun.finalize()
        """
        elapsed_min = run_summary.get("elapsed_sec", 0) / 60
        breach = elapsed_min > self.sla_minutes
        failures = run_summary.get("failures", 0)

        result = {
            "run_id":       run_summary.get("run_id"),
            "elapsed_min":  round(elapsed_min, 2),
            "sla_minutes":  self.sla_minutes,
            "sla_breach":   breach,
            "table_failures": failures,
            "overall_health": "critical" if failures > 0 else
                              ("degraded" if breach else "healthy"),
        }

        if breach or failures > 0:
            self._alerts.append({
                "type":    "run_sla_breach" if breach else "run_failure",
                "details": result,
                "fired_at": datetime.now(timezone.utc).isoformat(),
            })

        return result

    # ── DQ Summary from OneLake ───────────────────────────────────────────────

    def get_dq_summary(self) -> dict:
        """Pull today's DQ check summary from the OneLake DQ report table."""
        if not self.spark:
            return {"status": "unknown"}

        base = self.config["fabric"]["onelake_path"]
        gold = f"{base}/{self.config['onelake']['gold']['path']}"
        report_path = f"{gold}/_dq_reports/dq_results"

        try:
            from pyspark.sql import functions as F
            df = (
                self.spark.read.format("delta").load(report_path)
                .filter(F.col("checked_at") >= F.date_sub(F.current_timestamp(), 1))
            )
            total  = df.count()
            passed = df.filter(F.col("passed") == True).count()
            errors = df.filter(
                (F.col("passed") == False) & (F.col("severity") == "error")
            ).count()

            return {
                "total_checks": total,
                "passed":       passed,
                "failed_errors": errors,
                "pass_rate_pct": round(passed / total * 100, 1) if total > 0 else 0,
                "overall_pass": errors == 0,
            }
        except Exception as exc:
            logger.warning(f"[Monitor] Could not read DQ report: {exc}")
            return {"status": "error", "reason": str(exc)}

    # ── Alert Dispatch ────────────────────────────────────────────────────────

    def dispatch_alerts(self):
        """Send all queued alerts to configured channels (Teams + email)."""
        if not self._alerts:
            logger.info("[Monitor] No alerts to dispatch")
            return

        for alert in self._alerts:
            msg = self._format_alert(alert)
            channels = self.mon_cfg.get("alert_channels", [])

            if "teams_webhook" in channels:
                self._send_teams(msg, title=f"🚨 Pipeline Alert: {alert['type']}")

            if "email" in channels:
                self._send_email(
                    subject=f"[ClientAnalytics] Alert: {alert['type']}",
                    body=msg,
                )

        logger.info(f"[Monitor] Dispatched {len(self._alerts)} alerts")
        self._alerts.clear()

    def _format_alert(self, alert: dict) -> str:
        return (
            f"**Alert Type:** {alert['type']}\n"
            f"**Fired At:** {alert['fired_at']}\n"
            f"**Details:**\n```\n{json.dumps(alert['details'], indent=2)}\n```"
        )

    def _send_teams(self, message: str, title: str = "Pipeline Alert"):
        webhook_url = self.mon_cfg.get("teams_webhook_url")
        if not webhook_url:
            logger.warning("[Monitor] Teams webhook not configured")
            return
        payload = {
            "@type": "MessageCard",
            "@context": "http://schema.org/extensions",
            "themeColor": "FF0000",
            "summary": title,
            "sections": [{"activityTitle": title, "activityText": message, "markdown": True}],
        }
        try:
            resp = requests.post(webhook_url, json=payload, timeout=10)
            resp.raise_for_status()
            logger.info("[Monitor] Teams alert sent")
        except Exception as exc:
            logger.error(f"[Monitor] Teams alert failed: {exc}")

    def _send_email(self, subject: str, body: str):
        email_cfg = self.mon_cfg.get("email_smtp", {})
        if not email_cfg:
            logger.warning("[Monitor] Email SMTP not configured")
            return
        try:
            msg = MIMEText(body)
            msg["Subject"] = subject
            msg["From"]    = email_cfg.get("from_addr", "noreply@analytics.local")
            msg["To"]      = self.dq_cfg.get("alert_email", "")
            with smtplib.SMTP(email_cfg.get("host", "localhost"), email_cfg.get("port", 25)) as s:
                s.send_message(msg)
            logger.info("[Monitor] Email alert sent")
        except Exception as exc:
            logger.error(f"[Monitor] Email alert failed: {exc}")

    # ── Prometheus Metrics ────────────────────────────────────────────────────

    def expose_prometheus_metrics(self, run_summary: dict, dq_summary: dict):
        """Register key metrics with Prometheus client for Grafana dashboards."""
        try:
            from prometheus_client import Gauge, Counter, start_http_server

            pipeline_duration = Gauge(
                "pipeline_run_duration_minutes",
                "Total pipeline run duration in minutes",
            )
            pipeline_failures = Gauge(
                "pipeline_table_failures_total",
                "Number of tables that failed in the latest run",
            )
            dq_pass_rate = Gauge(
                "dq_check_pass_rate_pct",
                "Data quality check pass rate percentage",
            )

            pipeline_duration.set(run_summary.get("elapsed_sec", 0) / 60)
            pipeline_failures.set(run_summary.get("failures", 0))
            dq_pass_rate.set(dq_summary.get("pass_rate_pct", 0))

            port = int(self.mon_cfg.get("prometheus_port", 9090))
            start_http_server(port)
            logger.info(f"[Monitor] Prometheus metrics exposed on :{port}")
        except ImportError:
            logger.warning("[Monitor] prometheus_client not installed — skipping metrics export")

    # ── Full Health Report ────────────────────────────────────────────────────

    def health_report(self, run_summary: Optional[dict] = None) -> dict:
        """
        Generate a full health report combining freshness, DQ, and run SLA status.
        """
        base = self.config["fabric"]["onelake_path"]
        gold = f"{base}/{self.config['onelake']['gold']['path']}"

        freshness_checks = {}
        for tbl in ["dim_customer", "fact_orders", "fact_revenue_monthly"]:
            freshness_checks[tbl] = self.check_table_freshness(
                f"{gold}/{tbl}", tbl
            )

        dq_summary = self.get_dq_summary()
        run_sla    = self.check_run_sla(run_summary) if run_summary else {}

        overall = "healthy"
        if any(c.get("breach") for c in freshness_checks.values()):
            overall = "degraded"
        if not dq_summary.get("overall_pass", True):
            overall = "critical"
        if run_summary and run_summary.get("failures", 0) > 0:
            overall = "critical"

        report = {
            "overall_status":  overall,
            "report_time":     datetime.now(timezone.utc).isoformat(),
            "freshness":       freshness_checks,
            "data_quality":    dq_summary,
            "run_sla":         run_sla,
            "pending_alerts":  len(self._alerts),
        }
        logger.info(f"[Monitor] Health report: {overall.upper()}")
        return report
