"""
FinTech Fraud Detection Pipeline
=================================
Airflow DAG: fraud_reconciliation_etl

Schedule: Every 6 hours  (0 */6 * * *)

Purpose:
  1. Move validated (non-fraud) transactions from the staging table into the
     Parquet Data Warehouse (already done by Spark, so this step verifies counts).
  2. Calculate a Reconciliation Report:
       Total Ingress Amount  vs  Validated Amount  vs  Fraud Amount
  3. Produce a daily "Fraud by Merchant Category" summary.
  4. Export a human-readable reconciliation report as a text file.

Event-time awareness:
  All aggregations use the `timestamp` column (event time) from the source
  records, NOT the `processed_at` / `loaded_at` columns, so late-arriving
  data is attributed to the correct business period.
"""

from __future__ import annotations

import os
import logging
from datetime import datetime, timedelta, timezone
from pathlib import Path

import psycopg2
import psycopg2.extras
from airflow import DAG
from airflow.operators.python import PythonOperator

log = logging.getLogger(__name__)

# ── DB config (same env vars used by Spark job) ────────────────────────────
PG_HOST = os.getenv("POSTGRES_HOST", "postgres")
PG_PORT = int(os.getenv("POSTGRES_PORT", "5432"))
PG_DB   = os.getenv("POSTGRES_DB", "fraud_db")
PG_USER = os.getenv("POSTGRES_USER", "fraud_user")
PG_PASS = os.getenv("POSTGRES_PASSWORD", "fraud_pass")

REPORT_DIR = Path("/opt/airflow/data/reports")
REPORT_DIR.mkdir(parents=True, exist_ok=True)


def get_conn():
    return psycopg2.connect(
        host=PG_HOST, port=PG_PORT, dbname=PG_DB,
        user=PG_USER, password=PG_PASS,
    )


# ── Task 1: Compute reconciliation metrics ─────────────────────────────────
def compute_reconciliation(**context):
    """
    Pulls 6-hour window stats from all_transactions.
    Uses event_time (the `timestamp` column) to define the window boundary,
    not the Airflow logical_date, ensuring historical accuracy.
    """
    exec_dt: datetime = context["logical_date"]
    window_end   = exec_dt.replace(tzinfo=timezone.utc)
    window_start = window_end - timedelta(hours=6)
    period_label = f"{window_start.strftime('%Y-%m-%dT%H:%M')} → {window_end.strftime('%Y-%m-%dT%H:%M')} UTC"

    log.info("Reconciliation window: %s", period_label)

    with get_conn() as conn:
        with conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:

            # Total ingress (all records in event-time window)
            cur.execute("""
                SELECT
                    COUNT(*)          AS total_count,
                    COALESCE(SUM(amount), 0) AS total_amount
                FROM all_transactions
                WHERE timestamp >= %s AND timestamp < %s
            """, (window_start, window_end))
            total = cur.fetchone()

            # Validated (non-fraud)
            cur.execute("""
                SELECT
                    COUNT(*)          AS v_count,
                    COALESCE(SUM(amount), 0) AS v_amount
                FROM all_transactions
                WHERE timestamp >= %s AND timestamp < %s
                  AND is_fraud = FALSE
            """, (window_start, window_end))
            validated = cur.fetchone()

            # Fraud
            cur.execute("""
                SELECT
                    COUNT(*)          AS f_count,
                    COALESCE(SUM(amount), 0) AS f_amount
                FROM all_transactions
                WHERE timestamp >= %s AND timestamp < %s
                  AND is_fraud = TRUE
            """, (window_start, window_end))
            fraud = cur.fetchone()

    total_count  = total["total_count"]
    total_amount = float(total["total_amount"])
    v_count      = validated["v_count"]
    v_amount     = float(validated["v_amount"])
    f_count      = fraud["f_count"]
    f_amount     = float(fraud["f_amount"])
    fraud_rate   = round(100 * f_count / total_count, 2) if total_count else 0.0

    metrics = {
        "period_label": period_label,
        "total_count":  total_count,
        "total_amount": total_amount,
        "v_count":      v_count,
        "v_amount":     v_amount,
        "f_count":      f_count,
        "f_amount":     f_amount,
        "fraud_rate":   fraud_rate,
    }
    context["ti"].xcom_push(key="recon_metrics", value=metrics)
    log.info(
        "Reconciliation computed | total=%d ($%.2f) | validated=%d ($%.2f) "
        "| fraud=%d ($%.2f) | fraud_rate=%.2f%%",
        total_count, total_amount, v_count, v_amount,
        f_count, f_amount, fraud_rate,
    )
    return metrics


# ── Task 2: Save reconciliation report to PostgreSQL ──────────────────────
def save_reconciliation_to_db(**context):
    metrics = context["ti"].xcom_pull(key="recon_metrics", task_ids="compute_reconciliation")
    with get_conn() as conn:
        with conn.cursor() as cur:
            cur.execute("""
                INSERT INTO reconciliation_reports (
                    report_period, total_ingress_count, total_ingress_amount,
                    validated_count, validated_amount,
                    fraud_count, fraud_amount, fraud_rate_pct
                ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s)
            """, (
                metrics["period_label"],
                metrics["total_count"], metrics["total_amount"],
                metrics["v_count"], metrics["v_amount"],
                metrics["f_count"], metrics["f_amount"],
                metrics["fraud_rate"],
            ))
        conn.commit()
    log.info("Reconciliation report saved to PostgreSQL.")


# ── Task 3: Merchant fraud summary ─────────────────────────────────────────
def compute_merchant_fraud_summary(**context):
    """
    Aggregates fraud_alerts by merchant_category for the current calendar day
    using event time (timestamp), then upserts into merchant_fraud_summary.
    """
    exec_dt: datetime = context["logical_date"]
    report_date = exec_dt.date()

    with get_conn() as conn:
        with conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
            cur.execute("""
                SELECT
                    merchant_category,
                    COUNT(*)          AS fraud_count,
                    SUM(amount)       AS total_fraud_amount
                FROM fraud_alerts
                WHERE DATE(timestamp) = %s
                GROUP BY merchant_category
                ORDER BY fraud_count DESC
            """, (report_date,))
            rows = cur.fetchall()

        if not rows:
            log.info("No fraud alerts found for %s — skipping merchant summary.", report_date)
            context["ti"].xcom_push(key="merchant_summary", value=[])
            return

        with conn.cursor() as cur:
            for row in rows:
                cur.execute("""
                    INSERT INTO merchant_fraud_summary
                        (report_date, merchant_category, fraud_count, total_fraud_amount)
                    VALUES (%s, %s, %s, %s)
                    ON CONFLICT (report_date, merchant_category) DO UPDATE SET
                        fraud_count        = EXCLUDED.fraud_count,
                        total_fraud_amount = EXCLUDED.total_fraud_amount,
                        generated_at       = NOW()
                """, (report_date, row["merchant_category"],
                      row["fraud_count"], float(row["total_fraud_amount"])))
        conn.commit()

    summary = [dict(r) for r in rows]
    context["ti"].xcom_push(key="merchant_summary", value=summary)
    log.info("Merchant fraud summary saved for %s: %d categories.", report_date, len(summary))


# ── Task 4: Export human-readable text report ──────────────────────────────
def export_text_report(**context):
    """
    Generates a formatted text reconciliation report and writes it to
    /opt/airflow/data/reports/reconciliation_<timestamp>.txt
    This is the primary analytical deliverable for this pipeline run.
    """
    metrics = context["ti"].xcom_pull(key="recon_metrics",      task_ids="compute_reconciliation")
    summary = context["ti"].xcom_pull(key="merchant_summary",   task_ids="compute_merchant_fraud_summary")
    run_ts  = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S UTC")

    sep  = "═" * 62
    sep2 = "─" * 62

    lines = [
        sep,
        "   FINTECH FRAUD DETECTION — RECONCILIATION REPORT",
        sep,
        f"  Generated     : {run_ts}",
        f"  Report Period : {metrics['period_label']}",
        sep2,
        "",
        "  TRANSACTION VOLUME SUMMARY",
        sep2,
        f"  {'Metric':<30} {'Count':>8}   {'Amount (USD)':>14}",
        sep2,
        f"  {'Total Ingress':<30} {metrics['total_count']:>8,}   ${metrics['total_amount']:>13,.2f}",
        f"  {'Validated (Non-Fraud)':<30} {metrics['v_count']:>8,}   ${metrics['v_amount']:>13,.2f}",
        f"  {'Flagged as Fraud':<30} {metrics['f_count']:>8,}   ${metrics['f_amount']:>13,.2f}",
        sep2,
        f"  {'Fraud Rate':<30} {metrics['fraud_rate']:>7.2f}%",
        "",
        "  RECONCILIATION CHECK",
        sep2,
        f"  Validated + Fraud = ${metrics['v_amount'] + metrics['f_amount']:,.2f}  "
        f"(Expected: ${metrics['total_amount']:,.2f})",
    ]

    discrepancy = abs(metrics["total_amount"] - metrics["v_amount"] - metrics["f_amount"])
    if discrepancy < 0.01:
        lines.append("  ✅ Amounts reconcile correctly (discrepancy < $0.01)")
    else:
        lines.append(f"  ⚠️  Discrepancy detected: ${discrepancy:,.2f}")

    lines += [
        "",
        "  FRAUD ATTEMPTS BY MERCHANT CATEGORY",
        sep2,
        f"  {'Rank':<5} {'Category':<22} {'Fraud Count':>12} {'Total Amount':>14}",
        sep2,
    ]

    if summary:
        for i, row in enumerate(summary, 1):
            lines.append(
                f"  {i:<5} {row['merchant_category']:<22} "
                f"{int(row['fraud_count']):>12,}   "
                f"${float(row['total_fraud_amount']):>12,.2f}"
            )
    else:
        lines.append("  No fraud detected in this reporting period.")

    lines += ["", sep, "  END OF REPORT", sep, ""]

    report_text = "\n".join(lines)

    # Write to file
    filename = REPORT_DIR / f"reconciliation_{datetime.now(timezone.utc).strftime('%Y%m%d_%H%M%S')}.txt"
    filename.write_text(report_text)

    # Also print to Airflow task log for visibility
    log.info("\n%s", report_text)
    log.info("Report written to: %s", filename)


# ── DAG definition ─────────────────────────────────────────────────────────
default_args = {
    "owner":            "fraud-pipeline",
    "depends_on_past":  False,
    "retries":          2,
    "retry_delay":      timedelta(minutes=5),
    "email_on_failure": False,
}

with DAG(
    dag_id="fraud_reconciliation_etl",
    description="6-hourly reconciliation ETL: ingress vs validated vs fraud amounts",
    schedule_interval="0 */6 * * *",
    start_date=datetime(2025, 1, 1, tzinfo=timezone.utc),
    catchup=False,
    default_args=default_args,
    tags=["fraud", "fintech", "etl", "reconciliation"],
) as dag:

    t1 = PythonOperator(
        task_id="compute_reconciliation",
        python_callable=compute_reconciliation,
    )

    t2 = PythonOperator(
        task_id="save_reconciliation_to_db",
        python_callable=save_reconciliation_to_db,
    )

    t3 = PythonOperator(
        task_id="compute_merchant_fraud_summary",
        python_callable=compute_merchant_fraud_summary,
    )

    t4 = PythonOperator(
        task_id="export_text_report",
        python_callable=export_text_report,
    )

    # Task dependencies
    t1 >> [t2, t3] >> t4
