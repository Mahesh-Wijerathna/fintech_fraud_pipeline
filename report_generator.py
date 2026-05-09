"""
FinTech Fraud Detection Pipeline
=================================
Analytic Report Generator

Connects to PostgreSQL and generates:
  1. fraud_by_merchant_category.csv  — Fraud attempts breakdown
  2. reconciliation_summary.csv      — Ingress vs Validated amounts
  3. Full console report

Run this AFTER the pipeline has been running for a while.
Usage:
    python report_generator.py
"""

import os
import csv
import logging
from datetime import datetime, timezone
from pathlib import Path

try:
    import psycopg2
    import psycopg2.extras
except ImportError:
    raise SystemExit("Install psycopg2: pip install psycopg2-binary")

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)-8s | %(message)s",
)
log = logging.getLogger("ReportGenerator")

PG_HOST = os.getenv("POSTGRES_HOST", "localhost")
PG_PORT = int(os.getenv("POSTGRES_PORT", "5432"))
PG_DB   = os.getenv("POSTGRES_DB", "fraud_db")
PG_USER = os.getenv("POSTGRES_USER", "fraud_user")
PG_PASS = os.getenv("POSTGRES_PASSWORD", "fraud_pass")

OUTPUT_DIR = Path("data/reports")
OUTPUT_DIR.mkdir(parents=True, exist_ok=True)

SEP  = "═" * 65
SEP2 = "─" * 65


def get_conn():
    return psycopg2.connect(
        host=PG_HOST, port=PG_PORT, dbname=PG_DB,
        user=PG_USER, password=PG_PASS,
    )


def report_fraud_by_merchant(conn):
    """Fraud Attempts by Merchant Category (primary analytic output)."""
    with conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
        cur.execute("""
            SELECT
                fa.merchant_category,
                COUNT(*)                          AS fraud_attempts,
                ROUND(SUM(fa.amount)::numeric, 2) AS total_fraud_amount,
                ROUND(AVG(fa.amount)::numeric, 2) AS avg_fraud_amount,
                MAX(fa.amount)                    AS max_single_fraud,
                COUNT(DISTINCT fa.user_id)        AS unique_victims,
                SUM(CASE WHEN fa.fraud_reason LIKE 'HIGH_VALUE%'
                         THEN 1 ELSE 0 END)       AS high_value_count,
                SUM(CASE WHEN fa.fraud_reason LIKE 'IMPOSSIBLE_TRAVEL%'
                         THEN 1 ELSE 0 END)       AS impossible_travel_count
            FROM fraud_alerts fa
            GROUP BY fa.merchant_category
            ORDER BY fraud_attempts DESC
        """)
        rows = cur.fetchall()

    print("\n" + SEP)
    print("   FRAUD ATTEMPTS BY MERCHANT CATEGORY")
    print(SEP)
    print(f"  {'Category':<20} {'Attempts':>9} {'Amount ($)':>12} "
          f"{'Avg ($)':>9} {'Victims':>8} {'Hi-Val':>7} {'ImTrav':>7}")
    print(SEP2)
    for r in rows:
        print(
            f"  {r['merchant_category']:<20} "
            f"{r['fraud_attempts']:>9,} "
            f"${float(r['total_fraud_amount']):>11,.2f} "
            f"${float(r['avg_fraud_amount']):>8,.2f} "
            f"{r['unique_victims']:>8,} "
            f"{r['high_value_count']:>7,} "
            f"{r['impossible_travel_count']:>7,}"
        )
    print(SEP2)
    print(f"  Total fraud categories: {len(rows)}")
    print()

    # Write CSV
    csv_path = OUTPUT_DIR / "fraud_by_merchant_category.csv"
    with open(csv_path, "w", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=[
            "merchant_category", "fraud_attempts", "total_fraud_amount",
            "avg_fraud_amount", "max_single_fraud", "unique_victims",
            "high_value_count", "impossible_travel_count",
        ])
        writer.writeheader()
        writer.writerows([dict(r) for r in rows])
    log.info("Saved: %s", csv_path)
    return rows


def report_reconciliation(conn):
    """Overall ingress vs validated vs fraud reconciliation."""
    with conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
        cur.execute("""
            SELECT
                COUNT(*)                                     AS total_count,
                ROUND(SUM(amount)::numeric, 2)               AS total_amount,
                SUM(CASE WHEN is_fraud = FALSE THEN 1 ELSE 0 END) AS validated_count,
                ROUND(SUM(CASE WHEN is_fraud = FALSE THEN amount ELSE 0 END)::numeric, 2)
                                                             AS validated_amount,
                SUM(CASE WHEN is_fraud = TRUE  THEN 1 ELSE 0 END) AS fraud_count,
                ROUND(SUM(CASE WHEN is_fraud = TRUE  THEN amount ELSE 0 END)::numeric, 2)
                                                             AS fraud_amount
            FROM all_transactions
        """)
        r = cur.fetchone()

    total   = float(r["total_amount"])
    valid   = float(r["validated_amount"])
    fraud   = float(r["fraud_amount"])
    rate    = 100 * r["fraud_count"] / r["total_count"] if r["total_count"] else 0

    print(SEP)
    print("   RECONCILIATION SUMMARY — ALL TIME")
    print(SEP)
    print(f"  {'Total Ingress':<30} {r['total_count']:>8,}   ${total:>12,.2f}")
    print(f"  {'Validated':<30} {r['validated_count']:>8,}   ${valid:>12,.2f}")
    print(f"  {'Flagged as Fraud':<30} {r['fraud_count']:>8,}   ${fraud:>12,.2f}")
    print(SEP2)
    print(f"  {'Fraud Rate':<30} {rate:>7.2f}%")
    discrepancy = abs(total - valid - fraud)
    status = "✅ RECONCILED" if discrepancy < 0.01 else f"⚠️  DISCREPANCY ${discrepancy:,.2f}"
    print(f"  {'Balance Check':<30} {status}")
    print(SEP + "\n")

    csv_path = OUTPUT_DIR / "reconciliation_summary.csv"
    with open(csv_path, "w", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=[
            "total_count", "total_amount", "validated_count", "validated_amount",
            "fraud_count", "fraud_amount", "fraud_rate_pct",
        ])
        writer.writeheader()
        writer.writerow({
            "total_count":       r["total_count"],
            "total_amount":      total,
            "validated_count":   r["validated_count"],
            "validated_amount":  valid,
            "fraud_count":       r["fraud_count"],
            "fraud_amount":      fraud,
            "fraud_rate_pct":    round(rate, 2),
        })
    log.info("Saved: %s", csv_path)


def report_top_fraudulent_users(conn):
    """Users with the most fraud flags."""
    with conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
        cur.execute("""
            SELECT user_id,
                   COUNT(*)              AS fraud_count,
                   ROUND(SUM(amount)::numeric, 2) AS total_amount,
                   STRING_AGG(DISTINCT
                       CASE WHEN fraud_reason LIKE 'HIGH_VALUE%'        THEN 'HIGH_VALUE'
                            WHEN fraud_reason LIKE 'IMPOSSIBLE_TRAVEL%' THEN 'IMPOSSIBLE_TRAVEL'
                            ELSE 'OTHER' END,
                       ', ')             AS fraud_types
            FROM fraud_alerts
            GROUP BY user_id
            ORDER BY fraud_count DESC
            LIMIT 10
        """)
        rows = cur.fetchall()

    print(SEP)
    print("   TOP 10 USERS BY FRAUD ALERTS")
    print(SEP)
    print(f"  {'User ID':<12} {'Alerts':>8} {'Total ($)':>12} {'Fraud Types'}")
    print(SEP2)
    for r in rows:
        print(f"  {r['user_id']:<12} {r['fraud_count']:>8,} "
              f"${float(r['total_amount']):>11,.2f}   {r['fraud_types']}")
    print(SEP + "\n")


def main():
    log.info("Connecting to PostgreSQL at %s:%d/%s ...", PG_HOST, PG_PORT, PG_DB)
    try:
        conn = get_conn()
    except Exception as e:
        raise SystemExit(f"Cannot connect to database: {e}")

    now = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S UTC")
    print(f"\n{SEP}")
    print("   FINTECH FRAUD DETECTION — ANALYTIC REPORT")
    print(f"   Generated: {now}")
    print(SEP)

    report_reconciliation(conn)
    report_fraud_by_merchant(conn)
    report_top_fraudulent_users(conn)

    conn.close()
    log.info("Report generation complete. Output files in: %s", OUTPUT_DIR)


if __name__ == "__main__":
    main()
