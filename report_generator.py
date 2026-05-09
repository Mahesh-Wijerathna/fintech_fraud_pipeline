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
from typing import List, Dict, Any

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
    return {
        "total_count": r["total_count"],
        "total_amount": total,
        "validated_count": r["validated_count"],
        "validated_amount": valid,
        "fraud_count": r["fraud_count"],
        "fraud_amount": fraud,
        "fraud_rate_pct": round(rate, 2),
        "discrepancy": discrepancy,
        "status": status,
    }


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
    # Save CSV for downstream use
    csv_path = OUTPUT_DIR / "top_fraudulent_users.csv"
    with open(csv_path, "w", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=["user_id", "fraud_count", "total_amount", "fraud_types"])
        writer.writeheader()
        writer.writerows([dict(r) for r in rows])
    log.info("Saved: %s", csv_path)
    return [dict(r) for r in rows]


def export_report_pdf(recon: Dict[str, Any], merchant_rows: List[Dict[str, Any]], top_users: List[Dict[str, Any]]):
    """Export the collected report sections to a nicely formatted PDF.
    Falls back gracefully if reportlab is not installed.
    """
    try:
        from reportlab.platypus import SimpleDocTemplate, Paragraph, Spacer, Table, TableStyle, PageBreak
        from reportlab.lib.styles import getSampleStyleSheet, ParagraphStyle
        from reportlab.lib.pagesizes import letter
        from reportlab.lib import colors
        from reportlab.lib.units import inch
    except Exception:
        log.error("reportlab not available — install with: pip install reportlab")
        return None

    ts = datetime.now(timezone.utc).strftime("%Y%m%d_%H%M%S")
    pdf_path = OUTPUT_DIR / f"analytic_report_{ts}.pdf"

    styles = getSampleStyleSheet()
    title_style = styles.get('Title', ParagraphStyle('Title'))
    heading = ParagraphStyle('Heading', parent=styles.get('Heading2'), spaceAfter=8)
    normal = styles.get('Normal')

    doc = SimpleDocTemplate(str(pdf_path), pagesize=letter,
                            rightMargin=36, leftMargin=36, topMargin=36, bottomMargin=36)
    elements = []

    elements.append(Paragraph("FinTech Fraud Detection — Analytic Report", title_style))
    elements.append(Paragraph(f"Generated: {datetime.now(timezone.utc).strftime('%Y-%m-%d %H:%M:%S UTC')}", normal))
    elements.append(Spacer(1, 12))

    # Reconciliation summary
    elements.append(Paragraph("Reconciliation Summary", heading))
    recon_table = [
        ["Metric", "Value"],
        ["Total Ingress", f"{recon.get('total_count', 0):,}"],
        ["Total Amount", f"${recon.get('total_amount', 0):,.2f}"],
        ["Validated Count", f"{recon.get('validated_count', 0):,}"],
        ["Validated Amount", f"${recon.get('validated_amount', 0):,.2f}"],
        ["Fraud Count", f"{recon.get('fraud_count', 0):,}"],
        ["Fraud Amount", f"${recon.get('fraud_amount', 0):,.2f}"],
        ["Fraud Rate (%)", f"{recon.get('fraud_rate_pct', 0):.2f}%"],
        ["Balance Check", recon.get('status', '')],
    ]
    t = Table(recon_table, hAlign='LEFT', colWidths=[240, 220])
    t.setStyle(TableStyle([
        ('BACKGROUND', (0, 0), (-1, 0), colors.HexColor('#f0f0f0')),
        ('GRID', (0, 0), (-1, -1), 0.5, colors.grey),
        ('VALIGN', (0, 0), (-1, -1), 'MIDDLE'),
    ]))
    elements.append(t)
    elements.append(Spacer(1, 12))

    # Fraud by merchant category
    elements.append(Paragraph("Fraud Attempts by Merchant Category", heading))
    headers = ["Category", "Attempts", "Amount ($)", "Avg ($)", "Victims", "Hi-Val", "ImTrav"]
    table_data = [headers]
    for r in merchant_rows:
        row = dict(r)
        table_data.append([
            str(row.get('merchant_category', '')),
            f"{row.get('fraud_attempts', 0):,}",
            f"${float(row.get('total_fraud_amount', 0)):,.2f}",
            f"${float(row.get('avg_fraud_amount', 0)):,.2f}",
            f"{row.get('unique_victims', 0):,}",
            f"{row.get('high_value_count', 0):,}",
            f"{row.get('impossible_travel_count', 0):,}",
        ])
    col_widths = [140, 60, 80, 60, 60, 40, 40]
    t2 = Table(table_data, hAlign='LEFT', colWidths=col_widths)
    t2.setStyle(TableStyle([
        ('BACKGROUND', (0, 0), (-1, 0), colors.HexColor('#d9d9d9')),
        ('FONTNAME', (0, 0), (-1, 0), 'Helvetica-Bold'),
        ('ALIGN', (1, 1), (-1, -1), 'RIGHT'),
        ('GRID', (0, 0), (-1, -1), 0.25, colors.grey),
    ]))
    elements.append(t2)
    elements.append(PageBreak())

    # Top fraudulent users
    elements.append(Paragraph("Top Fraudulent Users", heading))
    tuh = ["User ID", "Alerts", "Total ($)", "Fraud Types"]
    tu_table = [tuh]
    for u in top_users:
        tu_table.append([
            str(u.get('user_id', '')),
            f"{u.get('fraud_count', 0):,}",
            f"${float(u.get('total_amount', 0)):,.2f}",
            str(u.get('fraud_types', '')),
        ])
    t3 = Table(tu_table, hAlign='LEFT', colWidths=[140, 60, 100, 220])
    t3.setStyle(TableStyle([
        ('BACKGROUND', (0, 0), (-1, 0), colors.HexColor('#d9d9d9')),
        ('FONTNAME', (0, 0), (-1, 0), 'Helvetica-Bold'),
        ('ALIGN', (1, 1), (-1, -1), 'RIGHT'),
        ('GRID', (0, 0), (-1, -1), 0.25, colors.grey),
    ]))
    elements.append(t3)

    doc.build(elements)
    log.info("Saved PDF: %s", pdf_path)
    return pdf_path


def main():
    log.info("Connecting to PostgreSQL at %s:%d/%s ...", PG_HOST, PG_PORT, PG_DB)
    try:
        conn = get_conn()
    except Exception as e:
        log.warning("Cannot connect to database, attempting to build report from existing CSVs: %s", e)

        # Attempt to load previously generated CSVs from OUTPUT_DIR
        recon = None
        try:
            with open(OUTPUT_DIR / "reconciliation_summary.csv", "r", newline="") as f:
                reader = csv.DictReader(f)
                row = next(reader)
                recon = {
                    "total_count": int(row.get("total_count", 0)),
                    "total_amount": float(row.get("total_amount", 0)),
                    "validated_count": int(row.get("validated_count", 0)),
                    "validated_amount": float(row.get("validated_amount", 0)),
                    "fraud_count": int(row.get("fraud_count", 0)),
                    "fraud_amount": float(row.get("fraud_amount", 0)),
                    "fraud_rate_pct": float(row.get("fraud_rate_pct", 0)),
                    "discrepancy": 0.0,
                    "status": "Loaded from CSV",
                }
        except Exception as err:
            raise SystemExit(f"Cannot load reconciliation CSV: {err}")

        merchant_rows = []
        try:
            with open(OUTPUT_DIR / "fraud_by_merchant_category.csv", "r", newline="") as f:
                reader = csv.DictReader(f)
                for rr in reader:
                    merchant_rows.append({
                        "merchant_category": rr.get("merchant_category"),
                        "fraud_attempts": int(rr.get("fraud_attempts") or 0),
                        "total_fraud_amount": float(rr.get("total_fraud_amount") or 0),
                        "avg_fraud_amount": float(rr.get("avg_fraud_amount") or 0),
                        "max_single_fraud": float(rr.get("max_single_fraud") or 0),
                        "unique_victims": int(rr.get("unique_victims") or 0),
                        "high_value_count": int(rr.get("high_value_count") or 0),
                        "impossible_travel_count": int(rr.get("impossible_travel_count") or 0),
                    })
        except Exception:
            merchant_rows = []

        top_users = []
        try:
            with open(OUTPUT_DIR / "top_fraudulent_users.csv", "r", newline="") as f:
                reader = csv.DictReader(f)
                for u in reader:
                    top_users.append({
                        "user_id": u.get("user_id"),
                        "fraud_count": int(u.get("fraud_count") or 0),
                        "total_amount": float(u.get("total_amount") or 0),
                        "fraud_types": u.get("fraud_types"),
                    })
        except Exception:
            top_users = []

        # Export PDF from available CSV data
        pdf_file = export_report_pdf(recon, merchant_rows, top_users)
        if pdf_file:
            log.info("PDF report written: %s", pdf_file)
        else:
            log.warning("PDF was not generated (reportlab missing or data incomplete)")

        log.info("Report generation complete. Output files in: %s", OUTPUT_DIR)
        return

    now = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S UTC")
    print(f"\n{SEP}")
    print("   FINTECH FRAUD DETECTION — ANALYTIC REPORT")
    print(f"   Generated: {now}")
    print(SEP)

    recon = report_reconciliation(conn)
    merchant_rows = report_fraud_by_merchant(conn)
    top_users = report_top_fraudulent_users(conn)

    # Export PDF (best-effort)
    try:
        pdf_file = export_report_pdf(recon, merchant_rows, top_users)
        if pdf_file:
            log.info("PDF report written: %s", pdf_file)
    except Exception:
        log.exception("Failed to export PDF report")

    conn.close()
    log.info("Report generation complete. Output files in: %s", OUTPUT_DIR)


if __name__ == "__main__":
    main()
