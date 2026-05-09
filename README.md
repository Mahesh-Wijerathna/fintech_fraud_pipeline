# FinTech Fraud Detection Pipeline
### EC8207 — Applied Big Data Engineering | Mini Project

---

## Architecture Overview

```
[Python Producer]
      │  JSON events {user_id, timestamp, amount, location, ...}
      ▼
[Apache Kafka]  ──► topic: transactions (3 partitions)
      │
      ▼
[Apache Spark Structured Streaming]
      │   Rule 1: amount > $5,000       ──► FRAUD
      │   Rule 2: impossible travel     ──► FRAUD
      │   Otherwise                     ──► VALIDATED
      │
      ├──► topic: fraud-alerts (Kafka)
      ├──► PostgreSQL: fraud_alerts
      ├──► PostgreSQL: all_transactions
      ├──► PostgreSQL: validated_transactions
      └──► Parquet files (data/validated/, data/fraud/)
                                 │
                                 ▼
                    [Apache Airflow — every 6 hours]
                          │
                          ├── compute_reconciliation
                          ├── save_reconciliation_to_db
                          ├── compute_merchant_fraud_summary
                          └── export_text_report ──► data/reports/*.txt
```

**Architecture Pattern: Lambda Architecture**
- **Speed Layer**: Spark Structured Streaming for real-time fraud detection
- **Batch Layer**: Airflow ETL for historical aggregations and reconciliation
- **Serving Layer**: PostgreSQL + Parquet files

---

## Scenario: FinTech Fraud Detection Pipeline

**Domain**: Banking & Security

A digital wallet provider detects fraudulent transactions in real-time while maintaining a 6-hourly ledger of transaction volumes.

### Fraud Detection Rules
| Rule | Condition | Action |
|---|---|---|
| High Value | `amount > $5,000` | Flag FRAUD immediately |
| Impossible Travel | Same user, different countries, within 10 minutes | Flag FRAUD immediately |

### Event Time vs Processing Time
All windowed operations use **event time** (the `timestamp` field embedded in each JSON message), not Spark's wall-clock time. A **5-minute watermark** tolerates late-arriving Kafka messages. Parquet output is partitioned by event-time date. This ensures correctness even when Kafka consumers lag or messages arrive out of order.

---

## Tech Stack Justification

| Component | Technology | Justification |
|---|---|---|
| Ingestion | Apache Kafka | Distributed, fault-tolerant, high-throughput message bus. Decouples producer from consumer. Replay capability for late processing. |
| Stream Processing | Apache Spark Structured Streaming | Exactly-once semantics, native Kafka integration, supports event-time windowing with watermarks. Scales horizontally. |
| Orchestration | Apache Airflow | DAG-based scheduling, retry logic, XCom for inter-task data, rich UI for monitoring. Ideal for periodic ETL. |
| Storage (OLTP) | PostgreSQL | ACID-compliant relational store for fraud alerts and reconciliation reports. |
| Storage (DW) | Parquet on local FS | Columnar format for efficient analytical queries. Partitioned by date for fast range scans. |
| Containerization | Docker Compose | Reproducible multi-service environment with a single command. |

---

## Project Structure

```
fintech_fraud_pipeline/
├── docker-compose.yml              # Full stack definition
├── config/
│   └── init_db.sql                 # PostgreSQL schema
├── producers/
│   ├── producer.py                 # Kafka transaction producer
│   └── Dockerfile
├── spark_jobs/
│   ├── fraud_detection_stream.py   # Spark Structured Streaming job
│   └── Dockerfile
├── airflow/
│   └── dags/
│       └── fraud_reconciliation_etl.py   # Airflow DAG (6-hourly ETL)
├── report_generator.py             # Standalone analytic report script
└── data/
    ├── validated/                  # Parquet DW — clean transactions
    ├── fraud/                      # Parquet DW — fraud records
    ├── checkpoints/                # Spark streaming checkpoints
    └── reports/                    # Generated text reports
```

---

## Quick Start

### Prerequisites
- Docker Desktop (or Docker Engine + Docker Compose v2)
- At least 8 GB RAM available to Docker
- Ports free: 5432, 8080, 8081, 9092

### Step 1 — Start the stack

```bash
cd fintech_fraud_pipeline
docker compose up -d --build
```

This starts: Zookeeper → Kafka → PostgreSQL → Spark (master + worker) → Producer → Spark Streaming → Airflow (init + webserver + scheduler).

Allow **2–3 minutes** for all services to become healthy.

### Step 2 — Watch the producer logs

```bash
docker logs -f fraud_producer
```

You should see normal transactions and occasional FRAUD INJECTION warnings.

### Step 3 — Watch the Spark streaming job

```bash
docker logs -f fraud_spark_streaming
```

Look for `🚨 FRAUD BATCH` lines when fraud is detected.

### Step 4 — Access Airflow UI

Open: **http://localhost:8081**
- Username: `admin`
- Password: `admin`

The `fraud_reconciliation_etl` DAG runs every 6 hours. Trigger it manually for immediate results:
```
Airflow UI → DAGs → fraud_reconciliation_etl → ▶ Trigger DAG
```

### Step 5 — Access Spark UI

Open: **http://localhost:8080** (Spark Master dashboard)

### Step 6 — Generate the Analytic Report

After the pipeline has been running for a few minutes:

```bash
# Install dependencies (if running locally)
pip install psycopg2-binary

# Generate the report
python report_generator.py
```

Output files:
- `data/reports/fraud_by_merchant_category.csv`
- `data/reports/reconciliation_summary.csv`

### Step 7 — Query the database directly

```bash
docker exec -it fraud_postgres psql -U fraud_user -d fraud_db

-- Check fraud alerts
SELECT * FROM fraud_alerts ORDER BY alert_time DESC LIMIT 10;

-- Check reconciliation
SELECT * FROM reconciliation_reports ORDER BY run_at DESC;

-- Fraud by merchant category
SELECT merchant_category, COUNT(*) AS fraud_count, SUM(amount)
FROM fraud_alerts
GROUP BY merchant_category
ORDER BY fraud_count DESC;
```

### Shut down

```bash
docker compose down          # Stop services, keep data
docker compose down -v       # Stop services + delete all data volumes
```

---

## Ethics & Privacy Discussion

### Privacy Implications

This pipeline processes **sensitive financial data** (transaction amounts, locations, user IDs, merchant categories) in real-time. Key concerns:

1. **Location tracking**: The system logs every transaction's geographic location, enabling fine-grained movement profiling of users — a significant privacy risk if misused.
2. **User profiling**: Aggregated spending patterns reveal behavioural data (healthcare visits, travel, lifestyle) that could be exploited for discriminatory pricing or sold to third parties.
3. **False positives**: Incorrectly flagging legitimate users as fraudsters causes real harm — frozen accounts, denied transactions, reputational damage.

### Data Governance Recommendations

| Control | Implementation |
|---|---|
| Data minimisation | Store only fields necessary for fraud detection; discard raw location after country extraction |
| Pseudonymisation | Replace `user_id` with a hashed token before storing in the data warehouse |
| Access control | Restrict `fraud_alerts` table to fraud operations team only (PostgreSQL row-level security) |
| Retention policy | Purge raw transactions older than 90 days; retain aggregates only |
| Audit logging | Log every query against `fraud_alerts` with analyst identity and justification |
| Right to explanation | Document all fraud rules clearly so flagged users can understand decisions (GDPR Article 22) |
| Consent | Users must be informed their transaction data is analysed for fraud under the service agreement |

---

## Deliverables Checklist

- [x] **Architecture Diagram** — see ASCII diagram above
- [x] **Python Producer** — `producers/producer.py`
- [x] **Spark Streaming Script** — `spark_jobs/fraud_detection_stream.py`
- [x] **Airflow DAG** — `airflow/dags/fraud_reconciliation_etl.py`
- [x] **Docker Compose** — `docker-compose.yml`
- [x] **Analytic Report Generator** — `report_generator.py`
- [x] **Database Schema** — `config/init_db.sql`
