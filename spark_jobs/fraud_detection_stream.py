"""
FinTech Fraud Detection Pipeline
=================================
Spark Structured Streaming Job: Real-time fraud detection.

Reads from Kafka topic `transactions`, applies two fraud rules:
  1. HIGH_VALUE  — amount > 5,000 (any currency)
  2. IMPOSSIBLE_TRAVEL — same user transacts from two different countries
                         within a 10-minute event-time window

Outputs:
  • fraud-alerts Kafka topic   → downstream alerting
  • PostgreSQL fraud_alerts    → persistent fraud sink
  • PostgreSQL all_transactions → full audit log (fraud + valid)
  • PostgreSQL validated_transactions → clean records for batch ETL
  • Parquet files (data/validated/) → Data Warehouse layer

Event-time vs Processing-time handling
---------------------------------------
We use the `timestamp` field embedded in each JSON record as EVENT TIME,
not Spark's wall-clock processing time.  This means:
  - Watermark: 5-minute late-data tolerance on event time
  - Windowed aggregations (impossible-travel) are computed over event-time windows
  - Parquet output is partitioned by event-time date (not write date)
This guards against out-of-order messages from the Kafka topic.
"""

import os
import json
import traceback
import logging
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    StructType, StructField,
    StringType, DoubleType, TimestampType, BooleanType,
)

# ── Logging ────────────────────────────────────────────────────────────────
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)-8s | %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
)
log = logging.getLogger("FraudDetectionStream")

# ── Config from environment ────────────────────────────────────────────────
KAFKA_BOOTSTRAP  = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
PG_HOST          = os.getenv("POSTGRES_HOST", "localhost")
PG_PORT          = os.getenv("POSTGRES_PORT", "5432")
PG_DB            = os.getenv("POSTGRES_DB", "fraud_db")
PG_USER          = os.getenv("POSTGRES_USER", "fraud_user")
PG_PASS          = os.getenv("POSTGRES_PASSWORD", "fraud_pass")

PG_URL  = f"jdbc:postgresql://{PG_HOST}:{PG_PORT}/{PG_DB}"
PG_PROPS = {"user": PG_USER, "password": PG_PASS, "driver": "org.postgresql.Driver"}

VALIDATED_PARQUET = "/opt/data/validated"
FRAUD_PARQUET     = "/opt/data/fraud"
CHECKPOINT_BASE   = "/opt/data/checkpoints"

HIGH_VALUE_THRESHOLD   = 5_000.0
IMPOSSIBLE_TRAVEL_MINS = 10


# ── Schema for incoming Kafka JSON payloads ────────────────────────────────
TXN_SCHEMA = StructType([
    StructField("transaction_id",    StringType(),    True),
    StructField("user_id",           StringType(),    True),
    StructField("timestamp",         StringType(),    True),  # ISO-8601 string
    StructField("merchant_category", StringType(),    True),
    StructField("amount",            DoubleType(),    True),
    StructField("location",          StringType(),    True),
    StructField("currency",          StringType(),    True),
    StructField("injected_fraud",    BooleanType(),   True),
    StructField("fraud_type",        StringType(),    True),
])


def extract_country(location_col):
    """Extract the 2-letter country code from 'City, CC' strings."""
    return F.regexp_extract(location_col, r",\s*([A-Z]{2})$", 1)


def write_to_postgres(df, table: str, mode: str = "append",
                      conflict_column: str = None):
    """
    Write a Spark DataFrame to PostgreSQL.

    If conflict_column is specified, use psycopg2 with
    ON CONFLICT (conflict_column) DO NOTHING for idempotent writes.
    Otherwise fall back to standard Spark JDBC append.
    """
    if conflict_column is None:
        df.write.jdbc(url=PG_URL, table=table, mode=mode, properties=PG_PROPS)
        return

    # Idempotent write using psycopg2 with ON CONFLICT DO NOTHING
    import psycopg2

    rows = df.collect()
    if not rows:
        return

    columns = df.columns
    col_list = ", ".join(f'"{c}"' for c in columns)
    placeholders = ", ".join(["%s"] * len(columns))
    insert_sql = (
        f'INSERT INTO {table} ({col_list}) VALUES ({placeholders}) '
        f'ON CONFLICT ("{conflict_column}") DO NOTHING'
    )

    conn = psycopg2.connect(
        host=PG_HOST, port=PG_PORT, dbname=PG_DB,
        user=PG_USER, password=PG_PASS,
    )
    try:
        cur = conn.cursor()
        for row in rows:
            cur.execute(insert_sql, list(row))
        conn.commit()
        cur.close()
    finally:
        conn.close()


def foreach_fraud_batch(batch_df, batch_id):
    """
    Micro-batch writer for the fraud stream.
    Writes fraud alerts to PostgreSQL and a fraud-alerts Parquet partition.
    """
    try:
        count = batch_df.count()
        if count == 0:
            return

        log.warning("🚨 FRAUD BATCH %d: %d alert(s) detected", batch_id, count)
        batch_df.show(truncate=False)

        pg_df = batch_df.select(
            F.col("transaction_id"),
            F.col("user_id"),
            F.col("event_time").alias("timestamp"),
            F.col("amount"),
            F.col("location"),
            F.col("merchant_category"),
            F.col("fraud_reason"),
        )
        write_to_postgres(pg_df, "fraud_alerts")

        # Also write to all_transactions with is_fraud=True
        all_df = batch_df.select(
            F.col("user_id"),
            F.col("transaction_id"),
            F.col("event_time").alias("timestamp"),
            F.col("merchant_category"),
            F.col("amount"),
            F.col("location"),
            F.col("currency"),
            F.lit(True).alias("is_fraud"),
            F.col("fraud_reason"),
        )
        write_to_postgres(all_df, "all_transactions",
                          conflict_column="transaction_id")

        # Parquet output partitioned by date
        (batch_df
         .withColumn("date", F.to_date("event_time"))
         .write
         .mode("append")
         .partitionBy("date")
         .parquet(FRAUD_PARQUET))

    except Exception as e:
        log.error("❌ FRAUD BATCH %d failed: %s", batch_id, e)
        log.error(traceback.format_exc())


def foreach_validated_batch(batch_df, batch_id):
    """
    Micro-batch writer for validated (non-fraud) transactions.
    Writes to PostgreSQL validated_transactions and Parquet DW.
    """
    try:
        count = batch_df.count()
        if count == 0:
            return

        log.info("✅ VALIDATED BATCH %d: %d transaction(s)", batch_id, count)

        pg_df = batch_df.select(
            F.col("transaction_id"),
            F.col("user_id"),
            F.col("event_time").alias("timestamp"),
            F.col("merchant_category"),
            F.col("amount"),
            F.col("location"),
            F.col("currency"),
        )
        write_to_postgres(pg_df, "validated_transactions",
                          conflict_column="transaction_id")

        # Write to all_transactions as valid
        all_df = batch_df.select(
            F.col("user_id"),
            F.col("transaction_id"),
            F.col("event_time").alias("timestamp"),
            F.col("merchant_category"),
            F.col("amount"),
            F.col("location"),
            F.col("currency"),
            F.lit(False).alias("is_fraud"),
            F.lit(None).cast(StringType()).alias("fraud_reason"),
        )
        write_to_postgres(all_df, "all_transactions",
                          conflict_column="transaction_id")

        (batch_df
         .withColumn("date", F.to_date("event_time"))
         .write
         .mode("append")
         .partitionBy("date")
         .parquet(VALIDATED_PARQUET))

    except Exception as e:
        log.error("❌ VALIDATED BATCH %d failed: %s", batch_id, e)
        log.error(traceback.format_exc())


def main():
    log.info("Initialising Spark session for Fraud Detection Streaming...")

    spark = (SparkSession.builder
             .appName("FraudDetectionPipeline")
             .config("spark.sql.shuffle.partitions", "4")
             .config("spark.streaming.stopGracefullyOnShutdown", "true")
             .getOrCreate())

    spark.sparkContext.setLogLevel("WARN")

    # ── 1. Read raw stream from Kafka ──────────────────────────────────────
    raw_stream = (spark.readStream
                  .format("kafka")
                  .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP)
                  .option("subscribe", "transactions")
                  .option("startingOffsets", "latest")
                  .option("failOnDataLoss", "false")
                  .load())

    # ── 2. Parse JSON payload ──────────────────────────────────────────────
    parsed = (raw_stream
              .select(F.from_json(
                  F.col("value").cast("string"), TXN_SCHEMA
              ).alias("data"))
              .select("data.*")
              .withColumn("event_time", F.to_timestamp("timestamp"))
              # EVENT-TIME watermark: tolerate up to 5 min of late data
              .withWatermark("event_time", "5 minutes")
              .withColumn("country", extract_country(F.col("location"))))

    # ── 3. Rule 1 — High-value fraud ───────────────────────────────────────
    high_value_fraud = (parsed
                        .filter(F.col("amount") > HIGH_VALUE_THRESHOLD)
                        .withColumn("fraud_reason",
                                    F.lit("HIGH_VALUE: amount exceeds $5,000")))

    # ── 4. Rule 2 — Impossible Travel ─────────────────────────────────────
    # Self-join on the same stream within a 10-minute event-time window.
    # We join user_id where the two transactions have DIFFERENT countries.
    txn_a = parsed.alias("a")
    txn_b = parsed.alias("b")

    impossible_travel = (
        txn_a.join(
            txn_b,
            (F.col("a.user_id") == F.col("b.user_id")) &
            (F.col("a.transaction_id") != F.col("b.transaction_id")) &
            (F.col("a.country") != F.col("b.country")) &
            (F.abs(F.unix_timestamp("a.event_time") -
                   F.unix_timestamp("b.event_time")) <=
             IMPOSSIBLE_TRAVEL_MINS * 60),
        )
        .select(
            F.col("a.transaction_id"),
            F.col("a.user_id"),
            F.col("a.event_time"),
            F.col("a.merchant_category"),
            F.col("a.amount"),
            F.col("a.location"),
            F.col("a.currency"),
            F.concat_ws(
                " → ",
                F.col("b.location"),
                F.col("a.location"),
            ).alias("travel_path"),
        )
        .withColumn(
            "fraud_reason",
            F.concat_ws("",
                        F.lit("IMPOSSIBLE_TRAVEL: "),
                        F.col("travel_path"),
                        F.lit(f" within {IMPOSSIBLE_TRAVEL_MINS} min")),
        )
        .drop("travel_path")
    )

    # ── 5. Union both fraud streams ────────────────────────────────────────
    all_fraud = (high_value_fraud
                 .select("transaction_id", "user_id", "event_time",
                         "merchant_category", "amount", "location",
                         "currency", "fraud_reason")
                 .union(
                     impossible_travel
                     .select("transaction_id", "user_id", "event_time",
                             "merchant_category", "amount", "location",
                             "currency", "fraud_reason")
                 )
                 .dropDuplicates(["transaction_id"]))

    # ── 6. Validated stream (NOT flagged by either rule) ───────────────────
    # Stream-stream LeftAnti is not supported. We use LeftOuter with a time constraint.
    # all_fraud has the same event_time as parsed for a given transaction_id.
    validated = (parsed.alias("p")
                 .join(
                     all_fraud.alias("f"),
                     on=[
                         F.col("p.transaction_id") == F.col("f.transaction_id"),
                         F.col("p.event_time") == F.col("f.event_time")
                     ],
                     how="leftOuter"
                 )
                 .filter(F.col("f.transaction_id").isNull())
                 .select(
                     F.col("p.transaction_id"), F.col("p.user_id"), F.col("p.event_time"),
                     F.col("p.merchant_category"), F.col("p.amount"), F.col("p.location"), F.col("p.currency")
                 ))

    # ── 7. Write fraud alerts → Kafka (fraud-alerts topic) ────────────────
    fraud_to_kafka = (all_fraud
                      .select(
                          F.col("user_id").alias("key"),
                          F.to_json(F.struct("*")).alias("value"),
                      )
                      .writeStream
                      .format("kafka")
                      .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP)
                      .option("topic", "fraud-alerts")
                      .option("checkpointLocation", f"{CHECKPOINT_BASE}/fraud_kafka")
                      .outputMode("append")
                      .start())

    # ── 8. Write fraud alerts → PostgreSQL + Parquet ───────────────────────
    fraud_to_pg = (all_fraud
                   .writeStream
                   .foreachBatch(foreach_fraud_batch)
                   .option("checkpointLocation", f"{CHECKPOINT_BASE}/fraud_pg")
                   .outputMode("append")
                   .start())

    # ── 9. Write validated → PostgreSQL + Parquet ─────────────────────────
    validated_to_pg = (validated
                       .writeStream
                       .foreachBatch(foreach_validated_batch)
                       .option("checkpointLocation", f"{CHECKPOINT_BASE}/validated_pg")
                       .outputMode("append")
                       .start())

    log.info("All streaming queries started. Awaiting termination...")
    spark.streams.awaitAnyTermination()


if __name__ == "__main__":
    main()
