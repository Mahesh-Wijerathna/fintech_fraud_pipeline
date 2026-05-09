FROM bitnamilegacy/spark:3.5.1

USER root

# Install Python dependencies
RUN pip install --no-cache-dir \
    psycopg2-binary==2.9.9 \
    kafka-python==2.0.2

# Download PostgreSQL JDBC driver
RUN python -c "import urllib.request; urllib.request.urlretrieve(\
    'https://jdbc.postgresql.org/download/postgresql-42.7.3.jar', \
    '/opt/bitnami/spark/jars/postgresql-42.7.3.jar')"

# Pre-download Kafka connector JARs into the Spark ivy cache so spark-submit
# does NOT need internet access at every container start (saves ~3 min).
RUN spark-submit \
    --master "local[1]" \
    --packages "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1" \
    --conf "spark.jars.ivy=/opt/bitnami/spark/.ivy2" \
    /dev/null 2>/dev/null || true

# Copy the streaming job and startup entrypoint
COPY fraud_detection_stream.py /opt/spark_jobs/fraud_detection_stream.py
COPY entrypoint.sh /opt/spark_jobs/entrypoint.sh

RUN chmod +x /opt/spark_jobs/entrypoint.sh

USER 1001

# Use the entrypoint wrapper (handles checkpoint cleanup on fresh Kafka cluster)
ENTRYPOINT ["/bin/bash", "/opt/spark_jobs/entrypoint.sh"]
