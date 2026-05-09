@echo off
setlocal
cd /d "%~dp0"

echo ============================================================
echo  PHASE 1: FULL TEARDOWN AND CLEAN START
echo ============================================================
echo Stopping and removing all containers + volumes...
docker compose down -v

echo Removing local data directory (checkpoints, parquet files)...
if exist data rmdir /s /q data

echo Building and starting all containers...
docker compose up -d --build
if %ERRORLEVEL% NEQ 0 (
    echo ERROR: docker compose up failed!
    pause
    exit /b 1
)

echo Waiting 5 minutes for all services to initialize...
timeout /t 300 /nobreak

echo.
echo ============================================================
echo  PHASE 2: CHECKING ALL CONTAINER LOGS (First Start)
echo ============================================================

echo --- CONTAINER STATUS ---
docker compose ps -a

echo.
echo --- KAFKA LOGS (last 20 lines) ---
docker logs fraud_kafka --tail 20

echo.
echo --- ZOOKEEPER LOGS (last 10 lines) ---
docker logs fraud_zookeeper --tail 10

echo.
echo --- POSTGRES LOGS (last 15 lines) ---
docker logs fraud_postgres --tail 15

echo.
echo --- PRODUCER LOGS (last 15 lines) ---
docker logs fraud_producer --tail 15

echo.
echo --- SPARK STREAMING LOGS (last 40 lines) ---
docker logs fraud_spark_streaming --tail 40

echo.
echo --- AIRFLOW INIT LOGS (last 20 lines) ---
docker logs fraud_airflow_init --tail 20

echo.
echo --- AIRFLOW WEBSERVER LOGS (last 10 lines) ---
docker logs fraud_airflow_webserver --tail 10

echo.
echo ============================================================
echo  PHASE 2B: DATABASE CHECKS
echo ============================================================
echo --- Tables in fraud_db ---
docker exec fraud_postgres psql -U fraud_user -d fraud_db -c "\dt"

echo.
echo --- Row counts ---
docker exec fraud_postgres psql -U fraud_user -d fraud_db -c "SELECT 'all_transactions' as tbl, COUNT(*) FROM all_transactions UNION ALL SELECT 'fraud_alerts', COUNT(*) FROM fraud_alerts UNION ALL SELECT 'validated_transactions', COUNT(*) FROM validated_transactions;"

echo.
echo --- Data directory contents ---
dir data /s /b 2>nul | find /c "\" 2>nul || echo data directory is empty or missing

echo.
echo ============================================================
echo  PHASE 3: FULL TEARDOWN + RESTART (THE CRITICAL TEST)
echo ============================================================
echo Performing docker compose down -v (destroys volumes)...
docker compose down -v

echo Removing local data (checkpoints, parquet)...
if exist data rmdir /s /q data

echo Starting fresh (no --build, using cached images)...
docker compose up -d

echo Waiting 5 minutes for fresh start...
timeout /t 300 /nobreak

echo.
echo ============================================================
echo  PHASE 4: CHECKING LOGS AFTER FRESH RESTART
echo ============================================================

echo --- CONTAINER STATUS (AFTER RESTART) ---
docker compose ps -a

echo.
echo --- KAFKA LOGS AFTER RESTART ---
docker logs fraud_kafka --tail 20

echo.
echo --- SPARK STREAMING LOGS AFTER RESTART (key test) ---
docker logs fraud_spark_streaming --tail 60

echo.
echo --- PRODUCER LOGS AFTER RESTART ---
docker logs fraud_producer --tail 15

echo.
echo --- AIRFLOW INIT LOGS AFTER RESTART ---
docker logs fraud_airflow_init --tail 20

echo.
echo ============================================================
echo  PHASE 4B: DATABASE CHECKS AFTER RESTART
echo ============================================================
echo --- Tables exist? ---
docker exec fraud_postgres psql -U fraud_user -d fraud_db -c "\dt"

echo.
echo --- Row counts after restart ---
docker exec fraud_postgres psql -U fraud_user -d fraud_db -c "SELECT 'all_transactions' as tbl, COUNT(*) FROM all_transactions UNION ALL SELECT 'fraud_alerts', COUNT(*) FROM fraud_alerts UNION ALL SELECT 'validated_transactions', COUNT(*) FROM validated_transactions;"

echo.
echo --- Checkpoint directory (should be CLEAN / newly created) ---
if exist data\checkpoints (
    dir data\checkpoints /b
    type data\checkpoints\.kafka_cluster_id 2>nul && echo [Kafka cluster ID stored - entrypoint.sh worked!]
) else (
    echo data\checkpoints does not exist yet - spark still initializing
)

echo.
echo ============================================================
echo  DONE! Check the output above for any errors.
echo  If all containers show "Up" and DB has rows - PIPELINE OK
echo ============================================================
pause
