#!/usr/bin/env bash
set -euo pipefail

# Odtwarza konsolowe testy weryfikacyjne Osoby 1 (P1-T2..P1-T5) i zapisuje dowody w tests/evidence/.
REPO_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
EVIDENCE_DIR="$REPO_DIR/tests/evidence"
mkdir -p "$EVIDENCE_DIR"

echo "=== [P1-T2] Kafka: odczyt 5 wiadomosci z tematu flights.validated ==="
/usr/local/kafka/bin/kafka-console-consumer.sh   --bootstrap-server localhost:9092   --topic flights.validated   --from-beginning --max-messages 5   | tee "$EVIDENCE_DIR/p1_t2_kafka_consumer.log"

echo "=== [P1-T3] HDFS: weryfikacja stref raw, staging i curated ==="
{
  hdfs dfs -du -h /user/vagrant/flights_project/
  echo "--- RAW ---"
  hdfs dfs -ls -h /user/vagrant/flights_project/raw/bts
  echo "--- STAGING (liczba plikow i pierwsze 10) ---"
  hdfs dfs -ls -h /user/vagrant/flights_project/staging/bts | head -n 12
} | tee "$EVIDENCE_DIR/p1_t3_hdfs_raw_staging.log"

{
  hdfs dfs -du -h /user/vagrant/flights_project/
  echo "--- CURATED FLIGHTS ---"
  hdfs dfs -ls -R -h /user/vagrant/flights_project/curated/flights
} | tee "$EVIDENCE_DIR/p1_t3_hdfs_curated.log"

echo "=== [P1-T4] Apache Hive: weryfikacja tabeli bigdata.flights i partycji ==="
beeline -u jdbc:hive2://localhost:10000/ -n vagrant -f "$REPO_DIR/hive/create_flights_table.sql"   2>&1 | tee "$EVIDENCE_DIR/p1_t4_hive_flights.log"

beeline -u jdbc:hive2://localhost:10000/ -n vagrant -f "$REPO_DIR/hive/sample_queries.sql"

echo "=== [P1-T5] Apache Spark SQL: test obslugi NULL i podstawowe metryki ==="
spark-submit --master local[2] --driver-memory 2g "$REPO_DIR/spark/basic_metrics.py"   2>&1 | tee "$EVIDENCE_DIR/p1_t5_basic_metrics.log"

echo ""
echo "[OK] Weryfikacja P1-T2..P1-T5 zakonczona. Dowody tekstowe zapisane w: $EVIDENCE_DIR"
echo "[INFO] Dowody wizualne dla P1-T1 i P1-T3 (zrzuty NiFi): p1_t1_nifi_bts.png, p1_t3_nifi_full_flow.png"
