#!/usr/bin/env bash
set -euo pipefail

REPO_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
EVIDENCE_DIR="$REPO_DIR/tests/evidence"
mkdir -p "$EVIDENCE_DIR"

echo "=== 1. PySpark: konwersja staging JSON -> curated Parquet/Snappy ==="
spark-submit --master local[2] --driver-memory 2g "$REPO_DIR/spark/prepare_flights.py"   2>&1 | tee "$EVIDENCE_DIR/p1_k8_prepare_flights.log"

echo "=== 2. HDFS: weryfikacja strefy curated ==="
{
  hdfs dfs -du -h /user/vagrant/flights_project/
  echo "--- CURATED FLIGHTS ---"
  hdfs dfs -ls -R -h /user/vagrant/flights_project/curated/flights
} | tee "$EVIDENCE_DIR/p1_t3_hdfs_curated.log"

echo "=== 3. Apache Hive: utworzenie/naprawa tabeli bigdata.flights (P1-T4) ==="
beeline -u jdbc:hive2://localhost:10000/ -n vagrant -f "$REPO_DIR/hive/create_flights_table.sql"   2>&1 | tee "$EVIDENCE_DIR/p1_t4_hive_flights.log"

echo "=== 4. PySpark SQL: test P1-T5 i podstawowe metryki miesieczne ==="
spark-submit --master local[2] --driver-memory 2g "$REPO_DIR/spark/basic_metrics.py"   2>&1 | tee "$EVIDENCE_DIR/p1_t5_basic_metrics.log"

echo "[OK] Warstwa wsadowa BTS zakonczona. Logi zapisano w $EVIDENCE_DIR"
