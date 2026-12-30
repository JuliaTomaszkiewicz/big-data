#!/usr/bin/env bash
set -euo pipefail

REPO_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"

echo "=== 1. Tworzenie katalogow lokalnych dla danych i NiFi ==="
mkdir -p "$HOME/nifi/bts_in" "$HOME/nifi/errors_bts" "$HOME/data/bts_raw"
ls -ld "$HOME/nifi/bts_in" "$HOME/nifi/errors_bts" "$HOME/data/bts_raw"

echo "=== 2. Tworzenie struktury katalogow w HDFS ==="
hdfs dfs -mkdir -p /user/vagrant/flights_project/raw/bts
hdfs dfs -mkdir -p /user/vagrant/flights_project/staging/bts
hdfs dfs -mkdir -p /user/vagrant/flights_project/curated/flights
hdfs dfs -ls /user/vagrant/flights_project

echo "=== 3. Konfiguracja tematu Kafka (flights.validated) ==="
"$REPO_DIR/kafka/setup_topics.sh"

echo "[OK] Srodowisko zainicjalizowane."
