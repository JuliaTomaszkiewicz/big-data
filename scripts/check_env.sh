#!/usr/bin/env bash
set -euo pipefail

echo "=== SYSTEM, RAM, DYSK ==="
uname -a
free -h
df -h /

echo "=== STATUS USLUG I PROCESY ==="
bigdata-status
jps

echo "=== WERSJE NARZEDZI ==="
java -version 2>&1 | head -n 3
hadoop version | head -n 2
spark-submit --version 2>&1 | grep -m 1 "version"
which beeline hive hbase
"${NIFI_HOME:-/opt/bigdata/nifi-1.28.0}/bin/nifi.sh" status

echo "=== SPRAWDZENIE KAFKI ==="
ls -ld /usr/local/kafka /usr/local/kafka/bin/kafka-topics.sh
