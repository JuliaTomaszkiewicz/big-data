#!/usr/bin/env bash
set -euo pipefail

# Uzycie: ./scripts/download_bts.sh 2024 1
YEAR="${1:-2024}"
MONTH="${2:-1}"
MONTH_PAD=$(printf "%02d" "$MONTH")
OUT_DIR="$HOME/data/bts_raw"
OUT_FILE="$OUT_DIR/On_Time_${YEAR}_${MONTH_PAD}.zip"
URL="https://transtats.bts.gov/PREZIP/On_Time_Reporting_Carrier_On_Time_Performance_1987_present_${YEAR}_${MONTH}.zip"

mkdir -p "$OUT_DIR"

if [ -f "$OUT_FILE" ]; then
  echo "[SKIP] Plik juz istnieje: $OUT_FILE"
  exit 0
fi

echo "[INFO] Pobieram $URL -> $OUT_FILE"
curl -fL -o "$OUT_FILE" "$URL"
ls -lh "$OUT_FILE"
