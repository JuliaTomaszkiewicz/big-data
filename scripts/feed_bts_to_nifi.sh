#!/usr/bin/env bash
set -euo pipefail

# Uzycie: ./scripts/feed_bts_to_nifi.sh 2024 1
REPO_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
YEAR="${1:-2024}"
MONTH="${2:-1}"
MONTH_PAD=$(printf "%02d" "$MONTH")
ZIP_FILE="$HOME/data/bts_raw/On_Time_${YEAR}_${MONTH_PAD}.zip"

"$REPO_DIR/scripts/download_bts.sh" "$YEAR" "$MONTH"

mkdir -p "$HOME/nifi/bts_in"
echo "[INFO] Kopiowanie $ZIP_FILE -> $HOME/nifi/bts_in/"
cp "$ZIP_FILE" "$HOME/nifi/bts_in/"

echo "[INFO] Plik przekazany do NiFi. Upewnij sie, ze grupa BTS_Flights_Pipeline jest uruchomiona (Start)."
echo "[INFO] Postep zapisu w HDFS mozesz obserwowac poleceniem:"
echo "       hdfs dfs -du -h /user/vagrant/flights_project/"
