#!/usr/bin/env bash
set -euo pipefail

# Generuje kontrolowana probke /tmp/test_bts_sample.zip dla testu P1-T1:
# naglowek + 100 prawdziwych rekordow + 2 celowo uszkodzone rekordy (brak FlightDate / Origin).
REPO_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
ZIP_SRC="$HOME/data/bts_raw/On_Time_2024_01.zip"
ZIP_OUT="/tmp/test_bts_sample.zip"

"$REPO_DIR/scripts/download_bts.sh" 2024 1

python3 - "$ZIP_SRC" "$ZIP_OUT" << 'PYEOF'
import sys, io, zipfile

src_zip, out_zip = sys.argv[1], sys.argv[2]
broken_rows = [
    '2024,1,1,1,1,"",,AA,19805,AA,100,"",12478,"","","","","",12892,"","","","",""\n',
    '2024,1,1,1,1,"2024-01-01",AA,19805,AA,101,"",12478,"","","","","",12892,"","","","",""\n',
]

with zipfile.ZipFile(src_zip, "r") as zin:
    csv_names = [n for n in zin.namelist() if n.endswith(".csv")]
    if not csv_names:
        raise RuntimeError("Nie znaleziono pliku CSV wewnatrz archiwum BTS")
    with zin.open(csv_names[0], "r") as raw_f:
        reader = io.TextIOWrapper(raw_f, encoding="utf-8")
        lines = []
        for i, line in enumerate(reader):
            if i >= 101:
                break
            lines.append(line)

lines.extend(broken_rows)

with zipfile.ZipFile(out_zip, "w", compression=zipfile.ZIP_DEFLATED) as zout:
    zout.writestr("sample_bts.csv", "".join(lines))

print(f"[OK] Utworzono {out_zip} ({len(lines) - 1} rekordow: 100 poprawnych + 2 uszkodzone)")
PYEOF

ls -lh "$ZIP_OUT"
echo ""
echo "Aby uruchomic test P1-T1 w izolacji (przy wlaczonej grupie BTS_Flights_Pipeline w NiFi):"
echo "  cp /tmp/test_bts_sample.zip ~/nifi/bts_in/"
echo "  sleep 5"
echo "  hdfs dfs -ls /user/vagrant/flights_project/raw/bts"
echo "  cat ~/nifi/errors_bts/*"
echo "Uwaga: przed ladowaniem pelnego stycznia usun probke z HDFS (raw/bts/test_bts_sample.zip i staging/bts/*), aby uniknac duplikatow."
