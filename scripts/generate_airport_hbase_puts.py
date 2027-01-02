import csv
from pathlib import Path

SOURCE = Path.home() / "ourairports_work/airport_monthly_hbase.csv"
OUTPUT = Path.home() / "ourairports_work/load_airport_monthly_generated.hbase"

COLUMNS = {
    "meta:iata_code": "iata_code",
    "meta:airport_name": "airport_name",
    "meta:state": "state",
    "stats:total_flights": "total_flights",
    "stats:cancelled_flights": "cancelled_flights",
    "stats:diverted_flights": "diverted_flights",
    "stats:valid_arrivals": "valid_arrivals",
    "stats:avg_arr_delay_min": "avg_arr_delay_min",
    "stats:delayed_15_pct": "delayed_15_pct",
}

def quote(value):
    text = str(value or "")
    if "\n" in text or "\r" in text:
        raise ValueError("Nieoczekiwany znak nowej linii")
    return "'" + text.replace("\\", "\\\\").replace("'", "\\'") + "'"

with SOURCE.open(encoding="utf-8", newline="") as file:
    rows = list(csv.DictReader(file))

keys = [row["row_key"] for row in rows]

if not rows or len(keys) != len(set(keys)):
    raise ValueError("Brak danych lub duplikaty row_key")

commands = 0

with OUTPUT.open("w", encoding="utf-8") as file:
    for row in rows:
        key = quote(row["row_key"])

        for hbase_column, csv_column in COLUMNS.items():
            value = quote(row[csv_column])

            file.write(
                f"put 'bigdata_airport_monthly', "
                f"{key}, '{hbase_column}', {value}\n"
            )
            commands += 1

print("Liczba rekordow:", len(rows))
print("Liczba polecen PUT:", commands)
print("Wygenerowany plik:", OUTPUT)
