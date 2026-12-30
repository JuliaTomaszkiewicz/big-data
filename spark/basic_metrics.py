from pyspark.sql import SparkSession
from pyspark.sql.types import StructType, StructField, StringType, DoubleType, IntegerType

CURATED_FLIGHTS = "/user/vagrant/flights_project/curated/flights"
METRICS_OUT = "/user/vagrant/flights_project/curated/basic_metrics_monthly"

spark = (
    SparkSession.builder
    .appName("basic_metrics_flights")
    .config("spark.sql.parquet.compression.codec", "snappy")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("WARN")

METRICS_SQL = """
SELECT
    year,
    month,
    COUNT(*) AS total_flights,
    SUM(CASE WHEN Cancelled = 0 AND Diverted = 0 THEN 1 ELSE 0 END) AS completed_flights,
    SUM(CASE WHEN Cancelled = 1 THEN 1 ELSE 0 END) AS cancelled_flights,
    SUM(CASE WHEN Diverted = 1 THEN 1 ELSE 0 END) AS diverted_flights,
    ROUND(100.0 * SUM(CASE WHEN Cancelled = 1 THEN 1 ELSE 0 END) / COUNT(*), 2) AS cancelled_pct,
    ROUND(100.0 * SUM(CASE WHEN Diverted = 1 THEN 1 ELSE 0 END) / COUNT(*), 2) AS diverted_pct,
    SUM(CASE WHEN DepDelay IS NULL THEN 1 ELSE 0 END) AS dep_delay_nulls,
    SUM(CASE WHEN ArrDelay IS NULL THEN 1 ELSE 0 END) AS arr_delay_nulls,
    ROUND(AVG(CASE WHEN Cancelled = 0 AND Diverted = 0 THEN DepDelay END), 2) AS avg_dep_delay,
    ROUND(percentile_approx(CASE WHEN Cancelled = 0 AND Diverted = 0 THEN DepDelay END, 0.5), 2) AS median_dep_delay,
    ROUND(AVG(CASE WHEN Cancelled = 0 AND Diverted = 0 THEN ArrDelay END), 2) AS avg_arr_delay,
    ROUND(percentile_approx(CASE WHEN Cancelled = 0 AND Diverted = 0 THEN ArrDelay END, 0.5), 2) AS median_arr_delay,
    ROUND(100.0 * AVG(CASE WHEN Cancelled = 0 AND Diverted = 0 THEN DepDel15 END), 2) AS dep_del15_pct,
    ROUND(100.0 * AVG(CASE WHEN Cancelled = 0 AND Diverted = 0 THEN ArrDel15 END), 2) AS arr_del15_pct
FROM {view_name}
GROUP BY year, month
ORDER BY year, month
"""

# ------------------------------------------------------------------
# 1. TEST P1-T5: Kontrolowana probka z lotem anulowanym i przekierowanym
# ------------------------------------------------------------------
print("=== TEST P1-T5: Weryfikacja obslugi NULL, Cancelled i Diverted ===")
sample_schema = StructType([
    StructField("FlightDate", StringType(), True),
    StructField("Reporting_Airline", StringType(), True),
    StructField("Origin", StringType(), True),
    StructField("Dest", StringType(), True),
    StructField("DepDelay", DoubleType(), True),
    StructField("ArrDelay", DoubleType(), True),
    StructField("DepDel15", IntegerType(), True),
    StructField("ArrDel15", IntegerType(), True),
    StructField("Cancelled", IntegerType(), True),
    StructField("Diverted", IntegerType(), True),
    StructField("Distance", DoubleType(), True),
    StructField("year", IntegerType(), True),
    StructField("month", IntegerType(), True),
])

# 2 loty zrealizowane (ArrDelay: 10 i 20 -> srednia = 15.0, >=15 min = 50%),
# 1 lot anulowany (NULL), 1 lot przekierowany (ArrDelay = NULL)
sample_rows = [
    ("2024-01-01", "AA", "JFK", "LAX", 5.0, 10.0, 0, 0, 0, 0, 2475.0, 2024, 1),
    ("2024-01-01", "AA", "JFK", "LAX", 25.0, 20.0, 1, 1, 0, 0, 2475.0, 2024, 1),
    ("2024-01-01", "AA", "JFK", "LAX", None, None, None, None, 1, 0, 2475.0, 2024, 1),
    ("2024-01-01", "AA", "JFK", "LAX", 12.0, None, 0, None, 0, 1, 2475.0, 2024, 1),
]
sample_df = spark.createDataFrame(sample_rows, schema=sample_schema)
sample_df.createOrReplaceTempView("flights_sample")

sample_res = spark.sql(METRICS_SQL.format(view_name="flights_sample"))
sample_res.show(truncate=False)

r = sample_res.first()
assert r["total_flights"] == 4
assert r["completed_flights"] == 2
assert r["avg_arr_delay"] == 15.0, f"Oczekiwano 15.0, otrzymano {r['avg_arr_delay']}"
assert r["arr_del15_pct"] == 50.0, f"Oczekiwano 50.0, otrzymano {r['arr_del15_pct']}"
assert r["cancelled_pct"] == 25.0
assert r["diverted_pct"] == 25.0
print("[OK] Test P1-T5 przeszedl: NULL nie zamienia sie w 0 (avg_arr_delay = 15.0 zamiast 7.5).\n")

# ------------------------------------------------------------------
# 2. AGREGACJA PELNYCH DANYCH CURATED (Parquet)
# ------------------------------------------------------------------
print("=== PODSTAWOWE MIARY DLA PELNYCH DANYCH (CURATED) ===")
flights_df = spark.read.parquet(CURATED_FLIGHTS)
flights_df.createOrReplaceTempView("flights")

monthly_metrics = spark.sql(METRICS_SQL.format(view_name="flights"))
monthly_metrics.show(truncate=False)

# Zapis tabeli wynikowej do HDFS (Parquet)
monthly_metrics.coalesce(1).write.mode("overwrite").parquet(METRICS_OUT)
print(f"Zapisano wyniki agregacji do: {METRICS_OUT}")

# Podglad kontrolny dla przewoznikow (top 10 wg liczby lotow)
print("=== PODGLAD KONTROLNY: TOP 10 PRZEWOZNIKOW WG LICZBY LOTOW ===")
spark.sql("""
SELECT
    Reporting_Airline,
    COUNT(*) AS total_flights,
    ROUND(100.0 * SUM(CASE WHEN Cancelled = 1 THEN 1 ELSE 0 END) / COUNT(*), 2) AS cancelled_pct,
    ROUND(AVG(CASE WHEN Cancelled = 0 AND Diverted = 0 THEN ArrDelay END), 2) AS avg_arr_delay,
    ROUND(100.0 * AVG(CASE WHEN Cancelled = 0 AND Diverted = 0 THEN ArrDel15 END), 2) AS arr_del15_pct
FROM flights
GROUP BY Reporting_Airline
ORDER BY total_flights DESC
LIMIT 10
""").show(truncate=False)

spark.stop()
