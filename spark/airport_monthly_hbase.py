from pyspark.sql import SparkSession
from pyspark.sql import functions as F

INPUT = "hdfs:///user/vagrant/flights_project/curated/flights_enriched"

OUTPUT_PARQUET = (
    "hdfs:///user/vagrant/flights_project/"
    "analytics/airport_monthly_hbase_parquet"
)

OUTPUT_CSV = (
    "hdfs:///user/vagrant/flights_project/"
    "analytics/airport_monthly_hbase_csv"
)

spark = (
    SparkSession.builder
    .appName("Airport_Monthly_HBase_Preparation")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")

try:
    flights = spark.read.parquet(INPUT)
    flights.createOrReplaceTempView("flights_enriched")

    monthly = spark.sql("""
        SELECT
            CONCAT(
                UPPER(dest),
                '#',
                CAST(year AS STRING),
                '#',
                LPAD(CAST(month AS STRING), 2, '0')
            ) AS row_key,

            UPPER(dest) AS iata_code,
            MAX(dest_airport_name) AS airport_name,
            MAX(dest_region) AS state,
            year,
            month,

            COUNT(*) AS total_flights,

            SUM(
                CASE WHEN cancelled = 1
                     THEN 1 ELSE 0 END
            ) AS cancelled_flights,

            SUM(
                CASE WHEN diverted = 1
                     THEN 1 ELSE 0 END
            ) AS diverted_flights,

            SUM(
                CASE
                    WHEN cancelled = 0
                     AND diverted = 0
                     AND arrdelay IS NOT NULL
                    THEN 1 ELSE 0
                END
            ) AS valid_arrivals,

            ROUND(AVG(
                CASE
                    WHEN cancelled = 0
                     AND diverted = 0
                    THEN arrdelay
                    ELSE NULL
                END
            ), 2) AS avg_arr_delay_min,

            ROUND(100.0 * AVG(
                CASE
                    WHEN cancelled = 0
                     AND diverted = 0
                     AND arrdelay IS NOT NULL
                    THEN CASE WHEN arrdelay >= 15
                              THEN 1.0 ELSE 0.0 END
                    ELSE NULL
                END
            ), 2) AS delayed_15_pct

        FROM flights_enriched

        WHERE dest_matched = true
          AND dest IS NOT NULL
          AND year IS NOT NULL
          AND month IS NOT NULL

        GROUP BY dest, year, month
    """)

    count = monthly.count()

    duplicates = (
        monthly.groupBy("row_key")
        .count()
        .filter(F.col("count") > 1)
        .count()
    )

    print("LICZBA REKORDOW MIESIECZNYCH:", count)
    print("DUPLIKATY ROW_KEY:", duplicates)

    if count == 0 or duplicates != 0:
        raise ValueError("Blad walidacji agregatow HBase")

    print("\nPRZYKLADOWY REKORD DFW:")
    monthly.filter(
        F.col("row_key") == "DFW#2024#01"
    ).show(truncate=False)

    # Parquet do archiwizacji wynikow w HDFS
    monthly.write.mode("overwrite").parquet(OUTPUT_PARQUET)

    # CSV do pozniejszego zaladowania do HBase
    (
        monthly.coalesce(1)
        .write
        .mode("overwrite")
        .option("header", "true")
        .csv(OUTPUT_CSV)
    )

    print("SUCCESS: Agregaty miesieczne przygotowane")
    print("PARQUET:", OUTPUT_PARQUET)
    print("CSV:", OUTPUT_CSV)

finally:
    spark.stop()
