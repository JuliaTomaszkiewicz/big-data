from pyspark.sql import SparkSession
from pyspark.sql import functions as F

INPUT = "hdfs:///user/vagrant/flights_project/curated/flights_enriched"
OUTPUT = "hdfs:///user/vagrant/flights_project/analytics/airline_stats_2024_01"

spark = (
    SparkSession.builder
    .appName("Flights_Airline_Statistics")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")

try:
    flights = spark.read.parquet(INPUT)
    flights.createOrReplaceTempView("flights_enriched")

    stats = spark.sql("""
        SELECT
            reporting_airline AS airline,
            COUNT(*) AS total_flights,

            SUM(CASE WHEN cancelled = 1
                     THEN 1 ELSE 0 END) AS cancelled_flights,

            ROUND(100.0 * AVG(
                CASE WHEN cancelled = 1
                     THEN 1.0 ELSE 0.0 END
            ), 2) AS cancelled_pct,

            SUM(CASE WHEN diverted = 1
                     THEN 1 ELSE 0 END) AS diverted_flights,

            SUM(CASE
                WHEN cancelled = 0
                 AND diverted = 0
                 AND arrdelay IS NOT NULL
                THEN 1 ELSE 0
            END) AS valid_arrivals,

            ROUND(AVG(
                CASE
                    WHEN cancelled = 0
                     AND diverted = 0
                    THEN arrdelay
                    ELSE NULL
                END
            ), 2) AS avg_arr_delay_min,

            ROUND(
                percentile_approx(
                    CASE
                        WHEN cancelled = 0 AND diverted = 0
                        THEN arrdelay
                        ELSE NULL
                    END,
                    0.5
                ), 2
            ) AS median_arr_delay_min,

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
        WHERE year = 2024
          AND month = 1
          AND reporting_airline IS NOT NULL
        GROUP BY reporting_airline
    """)

    print("\nTOP 10 LINII - SREDNIE OPOZNIENIA:")
    stats.filter("valid_arrivals >= 1000") \
         .orderBy(F.desc("avg_arr_delay_min")) \
         .show(10, truncate=False)

    print("\nTOP 10 LINII - PROCENT ANULOWANYCH LOTOW:")
    stats.filter("total_flights >= 1000") \
         .orderBy(F.desc("cancelled_pct")) \
         .show(10, truncate=False)

    print("LICZBA PRZEWOZNIKOW:", stats.count())

    stats.write.mode("overwrite").parquet(OUTPUT)

    print("SUCCESS: Statystyki przewoznikow zapisane do HDFS")
    print("SCIEZKA:", OUTPUT)

finally:
    spark.stop()
