from pyspark.sql import SparkSession

INPUT = "hdfs:///user/vagrant/flights_project/curated/flights_enriched"
OUTPUT = "hdfs:///user/vagrant/flights_project/analytics/state_arrival_delays_2024_01"

spark = (
    SparkSession.builder
    .appName("Flights_State_Delay_Ranking")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")

try:
    # Odczyt polaczonych danych z HDFS
    flights = spark.read.parquet(INPUT)
    flights.createOrReplaceTempView("flights_enriched")

    print("WSZYSTKIE LOTY:", flights.count())

    # Analiza oparta na Spark SQL
    ranking = spark.sql("""
        WITH valid_flights AS (
            SELECT
                dest_region,
                arrdelay
            FROM flights_enriched
            WHERE year = 2024
              AND month = 1
              AND cancelled = 0
              AND diverted = 0
              AND arrdelay IS NOT NULL
              AND dest_region IS NOT NULL
        )
        SELECT
            dest_region AS state,
            COUNT(*) AS flights_count,
            ROUND(AVG(arrdelay), 2) AS avg_delay_min,
            ROUND(percentile_approx(arrdelay, 0.5), 2)
                AS median_delay_min,
            ROUND(
                100.0 * AVG(
                    CASE WHEN arrdelay >= 15 THEN 1 ELSE 0 END
                ),
                2
            ) AS delayed_15_pct
        FROM valid_flights
        GROUP BY dest_region
        HAVING COUNT(*) >= 1000
        ORDER BY avg_delay_min DESC
    """)

    print("\nTOP 10 STANOW - NAJWIEKSZE OPOZNIENIA:")
    ranking.show(10, truncate=False)

    print("LICZBA STANOW W RANKINGU:", ranking.count())

    # Zapis wynikow do osobnego katalogu HDFS
    ranking.write.mode("overwrite").parquet(OUTPUT)

    print("SUCCESS: Ranking stanow zapisany do HDFS")
    print("SCIEZKA:", OUTPUT)

finally:
    spark.stop()
