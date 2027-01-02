from pyspark.sql import SparkSession

INPUT = "hdfs:///user/vagrant/flights_project/curated/flights_enriched"
OUTPUT = "hdfs:///user/vagrant/flights_project/analytics/route_arrival_delays_2024_01"

spark = (
    SparkSession.builder
    .appName("Flights_Route_Delay_Ranking")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")

try:
    flights = spark.read.parquet(INPUT)
    flights.createOrReplaceTempView("flights_enriched")

    print("WSZYSTKIE LOTY:", flights.count())

    ranking = spark.sql("""
        SELECT
            origin,
            MAX(origin_airport_name) AS origin_airport,
            dest,
            MAX(dest_airport_name) AS dest_airport,
            COUNT(*) AS flights_count,
            ROUND(AVG(arrdelay), 2) AS avg_delay_min,
            ROUND(
                percentile_approx(arrdelay, 0.5), 2
            ) AS median_delay_min,
            ROUND(
                100.0 * AVG(
                    CASE
                        WHEN arrdelay >= 15 THEN 1.0
                        ELSE 0.0
                    END
                ), 2
            ) AS delayed_15_pct
        FROM flights_enriched
        WHERE year = 2024
          AND month = 1
          AND cancelled = 0
          AND diverted = 0
          AND arrdelay IS NOT NULL
          AND origin IS NOT NULL
          AND dest IS NOT NULL
        GROUP BY origin, dest
        HAVING COUNT(*) >= 100
        ORDER BY avg_delay_min DESC, flights_count DESC
    """)

    print("\nTOP 10 TRAS - NAJWIEKSZE OPOZNIENIA:")
    ranking.show(10, truncate=False)

    print("LICZBA TRAS W RANKINGU:", ranking.count())

    ranking.write.mode("overwrite").parquet(OUTPUT)

    print("SUCCESS: Ranking tras zapisany do HDFS")
    print("SCIEZKA:", OUTPUT)

finally:
    spark.stop()
