from pyspark.sql import SparkSession

INPUT = "hdfs:///user/vagrant/flights_project/curated/flights_enriched"
OUTPUT = "hdfs:///user/vagrant/flights_project/analytics/airport_arrival_delays_2024_01"

spark = (
    SparkSession.builder
    .appName("Flights_Airport_Delay_Ranking")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")

try:
    flights = spark.read.parquet(INPUT)
    flights.createOrReplaceTempView("flights_enriched")

    ranking = spark.sql("""
        SELECT
            dest AS iata_code,
            dest_airport_name AS airport_name,
            dest_region AS state,
            dest_airport_type AS airport_type,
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
        FROM flights_enriched
        WHERE year = 2024
          AND month = 1
          AND cancelled = 0
          AND diverted = 0
          AND arrdelay IS NOT NULL
          AND dest_matched = true
        GROUP BY
            dest,
            dest_airport_name,
            dest_region,
            dest_airport_type
        HAVING COUNT(*) >= 1000
        ORDER BY avg_delay_min DESC, flights_count DESC
    """)

    print("\nTOP 10 LOTNISK - NAJWIEKSZE OPOZNIENIA:")
    ranking.show(10, truncate=False)

    print("LICZBA LOTNISK W RANKINGU:", ranking.count())

    ranking.write.mode("overwrite").parquet(OUTPUT)

    print("SUCCESS: Ranking lotnisk zapisany do HDFS")
    print("SCIEZKA:", OUTPUT)

finally:
    spark.stop()
