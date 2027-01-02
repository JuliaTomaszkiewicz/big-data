from pyspark.sql import SparkSession
from pyspark.sql import functions as F

FLIGHTS_PATH = "hdfs:///user/vagrant/flights_project/curated/flights"
AIRPORTS_PATH = "hdfs:///user/vagrant/flights_project/curated/airports"
OUTPUT_PATH = "hdfs:///user/vagrant/flights_project/curated/flights_enriched"

spark = (
    SparkSession.builder
    .appName("Flights_Airports_Join")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")

try:
    # 1. Odczyt obu zbiorow z HDFS
    flights = spark.read.parquet(FLIGHTS_PATH)
    airports = spark.read.parquet(AIRPORTS_PATH)

    flights_count = flights.count()
    airports_count = airports.count()

    print("LOTY PRZED JOIN:", flights_count)
    print("LOTNISKA:", airports_count)

    # 2. Kontrola unikalnosci klucza IATA
    duplicates = (
        airports.groupBy("iata_code")
        .count()
        .filter(F.col("count") > 1)
        .count()
    )

    if duplicates != 0:
        raise ValueError("Wykryto duplikaty IATA!")

    # 3. Dwa LEFT JOIN: lotnisko wylotu i przylotu
    f = flights.alias("f")
    ao = F.broadcast(airports.alias("ao"))
    ad = F.broadcast(airports.alias("ad"))

    joined = (
        f.join(
            ao,
            F.upper(F.trim(F.col("f.origin"))) == F.col("ao.iata_code"),
            "left"
        )
        .join(
            ad,
            F.upper(F.trim(F.col("f.dest"))) == F.col("ad.iata_code"),
            "left"
        )
    )

    # 4. Zachowanie danych lotu i dodanie danych lotnisk
    enriched = joined.select(
        "f.*",
        F.col("ao.name").alias("origin_airport_name"),
        F.col("ao.type").alias("origin_airport_type"),
        F.col("ao.iso_region").alias("origin_region"),
        F.col("ad.name").alias("dest_airport_name"),
        F.col("ad.type").alias("dest_airport_type"),
        F.col("ad.iso_region").alias("dest_region"),
        F.col("ao.iata_code").isNotNull().alias("origin_matched"),
        F.col("ad.iata_code").isNotNull().alias("dest_matched")
    )

    # 5. Audyt jakosci JOIN
    joined_count = enriched.count()

    audit = enriched.agg(
        F.sum(F.col("origin_matched").cast("int")).alias("origin_ok"),
        F.sum(F.col("dest_matched").cast("int")).alias("dest_ok"),
        F.sum(
            (F.col("origin_matched") & F.col("dest_matched")).cast("int")
        ).alias("both_ok")
    ).first()

    print("LOTY PO JOIN:", joined_count)
    print("DOPASOWANE LOTNISKA WYLOTU:", audit["origin_ok"])
    print("DOPASOWANE LOTNISKA PRZYLOTU:", audit["dest_ok"])
    print("OBYDWA LOTNISKA DOPASOWANE:", audit["both_ok"])

    if joined_count != flights_count:
        raise ValueError("JOIN zmienil liczbe lotow!")

    print("TEST LICZBY LOTOW: PASS")

    # 6. Przykladowe wyniki
    enriched.select(
        "origin",
        "origin_airport_name",
        "dest",
        "dest_airport_name"
    ).show(10, truncate=False)

    # 7. Zapis do ODDZIELNEGO katalogu HDFS
    enriched.write \
        .mode("overwrite") \
        .partitionBy("year", "month") \
        .parquet(OUTPUT_PATH)

    print("SUCCESS: JOIN zapisany do Parquet")
    print("SCIEZKA:", OUTPUT_PATH)

finally:
    spark.stop()
