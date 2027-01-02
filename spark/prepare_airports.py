from pyspark.sql import SparkSession
from pyspark.sql import functions as F

INPUT = "hdfs:///user/vagrant/flights_project/staging/airports_json"
OUTPUT = "hdfs:///user/vagrant/flights_project/curated/airports"

spark = (
    SparkSession.builder
    .appName("OurAirports_Preparation")
    .getOrCreate()
)

try:
    # 1. Odczyt JSON Lines z HDFS
    df = spark.read.json(INPUT)
    print("Rekordy wejsciowe:", df.count())

    # 2. Filtrowanie i normalizacja kodow IATA
    airports = (
        df.filter(F.col("iso_country") == "US")
        .filter(F.col("iata_code").isNotNull())
        .withColumn("iata_code", F.upper(F.trim(F.col("iata_code"))))
        .filter(F.length("iata_code") > 0)
        .select(
            "id",
            "ident",
            "iata_code",
            "name",
            "type",
            F.col("latitude_deg").cast("double").alias("latitude_deg"),
            F.col("longitude_deg").cast("double").alias("longitude_deg"),
            "iso_country",
            "iso_region",
            "municipality",
            "scheduled_service"
        )
    )

    # 3. Kontrola jakosci
    count = airports.count()
    duplicates = (
        airports.groupBy("iata_code")
        .count()
        .filter(F.col("count") > 1)
        .count()
    )

    print("Rekordy po filtracji:", count)
    print("Duplikaty IATA:", duplicates)

    if count != 2035 or duplicates != 0:
        raise ValueError("Blad walidacji danych OurAirports")

    # 4. Zapis do Parquet w HDFS
    airports.coalesce(1).write.mode("overwrite").parquet(OUTPUT)

    print("SUCCESS: OurAirports zapisane do Parquet")
    print("Sciezka:", OUTPUT)

finally:
    spark.stop()
