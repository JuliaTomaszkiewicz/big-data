from pyspark.sql import SparkSession, functions as F

STAGING_PATH = "/user/vagrant/flights_project/staging/bts"
CURATED_PATH = "/user/vagrant/flights_project/curated/flights"

spark = (
    SparkSession.builder
    .appName("prepare_flights_parquet")
    .config("spark.sql.parquet.compression.codec", "snappy")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("WARN")

raw_df = spark.read.json(STAGING_PATH)
input_count = raw_df.count()
print(f"Wczytano rekordow ze staging: {input_count}")

typed_df = raw_df.select(
    F.col("FlightDate").cast("string").alias("FlightDate"),
    F.col("Reporting_Airline").cast("string").alias("Reporting_Airline"),
    F.col("Origin").cast("string").alias("Origin"),
    F.col("Dest").cast("string").alias("Dest"),
    F.col("DepDelay").cast("double").alias("DepDelay"),
    F.col("ArrDelay").cast("double").alias("ArrDelay"),
    F.col("DepDel15").cast("double").cast("int").alias("DepDel15"),
    F.col("ArrDel15").cast("double").cast("int").alias("ArrDel15"),
    F.col("Cancelled").cast("double").cast("int").alias("Cancelled"),
    F.col("Diverted").cast("double").cast("int").alias("Diverted"),
    F.col("Distance").cast("double").alias("Distance"),
    F.col("Year").cast("double").cast("int").alias("year"),
    F.col("Month").cast("double").cast("int").alias("month"),
)

clean_df = typed_df.filter(
    F.col("FlightDate").isNotNull() & (F.col("FlightDate") != "") &
    F.col("Origin").isNotNull() & (F.col("Origin") != "") &
    F.col("Dest").isNotNull() & (F.col("Dest") != "") &
    F.col("Reporting_Airline").isNotNull() & (F.col("Reporting_Airline") != "") &
    F.col("year").isNotNull() &
    F.col("month").isNotNull()
)

clean_count = clean_df.count()
print(f"Rekordow po walidacji: {clean_count} (odrzucono: {input_count - clean_count})")
clean_df.printSchema()

(
    clean_df.coalesce(4)
    .write
    .mode("overwrite")
    .partitionBy("year", "month")
    .parquet(CURATED_PATH)
)

print(f"Zapisano Parquet do: {CURATED_PATH}")
spark.stop()
