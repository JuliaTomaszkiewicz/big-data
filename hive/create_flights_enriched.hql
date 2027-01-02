CREATE EXTERNAL TABLE IF NOT EXISTS bigdata.flights_enriched (
    flightdate STRING,
    reporting_airline STRING,
    origin STRING,
    dest STRING,
    depdelay DOUBLE,
    arrdelay DOUBLE,
    depdel15 INT,
    arrdel15 INT,
    cancelled INT,
    diverted INT,
    distance DOUBLE,
    origin_airport_name STRING,
    origin_airport_type STRING,
    origin_region STRING,
    dest_airport_name STRING,
    dest_airport_type STRING,
    dest_region STRING,
    origin_matched BOOLEAN,
    dest_matched BOOLEAN
)
PARTITIONED BY (
    year INT,
    month INT
)
STORED AS PARQUET
LOCATION 'hdfs:///user/vagrant/flights_project/curated/flights_enriched';

MSCK REPAIR TABLE bigdata.flights_enriched;

SHOW PARTITIONS bigdata.flights_enriched;
