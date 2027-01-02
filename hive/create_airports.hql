CREATE DATABASE IF NOT EXISTS bigdata;

CREATE EXTERNAL TABLE IF NOT EXISTS bigdata.airports (
    id STRING,
    ident STRING,
    iata_code STRING,
    name STRING,
    type STRING,
    latitude_deg DOUBLE,
    longitude_deg DOUBLE,
    iso_country STRING,
    iso_region STRING,
    municipality STRING,
    scheduled_service STRING
)
STORED AS PARQUET
LOCATION 'hdfs:///user/vagrant/flights_project/curated/airports';
