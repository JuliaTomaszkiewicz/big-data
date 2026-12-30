CREATE DATABASE IF NOT EXISTS bigdata;

CREATE EXTERNAL TABLE IF NOT EXISTS bigdata.flights (
    FlightDate STRING,
    Reporting_Airline STRING,
    Origin STRING,
    Dest STRING,
    DepDelay DOUBLE,
    ArrDelay DOUBLE,
    DepDel15 INT,
    ArrDel15 INT,
    Cancelled INT,
    Diverted INT,
    Distance DOUBLE
)
PARTITIONED BY (year INT, month INT)
STORED AS PARQUET
LOCATION '/user/vagrant/flights_project/curated/flights';

MSCK REPAIR TABLE bigdata.flights;

SHOW PARTITIONS bigdata.flights;
SELECT COUNT(*) AS total_flights FROM bigdata.flights;
SELECT year, month, COUNT(*) AS cnt
FROM bigdata.flights
WHERE year = 2024 AND month = 1
GROUP BY year, month;
