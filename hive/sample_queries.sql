-- Szybki test odczytu tabeli bigdata.flights dla Osoby 2
SHOW DATABASES;
SHOW TABLES IN bigdata;
DESCRIBE bigdata.flights;
SHOW PARTITIONS bigdata.flights;

SELECT FlightDate, Reporting_Airline, Origin, Dest, DepDelay, ArrDelay, Cancelled, Diverted, year, month
FROM bigdata.flights
WHERE year = 2024 AND month = 1
LIMIT 5;
