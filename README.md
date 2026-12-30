# Big Data: Wielowymiarowa analiza opóźnień lotów w USA

Projekt zespołowy realizowany na stosie Big Data (Apache NiFi, Kafka, HDFS, Hive, Spark, HBase) z wykorzystaniem zbiorów **BTS TranStats (On-Time Performance)** oraz **OurAirports (`airports.csv`)**.

## Kontrakt techniczny
- **Tematy Kafka (`localhost:9092`):** `flights.validated`, `airports.validated`
- **Baza i tabele Hive (`jdbc:hive2://localhost:10000/`):** `bigdata.flights` (partycjonowana `year`, `month`), `bigdata.airports`
- **Klucz integracji:** `flights.Origin = airports.iata_code` oraz `flights.Dest = airports.iata_code` (dwa `LEFT JOIN`)
- **Ścieżki HDFS:**
  - RAW: `/user/vagrant/flights_project/raw/bts/`
  - STAGING: `/user/vagrant/flights_project/staging/bts/`
  - CURATED (Parquet/Snappy): `/user/vagrant/flights_project/curated/flights/`
  - Podstawowe metryki miesięczne: `/user/vagrant/flights_project/curated/basic_metrics_monthly/`

## Schemat tabeli `bigdata.flights`
`FlightDate (STRING)`, `Reporting_Airline (STRING)`, `Origin (STRING)`, `Dest (STRING)`, `DepDelay (DOUBLE)`, `ArrDelay (DOUBLE)`, `DepDel15 (INT)`, `ArrDel15 (INT)`, `Cancelled (INT)`, `Diverted (INT)`, `Distance (DOUBLE)`, partycje: `year (INT)`, `month (INT)`.

## Uruchomienie etapu BTS (Osoba 1)
1. Uruchomienie usług na VM: `sudo bigdata-start`
2. Utworzenie tematu Kafka: `./kafka/setup_topics.sh`
3. Pobranie danych BTS: `./scripts/download_bts.sh 2024 1` i skopiowanie ZIP do `~/nifi/bts_in/` (przy uruchomionej grupie `BTS_Flights_Pipeline` w NiFi).
4. Konwersja staging → Parquet/Snappy:
   `spark-submit --master local[2] --driver-memory 2g spark/prepare_flights.py`
5. Rejestracja tabeli zewnętrznej w Hive:
   `beeline -u jdbc:hive2://localhost:10000/ -n vagrant -f hive/create_flights_table.sql`
6. Podstawowe metryki Spark SQL i test `P1-T5`:
   `spark-submit --master local[2] --driver-memory 2g spark/basic_metrics.py`
