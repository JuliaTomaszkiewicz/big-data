# OurAirports – integracja danych i analizy opóźnień lotów

## 1. Cel

Integracja danych referencyjnych lotnisk OurAirports z danymi lotów
BTS w celu analizy opóźnień według lotnisk, stanów USA, tras
oraz przewoźników.

## 2. Architektura przetwarzania

OurAirports CSV
→ Apache NiFi (GetFile, QueryRecord)
→ Apache Kafka (airports.validated)
→ Apache NiFi (ConsumeKafkaRecord, PutHDFS)
→ HDFS (JSON Lines)
→ Apache Spark (Parquet)
→ Apache Hive (bigdata.airports)
→ Spark SQL (LEFT JOIN z BTS)
→ analizy i agregacje
→ Apache HBase

## 3. Przygotowanie danych OurAirports

Źródło: OurAirports, airports.csv.

Walidacja:
- Rekordy źródłowe: 86682
- Lotniska z iso_country = US: 32760
- Lotniska USA z niepustym IATA: 2035
- Duplikaty kodów IATA: 0

Dane zostały przefiltrowane w NiFi przy użyciu QueryRecord.

## 4. Kafka i HDFS

Temat Kafka: airports.validated

Wyniki testów:
- Wysłane wiadomości Kafka: 2035
- Odebrane rekordy Kafka: 2035
- Błędy przetwarzania: 0
- Rekordy JSON zapisane w HDFS: 2035

Katalog HDFS:
- staging/airports_json
- curated/airports

Spark zapisał dane referencyjne do Parquet z kompresją Snappy.

Tabela Hive:
- bigdata.airports: 2035 rekordów

## 5. Integracja z BTS

Tabela źródłowa: bigdata.flights
Tabela docelowa: bigdata.flights_enriched

Zastosowano dwa LEFT JOIN:
- flights.origin = airports.iata_code
- flights.dest = airports.iata_code

Wyniki:
- Liczba lotów przed JOIN: 547271
- Liczba lotów po JOIN: 547271
- Dopasowane lotniska wylotu: 540212
- Dopasowane lotniska przylotu: 540224
- Dopasowane oba lotniska: 533332

Test zachowania liczby lotów: PASS.

## 6. Wyniki analiz Spark SQL

Analizowany okres: styczeń 2024.

Ranking stanów:
- 42 stany spełniające próg 1000 prawidłowych przylotów
- Największa średnia: Iowa (US-IA), 18.59 min

Ranking lotnisk:
- 84 lotniska spełniające próg 1000 przylotów
- Największa średnia: DFW, 22.93 min
- DFW: 22850 prawidłowych przylotów

Ranking tras:
- 1715 tras spełniających próg 100 przylotów
- Największa średnia: BNA → DFW, 54.72 min

Statystyki przewoźników:
- 15 przewoźników
- Największa średnia opóźnienia: AA, 19.17 min
- Najwyższy odsetek anulowań: AS, 17.55%

Średnie opóźnienia liczono bez anulowanych i przekierowanych
lotów oraz rekordów bez czasu przylotu.
Odsetek anulowań liczono względem wszystkich lotów przewoźnika.

## 7. Apache HBase

Tabela: bigdata_airport_monthly

Rodziny kolumn:
- meta
- stats

Klucz wiersza:
IATA#ROK#MIESIAC

Liczba rekordów miesięcznych: 325
Duplikaty kluczy: 0

Test odczytu:
DFW#2024#01

- Wszystkie loty: 23588
- Anulowane: 694
- Przekierowane: 44
- Prawidłowe przyloty: 22850
- Średnie opóźnienie: 22.93 min
- Opóźnione co najmniej 15 min: 30.98%

Wyniki HBase są zgodne z wynikami Spark.

Dowód:
tests/evidence/airports/hbase_read_test.log

## 8. Ograniczenia

Aktualny zbiór BTS obejmuje styczeń 2024.
Wyników nie należy interpretować jako statystyk całych lat
2024–2025.

Rozszerzenie zakresu czasowego wymaga doładowania kolejnych
miesięcy BTS i ponownego przeliczenia analiz.
