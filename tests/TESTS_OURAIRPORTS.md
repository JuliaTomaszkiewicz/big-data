# Testy funkcjonalne i integracyjne - OurAirports

## Zakres

Testy przeprowadzono 2 stycznia 2027 r.

Dane lotnicze BTS obejmuja styczen 2024.
Zbior referencyjny OurAirports obejmuje 2035 lotnisk USA
z niepustym i unikalnym kodem IATA.

## T01. Walidacja danych OurAirports

Cel: Sprawdzenie jakosci danych referencyjnych.

Kroki:
1. Pobranie airports.csv.
2. Filtrowanie iso_country = US.
3. Odrzucenie rekordow bez kodu IATA.
4. Kontrola unikalnosci kodow.

Oczekiwany wynik:
2035 lotnisk, brak pustych i zduplikowanych kodow IATA.

Wynik:
2035 rekordow, 0 pustych kodow, 0 duplikatow.

Status: PASS.

Dowod: tests/evidence/airports/ourairports_validation.txt.

## T02. Filtrowanie w Apache NiFi

Cel: Sprawdzenie transformacji CSV do JSON.

Kroki:
1. GetFile odczytuje airports.csv.
2. QueryRecord filtruje lotniska USA z kodem IATA.
3. Kontrola record.count i kolejki failure.

Oczekiwany wynik:
2035 rekordow, 0 bledow.

Wynik:
2035 rekordow, kolejka failure pusta.

Status: PASS.

Dowod: [schemat przeplywu NiFi](evidence/airports/nifi_ourairports_pipeline.png), [atrybuty FlowFile](evidence/airports/nifi_kafka_counts.png).

## T03. Publikowanie i odbior Kafka

Cel: Sprawdzenie buforowania danych w Kafka.

Kroki:
1. PublishKafkaRecord publikuje do airports.validated.
2. ConsumeKafkaRecord odczytuje dane.
3. Kontrola msg.count, record.count i kolejek bledow.

Oczekiwany wynik:
2035 wyslanych i 2035 odebranych rekordow.

Wynik:
2035 wyslanych, 2035 odebranych, 0 bledow.

Status: PASS.

Dowod: [atrybuty FlowFile - 2035 rekordow](evidence/airports/nifi_kafka_counts.png), [schemat NiFi i Kafka](evidence/airports/nifi_ourairports_pipeline.png).

## T04. Zapis danych w HDFS

Cel: Sprawdzenie trwalego składowania danych.

Kroki:
1. PutHDFS zapisuje JSON Lines.
2. Sprawdzenie poprawnosci 2035 obiektow JSON.
3. Spark konwertuje dane do Parquet.
4. Kontrola katalogow HDFS i plikow _SUCCESS.

Oczekiwany wynik:
2035 poprawnych rekordow i zapisany Parquet.

Wynik:
2035 rekordow JSON; plik Parquet utworzony.

Status: PASS.

Dowod: tests/evidence/airports/hdfs_outputs.log.

## T05. Odczyt tabeli Hive

Cel: Sprawdzenie poprawnosci tabeli wymiaru.

Kroki:
1. Utworzenie bigdata.airports.
2. SELECT COUNT(*) FROM bigdata.airports.

Oczekiwany wynik: 2035.

Wynik: 2035.

Status: PASS.

Dowod: tests/evidence/airports/hive_join_validation.log.

## T06. Integracja BTS i OurAirports

Cel: Sprawdzenie dwoch LEFT JOIN i zachowania liczby lotow.

Kroki:
1. JOIN po origin = iata_code.
2. JOIN po dest = iata_code.
3. Kontrola liczby rekordow przed i po JOIN.
4. Kontrola dopasowania obu lotnisk.

Oczekiwany wynik:
547271 lotow przed i po JOIN.

Wynik:
547271 lotow przed i po JOIN.
540212 dopasowan wylotu.
540224 dopasowania przylotu.
533332 loty z dopasowanymi oboma lotniskami.

Status: PASS.

Dowod: tests/evidence/airports/hive_join_validation.log.

## T07. Analizy wsadowe Spark SQL

Cel: Sprawdzenie generowania rankingow i agregatow.

Kroki:
1. Obliczenie rankingu stanow.
2. Obliczenie rankingu lotnisk.
3. Obliczenie rankingu tras.
4. Obliczenie statystyk przewoznikow.
5. Kontrola plikow Parquet w HDFS.

Oczekiwany wynik:
Poprawne wykonanie analiz i zapis wynikow.

Wynik:
42 stany, 84 lotniska, 1715 tras i 15 przewoznikow.
Wszystkie cztery zestawienia zapisane do Parquet.

Status: PASS.

Dowod: tests/evidence/airports/hdfs_outputs.log.

## T08. Zapis i odczyt Apache HBase

Cel: Sprawdzenie warstwy serving layer.

Kroki:
1. Przygotowanie miesiecznych agregatow w Spark.
2. Generowanie polecen put.
3. Import do tabeli bigdata_airport_monthly.
4. Wykonanie count i get dla DFW#2024#01.

Oczekiwany wynik:
325 rekordow, zgodnosc odczytu HBase z wynikiem Spark.

Wynik:
325 rekordow.
DFW#2024#01:
total_flights = 23588
cancelled_flights = 694
diverted_flights = 44
valid_arrivals = 22850
avg_arr_delay_min = 22.93
delayed_15_pct = 30.98

Status: PASS.

Dowod: tests/evidence/airports/hbase_read_test.log.

## Ograniczenia

Wyniki analiz obejmuja obecnie tylko styczen 2024.

Zrzuty ekranu NiFi sa dostepne w tests/evidence/airports/. Atrybuty FlowFile potwierdzaja liczbe 2035 rekordow w przeplywie, natomiast sam screenshot nie jest niezaleznym odczytem z brokera Kafka.
