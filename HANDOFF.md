# HANDOFF — przekazanie środowiska (Osoba 1 → Osoba 2)

**Data przekazania:** 30.12.2026  
**Osoba 1 (Julia):** kompletny etap MVP (Kroki 1–10) dla danych BTS (styczeń 2024, 547 271 lotów).

---

## 1. Co działa na VM i jest gotowe do użycia
Wszystkie usługi stosu Big Data są zainstalowane i przetestowane (`docs/environment.md`). Po każdym restarcie VM uruchom je poleceniem:

~~~bash
sudo bigdata-start
bigdata-status
~~~

### Gotowe zasoby po etapie Osoby 1
- **Repozytorium na VM:** `~/bigdata-flight-delays` (pamiętaj o `git pull origin main` na starcie).
- **Apache NiFi (`http://localhost:9443/nifi/`):** grupa procesowa `BTS_Flights_Pipeline` (obecnie **zatrzymana**, aby nie zajmowała RAM-u — nie uruchamiaj jej, jeśli nie wrzucasz nowych plików BTS). Eksport: `nifi/BTS_Flights_Pipeline.json`.
  - Dla OurAirports utwórz osobną grupę procesową, np. `OurAirports_Pipeline`.
- **Apache Kafka (`localhost:9092`):** istnieje temat `flights.validated` (`/usr/local/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --list`). Swój temat utwórz jako `airports.validated`.
- **HDFS (użytkownik `vagrant`):**
  - `/user/vagrant/flights_project/raw/bts/On_Time_2024_01.zip` (26,3 MB)
  - `/user/vagrant/flights_project/staging/bts/` (134 pliki JSON, 124,3 MB)
  - `/user/vagrant/flights_project/curated/flights/year=2024/month=1/` (4 pliki Parquet/Snappy, 2,7 MB — **547 271 rekordów**)
  - `/user/vagrant/flights_project/curated/basic_metrics_monthly/` (wynik `spark/basic_metrics.py`)
  - Proponowane katalogi dla OurAirports: `/user/vagrant/flights_project/{raw,staging,curated}/airports`
- **Apache Hive (`jdbc:hive2://localhost:10000/`):**
  - Baza `bigdata`, tabela zewnętrzna `bigdata.flights` (partycjonowana po `year`, `month`).

---

## 2. Szybki test wejścia dla Osoby 2 (Krok 1 Dnia 3)
Sprawdzenie tabeli `bigdata.flights` w Beeline:

~~~bash
cd ~/bigdata-flight-delays
beeline -u jdbc:hive2://localhost:10000/ -n vagrant -f hive/sample_queries.sql
~~~

Odczyt danych w PySpark (dwie opcje):
- **Najprostsza (bezpośrednio z Parquet z zachowaniem kolumn `year` i `month`):**

~~~python
flights = spark.read.parquet("/user/vagrant/flights_project/curated/flights")
~~~

- **Przez Hive Metastore (jeśli chcesz używać `spark.table("bigdata.flights")`):** uruchom `spark-submit` / `pyspark` z opcjami:

~~~bash
--conf spark.sql.hive.metastore.version=3.1.3 \
--conf spark.sql.hive.metastore.jars=maven \
--conf spark.sql.warehouse.dir=hdfs://localhost:8020/user/hive/warehouse
~~~

---

## 3. Reguły jakości danych (uzgodnione i zaimplementowane)
- Loty anulowane (`Cancelled = 1`) i przekierowane (`Diverted = 1`) są liczone osobno; puste `DepDelay`/`ArrDelay` pozostają `NULL` (nie zamieniamy ich na `0`).
- Średnie/mediany opóźnień oraz udział `>= 15 min` (`ArrDel15`, `DepDel15`) wyliczamy wyłącznie dla lotów zrealizowanych (`Cancelled = 0 AND Diverted = 0`).
- Przykładowe metryki kontrolne dla 01/2024 (`tests/evidence/p1_t5_basic_metrics.log`): `total_flights = 547271`, `completed = 525370`, `cancelled = 20389 (3.73%)`, `diverted = 1512 (0.28%)`, `avg_arr_delay = 10.35`, `median_arr_delay = -5.0`, `arr_del15_pct = 24.06%`.

---

## 4. Czego nie zrobiono na etapie MVP / na co uważać
- **Wolumen danych:** obecnie w systemie jest 1 miesiąc MVP (styczeń 2024). Rozszerzenie o kolejne miesiące 2024–2025 zaplanowano po integracji end-to-end (09.01.2027). Uwaga na dysk VM (~11 GB wolnego miejsca): rozpakowany CSV w `~/data/bts_raw/` zajmuje ~247 MB i można go bezpiecznie usunąć po załadowaniu ZIP.
- **NiFi + Kafka:** w `PublishKafkaRecord_2_6` ustaw `Use Transactions = false` (na jedno-węzłowym brokerze transakcje blokują zapis).
- **Katalogi lokalne NiFi:** `~/nifi/bts_in` i `~/nifi/errors_bts` należą do przepływu BTS — dla OurAirports użyj osobnych (np. `~/nifi/airports_in`, `~/nifi/errors_airports`).
