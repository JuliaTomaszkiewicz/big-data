# HANDOFF — przekazanie środowiska (Osoba 1 → Osoba 2)

**Data przekazania:** 30.12.2026  
**Osoba 1 (Julia):** ukończony etap MVP (Kroki 1–10, testy `P1-T1`–`P1-T5`) dla danych BTS (styczeń 2024, 547 271 lotów).

---

> **Praca na osobnej, czystej VM:** Jeśli pracujesz na własnej maszynie wirtualnej (zamiast wspólnej VM Osoby 1), wykonaj najpierw pełną procedurę odtworzenia etapu BTS z sekcji *„Odtworzenie etapu BTS (Osoba 1) od zera na czystej VM”* w `README.md`, a następnie przejdź do weryfikacji z sekcji 2 poniżej.

## 1. Zweryfikowany stan usług i zasobów na VM
Wszystkie usługi z `bigdata-status` są dostępne (`docs/environment.md`). Po restarcie VM uruchom je poleceniem:

```bash
sudo bigdata-start
bigdata-status
```

### Zasoby przygotowane przez Osobę 1
- **Repozytorium na VM:** `~/bigdata-flight-delays` (na starcie wykonaj `git pull origin main`).
- **Apache NiFi (`http://localhost:9443/nifi/`):**
  - Grupa procesowa `BTS_Flights_Pipeline` jest obecnie **zatrzymana** (`runningCount = 0`).
  - Eksport flow: `nifi/BTS_Flights_Pipeline.json`, opis procesorów i ustawień: `nifi/README.md`.
  - Lokalne katalogi używane przez przepływ BTS: `~/nifi/bts_in` oraz `~/nifi/errors_bts` (dla OurAirports użyj osobnej grupy procesowej i osobnych katalogów lokalnych).
- **Apache Kafka (`localhost:9092`):**
  - Istnieje temat `flights.validated` (skrypt: `kafka/setup_topics.sh`).
  - Lista tematów: `/usr/local/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --list`.
  - Zgodnie z kontraktem temat dla OurAirports: `airports.validated`.
- **HDFS (użytkownik `vagrant`):**
  - `/user/vagrant/flights_project/raw/bts/On_Time_2024_01.zip` (26,3 MB)
  - `/user/vagrant/flights_project/staging/bts/` (134 pliki JSON, 124,3 MB)
  - `/user/vagrant/flights_project/curated/flights/year=2024/month=1/` (4 pliki Parquet/Snappy, 2,7 MB — **547 271 rekordów**)
  - `/user/vagrant/flights_project/curated/basic_metrics_monthly/` (wynik `spark/basic_metrics.py`)
- **Apache Hive (`jdbc:hive2://localhost:10000/`):**
  - Baza `bigdata`, tabela zewnętrzna `bigdata.flights` (Parquet, partycje `year`, `month`; wykryta partycja `year=2024/month=1`).

---

## 2. Przetestowane sposoby odczytu danych `flights` (punkt wejścia dla Osoby 2)

### W Hive (`beeline`)
```bash
cd ~/bigdata-flight-delays
beeline -u jdbc:hive2://localhost:10000/ -n vagrant -f hive/sample_queries.sql
```

### W PySpark (`spark-submit`)
Przetestowany odczyt bezpośrednio z warstwy curated Parquet (zachowuje kolumny partycji `year` i `month`):

```python
flights = spark.read.parquet("/user/vagrant/flights_project/curated/flights")
```

Przetestowany sposób uruchamiania skryptów Sparka na tej VM:

```bash
spark-submit --master local[2] --driver-memory 2g spark/basic_metrics.py
```

---

## 3. Uzgodnione i zaimplementowane reguły jakości danych
- Loty anulowane (`Cancelled = 1`) i przekierowane (`Diverted = 1`) są liczone osobno; braki w `DepDelay`/`ArrDelay` pozostają jako `NULL` (nie są zamieniane na `0`).
- Średnie i mediany opóźnień oraz udział opóźnień `>= 15 min` (`DepDel15`, `ArrDel15`) są liczone wyłącznie dla lotów zrealizowanych (`Cancelled = 0 AND Diverted = 0`).
- Wartości kontrolne dla 01/2024 (`tests/evidence/p1_t5_basic_metrics.log`):
  - `total_flights = 547271`, `completed_flights = 525370`
  - `cancelled_flights = 20389 (3.73%)`, `diverted_flights = 1512 (0.28%)`
  - `dep_delay_nulls = 19858`, `arr_delay_nulls = 21901`
  - `avg_arr_delay = 10.35`, `median_arr_delay = -5.0`, `arr_del15_pct = 24.06%`

---

## 4. Zakres MVP i sprawdzone uwagi praktyczne
- **Zakres danych:** załadowano 1 miesiąc MVP (styczeń 2024). Rozszerzenie na kolejne miesiące przewidziane jest po integracji end-to-end (`scripts/download_bts.sh`).
- **Miejsce na dysku VM:** w diagnostyce było 11 GB wolnego miejsca na `/`; rozpakowany CSV w `~/data/bts_raw/` zajmuje ~247 MB (oryginał jest zachowany w `On_Time_2024_01.zip` oraz w HDFS RAW).
- **Konfiguracja `PublishKafkaRecord_2_6`:** w działającym przepływie BTS ustawiono `Kafka Brokers = localhost:9092` oraz `Use Transactions = false`.
- **Pełny protokół testów i dowody:** `tests/test_protocol_osoba1.md` oraz katalog `tests/evidence/`.
