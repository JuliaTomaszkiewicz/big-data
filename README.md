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

## Skrypty operacji konsolowych i testów (Osoba 1)
- `scripts/check_env.sh` — diagnostyka VM (zasoby, usługi, wersje narzędzi)
- `scripts/init_env.sh` — utworzenie katalogów lokalnych, struktury HDFS oraz tematu Kafka (`kafka/setup_topics.sh`)
- `scripts/download_bts.sh` — pobranie wybranego miesiąca BTS (np. `./scripts/download_bts.sh 2024 1`)
- `scripts/feed_bts_to_nifi.sh` — pobranie i przekazanie archiwum ZIP do katalogu wejściowego NiFi (`~/nifi/bts_in/`)
- `scripts/run_bts_batch.sh` — uruchomienie warstwy wsadowej: PySpark (`prepare_flights.py`), Hive (`create_flights_table.sql`), agregacje Spark SQL (`basic_metrics.py`)
- `tests/prepare_p1_t1_sample.sh` — przygotowanie próbki testowej `/tmp/test_bts_sample.zip` (100 poprawnych + 2 uszkodzone rekordy) dla testu `P1-T1`
- `tests/run_verification_osoba1.sh` — uruchomienie konsolowych testów weryfikacyjnych `P1-T2`–`P1-T5` i zapis logów w `tests/evidence/`

---

## Odtworzenie etapu BTS (Osoba 1) od zera na czystej VM

Instrukcja zakłada korzystanie z analogicznej uczelnianej maszyny wirtualnej (użytkownik `vagrant`, usługi uruchamiane przez `sudo bigdata-start`, NiFi 1.28.0, Kafka w `/usr/local/kafka/`, konfiguracja Hadoop w `/usr/local/hadoop/etc/hadoop/`).

### 1. Uruchomienie usług, pobranie repozytorium i inicjalizacja środowiska
Połącz się z VM (dla dostępu do panelu NiFi w przeglądarce dodaj `-L 9443:localhost:9443` w SSH):

```bash
sudo bigdata-start
git clone https://github.com/JuliaTomaszkiewicz/big-data.git ~/bigdata-flight-delays
cd ~/bigdata-flight-delays

./scripts/check_env.sh
./scripts/init_env.sh
```

### 2. Import i uruchomienie przepływu w Apache NiFi
1. Pobierz plik `nifi/BTS_Flights_Pipeline.json` z repozytorium na swój komputer.
2. Otwórz panel NiFi: `http://localhost:9443/nifi/`.
3. Jeśli na planszy działają stare procesory z wcześniejszych zajęć, zatrzymaj je (klik w puste tło → **Stop**).
4. Przeciągnij z górnego paska ikonę **Process Group** na planszę, kliknij ikonę uploadu obok pola nazwy i wskaż plik `BTS_Flights_Pipeline.json`.
5. Wejdź w konfigurację grupy `BTS_Flights_Pipeline` (prawy klik → **Configure** → zakładka **Controller Services**) i **włącz (Enable)** wszystkie 3 usługi: `CSVReader`, `JsonRecordSetWriter`, `JsonTreeReader`.
6. Uruchom grupę `BTS_Flights_Pipeline` (prawy klik → **Start**). Szczegółowy opis procesorów znajduje się w `nifi/README.md`.

### 3. Pobranie danych BTS (MVP: styczeń 2024) i przepuszczenie przez NiFi → Kafka → HDFS
```bash
./scripts/feed_bts_to_nifi.sh 2024 1
```

Odczekaj ok. 2–3 minuty, aż wszystkie kolejki w NiFi pokażą `0`, i sprawdź rozmiar w HDFS (docelowo `raw` ~26,3 MB, `staging` ~124,3 MB):

```bash
hdfs dfs -du -h /user/vagrant/flights_project/
```

Po zakończeniu ładowania **zatrzymaj grupę `BTS_Flights_Pipeline` w NiFi (Stop)**, aby zwolnić RAM przed uruchomieniem Sparka.

### 4. Warstwa wsadowa (Parquet/Snappy, Hive `bigdata.flights`, metryki Spark SQL)
```bash
./scripts/run_bts_batch.sh
```

### 5. Weryfikacja końcowa i odświeżenie logów dowodowych (`P1-T2`–`P1-T5`)
```bash
./tests/run_verification_osoba1.sh
```

*(Opcjonalnie, dla osobnego testu ścieżki błędów `P1-T1` przed ładowaniem pełnego miesiąca, wygeneruj próbkę skryptem `./tests/prepare_p1_t1_sample.sh`.)*

Oczekiwany wynik kontrolny dla stycznia 2024: `total_flights = 547271`, `completed_flights = 525370`, `cancelled_flights = 20389 (3.73%)`, `diverted_flights = 1512 (0.28%)`, `avg_arr_delay = 10.35`, `median_arr_delay = -5.0`, `arr_del15_pct = 24.06%`. Pełny protokół testów i dowody znajdują się w `tests/test_protocol_osoba1.md` oraz `tests/evidence/`.
