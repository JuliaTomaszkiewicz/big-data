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

---

## Odtworzenie etapu BTS (Osoba 1) od zera na czystej VM

Instrukcja zakłada korzystanie z analogicznej uczelnianej maszyny wirtualnej (użytkownik `vagrant`, usługi uruchamiane przez `sudo bigdata-start`, NiFi 1.28.0, Kafka w `/usr/local/kafka/`, konfiguracja Hadoop w `/usr/local/hadoop/etc/hadoop/`).

### 1. Uruchomienie usług i pobranie repozytorium
Połącz się z VM (jeśli otwierasz NiFi w przeglądarce na laptopie, przekieruj port `9443`, np. opcją `-L 9443:localhost:9443` w SSH), uruchom usługi i sklonuj repozytorium:

```bash
sudo bigdata-start
bigdata-status

git clone [https://github.com/JuliaTomaszkiewicz/big-data.git](https://github.com/JuliaTomaszkiewicz/big-data.git) ~/bigdata-flight-delays
cd ~/bigdata-flight-delays
```

### 2. Utworzenie wymaganych katalogów (lokalnych i HDFS) oraz tematu Kafka
```bash
mkdir -p ~/nifi/bts_in ~/nifi/errors_bts
hdfs dfs -mkdir -p /user/vagrant/flights_project/raw/bts                    /user/vagrant/flights_project/staging/bts                    /user/vagrant/flights_project/curated/flights

./kafka/setup_topics.sh
```

### 3. Import i uruchomienie przepływu w Apache NiFi
1. Pobierz plik `nifi/BTS_Flights_Pipeline.json` z repozytorium na swój komputer (okno importu w przeglądarce wybiera plik lokalny).
2. Otwórz panel NiFi: `http://localhost:9443/nifi/`.
3. Jeśli na planszy działają stare procesory z wcześniejszych zajęć, zatrzymaj je (klik w puste tło → **Stop**).
4. Przeciągnij z górnego paska ikonę **Process Group** na planszę, kliknij ikonę uploadu obok pola nazwy i wskaż plik `BTS_Flights_Pipeline.json`.
5. Wejdź w konfigurację zaimportowanej grupy `BTS_Flights_Pipeline` (prawy klik → **Configure** → zakładka **Controller Services**) i **włącz (ikona błyskawicy — Enable)** wszystkie 3 usługi (NiFi importuje je jako wyłączone):
   - `CSVReader`
   - `JsonRecordSetWriter`
   - `JsonTreeReader`
6. Uruchom grupę `BTS_Flights_Pipeline` (prawy klik → **Start**). Szczegółowy opis wszystkich procesorów znajduje się w `nifi/README.md`.

### 4. Pobranie danych BTS (MVP: styczeń 2024) i przepuszczenie przez NiFi → Kafka → HDFS
```bash
./scripts/download_bts.sh 2024 1
cp ~/data/bts_raw/On_Time_2024_01.zip ~/nifi/bts_in/
```

Odczekaj ok. 2–3 minuty, aż wszystkie kolejki w NiFi pokażą `0`, a następnie sprawdź rozmiar w HDFS (docelowo `raw` ~26,3 MB, `staging` ~124,3 MB):

```bash
hdfs dfs -du -h /user/vagrant/flights_project/
```

Po zakończeniu ładowania **zatrzymaj grupę `BTS_Flights_Pipeline` w NiFi (Stop)**, aby zwolnić pamięć RAM przed uruchomieniem Sparka.

### 5. Konwersja staging → Parquet/Snappy oraz rejestracja tabeli `bigdata.flights` w Hive
```bash
spark-submit --master local[2] --driver-memory 2g spark/prepare_flights.py
beeline -u jdbc:hive2://localhost:10000/ -n vagrant -f hive/create_flights_table.sql
```

### 6. Weryfikacja końcowa (Hive + podstawowe metryki Spark SQL)
```bash
beeline -u jdbc:hive2://localhost:10000/ -n vagrant -f hive/sample_queries.sql
spark-submit --master local[2] --driver-memory 2g spark/basic_metrics.py
```

Oczekiwany wynik kontrolny dla stycznia 2024: `total_flights = 547271`, `completed_flights = 525370`, `cancelled_flights = 20389 (3.73%)`, `diverted_flights = 1512 (0.28%)`, `avg_arr_delay = 10.35`, `median_arr_delay = -5.0`, `arr_del15_pct = 24.06%`. Pełny protokół testów i dowody znajdują się w `tests/test_protocol_osoba1.md` oraz `tests/evidence/`.
