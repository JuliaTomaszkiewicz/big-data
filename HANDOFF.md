# Handoff — stan prac (Osoba 1)

## Zrobione (Dzień 1 — 27.12.2026)
- [x] Krok 1: Diagnostyka VM — wszystkie usługi UP (`docs/environment.md`)
- [x] Krok 2: Struktura repozytorium na GitHubie (`JuliaTomaszkiewicz/big-data`)
- [x] Krok 3: Pobranie próbki BTS styczeń 2024 (`~/data/bts_raw/On_Time_2024_01.zip`, 547 271 rekordów; metadane w `docs/bts_sample_info.md`)
- [x] Krok 4: Przepływ NiFi `BTS_Flights_Pipeline` (GetFile → PutHDFS RAW + UnpackContent → RouteOnAttribute → QueryRecord → Funnel / PutFile errors) — przetestowany na próbce (`tests/test_protocol_day1.md`)
- [x] Krok 5: Protokół testów i commit do repo

## Plan na Dzień 2 (30.12.2026)
- [ ] Krok 6: Temat Kafka `flights.validated` + `PublishKafkaRecord` w NiFi
- [ ] Krok 7: `ConsumeKafkaRecord` → HDFS staging (`/user/vagrant/flights_project/staging/bts`)
- [ ] Krok 8: PySpark `spark/prepare_flights.py` → Parquet/Snappy + tabela zewnętrzna Hive `bigdata.flights`
- [ ] Krok 9: Podstawowe miary w Spark SQL (`spark/basic_metrics.py`)
- [ ] Krok 10: Finalizacja `HANDOFF.md` i przekazanie środowiska Osobie 2
