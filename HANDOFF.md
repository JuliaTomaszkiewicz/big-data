# Handoff — stan prac (Osoba 1)

## Zrobione (27.12.2026)
- [x] Krok 1: Diagnostyka VM — wszystkie usługi UP (`docs/environment.md`)
- [x] Krok 2: Struktura repozytorium na GitHubie (`JuliaTomaszkiewicz/big-data`)
- [x] Krok 3: Pobranie BTS styczeń 2024 (`~/data/bts_raw/On_Time_2024_01.zip`, 547 271 rekordów; `docs/bts_sample_info.md`)
- [x] Krok 4–5: Przepływ NiFi `BTS_Flights_Pipeline` i test próbki (`P1-T1`)
- [x] Krok 6: Temat Kafka `flights.validated` + `PublishKafkaRecord_2_6` (`P1-T2`, `kafka/setup_topics.sh`)
- [x] Krok 7: `ConsumeKafkaRecord_2_6` → HDFS staging; załadowany pełny styczeń 2024 (`P1-T3`):
  - RAW: `/user/vagrant/flights_project/raw/bts/On_Time_2024_01.zip` (26,3 MB)
  - STAGING: `/user/vagrant/flights_project/staging/bts/` (134 pliki JSON, 124,3 MB)

## Do dokończenia w środę 30.12.2026
- [ ] Krok 8: PySpark `spark/prepare_flights.py` → Parquet/Snappy (`/user/vagrant/flights_project/curated/flights`) + tabela zewnętrzna Hive `bigdata.flights` (`P1-T4`)
- [ ] Krok 9: Podstawowe miary w Spark SQL (`spark/basic_metrics.py`, `P1-T5`)
- [ ] Krok 10: Finalizacja `HANDOFF.md` i przekazanie środowiska Osobie 2
