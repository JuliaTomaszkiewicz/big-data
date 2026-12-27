# Protokół testów — Dzień 1 (Osoba 1, 27.12.2026)

## Test P1-T1: Przepływ NiFi dla próbki BTS
- **Cel:** Weryfikacja pobrania ZIP, zapisu RAW do HDFS, rozpakowania CSV, walidacji wymaganych pól i rozdzielenia ścieżki poprawnych/błędnych rekordów.
- **Dane testowe:** `test_bts_sample.zip` (100 poprawnych wierszy ze stycznia 2024 + 2 celowo uszkodzone bez `FlightDate`/`Origin`).
- **Wynik uzyskany:**
  - `raw/bts/test_bts_sample.zip` zapisany w HDFS (5260 B).
  - 100 poprawnych rekordów (JSON Lines, 13 kolumn) trafiło na wyjście `valid` przed Funnel (w tym lot anulowany z `ArrDelay: null`).
  - 2 uszkodzone rekordy trafiły na wyjście `invalid` do `~/nifi/errors_bts/`.
- **Uwagi techniczne (problematyczne kolumny BTS):**
  - W `QueryRecord` (Apache Calcite) kolumny `Year` i `Month` wymagają cudzysłowu (`"Year"`, `"Month"`), bo są słowami kluczowymi SQL.
  - Pliki CSV z BTS mają nadmiarowy przecinek na końcu wiersza, co powoduje błąd przy `SELECT *` w `QueryRecord` — konieczne jest jawne wymienienie kolumn w obu zapytaniach (`valid` i `invalid`).
