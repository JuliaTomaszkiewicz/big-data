# Przepływ Apache NiFi — BTS Flights (`BTS_Flights_Pipeline`)

Eksport definicji przepływu: `nifi/BTS_Flights_Pipeline.json` (Apache NiFi 1.28.0).

## Schemat przepływu

```text
                        +--(success)--> [PutHDFS: Save Raw ZIP]
                        |
[GetFile: Read BTS ZIP] +--(success)--> [UnpackContent: Unpack ZIP]
                                              | (success)
                                              v
                                   [RouteOnAttribute: Keep Only CSV]
                                              | (is_csv)
                                              v
                                   [QueryRecord: Validate & Select BTS]
                                      | (valid)                   | (invalid / failure)
                                      v                           v
                      [PublishKafkaRecord_2_6]        [PutFile: Save Invalid Records]
                                      |
                           Kafka: flights.validated
                                      |
                      [ConsumeKafkaRecord_2_6]
                                      | (success)
                                      v
                         [PutHDFS: Save Staging to HDFS]
```

Relacje `failure` (oraz `parse.failure` w `ConsumeKafkaRecord_2_6`) kierują błędne FlowFile do `PutFile: Save Invalid Records`.

## Lista procesorów i kluczowe ustawienia

| Nazwa procesora | Typ procesora | Kluczowe właściwości |
| :--- | :--- | :--- |
| `Read BTS ZIP` | `GetFile` | `Input Directory`: `/home/vagrant/nifi/bts_in`, `File Filter`: `.*\.zip`, `Keep Source File`: `false` |
| `Save Raw ZIP` | `PutHDFS` | `Hadoop Configuration Resources`: `/usr/local/hadoop/etc/hadoop/core-site.xml,/usr/local/hadoop/etc/hadoop/hdfs-site.xml`, `Directory`: `/user/vagrant/flights_project/raw/bts`, `Conflict Resolution Strategy`: `replace` |
| `Unpack ZIP` | `UnpackContent` | `Packaging Format`: `zip` (`original` → `terminate`) |
| `Keep Only CSV` | `RouteOnAttribute` | Właściwość dynamiczna `is_csv`: `${filename:endsWith('.csv')}` (`unmatched` → `terminate`, odrzuca `readme.html`) |
| `Validate & Select BTS` | `QueryRecord` | `Record Reader`: `CSVReader`, `Record Writer`: `JsonRecordSetWriter`; dwie właściwości dynamiczne SQL: `valid` i `invalid` (patrz niżej) |
| `Publish Flights to Kafka` | `PublishKafkaRecord_2_6` | `Kafka Brokers`: `localhost:9092`, `Topic Name`: `flights.validated`, `Record Reader`: `JsonTreeReader`, `Record Writer`: `JsonRecordSetWriter`, `Use Transactions`: `false` |
| `Consume Flights from Kafka` | `ConsumeKafkaRecord_2_6` | `Kafka Brokers`: `localhost:9092`, `Topic Name(s)`: `flights.validated`, `Topic Name Format`: `names`, `Record Reader`: `JsonTreeReader`, `Record Writer`: `JsonRecordSetWriter`, `Group ID`: `nifi-flights-hdfs-staging`, `Offset Reset`: `earliest`, `Max Poll Records`: `10000` |
| `Save Staging to HDFS` | `PutHDFS` | `Hadoop Configuration Resources`: jw., `Directory`: `/user/vagrant/flights_project/staging/bts`, `Conflict Resolution Strategy`: `replace` |
| `Save Invalid Records` | `PutFile` | `Directory`: `/home/vagrant/nifi/errors_bts`, `Conflict Resolution Strategy`: `replace`, `Create Missing Directories`: `true` |

## Controller Services
- **`CSVReader`**: `Schema Access Strategy = Use String Fields From Header`, `Treat First Line as Header = true`, `Value Separator = ,`
- **`JsonRecordSetWriter`**: `Schema Write Strategy = Do Not Write Schema`, `Output Grouping = One Line Per Object`
- **`JsonTreeReader`**: domyślna konfiguracja (włączony)

## Zapytania SQL w `QueryRecord` (`Validate & Select BTS`)

**`valid`:**

```sql
SELECT FlightDate, "Year", "Month", Reporting_Airline, Origin, Dest, DepDelay, ArrDelay, DepDel15, ArrDel15, Cancelled, Diverted, Distance
FROM FLOWFILE
WHERE FlightDate IS NOT NULL AND FlightDate <> ''
  AND Origin IS NOT NULL AND Origin <> ''
  AND Dest IS NOT NULL AND Dest <> ''
  AND Reporting_Airline IS NOT NULL AND Reporting_Airline <> ''
```

**`invalid`:**

```sql
SELECT FlightDate, "Year", "Month", Reporting_Airline, Origin, Dest, DepDelay, ArrDelay, DepDel15, ArrDel15, Cancelled, Diverted, Distance
FROM FLOWFILE
WHERE FlightDate IS NULL OR FlightDate = ''
   OR Origin IS NULL OR Origin = ''
   OR Dest IS NULL OR Dest = ''
   OR Reporting_Airline IS NULL OR Reporting_Airline = ''
```

> **Uwagi praktyczne (BTS + NiFi 1.28):** kolumny `"Year"` i `"Month"` wymagają podwójnych cudzysłowów (słowa kluczowe Apache Calcite), a ze względu na dodatkowy przecinek na końcu wierszy w CSV z BTS w obu zapytaniach kolumny są wymienione jawnie (zamiast `SELECT *`).
