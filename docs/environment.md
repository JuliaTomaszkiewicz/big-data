# Środowisko VM (diagnostyka 27.12.2026)

- **System:** Ubuntu Linux (`6.8.0-155-generic x86_64`)
- **Zasoby:** RAM 11 GiB (dostępne ~6,2 GiB), Dysk 25 GB (wolne 11 GB)
- **Java:** OpenJDK 17.0.21.1
- **Hadoop / HDFS / YARN:** 3.4.1 (HDFS `:8020`, `:9870`; YARN `:8032`, `:8088`)
- **Apache Hive:** Metastore `:9083`, HiveServer2 `:10000` (`/usr/local/hive/bin/beeline`)
- **Apache Spark:** 3.5.6 (History `:18080`)
- **Apache Kafka:** 2.13-3.9.2 (`localhost:9092`, `/usr/local/kafka/bin/kafka-topics.sh`)
- **Apache NiFi:** 1.28.0 (`https://localhost:9443/nifi/`, `/opt/bigdata/nifi-1.28.0`)
- **Apache HBase:** `:2181`, `:16000`, `:16010` (`/usr/local/hbase/bin/hbase`)

Wszystkie usługi z `bigdata-status` są uruchomione (UP).
