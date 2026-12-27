#!/usr/bin/env bash
# Utworzenie tematu Kafka dla zwalidowanych lotów BTS
/usr/local/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 \
  --create --if-not-exists --topic flights.validated \
  --partitions 1 --replication-factor 1

# Podgląd tematów
/usr/local/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --list

# Przykładowy odczyt testowy (P1-T2)
# /usr/local/kafka/bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic flights.validated --from-beginning --max-messages 5
