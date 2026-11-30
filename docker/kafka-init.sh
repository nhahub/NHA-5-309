#!/usr/bin/env bash
# One-shot: create the topics (idempotent). 3 partitions = parallelism for the consumer group / Spark.
set -euo pipefail
BOOT="${KAFKA_INTERNAL_BOOTSTRAP:-kafka:29092}"
for t in orders order_items order_payments order_reviews customers sellers products dead_letter; do
  /opt/kafka/bin/kafka-topics.sh --bootstrap-server "$BOOT" --create --if-not-exists --topic "$t" --partitions 3 --replication-factor 1
done
/opt/kafka/bin/kafka-topics.sh --bootstrap-server "$BOOT" --list
