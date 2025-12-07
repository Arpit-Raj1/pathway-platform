#!/bin/bash
KAFKA_BROKER=${KAFKA_BROKER:-localhost:9092}

echo "Creating Kafka topics..."

kafka-topics --bootstrap-server $KAFKA_BROKER --create \
  --topic raw-filings \
  --partitions 10 \
  --replication-factor 1 \
  --config retention.ms=604800000 \
  --if-not-exists

kafka-topics --bootstrap-server $KAFKA_BROKER --create \
  --topic extracted-filings \
  --partitions 10 \
  --replication-factor 1 \
  --config retention.ms=2592000000 \
  --config cleanup.policy=compact \
  --if-not-exists

echo "Topics created successfully"
kafka-topics --bootstrap-server $KAFKA_BROKER --list
