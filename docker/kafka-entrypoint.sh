#!/bin/bash
set -e

echo "Starting Kafka broker..."
/etc/confluent/docker/run &

# Wait for Kafka to start
echo "Waiting for Kafka to become ready..."
RETRIES=20
until kafka-broker-api-versions --bootstrap-server kafka:9092 > /dev/null 2>&1; do
  sleep 1
  RETRIES=$((RETRIES-1))
  if [ $RETRIES -le 0 ]; then
    echo "Kafka did not start"
    exit 1
  fi
done

echo "Deleting all topics..."
kafka-topics --bootstrap-server kafka:9092 --list | while read topic; do
  if [[ "$topic" != "__"* ]]; then
    echo "Deleting topic: $topic"
    kafka-topics --bootstrap-server kafka:9092 --delete --topic "$topic" || true
  fi
done

echo "Kafka startup complete. Broker running."
wait
