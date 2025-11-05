#!/bin/bash
set -e

echo "Waiting for Kafka to be ready..."
MAX_RETRIES=30
RETRY_COUNT=0

# Simple TCP connection check to Kafka broker
until timeout 1 bash -c "cat < /dev/null > /dev/tcp/${KAFKA_BROKER%:*}/${KAFKA_BROKER##*:}" 2>/dev/null; do
  RETRY_COUNT=$((RETRY_COUNT+1))
  if [ $RETRY_COUNT -ge $MAX_RETRIES ]; then
    echo "ERROR: Kafka not available after $MAX_RETRIES attempts"
    exit 1
  fi
  echo "Kafka not ready yet, waiting... (attempt $RETRY_COUNT/$MAX_RETRIES)"
  sleep 1
done

echo "Kafka is ready!"

# Create topics using Python script
echo "Creating Kafka topics..."
python create_topics.py

echo "Starting auxiliary scripts..."
python aggregate_and_finalize.py &
AGGREGATE_PID=$!
python clean_reddit_comment.py &
COMMENT_PID=$!
python clean_reddit_post.py &
POST_PID=$!

echo "Background processes started (PIDs: $AGGREGATE_PID, $COMMENT_PID, $POST_PID)"

# Function to handle shutdown gracefully
cleanup() {
  echo "Shutting down gracefully..."
  kill $AGGREGATE_PID $COMMENT_PID $POST_PID 2>/dev/null
  exit 0
}

trap cleanup SIGTERM SIGINT

echo "Starting main app..."
exec python app.py