#!/bin/bash
set -euo pipefail

echo "=== Starting Reddit Data Pipeline ==="

# Allow overriding via environment
export KAFKA_BROKER="${KAFKA_BROKER:-localhost:9092}"
export GEMINI_API_KEY="${GEMINI_API_KEY:-GEMINI_API_KEY_PLACEHOLDER}"
export GEMINI_MODEL="${GEMINI_MODEL:-gemini-2.5-flash}"

# Optional Reddit credentials (if bronze_layer.py supports env-based config)
export REDDIT_CLIENT_ID="${REDDIT_CLIENT_ID:-}"
export REDDIT_CLIENT_SECRET="${REDDIT_CLIENT_SECRET:-}"
export REDDIT_USER_AGENT="${REDDIT_USER_AGENT:-Calamity/0.1 by SplendidSurvivor}"

# Launch bronze, silver, and gold as background processes (standalone, without compose)

echo "[1/3] Starting API (Flask)..."
python3 app.py &

sleep 2


sleep 2

# Bronze
python3 bronze_layer.py &

sleep 2

# Silver
echo "[2/3] Running Silver Layer..."
python3 silver_layer.py &

sleep 2

# Gold
echo "[3/3] Running Gold Layer..."
python3 gold_layer.py &

wait -n

echo "=== Pipeline launched successfully ==="
