#!/bin/bash

# Pipeline Health Check Script
# Verifies the medallion architecture is running correctly

echo "=================================================="
echo "   GDELT News Pipeline Health Check"
echo "   Medallion Architecture: Bronze → Silver → Gold"
echo "=================================================="
echo ""

# Colors for output
GREEN='\033[0;32m'
RED='\033[0;31m'
YELLOW='\033[1;33m'
NC='\033[0m' # No Color

# Function to check if service is running
check_service() {
    local service=$1
    if docker ps --format '{{.Names}}' | grep -q "^${service}$"; then
        echo -e "${GREEN}✓${NC} $service is running"
        return 0
    else
        echo -e "${RED}✗${NC} $service is NOT running"
        return 1
    fi
}

# Function to check Kafka topic
check_kafka_topic() {
    local topic=$1
    local description=$2
    
    echo -n "  Checking topic: $topic... "
    
    # Get message count (approximate)
    local count=$(docker exec kafka kafka-run-class kafka.tools.GetOffsetShell \
        --broker-list localhost:9092 \
        --topic "$topic" \
        --time -1 2>/dev/null | \
        awk -F: '{sum += $3} END {print sum}')
    
    if [ -z "$count" ] || [ "$count" -eq 0 ]; then
        echo -e "${YELLOW}0 messages${NC} ($description)"
    else
        echo -e "${GREEN}$count messages${NC} ($description)"
    fi
}

# Function to check Qdrant collection
check_qdrant() {
    echo -n "  Checking Qdrant collection... "
    
    local response=$(curl -s http://localhost:6333/collections/gdelt_news_events)
    
    if echo "$response" | grep -q "points_count"; then
        local count=$(echo "$response" | grep -o '"points_count":[0-9]*' | grep -o '[0-9]*')
        echo -e "${GREEN}$count vectors${NC} stored"
    else
        echo -e "${YELLOW}Collection not found or empty${NC}"
    fi
}

echo "1. Checking Infrastructure Services..."
echo "========================================"
check_service "kafka"
check_service "qdrant"
check_service "firecrawl-api"
echo ""

echo "2. Checking Pipeline Services..."
echo "================================="
check_service "gdelt-fetcher"
check_service "gdelt-bronze-pipeline"
check_service "gdelt-silver-pipeline"
check_service "gdelt-gold-pipeline"
echo ""

echo "3. Checking Kafka Topics (Data Flow)..."
echo "========================================"
check_kafka_topic "raw_gdelt_events" "GDELT Fetcher → Bronze"
check_kafka_topic "processed_gdelt_events" "Bronze → Silver"
check_kafka_topic "enriched_gdelt_events" "Silver → Gold"
echo ""

echo "4. Checking Vector Store..."
echo "==========================="
check_qdrant
echo ""

echo "5. Pipeline Logs (Last 5 Lines)..."
echo "==================================="

echo -e "\n${YELLOW}Bronze Pipeline:${NC}"
docker logs --tail 5 gdelt-bronze-pipeline 2>&1 | grep -v "^$"

echo -e "\n${YELLOW}Silver Pipeline:${NC}"
docker logs --tail 5 gdelt-silver-pipeline 2>&1 | grep -v "^$"

echo -e "\n${YELLOW}Gold Pipeline:${NC}"
docker logs --tail 5 gdelt-gold-pipeline 2>&1 | grep -v "^$"

echo ""
echo "=================================================="
echo "Health Check Complete!"
echo "=================================================="
echo ""
echo "Quick Commands:"
echo "  View Bronze logs:  docker logs -f gdelt-bronze-pipeline"
echo "  View Silver logs:  docker logs -f gdelt-silver-pipeline"
echo "  View Gold logs:    docker logs -f gdelt-gold-pipeline"
echo "  Query vectors:     python query_rag.py --stats"
echo "  Kafbat UI:         http://localhost:8080"
echo "  Qdrant UI:         http://localhost:6333/dashboard"
echo ""
