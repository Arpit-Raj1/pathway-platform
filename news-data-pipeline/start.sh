#!/bin/bash
# Quick start script for GDELT News Data Pipeline

set -e

echo "======================================"
echo "GDELT News Data Pipeline - Quick Start"
echo "======================================"
echo ""

# Check if Docker is running
if ! docker info > /dev/null 2>&1; then
    echo "❌ Error: Docker is not running. Please start Docker and try again."
    exit 1
fi

echo "✅ Docker is running"
echo ""

# Create data directory if it doesn't exist
mkdir -p data

# Copy example env file if .env doesn't exist
if [ ! -f .env ]; then
    echo "📝 Creating .env file from .env.example..."
    cp .env.example .env
    echo "✅ .env file created"
    echo ""
fi

# Build and start services
echo "🏗️  Building Docker images..."
docker-compose build

echo ""
echo "🚀 Starting services..."
docker-compose up -d

echo ""
echo "⏳ Waiting for services to be healthy..."
sleep 10

# Check service status
echo ""
echo "📊 Service Status:"
docker-compose ps

echo ""
echo "======================================"
echo "✅ GDELT Pipeline is now running!"
echo "======================================"
echo ""
echo "Services:"
echo "  - Zookeeper: Running on port 2181"
echo "  - Kafka: Running on port 9092"
echo "  - GDELT Fetcher: Polling GDELT every 15 minutes"
echo "  - Bronze Pipeline: Processing raw events"
echo "  - Silver Pipeline: Enriching events"
echo ""
echo "Kafka Topics:"
echo "  - raw_gdelt_events: Raw events from GDELT"
echo "  - processed_gdelt_events: Validated and transformed events"
echo "  - enriched_gdelt_events: Enriched with sentiment and categories"
echo ""
echo "Output Files (in ./data directory):"
echo "  - processed_events.jsonl"
echo "  - enriched_events.jsonl"
echo "  - country_aggregates.jsonl"
echo ""
echo "Useful Commands:"
echo "  - View logs: docker-compose logs -f [service-name]"
echo "  - Stop pipeline: docker-compose down"
echo "  - Restart: docker-compose restart"
echo ""
echo "Monitor specific services:"
echo "  docker-compose logs -f gdelt-fetcher"
echo "  docker-compose logs -f bronze-pipeline"
echo "  docker-compose logs -f silver-pipeline"
echo ""
echo "Note: It may take up to 15 minutes for the first GDELT data to arrive."
echo "======================================"
