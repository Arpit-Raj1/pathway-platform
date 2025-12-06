# Pathway Platform

A comprehensive, real-time data streaming and processing platform that ingests multi-source data (news, stock market, and social media) through a medallion architecture (Bronze → Silver → Gold layers) using Pathway, Kafka, and advanced AI capabilities.

## Table of Contents

- [Overview](#overview)
- [Architecture](#architecture)
- [Project Structure](#project-structure)
- [Features](#features)
- [Prerequisites](#prerequisites)
- [Installation & Setup](#installation--setup)
- [Quick Start](#quick-start)
- [Service Details](#service-details)
- [API Endpoints](#api-endpoints)
- [Environment Configuration](#environment-configuration)
- [Monitoring & Observability](#monitoring--observability)
- [Troubleshooting](#troubleshooting)
- [Contributing](#contributing)

## Overview

Pathway Platform is an enterprise-grade data platform designed to handle real-time streaming of diverse data sources with intelligent processing pipelines. The system leverages:

- **Pathway**: A Python data stream processing framework for real-time analytics
- **Apache Kafka**: Distributed event streaming platform for data transport
- **Firecrawl**: Web scraping and data extraction service
- **Vector Stores**: Semantic search and RAG (Retrieval Augmented Generation) capabilities
- **Prometheus & Grafana**: Comprehensive monitoring and observability
- **Docker & Kubernetes**: Container orchestration and deployment

### Use Cases

- Financial market intelligence and stock analysis
- News sentiment analysis and company monitoring
- Social media insights for brand/competitor tracking
- Real-time data enrichment and vectorization
- AI-powered semantic search and retrieval

## Architecture

The platform follows a **Medallion Architecture** pattern with three processing layers:

```
┌─────────────────────────────────────────────────────────────────┐
│                     DATA SOURCES                                │
│  (GDELT News, Stock Feeds, Reddit/Social Media)                │
└────────────────┬────────────────────────────────┬───────────────┘
                 │                                │
         ┌───────▼──────────┐          ┌──────────▼─────────┐
         │  BRONZE LAYER    │          │  BRONZE LAYER     │
         │  (Raw Ingestion) │          │  (Raw Ingestion)  │
         └────────┬─────────┘          └──────────┬────────┘
                  │                               │
                  └───────────────┬───────────────┘
                                  │
                        ┌─────────▼────────┐
                        │    KAFKA TOPICS  │
                        └─────────┬────────┘
                                  │
         ┌────────────────────────┼────────────────────────┐
         │                        │                        │
    ┌────▼──────┐          ┌──────▼──────┐          ┌─────▼─────┐
    │   SILVER   │          │   SILVER    │          │  SILVER   │
    │   LAYER    │          │   LAYER     │          │  LAYER    │
    │(Enrichment)│          │(Enrichment) │          │(Enrichment)
    └────┬───────┘          └──────┬──────┘          └─────┬─────┘
         │                         │                       │
         └────────────────┬────────┴───────────────────────┘
                          │
                 ┌────────▼────────┐
                 │    KAFKA TOPICS │
                 └────────┬────────┘
                          │
    ┌─────────────────────┼─────────────────────┐
    │                     │                     │
┌───▼────────┐      ┌──────▼──────┐     ┌──────▼──────┐
│    GOLD    │      │    GOLD     │     │    GOLD     │
│   LAYER    │      │   LAYER     │     │   LAYER     │
│(Vector DB) │      │ (Vector DB) │     │ (Analytics) │
└────────────┘      └─────────────┘     └─────────────┘
       │                  │                    │
       └──────────────────┼────────────────────┘
                          │
              ┌───────────▼────────────┐
              │ Vector Store / APIs    │
              │ (Query & Retrieval)    │
              └───────────────────────┘
                          │
              ┌───────────▼────────────┐
              │  AI/ML Applications    │
              │  (Chatbots, Research)  │
              └───────────────────────┘
```

## Project Structure

```
pathway-platform/
├── agentic-pipeline/              # AI-powered agentic systems
│   ├── chatbot/                   # LLM-based chatbot interface
│   ├── research_endpoint/         # Research tool endpoint
│   └── segraph/                   # SEO/semantic graph analysis
├── firecrawl-webscraper/          # Web scraping & data extraction
│   ├── apps/
│   │   ├── api/                   # Main API service
│   │   ├── playwright-service-ts/ # Headless browser service
│   │   └── nuq-postgres/          # PostgreSQL database service
│   └── examples/
├── news-data-pipeline/            # GDELT News Processing
│   ├── gdelt_fetcher.py           # GDELT API data fetcher
│   ├── bronze_pipeline.py         # Raw data ingestion
│   ├── silver_pipeline.py         # Data enrichment with Firecrawl
│   ├── gold_pipeline.py           # Vector DB & storage
│   └── pathway_vector_pipeline.py # Vector embedding & storage
├── stock-data-pipelines/          # Stock Market Data Processing
│   ├── bronze-tier-pipeline/      # Raw stock data ingestion
│   ├── silver-tier-pipeline/      # Technical indicators & enrichment
│   ├── gold-tier-pipeline/        # Aggregation & analysis
│   ├── kite-stream-service/       # Real-time stock feed (Kite API)
│   ├── replay-stream-service/     # Historical data replay
│   └── backtesting-python/        # Backtesting & simulation engine
├── social-media-web-scrapping/    # Reddit & Social Media Analysis
│   ├── bronze_layer.py            # Raw post/comment ingestion
│   ├── silver_layer.py            # Text processing & cleaning
│   ├── gold_layer.py              # Company/sector analytics
│   └── pathway_vector_pipeline.py # Vector indexing
├── mcp-server/                    # Model Context Protocol Server
│   ├── main.py                    # MCP server implementation
│   ├── search_tool.py             # Web search integration
│   └── schemas/                   # Data schemas
├── nginx/                         # Nginx reverse proxy configuration
├── grafana/                       # Grafana dashboards & provisioning
├── jmx/                           # JMX monitoring for Kafka
├── k8s/                           # Kubernetes deployment manifests
├── docker/                        # Docker helper scripts
├── docker-compose.yml             # Complete development stack
├── prometheus.yml                 # Prometheus scrape configuration
└── imp-note.md                    # Important notes & gotchas
```

## Features

### Core Data Pipelines

- **GDELT News Pipeline**: Real-time ingestion of global events, news, and trends from GDELT 2.0
- **Stock Market Pipeline**: High-frequency stock data processing with technical indicators
- **Social Media Pipeline**: Reddit and social media sentiment analysis
- **Web Scraping**: Advanced scraping with Firecrawl for content extraction

### Processing & Enrichment

- **Real-time Stream Processing**: Using Pathway for low-latency transformations
- **Data Enrichment**: Automated content scraping, extraction, and enhancement
- **Semantic Search**: Vector embeddings and similarity-based retrieval
- **Company Tagging**: Automatic company/ticker identification in content

### AI & Analytics

- **AI-Powered Chatbot**: Conversational interface with LLM integration
- **MCP Server**: Model Context Protocol for seamless tool integration
- **Research Endpoint**: Advanced analysis and insights generation
- **Vector Stores**: Multiple vector stores for news and social media

### Observability

- **Prometheus Monitoring**: Metrics collection from all services
- **Grafana Dashboards**: Visual monitoring and analytics
- **Health Checks**: Service health verification and auto-restart
- **Structured Logging**: Comprehensive logging across all pipelines

### Deployment

- **Docker Compose**: Complete local development environment
- **Kubernetes**: Production-ready k8s manifests for all services
- **Multi-network**: Isolated networks for different service tiers

## Prerequisites

### System Requirements

- **OS**: Linux, macOS, or Windows (WSL2 recommended)
- **CPU**: 4+ cores (8+ recommended for production)
- **RAM**: 16GB minimum (32GB recommended)
- **Storage**: 50GB+ free space for data and caches

### Software Requirements

- **Docker Desktop** (version 20.10+)
- **Docker Compose** (version 1.29+)
- **Python 3.12+** (for local development without Docker)
- **Git**
- **Node.js 18+** (for chatbot interface)

### Required API Keys & Credentials

Create a `.env` file in the project root with the following:

```bash
# OpenAI / LLM Configuration
OPENAI_API_KEY=sk-...
OPENAI_BASE_URL=https://api.openai.com/v1
MODEL_NAME=gpt-4-turbo
MODEL_EMBEDDING_NAME=text-embedding-3-small

# Alternative: Local LLM via Ollama
OLLAMA_BASE_URL=http://localhost:11434

# Web Search APIs (choose one or multiple)
SERPER_API_KEY=...
SEARCHAPI_API_KEY=...
SEARXNG_ENDPOINT=http://localhost:8888
SEARXNG_ENGINES=google,bing
SEARXNG_CATEGORIES=general,news

# Stock Market APIs
KITE_API_KEY=...
KITE_ACCESS_TOKEN=...

# Firecrawl Configuration
FIRECRAWL_URL=http://firecrawl-api:3002

# Redis Configuration
REDIS_URL=redis://redis:6379

# PostgreSQL (NUQ) Configuration
NUQ_DATABASE_URL=postgres://postgres:postgres@nuq-postgres:5432/postgres
USE_DB_AUTHENTICATION=true

# Supabase (optional)
SUPABASE_URL=...
SUPABASE_ANON_TOKEN=...
SUPABASE_SERVICE_TOKEN=...

# External Services
SLACK_WEBHOOK_URL=...
POSTHOG_API_KEY=...
POSTHOG_HOST=...

# Application Configuration
LOGGING_LEVEL=INFO
PATHWAY_LICENSE_KEY=...
CHATBOT_SECRET_KEY=...

# Backend URLs (for multi-service communication)
BACKEND_URL=http://localhost:4000
FRONTEND_URL=http://localhost:3000
PATHWAY_MCP_URL=http://mcp-server:8000

# Proxy Configuration (optional)
PROXY_SERVER=...
PROXY_USERNAME=...
PROXY_PASSWORD=...

# MongoDB (Historical Data)
HIST_MONGODB_URI=mongodb://...
```

## Installation & Setup

### Option 1: Docker Compose (Recommended)

#### Step 1: Clone Repository

```bash
git clone https://github.com/ab-dx/pathway-platform.git
cd pathway-platform
```

#### Step 2: Configure Environment

```bash
# Copy example environment file
cp .env.example .env

# Edit .env with your API keys and configuration
nano .env  # or open in your preferred editor
```

**Important**: At minimum, set these required variables:
- `OPENAI_API_KEY` (or configure OLLAMA_BASE_URL for local LLM)
- `KAFKA_BROKER` (defaults to `kafka:9092`)

#### Step 3: Create External Network (if needed)

```bash
# Only required if you see network errors
docker network create gdelt-shared-network
```

#### Step 4: Start Services

```bash
# Start all services in background
docker-compose up -d

# Or, to see logs in real-time
docker-compose up

# To start specific services only
docker-compose up -d kafka redis firecrawl-api
```

#### Step 5: Verify Services

```bash
# Check all containers are running
docker-compose ps

# View logs for specific service
docker-compose logs -f gdelt-fetcher
docker-compose logs -f news-gold-pipeline

# Wait 30-60 seconds for services to be fully ready
```

### Option 2: Kubernetes Deployment

#### Prerequisites

- `kubectl` configured to access your cluster
- Docker images built and pushed to registry

#### Step 1: Create Namespace

```bash
kubectl create namespace pathway-platform
```

#### Step 2: Configure Secrets

```bash
kubectl create secret generic pathway-secrets \
  --from-literal=openai-api-key=$OPENAI_API_KEY \
  --from-literal=kafka-broker=kafka:9092 \
  -n pathway-platform
```

#### Step 3: Apply Manifests

```bash
# Apply all k8s manifests in order
kubectl apply -f k8s/kafka-deployment.yaml \
              -f k8s/redis-deployment.yaml \
              -f k8s/nuq-postgres-deployment.yaml

# Wait for core services to be healthy
kubectl wait --for=condition=ready pod \
  -l app=kafka -n pathway-platform --timeout=300s

# Apply pipeline services
kubectl apply -f k8s/
```

#### Step 4: Monitor Deployment

```bash
# Watch pod status
kubectl get pods -n pathway-platform -w

# Check logs
kubectl logs -f deployment/gdelt-fetcher -n pathway-platform

# Get service IPs
kubectl get svc -n pathway-platform
```

### Option 3: Local Development (Without Docker)

#### Step 1: Install Python Dependencies

```bash
# Create virtual environment
python -m venv venv
source venv/bin/activate  # On Windows: venv\Scripts\activate

# Install core dependencies
pip install pathway fastmcp langchain langchain-openai langgraph flask python-dotenv

# For news pipeline
cd news-data-pipeline
pip install -r requirements.txt

# For stock pipelines
cd ../stock-data-pipelines/bronze-tier-pipeline
pip install -r requirements.txt
```

#### Step 2: Start Kafka Locally

```bash
# Using Docker (recommended)
docker run -d \
  --name kafka \
  -p 9092:9092 \
  -p 29092:29092 \
  -e KAFKA_NODE_ID=1 \
  -e KAFKA_PROCESS_ROLES='broker,controller' \
  -e KAFKA_CONTROLLER_QUORUM_VOTERS='1@kafka:9093' \
  -e KAFKA_LISTENERS='PLAINTEXT://kafka:9092,CONTROLLER://kafka:9093,PLAINTEXT_HOST://0.0.0.0:29092' \
  -e KAFKA_ADVERTISED_LISTENERS='PLAINTEXT://kafka:9092,PLAINTEXT_HOST://localhost:29092' \
  confluentinc/cp-kafka:7.5.0
```

#### Step 3: Configure & Run Pipelines

```bash
# Set environment variables
export KAFKA_BROKER=localhost:9092
export OPENAI_API_KEY=sk-...

# Run GDELT fetcher
cd news-data-pipeline
python gdelt_fetcher.py

# In another terminal, run bronze pipeline
python bronze_pipeline.py

# In another terminal, run silver pipeline
python silver_pipeline.py

# In another terminal, run gold pipeline
python pathway_vector_pipeline.py
```

## Quick Start

### Running the Complete Stack

```bash
# Start all services
docker-compose up -d

# Wait for services to initialize (30-60 seconds)
sleep 60

# Check health
docker-compose ps
```

### Verify GDELT News Pipeline

```bash
# Monitor GDELT fetcher
docker-compose logs -f gdelt-fetcher

# Check bronze pipeline processing
docker-compose logs -f news-bronze-pipeline

# Query the vector store (once gold pipeline is running)
curl -X POST http://localhost:8765/v1/retrieve \
  -H "Content-Type: application/json" \
  -d '{
    "query": "artificial intelligence investments",
    "k": 5
  }'
```

### Test Stock Pipeline

```bash
# Start stock data feed
docker-compose exec stock-api python main.py

# Check if data is flowing through Kafka
docker-compose exec kafka kafka-console-consumer \
  --bootstrap-server localhost:9092 \
  --topic signals_stock_data \
  --from-beginning \
  --max-messages 5
```

### Query via MCP Server

```bash
# The MCP server runs on port 8000
curl -X POST http://localhost:8000/query \
  -H "Content-Type: application/json" \
  -d '{
    "ticker": "AAPL",
    "k": 5
  }'
```

### Access Monitoring Dashboards

- **Grafana**: http://localhost:3010 (admin / admin)
- **Kafka UI**: http://localhost:8080
- **Prometheus**: http://localhost:9090

## Service Details

### Kafka Network

**Purpose**: Core message bus for all data streams

- **Image**: `confluentinc/cp-kafka:7.5.0`
- **Port**: 9092 (internal), 29092 (host)
- **Topics Created**:
  - `raw_gdelt_events`: Raw news events from GDELT
  - `processed_gdelt_events`: Bronze layer processed events
  - `enriched_gdelt_events`: Silver layer enriched events
  - `signals_stock_data`: Real-time stock data
  - `bronze_reddit_posts`: Raw Reddit posts
  - `silver_reddit_posts`: Processed Reddit posts
  - `gold_company_analytics`: Company sentiment/analytics

### GDELT News Pipeline

#### Components

1. **gdelt-fetcher** (8014)
   - Polls GDELT API every 15 minutes
   - Publishes to `raw_gdelt_events` topic
   - Metrics: Event count, API errors

2. **news-bronze-pipeline** (8011)
   - Validates and normalizes raw events
   - Extracts key entities (companies, locations)
   - Publishes to `processed_gdelt_events`

3. **news-silver-pipeline** (8012)
   - Fetches full article content via Firecrawl
   - Enriches with metadata and sentiment
   - Publishes to `enriched_gdelt_events`

4. **news-gold-pipeline** (8765, 8013)
   - Creates vector embeddings
   - Stores in Pathway Vector Store
   - Exposes `/v1/retrieve` endpoint for semantic search

**Key Endpoints**:
```
POST /v1/retrieve - Semantic search with metadata filtering
GET /v1/statistics - Vector store statistics
```

### Stock Data Pipeline

#### Components

1. **replay-stream-service** or **kite-stream-service**
   - Generates/streams stock OHLC data
   - Publishes to `signals_stock_data`

2. **stock-bronze-tier-pipeline**
   - Raw data validation and formatting
   - Deduplication

3. **stock-silver-tier-pipeline**
   - Calculates technical indicators (MA, RSI, MACD, Bollinger Bands)
   - Stores recent data in Redis for quick access

4. **stock-gold-tier-pipeline**
   - Aggregates signals across multiple timeframes
   - Generates trading signals
   - Stores historical data in MongoDB

**Backtesting Engine**:
```bash
# Run backtesting simulations
docker-compose exec stock-api python simulation.py --strategy moving_average
```

### Social Media Pipeline

#### Components

1. **bronze-layer** (8001)
   - Scrapes Reddit using PRAW
   - Ingests posts and comments
   - Publishes to `bronze_reddit_*` topics

2. **silver-layer** (8003)
   - Text cleaning and preprocessing
   - Sentiment analysis
   - Company tagging
   - Publishes to `silver_reddit_*` topics

3. **gold-layer** (8002)
   - Aggregates company sentiment
   - Sector-level analytics
   - Publishes analytics to `gold_company_analytics`

### MCP Server

**Purpose**: Model Context Protocol server for LLM integration

- **Port**: 8000
- **Language**: Python
- **Key Tools**:
  - News retrieval with semantic search
  - Social media sentiment queries
  - Web search integration
  - Stock data queries

**Integration**:
```python
# Example LangChain integration
from langchain_mcp_adapters import MCPAdapter

mcp = MCPAdapter(server_url="http://localhost:8000")
results = mcp.search_news(ticker="AAPL", k=10)
```

### Firecrawl API

**Purpose**: Web scraping and data extraction

- **Port**: 3002
- **Features**:
  - URL scraping with markdown output
  - JavaScript rendering
  - Metadata extraction
  - LLM-ready formatting
  - Proxy support

**Usage**:
```bash
curl -X POST http://localhost:3002/v2/scrape \
  -H "Content-Type: application/json" \
  -d '{
    "url": "https://example.com",
    "formats": ["markdown", "links"]
  }'
```

### Redis

**Purpose**: Caching and session storage

- **Port**: 6379
- **Usage**:
  - Rate limiting cache
  - Session storage for chatbot
  - Recent stock data cache

### PostgreSQL (NUQ)

**Purpose**: Structured data storage

- **Port**: 5433
- **Credentials**: postgres / postgres
- **Databases**:
  - Firecrawl data
  - Job queues
  - Rate limiting

## API Endpoints

### Vector Store API (News)

```bash
# Semantic Search
POST /v1/retrieve
Content-Type: application/json

{
  "query": "artificial intelligence investments",
  "k": 5,
  "metadata_filter": "[ticker] == `AAPL`"  # Optional
}

Response:
{
  "results": [
    {
      "text": "Full article text...",
      "metadata": {
        "ticker": "AAPL",
        "source": "Reuters",
        "published_date": "2024-01-15"
      },
      "distance": 0.23
    }
  ]
}
```

```bash
# Statistics
GET /v1/statistics

Response:
{
  "vector_count": 15234,
  "document_count": 8901,
  "last_update": "2024-01-15T10:23:45Z"
}
```

### MCP Server

```bash
# Query News
POST /query
{
  "type": "news",
  "ticker": "AAPL",
  "k": 5
}

# Query Social Media
POST /query
{
  "type": "social",
  "ticker": "AAPL",
  "k": 5
}

# Web Search
POST /query
{
  "type": "web",
  "query": "AI breakthroughs 2024",
  "k": 5
}
```

### Stock API

```bash
# Get historical data
GET /api/stocks/AAPL/history?period=1h

# Get technical indicators
GET /api/stocks/AAPL/indicators?window=20

# Run simulation
POST /api/backtest
{
  "ticker": "AAPL",
  "strategy": "moving_average",
  "start_date": "2023-01-01",
  "end_date": "2024-01-01"
}
```

## Environment Configuration

### Required Variables

```bash
# API Keys (at least one LLM provider required)
OPENAI_API_KEY=sk-...
OPENAI_BASE_URL=https://api.openai.com/v1
MODEL_NAME=gpt-4-turbo
MODEL_EMBEDDING_NAME=text-embedding-3-small

# Kafka Configuration
KAFKA_BROKER=kafka:9092

# Services
REDIS_URL=redis://redis:6379
NUQ_DATABASE_URL=postgres://postgres:postgres@nuq-postgres:5432/postgres
FIRECRAWL_URL=http://firecrawl-api:3002
```

### Optional Variables

```bash
# Logging
LOGGING_LEVEL=INFO  # DEBUG, INFO, WARNING, ERROR

# Search APIs (choose any combination)
SERPER_API_KEY=...
SEARCHAPI_API_KEY=...
SEARXNG_ENDPOINT=http://localhost:8888
SEARXNG_ENGINES=google,bing

# Stock APIs
KITE_API_KEY=...
KITE_ACCESS_TOKEN=...

# Supabase
SUPABASE_URL=...
SUPABASE_ANON_TOKEN=...
SUPABASE_SERVICE_TOKEN=...

# Monitoring
POSTHOG_API_KEY=...
POSTHOG_HOST=...

# Notifications
SLACK_WEBHOOK_URL=...

# Proxy (if behind corporate proxy)
PROXY_SERVER=...
PROXY_USERNAME=...
PROXY_PASSWORD=...
```

## Monitoring & Observability

### Prometheus Metrics

All services expose metrics on dedicated ports:

- **Kafka Exporter**: http://localhost:9308
- **GDELT Fetcher**: http://localhost:8014
- **News Bronze**: http://localhost:8011
- **News Silver**: http://localhost:8012
- **News Gold**: http://localhost:8013
- **Social Bronze**: http://localhost:8001
- **Social Silver**: http://localhost:8003
- **Social Gold**: http://localhost:8002

### Grafana Dashboards

Access at http://localhost:3010

Default credentials: admin / admin

**Pre-configured Dashboards**:
- Kafka Cluster Overview
- News Pipeline Health
- Stock Pipeline Performance
- System Resource Usage

### Health Checks

All services include health checks:

```bash
# Check all container health
docker-compose ps

# View health check logs
docker inspect --format='{{json .State.Health}}' kafka | jq .

# Manual health check
curl -f http://localhost:8765/v1/statistics || echo "Unhealthy"
```

## Troubleshooting

### Common Issues & Solutions

#### 1. Services Not Starting

**Problem**: Docker containers failing to start

```bash
# Check logs
docker-compose logs kafka

# Common issues:
# - Port already in use: docker ps | grep :9092
# - Out of disk space: docker system df
# - Memory issues: docker stats
```

**Solution**:
```bash
# Free up resources
docker system prune -a

# Restart Docker daemon
docker restart

# Start with limited services first
docker-compose up -d kafka redis
```

#### 2. Environment Variable Warnings

**Problem**: Warnings about missing environment variables

```
WARN[0000] The "OPENAI_API_KEY" variable is not set
```

**Solution**:
```bash
# Create .env file with all required variables
cp .env.example .env
nano .env

# Or set variables before running
export OPENAI_API_KEY=sk-...
docker-compose up -d
```

#### 3. Kafka Connection Errors

**Problem**: Services can't connect to Kafka

```
Error: Connection refused (kafka:9092)
```

**Solution**:
```bash
# Ensure Kafka is healthy
docker-compose logs kafka | tail -50

# Check Kafka is listening
docker-compose exec kafka kafka-broker-api-versions --bootstrap-server kafka:9092

# Recreate network if needed
docker network create gdelt-shared-network
docker-compose down
docker-compose up -d
```

#### 4. Slow Performance / High Memory Usage

**Problem**: Pipeline running slowly or using too much memory

```bash
# Monitor resource usage
docker stats

# Check Kafka topic lag
docker-compose exec kafka kafka-consumer-groups \
  --bootstrap-server kafka:9092 \
  --group gdelt-bronze-group \
  --describe

# Increase container limits in docker-compose.yml
```

#### 5. Vector Store Issues

**Problem**: Vector store not responding

```bash
# Check if service is running
docker-compose ps news-gold-pipeline

# Check logs
docker-compose logs news-gold-pipeline | tail -100

# Test endpoint
curl -f http://localhost:8765/v1/statistics

# Restart service
docker-compose restart news-gold-pipeline
```

#### 6. No Data in Pipeline

**Problem**: GDELT events not appearing after 30 minutes

**Solution**:
```bash
# Check GDELT fetcher is running
docker-compose logs gdelt-fetcher | grep "Fetching events"

# Verify Kafka topics exist and have data
docker-compose exec kafka kafka-topics \
  --bootstrap-server localhost:9092 \
  --list | grep gdelt

# Consume a test message
docker-compose exec kafka kafka-console-consumer \
  --bootstrap-server localhost:9092 \
  --topic raw_gdelt_events \
  --max-messages 1 \
  --from-beginning

# Check GDELT API status
curl -s https://api.gdeltproject.org/api/v2/doc/doc?query=&mode=timespan_summary | head -50
```

### Debug Mode

Enable verbose logging:

```bash
# Set debug logging
export LOGGING_LEVEL=DEBUG
docker-compose up

# View all logs with timestamps
docker-compose logs -f --timestamps
```

### Accessing Service Internals

```bash
# Execute command in container
docker-compose exec news-gold-pipeline bash

# View filesystem
docker-compose exec news-gold-pipeline ls -la /data

# Check environment variables
docker-compose exec news-gold-pipeline env | grep KAFKA
```

## Additional Resources

### Official Documentation

- [Pathway Documentation](https://pathway.com/developers/)
- [Apache Kafka Documentation](https://kafka.apache.org/documentation/)
- [Firecrawl API Docs](https://docs.firecrawl.dev/)
- [Prometheus Monitoring](https://prometheus.io/docs/)

### Example Queries

#### Search by Ticker

```bash
curl -X POST http://localhost:8765/v1/retrieve \
  -H "Content-Type: application/json" \
  -d '{
    "query": "earnings report",
    "k": 10,
    "metadata_filter": "[ticker] == `MSFT`"
  }'
```

#### Search by Date Range

```bash
curl -X POST http://localhost:8765/v1/retrieve \
  -H "Content-Type: application/json" \
  -d '{
    "query": "merger acquisition",
    "k": 5,
    "metadata_filter": "[date] >= `2024-01-01` && [date] <= `2024-12-31`"
  }'
```

### Performance Tuning

```bash
# Monitor Kafka lag
docker-compose exec kafka kafka-consumer-groups \
  --bootstrap-server localhost:9092 \
  --all-groups \
  --describe

# Increase batch sizes in pipeline configs
# Update config.yaml files in pipeline directories

# Scale to multiple partitions
docker-compose exec kafka kafka-topics \
  --bootstrap-server localhost:9092 \
  --alter \
  --topic raw_gdelt_events \
  --partitions 4
```

## Contributing

Contributions are welcome! Please follow these guidelines:

1. **Create a feature branch**: `git checkout -b feature/your-feature`
2. **Make your changes**: Follow the existing code style
3. **Add tests**: Ensure new functionality has tests
4. **Submit a pull request**: Provide a clear description of changes

### Development Setup

```bash
# Install development dependencies
pip install -r requirements-dev.txt
pip install pytest pytest-cov black flake8

# Run tests
pytest tests/

# Format code
black . --line-length 100

# Lint
flake8 . --max-line-length 100
```

## Support

- **Issues**: Create an issue on GitHub for bugs and feature requests
- **Documentation**: Check docs/ folder and individual README.md files
- **Community**: Join our community discussions

---