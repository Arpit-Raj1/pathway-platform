# GDELT News Data Pipeline

A real-time news data streaming pipeline using GDELT as the data source and Pathway for stream processing.

## Overview

This pipeline fetches news events from GDELT (Global Database of Events, Language, and Tone) and processes them in real-time using Pathway. GDELT provides comprehensive coverage of global news events, updated every 15 minutes.

## Architecture

The pipeline consists of three main components:

1. **GDELT Data Fetcher** - Polls GDELT every 15 minutes for new data and publishes to Kafka
2. **Bronze Tier Pipeline** - Ingests raw GDELT data, validates, and publishes to processed topic
3. **Silver Tier Pipeline** - Enriches data with sentiment analysis and aggregations

## Data Flow

```
GDELT API (15min updates)
    ↓
Data Fetcher Service
    ↓
Kafka (raw_gdelt_events)
    ↓
Bronze Tier (Pathway)
    ↓
Kafka (processed_gdelt_events)
    ↓
Silver Tier (Pathway)
    ↓
Kafka (enriched_gdelt_events)
````markdown
# GDELT News Data Pipeline — Streaming Medallion Architecture

This repository implements a real-time news streaming pipeline that ingests the GDELT 2.0 event feed and streams events through a three-tier medallion architecture (Bronze → Silver → Gold). It uses Pathway for stream processing, Kafka for durable transport, and Qdrant for vector storage and RAG usage.

---

## 🚀 Quick start

Prerequisites: Docker + Docker Compose (or local Kafka), Python 3.12+

1) Launch the full stack (Kafka, Qdrant, pipeline services):
```bash
cd news-data-pipeline
docker-compose up -d
```

2) Check service health and logs:
```bash
./health_check.sh
docker-compose logs -f gdelt-fetcher
docker-compose logs -f gdelt-bronze-pipeline
docker-compose logs -f gdelt-silver-pipeline
docker-compose logs -f gdelt-gold-pipeline
```

3) Run the monitor or test scripts as needed:
```bash
python monitor.py
python test_pipeline.py
```

> Tip: Wait up to 15 minutes for initial GDELT updates to appear in the pipeline.

---

## System overview

High-level data flow (continuous streaming):

```
GDELT API (every 15 min) -> gdelt_fetcher.py -> Kafka: raw_gdelt_events
    -> Bronze (bronze_pipeline.py) -> Kafka: processed_gdelt_events
    -> Silver (silver_pipeline.py, Firecrawl) -> Kafka: enriched_gdelt_events
    -> Gold (gold_pipeline.py) -> Qdrant vector store (RAG)
```

Design goals:
- Streaming medallion architecture (Bronze, Silver, Gold)
- Continuous processing — Kafka topics used as append-only tables
- Fault tolerance via Kafka offsets and consumer groups
- RAG support using a Qdrant vector store filled by the Gold layer

---

## Components

### GDELT Fetcher (`gdelt_fetcher.py`)
- Polls GDELT every 15 minutes and converts CSV updates to JSON events
- Publishes raw events to `raw_gdelt_events` Kafka topic

### Bronze Pipeline (`bronze_pipeline.py`)
- Reads `raw_gdelt_events`, validates and normalizes fields (dates, coordinates)
- Produces `processed_gdelt_events` — a simplified 14-field schema
- Deduplicates, extracts key fields and writes to JSONL files in `./data` for debugging

### Silver Pipeline (`silver_pipeline.py`)
- Reads `processed_gdelt_events`, enriches events with:
    - CAMEO categorization (verbal/material, cooperation/conflict)
    - Sentiment labels (e.g., Positive/Negative/Neutral from avgTone)
    - Regional mapping and aggregations
    - Web-scraped article title, content and tags via Firecrawl (article_title, article_context, article_tags)
- Writes enriched messages to `enriched_gdelt_events` Kafka topic

### Gold Pipeline (`gold_pipeline.py`)
- Reads `enriched_gdelt_events`, generates 384-dim embeddings using `all-MiniLM-L6-v2`
- Upserts points into Qdrant (`gdelt_news_events` collection) with full metadata for RAG

---

## Data schemas

Raw (GDELT): 61 fields including global event ID, GLOBALEVENTID, Actor information, EventCode, GoldsteinScale, AvgTone, SourceURL, coordinates.

Processed (Bronze → Kafka): ~14 fields (e.g., event_id, event_date, event_code, actor1_country, actor2_country, goldstein_scale, avg_tone, latitude, longitude, source_url)

Enriched (Silver → Kafka): ~17+ fields with additions like `event_category`, `sentiment_category`, `region`, `article_title`, `article_context`, `article_tags`.

Gold (Qdrant): Each point contains a 384-d embedding and a payload with the enriched metadata.

---

## Gold pipeline - Qdrant configuration & example

Config (in `config.yaml`):
```yaml
qdrant:
    host: "qdrant"
    port: 6333
    collection_name: "gdelt_news_events"
    vector_size: 384
    distance: "Cosine"
    embedding_model: "all-MiniLM-L6-v2"
```

Example Qdrant point payload:
```json
{
    "event_id": "1234567890",
    "event_date": "2025-11-15",
    "event_category": "Material Conflict",
    "sentiment_category": "Negative",
    "region": "Middle East",
    "article_title": "Title...",
    "article_content": "Text...",
    "article_tags": ["conflict", "military"],
    "source_url": "https://...",
    "goldstein_scale": -7.0
}
```

Use `query_rag.py` for semantic searches or integrate with LangChain / Qdrant SDK.

Example usage (local):
```bash
python query_rag.py "military conflict in Middle East"
python query_rag.py "trade agreements" --region Asia --sentiment Positive
python query_rag.py --stats
```

---

## Monitoring & operations

- Logs: `docker-compose logs -f <service-name>`
- Health check: `./health_check.sh`
- Dashboard: Kafbat UI (Kafka topics), Qdrant dashboard at `http://localhost:6333/dashboard`
- Files: Processed and enriched JSONL files appear in `./data/` for debugging

---

## Performance & scaling

Approx performance and bottlenecks:

| Layer | Throughput | Latency | Bottleneck |
|-------|------------:|--------:|-----------|
| Bronze | ~1000 events/sec | <100ms | CPU (parsing) |
| Silver | ~50-100 events/sec | 1-5 sec | Web scraping (I/O-bound) |
| Gold | ~50-100 events/sec | 200-500ms | Embedding generation |

Scaling options:
- Add Kafka partitions and replicate consumers
- Run multiple Silver/Gold instances
- Use GPU for embedding generation to accelerate the Gold pipeline

---

## Troubleshooting & tips

- If no data: wait 15 minutes for the initial GDELT update; check `gdelt_fetcher` logs
- Check Kafka status: `docker-compose ps`, or `lsof -i :9092`
- Confirm Qdrant: `docker ps | grep qdrant` and access the dashboard
- If Gold pipeline fails to upsert: check `qdrant` connectivity in `config.yaml` and required dependencies (`qdrant-client`, `sentence-transformers`)

---

## Security & privacy

Be mindful when storing full article contents; consider data retention & privacy guidelines for the data you collect.

---

## Next steps / roadmap

- Add metrics (Prometheus) and dashboards (Grafana)
- Add entity extraction and summarization to the Silver layer
- Add hybrid search and GraphQL API for RAG queries
- Add configurable embedding options and duplicate detection

---

## References

- GDELT Project: https://www.gdeltproject.org/
- Qdrant docs: https://qdrant.tech/documentation/
- Sentence Transformers: https://www.sbert.net/
- Pathway docs: https://pathway.com/developers/user-guide/

````
