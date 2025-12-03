# GDELT News Data Pipeline — Streaming Medallion Architecture

This repository implements a real-time news streaming pipeline that ingests the GDELT 2.0 event feed and streams events through a three-tier medallion architecture (Bronze → Silver → Gold). It uses Pathway for stream processing, Kafka for durable transport, and **Pathway VectorStoreServer** for vector storage and RAG usage.

---

## 🚀 Quick start

Prerequisites: Docker + Docker Compose (or local Kafka), Python 3.12+

1) Launch the full stack (Kafka, pipeline services):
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

4) Query the vector store:
```bash
python pathway_query.py --search "AI technology investments"
python pathway_query.py --ticker INFY
python pathway_query.py --count
```

> Tip: Wait up to 15 minutes for initial GDELT updates to appear in the pipeline.

---

## System overview

High-level data flow (continuous streaming):

```
GDELT API (every 15 min) -> gdelt_fetcher.py -> Kafka: raw_gdelt_events
    -> Bronze (bronze_pipeline.py) -> Kafka: processed_gdelt_events
    -> Silver (silver_pipeline.py, Firecrawl) -> Kafka: enriched_gdelt_events
    -> Gold (pathway_vector_pipeline.py) -> Pathway VectorStoreServer (RAG)
```

Design goals:
- Streaming medallion architecture (Bronze, Silver, Gold)
- Continuous processing — Kafka topics used as append-only tables
- Fault tolerance via Kafka offsets and consumer groups
- RAG support using Pathway's native VectorStoreServer filled by the Gold layer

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

### Gold Pipeline (`pathway_vector_pipeline.py`)
- Reads `enriched_gdelt_events`, generates 768-dim embeddings using `sentence-transformers/all-MiniLM-L6-v2`
- Serves a REST API via Pathway VectorStoreServer for semantic search and RAG

---

## Data schemas

Raw (GDELT): 61 fields including global event ID, GLOBALEVENTID, Actor information, EventCode, GoldsteinScale, AvgTone, SourceURL, coordinates.

Processed (Bronze → Kafka): ~14 fields (e.g., event_id, event_date, event_code, actor1_country, actor2_country, goldstein_scale, avg_tone, latitude, longitude, source_url)

Enriched (Silver → Kafka): ~17+ fields with additions like `event_category`, `sentiment_category`, `region`, `article_title`, `article_context`, `article_tags`.

Gold (Pathway VectorStore): Each document contains embeddings and metadata with the enriched fields plus company tagging.

---

## Gold pipeline - Pathway VectorStoreServer configuration & API

Config (in `config.yaml`):
```yaml
pathway:
     host: "0.0.0.0"
     port: 8765
     embedding_model: "sentence-transformers/all-MiniLM-L6-v2"
     cache_dir: "./Cache"
     vector_size: 768
```

### REST API Endpoints

The Pathway VectorStoreServer exposes the following endpoints:

**1. Similarity Search (`/v1/retrieve`)**
```bash
curl -X POST http://localhost:8765/v1/retrieve \
     -H "Content-Type: application/json" \
     -d '{"query": "AI investments in India", "k": 5}'
```

**2. Statistics (`/v1/statistics`)**
```bash
curl -X POST http://localhost:8765/v1/statistics \
     -H "Content-Type: application/json" \
     -d '{}'
```

**3. List Documents (`/v1/inputs`)**
```bash
curl -X POST http://localhost:8765/v1/inputs \
     -H "Content-Type: application/json" \
     -d '{"metadata_filter": "contains(primary_tickers || `[]`, '\''INFY'\'')"}'
```

### Query Script

Use `pathway_query.py` for semantic searches:
```bash
python pathway_query.py --search "military conflict in Middle East"
python pathway_query.py --ticker INFY --k 10
python pathway_query.py --sector "IT Services"
python pathway_query.py --count
```

Use `pathway_query_helper.py` for programmatic access:
```python
from pathway_query_helper import PathwayNewsQueryHelper

helper = PathwayNewsQueryHelper('localhost', 8765)

# Semantic search
results = helper.semantic_search("AI technology news", limit=10)

# Search by ticker
results = helper.query_by_ticker('INFY')

# Search by sector
results = helper.query_by_sector('IT Services')
```

---

## Monitoring & operations

- Logs: `docker-compose logs -f <service-name>`
- Health check: `./health_check.sh`
- Dashboard: Kafbat UI (Kafka topics)
- Vector Store API: `http://localhost:8765/v1/statistics` for status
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
- Confirm Pathway Vector Store: `curl http://localhost:8765/v1/statistics`
- If Gold pipeline fails: check connectivity and required dependencies (`sentence-transformers`)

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
- Pathway docs: https://pathway.com/developers/user-guide/
- Pathway VectorStoreServer: https://pathway.com/developers/api-docs/pathway-xpacks-llm/vectorstore/
- Sentence Transformers: https://www.sbert.net/

````
