# Medallion Architecture - Complete Data Flow

```
┌────────────────────────────────────────────────────────────────────────────┐
│                                                                            │
│                    STREAMING MEDALLION ARCHITECTURE                        │
│                Bronze Layer → Silver Layer → Gold Layer                    │
│                                                                            │
└────────────────────────────────────────────────────────────────────────────┘


┌─────────────────────────────────────────────────────────────────────────────┐
│  LAYER 0: DATA SOURCE                                                       │
└─────────────────────────────────────────────────────────────────────────────┘

    ┌───────────────────────────────────────────┐
    │         GDELT 2.0 Event Database          │
    │                                           │
    │  • Updates every 15 minutes               │
    │  • 100K+ events per update                │
    │  • 65 languages, global coverage          │
    │  • CSV format over HTTP                   │
    └───────────────────┬───────────────────────┘
                        │
                        │ HTTP Poll (15 min interval)
                        ▼
    ┌───────────────────────────────────────────┐
    │         GDELT Fetcher Service             │
    │         (gdelt_fetcher.py)                │
    │                                           │
    │  • Downloads CSV exports                  │
    │  • Parses 61 GDELT fields                │
    │  • Publishes to Kafka                     │
    └───────────────────┬───────────────────────┘
                        │
                        │ JSON Events
                        ▼
                ┌───────────────────┐
                │  Kafka Topic:     │
                │  raw_gdelt_events │
                │                   │
                │  Schema: GDELT    │
                │  (61 fields)      │
                └─────────┬─────────┘
                          │
                          │ Stream
                          ▼


┌─────────────────────────────────────────────────────────────────────────────┐
│  🟤 BRONZE LAYER: Raw Integration                                           │
│  Pipeline: bronze_pipeline.py                                               │
│  Input: raw_gdelt_events topic                                              │
│  Output: processed_gdelt_events topic                                       │
└─────────────────────────────────────────────────────────────────────────────┘

          ┌────────────────────────────────────┐
          │    Bronze Pipeline (Pathway)       │
          │                                    │
          │  Transformations:                  │
          │  ✓ Parse & validate GDELT data     │
          │  ✓ Format dates (ISO 8601)         │
          │  ✓ Extract key fields (14 total)   │
          │  ✓ Clean & normalize               │
          │  ✓ Add timestamps                  │
          │                                    │
          │  Performance: ~1000 events/sec     │
          └────────────────┬───────────────────┘
                           │
                           │ Processed Events (JSON)
                           ▼
                ┌──────────────────────────┐
                │  Kafka Topic:            │
                │  processed_gdelt_events  │
                │                          │
                │  Schema:                 │
                │  ProcessedEventSchema    │
                │  (14 fields)             │
                │                          │
                │  Fields:                 │
                │  • event_id              │
                │  • event_date            │
                │  • event_code            │
                │  • actor1/2_country      │
                │  • goldstein_scale       │
                │  • avg_tone              │
                │  • geo coordinates       │
                │  • source_url            │
                └────────────┬─────────────┘
                             │
                             │ Stream (Continuous)
                             ▼


┌─────────────────────────────────────────────────────────────────────────────┐
│  🥈 SILVER LAYER: Enrichment & Web Scraping                                 │
│  Pipeline: silver_pipeline.py                                               │
│  Input: processed_gdelt_events topic                                        │
│  Output: enriched_gdelt_events topic                                        │
└─────────────────────────────────────────────────────────────────────────────┘

          ┌────────────────────────────────────┐
          │    Silver Pipeline (Pathway)       │
          │                                    │
          │  Transformations:                  │
          │  ✓ Event categorization (CAMEO)    │
          │  ✓ Sentiment analysis              │
          │  ✓ Geographic classification       │
          │  ✓ Web scraping (Firecrawl)   ────┼──────┐
          │  ✓ Article title extraction        │      │
          │  ✓ Content cleaning (5000 chars)   │      │
          │  ✓ Tag/keyword extraction          │      │
          │  ✓ Aggregations by country         │      │
          │                                    │      │
          │  Performance: ~50-100 events/sec   │      │
          └────────────────┬───────────────────┘      │
                           │                          │
                           │                          │
                           │              ┌───────────▼──────────┐
                           │              │  Firecrawl API       │
                           │              │  (firecrawl-api:3002)│
                           │              │                      │
                           │              │  • Scrapes articles  │
                           │              │  • Extracts metadata │
                           │              │  • Cleans HTML       │
                           │              └──────────────────────┘
                           │
                           │ Enriched Events (JSON)
                           ▼
                ┌──────────────────────────┐
                │  Kafka Topic:            │
                │  enriched_gdelt_events   │
                │                          │
                │  Schema:                 │
                │  EnrichedEventSchema     │
                │  (20 fields)             │
                │                          │
                │  Fields (Bronze +):      │
                │  • event_category        │
                │  • sentiment_category    │
                │  • region                │
                │  • article_title         │
                │  • article_context       │
                │  • article_tags          │
                └────────────┬─────────────┘
                             │
                             │ Stream (Continuous)
                             ▼


┌─────────────────────────────────────────────────────────────────────────────┐
│  🥇 GOLD LAYER: Vector Embeddings for RAG                                   │
│  Pipeline: gold_pipeline.py                                                 │
│  Input: enriched_gdelt_events topic                                         │
│  Output: Qdrant vector database                                             │
└─────────────────────────────────────────────────────────────────────────────┘

          ┌────────────────────────────────────┐
          │     Gold Pipeline (Pathway)        │
          │                                    │
          │  Transformations:                  │
          │  ✓ Combine title + content         │
          │  ✓ Generate embeddings         ────┼──────┐
          │    (all-MiniLM-L6-v2, 384-dim)     │      │
          │  ✓ Parse tags (JSON → list)        │      │
          │  ✓ Create metadata payload         │      │
          │  ✓ Hash event_id for point_id      │      │
          │  ✓ Upsert to Qdrant                │      │
          │                                    │      │
          │  Performance: ~50-100 events/sec   │      │
          └────────────────┬───────────────────┘      │
                           │                          │
                           │              ┌───────────▼──────────┐
                           │              │  SentenceTransformer │
                           │              │  (all-MiniLM-L6-v2)  │
                           │              │                      │
                           │              │  • 384-dim vectors   │
                           │              │  • Cosine similarity │
                           │              └──────────────────────┘
                           │
                           │ Vector Points
                           ▼
                ┌──────────────────────────┐
                │  Qdrant Vector Database  │
                │  (qdrant:6333)           │
                │                          │
                │  Collection:             │
                │  gdelt_news_events       │
                │                          │
                │  Each Point:             │
                │  • vector: [384 floats]  │
                │  • payload: {            │
                │      event_id,           │
                │      event_date,         │
                │      timestamp_added,    │
                │      event_category,     │
                │      sentiment_category, │
                │      region,             │
                │      article_title,      │
                │      article_content,    │
                │      article_tags,       │
                │      ... (20 fields)     │
                │    }                     │
                │                          │
                │  Search: <50ms latency   │
                └────────────┬─────────────┘
                             │
                             │
                             ▼
                    ┌────────────────┐
                    │  RAG Apps      │
                    │                │
                    │  • LangChain   │
                    │  • LlamaIndex  │
                    │  • Custom APIs │
                    └────────────────┘


┌─────────────────────────────────────────────────────────────────────────────┐
│  MONITORING & MANAGEMENT                                                    │
└─────────────────────────────────────────────────────────────────────────────┘

    ┌──────────────────┐    ┌──────────────────┐    ┌──────────────────┐
    │   Kafbat UI      │    │   Qdrant UI      │    │  health_check.sh │
    │  (port 8080)     │    │  (port 6333)     │    │                  │
    │                  │    │                  │    │  • Service status│
    │  • View topics   │    │  • Browse vectors│    │  • Message counts│
    │  • Message count │    │  • Collection    │    │  • Pipeline logs │
    │  • Consumer lag  │    │    statistics    │    │  • Quick diag    │
    └──────────────────┘    └──────────────────┘    └──────────────────┘


┌─────────────────────────────────────────────────────────────────────────────┐
│  KEY CHARACTERISTICS                                                        │
└─────────────────────────────────────────────────────────────────────────────┘

  ⚡ STREAMING: Events flow continuously through all layers
  🔄 BUFFERING: Kafka topics provide natural backpressure handling
  ♻️  REPLAYABLE: Can reprocess from any Kafka offset
  📈 SCALABLE: Each layer can scale independently
  🛡️  RESILIENT: Fault tolerance via Kafka persistence + consumer groups
  🎯 DECOUPLED: Pipelines run independently with own consumer groups


┌─────────────────────────────────────────────────────────────────────────────┐
│  PERFORMANCE METRICS                                                        │
└─────────────────────────────────────────────────────────────────────────────┘

  Bronze Layer:   ~1000 events/sec  |  Latency: <100ms   |  CPU-bound
  Silver Layer:   ~50-100 events/s  |  Latency: 1-5 sec  |  I/O-bound (web)
  Gold Layer:     ~50-100 events/s  |  Latency: 200-500ms|  GPU/CPU-bound
  
  Overall Pipeline: ~50-100 events/sec (bottleneck: web scraping in Silver)
  

┌─────────────────────────────────────────────────────────────────────────────┐
│  DATA LINEAGE EXAMPLE                                                       │
└─────────────────────────────────────────────────────────────────────────────┘

  GDELT Event #1234567890
    ↓
  Bronze: {event_id: 1234567890, event_date: "2025-11-15", ...}
    ↓
  Silver: {event_id: 1234567890, event_category: "Material Conflict", 
           article_title: "...", article_context: "...", ...}
    ↓
  Gold:   {point_id: md5("1234567890"), vector: [0.123, -0.456, ...],
           payload: {event_id: "1234567890", ...}}
    ↓
  RAG:    "What conflicts happened in Syria?" → Returns this event
```
