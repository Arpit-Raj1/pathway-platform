# GDELT News Data Pipeline Architecture

## System Overview

```
┌─────────────────────────────────────────────────────────────────────────┐
│                         GDELT 2.0 API                                   │
│                   (Updates every 15 minutes)                            │
│         - 100K+ events per update                                       │
│         - 65 languages, global coverage                                 │
│         - Events, Mentions, GKG data                                    │
└─────────────────────────────────────────────────────────────────────────┘
                                  │
                                  │ HTTP GET (Poll)
                                  ↓
┌─────────────────────────────────────────────────────────────────────────┐
│                       GDELT Fetcher Service                             │
│                        (gdelt_fetcher.py)                               │
│                                                                          │
│  • Downloads latest GDELT CSV files                                     │
│  • Extracts and parses events                                           │
│  • Publishes to Kafka (raw format)                                      │
│  • Runs continuously (15-min polling)                                   │
└─────────────────────────────────────────────────────────────────────────┘
                                  │
                                  │ Kafka Producer
                                  ↓
┌─────────────────────────────────────────────────────────────────────────┐
│                         Apache Kafka Cluster                            │
│                                                                          │
│  Topic: raw_gdelt_events                                                │
│  ├─ 61 fields (GLOBALEVENTID, Actor1/2, EventCode, etc.)              │
│  ├─ JSON format                                                         │
│  └─ Retention: 7 days                                                   │
│                                                                          │
│  Topic: processed_gdelt_events                                          │
│  ├─ 14 fields (simplified schema)                                      │
│  ├─ Validated and transformed                                           │
│  └─ ISO dates, clean format                                             │
│                                                                          │
│  Topic: enriched_gdelt_events                                           │
│  ├─ 17 fields (with analytics)                                         │
│  ├─ Event categories, sentiment                                         │
│  └─ Regional classifications                                            │
└─────────────────────────────────────────────────────────────────────────┘
                    │                              │
                    │ Consumer                     │ Consumer
                    ↓                              ↓
┌──────────────────────────────────┐  ┌──────────────────────────────────┐
│    Bronze Tier Pipeline          │  │    Silver Tier Pipeline          │
│   (bronze_pipeline.py)           │  │   (silver_pipeline.py)           │
│                                  │  │                                  │
│  Pathway Streaming Engine        │  │  Pathway Streaming Engine        │
│                                  │  │                                  │
│  • Read raw_gdelt_events         │  │  • Read processed_events         │
│  • Validate schema               │  │  • Categorize events             │
│  • Transform dates               │  │    - Verbal/Material             │
│  • Map event codes               │  │    - Cooperation/Conflict        │
│  • Extract key fields            │  │  • Sentiment analysis            │
│  • Deduplicate                   │  │    - Positive/Negative/Neutral   │
│  • Write to Kafka                │  │  • Geographic regions            │
│  • Write to JSONL file           │  │  • Country aggregations          │
│                                  │  │  • Write enriched data           │
└──────────────────────────────────┘  └──────────────────────────────────┘
                    │                              │
                    │ Output                       │ Output
                    ↓                              ↓
┌─────────────────────────────────────────────────────────────────────────┐
│                          Output Layer                                    │
│                                                                          │
│  Files (./data/):                                                       │
│  ├─ processed_events.jsonl      - Clean validated events               │
│  ├─ enriched_events.jsonl       - Events with sentiment & categories   │
│  └─ country_aggregates.jsonl    - Grouped by country & category        │
│                                                                          │
│  Kafka Topics (downstream consumers):                                   │
│  ├─ enriched_gdelt_events       - For real-time dashboards             │
│  ├─ processed_gdelt_events      - For data warehouses                  │
│  └─ Custom topics                - For specific use cases              │
└─────────────────────────────────────────────────────────────────────────┘
```

## Component Details

### 1. Data Source Layer
**GDELT 2.0 API**
- URL: http://data.gdeltproject.org/gdeltv2/
- Update Frequency: Every 15 minutes
- Data Format: Tab-delimited CSV in ZIP files
- Data Types: Events, Mentions, GKG (Global Knowledge Graph)
- Size: ~100K-200K events per update

### 2. Ingestion Layer
**GDELT Fetcher Service** (`gdelt_fetcher.py`)
- Language: Python
- Framework: Standard library + requests
- Tasks:
  - Poll lastupdate.txt endpoint
  - Download ZIP files
  - Extract and parse CSV
  - Publish to Kafka
- Error Handling: Retry logic, deduplication

### 3. Message Queue
**Apache Kafka**
- Version: 7.5.0 (Confluent)
- Broker: Single node (scalable to cluster)
- Topics: 3 (raw, processed, enriched)
- Retention: 7 days
- Partitions: 1 (configurable)

### 4. Stream Processing Layer

**Bronze Tier** (`bronze_pipeline.py`)
- Framework: Pathway
- Input: raw_gdelt_events topic
- Schema: GDELTEventSchema (61 fields)
- Processing:
  - Date formatting (YYYYMMDD → ISO)
  - Timestamp conversion
  - Event code mapping
  - Field extraction
- Output: processed_gdelt_events topic

**Silver Tier** (`silver_pipeline.py`)
- Framework: Pathway
- Input: processed_gdelt_events topic
- Schema: ProcessedEventSchema → EnrichedEventSchema
- Processing:
  - Event categorization (CAMEO taxonomy)
  - Sentiment classification (tone-based)
  - Regional mapping
  - Country-level aggregations
- Output: enriched_gdelt_events topic

### 5. Storage & Analytics
**File Storage**
- Format: JSON Lines (.jsonl)
- Location: ./data/
- Purpose: Debugging, batch analytics

**Kafka Topics**
- Purpose: Real-time streaming
- Consumers: Dashboards, databases, ML pipelines

## Data Schemas

### Raw Event (61 fields)
```
GLOBALEVENTID, SQLDATE, Actor1Code, Actor2Code, 
EventCode, GoldsteinScale, NumMentions, AvgTone,
ActionGeo_Lat, ActionGeo_Long, SOURCEURL, ...
```

### Processed Event (14 fields)
```
event_id, event_date, event_code, event_description,
actor1_country, actor2_country, goldstein_scale,
avg_tone, num_mentions, latitude, longitude, ...
```

### Enriched Event (17 fields)
```
event_id, event_date, event_category, sentiment_category,
region, country_code, ... (all processed fields)
```

## Deployment Architecture

```
Docker Compose
├── Zookeeper (1 container)
├── Kafka (1 container)
├── GDELT Fetcher (1 container)
├── Bronze Pipeline (1 container)
└── Silver Pipeline (1 container)

Volumes:
├── kafka-data/
├── zookeeper-data/
└── ./data/ (host mount)

Networks:
└── gdelt-network (bridge)
```

## Monitoring & Operations

### Logs
- Docker logs via `docker-compose logs`
- Pathway debug prints
- Kafka consumer lag

### Metrics
- Events per second
- Processing latency
- Kafka topic sizes
- Container health

### Tools
- `monitor.py` - Real-time event viewer
- `test_pipeline.py` - Component tests
- Kafka console consumer

## Scalability

### Current Setup (Development)
- Single Kafka broker
- Single instance per service
- ~200K events per 15 minutes
- Memory: ~2GB total

### Production Setup (Recommended)
- Kafka cluster (3+ brokers)
- Multiple pipeline instances
- Kafka partitions for parallelism
- Memory: 8GB+ per service
- Kubernetes deployment

## Use Cases

1. **Real-time News Monitoring**
   - Track events by country/region
   - Alert on specific event types
   - Sentiment tracking

2. **Geopolitical Analysis**
   - Conflict tracking
   - Diplomatic relations
   - Crisis detection

3. **Trend Analysis**
   - Topic clustering
   - Time-series analysis
   - Comparative studies

4. **Data Science**
   - ML model training
   - Prediction systems
   - Network analysis

5. **Journalism**
   - Story discovery
   - Source finding
   - Fact checking

## Technology Stack

| Layer | Technology | Purpose |
|-------|-----------|---------|
| Data Source | GDELT 2.0 | Global events database |
| Stream Processing | Pathway | Unified streaming framework |
| Message Queue | Apache Kafka | Event streaming platform |
| Container | Docker | Service isolation |
| Orchestration | Docker Compose | Multi-service management |
| Language | Python 3.12 | Application logic |
| Schema | Pathway Schema | Type-safe data structures |

## Performance Characteristics

- **Latency**: < 1 second per event (processing)
- **Throughput**: ~3,000 events/second
- **Data Volume**: ~2.5GB per day (compressed)
- **CPU**: Medium (1-2 cores per service)
- **Memory**: 512MB-1GB per service
- **Disk**: 10GB+ for retention

---

This architecture provides a solid foundation for real-time global news analysis,
combining the comprehensive GDELT dataset with Pathway's powerful streaming engine.
