# Gold Pipeline Data Flow - Quick Reference

## Overview

The gold pipeline processes GDELT news events through three stages and outputs to two destinations:
1. **Kafka Topic** (`NEWS-GOLD-TIER`) - Streaming data only
2. **Vector Store** - Both streaming and historical data

## Data Sources

### 1. Streaming Data (Bronze → Silver → Gold)
- **Source**: Kafka topic `enriched_gdelt_events`
- **Processing**: Content extraction → Company tagging → Document creation
- **Output**: 
  - ✅ Written to Kafka `NEWS-GOLD-TIER` 
  - ✅ Indexed in Vector Store

### 2. Historical Data (Google Drive)
- **Source**: Pre-processed JSONL files from Google Drive
- **Processing**: Direct conversion to Pathway format (already processed)
- **Output**: 
  - ❌ NOT written to Kafka
  - ✅ Indexed in Vector Store only

### 3. Backup/Snapshot Data (GCS/Local)
- **Source**: Periodic snapshots for recovery
- **Processing**: None (restoration only)
- **Output**: 
  - ❌ NOT written to Kafka
  - ✅ Indexed in Vector Store only (on recovery)

## Data Flow Diagram

```
┌─────────────────────────────────────────────────────────────┐
│                        INPUT SOURCES                         │
└─────────────────────────────────────────────────────────────┘
           │                    │                    │
           │                    │                    │
     Kafka Stream        Historical Data      Backup Snapshots
  (enriched_gdelt)      (Google Drive)          (GCS/Local)
           │                    │                    │
           │                    │                    │
           ▼                    ▼                    ▼
   ┌───────────────┐   ┌───────────────┐   ┌───────────────┐
   │ Content       │   │ Already       │   │ Recovery      │
   │ Extraction    │   │ Processed     │   │ Only          │
   └───────┬───────┘   └───────┬───────┘   └───────┬───────┘
           │                    │                    │
           ▼                    │                    │
   ┌───────────────┐           │                    │
   │ Company       │           │                    │
   │ Tagging       │           │                    │
   └───────┬───────┘           │                    │
           │                    │                    │
           ▼                    │                    │
   ┌───────────────┐           │                    │
   │ Document      │           │                    │
   │ Creation      │           │                    │
   └───────┬───────┘           │                    │
           │                    │                    │
           │                    │                    │
┌──────────▼────────────────────────────────────────────────┐
│                      OUTPUT ROUTING                        │
└────────────────────────────────────────────────────────────┘
           │                    │                    │
           │                    │                    │
           ▼                    │                    │
   ┌───────────────┐           │                    │
   │ Kafka Output  │           │                    │
   │ NEWS-GOLD-    │           │                    │
   │ TIER          │◄──────────┘                    │
   │               │   (Streaming Only)             │
   └───────┬───────┘                                │
           │                                         │
           │                                         │
           └─────────────┬───────────────────────────┘
                         │
                         ▼
              ┌──────────────────┐
              │  Merge All Data  │
              │  (Stream + Hist) │
              └─────────┬────────┘
                        │
                        ▼
              ┌──────────────────┐
              │  Vector Store    │
              │  Server          │
              │  (All Data)      │
              └──────────────────┘
```

## Key Points

### ✅ What Goes to Kafka (`NEWS-GOLD-TIER`)
- Real-time streaming data from Bronze → Silver → Gold pipeline
- Freshly processed events with:
  - Extracted key content
  - Company tags
  - Full metadata
  - Embeddings

### ❌ What Does NOT Go to Kafka
- Historical data loaded from Google Drive on startup
- Backup/snapshot data loaded for recovery
- Any data not flowing through the live pipeline

### Why This Design?

1. **Prevents Duplicates**: Historical data already processed, no need to re-publish
2. **Clean Stream**: Downstream consumers get only new events
3. **Separation of Concerns**: 
   - Kafka = Real-time event stream
   - Vector Store = Complete queryable dataset (historical + streaming)

## Consumer Use Cases

### Kafka Consumer (`NEWS-GOLD-TIER`)
```python
# Get only fresh, real-time gold-tier events
consumer = KafkaConsumer('NEWS-GOLD-TIER')
for message in consumer:
    event = json.loads(message.value)
    # Process fresh event with:
    # - event['text'] - embedding text
    # - event['metadata'] - full enriched metadata
```

**Use for**:
- Real-time alerting systems
- Live dashboards
- Event-driven workflows
- Downstream analytics pipelines

### Vector Store (`/v1/retrieve`)
```python
# Query both historical and streaming data
response = requests.post('http://localhost:8765/v1/retrieve', json={
    'query': 'Apple stock market news',
    'k': 10
})
# Returns relevant results from entire dataset (Nov-Dec 2025 + live)
```

**Use for**:
- RAG (Retrieval Augmented Generation)
- Semantic search
- Historical analysis
- Context-aware Q&A

## Configuration

### Enable/Disable Kafka Output
```bash
# Output topic (required)
export GOLD_OUTPUT_TOPIC="NEWS-GOLD-TIER"

# Disable historical data to only have streaming
export HISTORICAL_DATA_ENABLED=false
```

### Monitoring Kafka Output
```bash
# Check topic exists
kafka-topics --list --bootstrap-server kafka:9092

# Monitor messages
kafka-console-consumer --topic NEWS-GOLD-TIER \
  --bootstrap-server kafka:9092 \
  --from-beginning
```

## Example Output (Kafka)

```json
{
  "text": "Title: Apple announces new iPhone\n\nKey Content:\nApple Inc. unveiled its latest iPhone model...",
  "metadata": {
    "event_id": "1234567890",
    "event_date": "20251207",
    "timestamp_added": "2025-12-07T10:30:00Z",
    "event_category": "Business",
    "sentiment_category": "Positive",
    "region": "North America",
    "country_code": "US",
    "avg_tone": 5.2,
    "goldstein_scale": 3.1,
    "article_title": "Apple announces new iPhone",
    "article_content": "Apple Inc. unveiled...",
    "extracted_content": "Apple Inc. unveiled its latest...",
    "has_company_mention": true,
    "company_tickers": ["AAPL"],
    "company_names": ["Apple Inc."],
    "sectors": ["Technology"],
    "markets": ["NASDAQ"],
    "source_url": "https://example.com/apple-iphone"
  }
}
```

## Troubleshooting

### Kafka Messages Not Appearing
```bash
# Check if topic exists
kafka-topics --describe --topic NEWS-GOLD-TIER --bootstrap-server kafka:9092

# Check pipeline logs
tail -f logs/gold_pipeline.log | grep "Kafka output"

# Verify broker connection
echo $KAFKA_BROKER
```

### Only Want Streaming Data (No Historical)
```bash
export HISTORICAL_DATA_ENABLED=false
python gold_pipeline.py
```

### Historical Data in Kafka?
**This should never happen.** The pipeline explicitly writes to Kafka BEFORE merging with historical data. If you see historical events in Kafka:
1. Check logs for merge order
2. Verify historical data loading happens AFTER Kafka write
3. File a bug report
