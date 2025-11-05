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
```

## GDELT Data Fields

The pipeline processes GDELT 2.0 Event Database with fields including:
- Event ID and Date
- Actor codes and names (Actor1, Actor2)
- Event type (CAMEO taxonomy)
- Geographic information (country, coordinates)
- Tone (sentiment score)
- Number of mentions and sources
- URLs of source articles

## Setup

### Prerequisites

- Docker and Docker Compose
- Python 3.12+
- Kafka cluster (or use docker-compose)

### Environment Variables

Create a `.env` file:

```bash
KAFKA_BROKER=localhost:9092
RAW_GDELT_TOPIC=raw_gdelt_events
PROCESSED_GDELT_TOPIC=processed_gdelt_events
ENRICHED_GDELT_TOPIC=enriched_gdelt_events
GDELT_POLL_INTERVAL=900  # 15 minutes in seconds
```

### Running with Docker Compose

```bash
docker-compose up -d
```

### Running Locally

1. Install dependencies:
```bash
pip install -r requirements.txt
```

2. Run the data fetcher:
```bash
python gdelt_fetcher.py
```

3. Run the bronze tier pipeline:
```bash
python bronze_pipeline.py
```

4. Run the silver tier pipeline:
```bash
python silver_pipeline.py
```

## GDELT Data Sources

This pipeline uses GDELT 2.0 which updates every 15 minutes:
- **Events**: http://data.gdeltproject.org/gdeltv2/lastupdate.txt
- **Mentions**: Additional context about each event
- **GKG**: Global Knowledge Graph with themes, locations, persons, organizations

## Pipeline Features

### Bronze Tier
- Raw data ingestion from GDELT
- Data validation and schema enforcement
- Deduplication
- Basic transformations

### Silver Tier
- Event aggregation by country and event type
- Time-based windowing (hourly, daily)
- Sentiment trend analysis
- Geographic clustering

## Monitoring

Monitor pipeline health:
```bash
# Check Kafka topics
kafka-console-consumer --bootstrap-server localhost:9092 --topic processed_gdelt_events

# View logs
docker-compose logs -f bronze-pipeline
docker-compose logs -f silver-pipeline
```

## Example Queries

Using Kafka consumer to analyze events:

```python
# Find all protests in a specific country
SELECT * FROM processed_gdelt_events 
WHERE eventCode LIKE '14%' AND actor1CountryCode = 'USA'

# Track sentiment trends
SELECT 
    DATE(eventDate) as day,
    AVG(avgTone) as avg_sentiment,
    COUNT(*) as event_count
FROM enriched_gdelt_events
GROUP BY day
ORDER BY day DESC
```

## GDELT Event Codes (CAMEO)

Key event types:
- `01-05`: Verbal cooperation
- `06-08`: Material cooperation
- `09-13`: Verbal conflict
- `14-18`: Material conflict
- `19-20`: Fight, use unconventional violence

## References

- [GDELT Project](https://www.gdeltproject.org/)
- [GDELT 2.0 Documentation](https://blog.gdeltproject.org/gdelt-2-0-our-global-world-in-realtime/)
- [Pathway Documentation](https://pathway.com/developers/user-guide/introduction/welcome)
- [CAMEO Event Codes](http://data.gdeltproject.org/documentation/CAMEO.Manual.1.1b3.pdf)
