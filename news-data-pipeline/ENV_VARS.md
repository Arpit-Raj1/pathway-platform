# Environment Variables Reference - Gold Pipeline

## Historical Data Loading

| Variable | Default | Description |
|----------|---------|-------------|
| `HISTORICAL_DATA_ENABLED` | `true` | Enable/disable historical data loading on startup |
| `HISTORICAL_DATA_GDRIVE_URL` | See config.yaml | Google Drive share URL for historical data zip |
| `HISTORICAL_DATA_DOWNLOAD_DIR` | `./historical_data` | Local directory for download and extraction |
| `HISTORICAL_DATA_FORCE_REDOWNLOAD` | `false` | Force re-download even if data exists |
| `HISTORICAL_DATA_MONTHS` | `""` | Comma-separated months to load (e.g., "11,12") |
| `HISTORICAL_DATA_MAX_FILES` | `0` | Max files to load (0 = no limit, for testing) |

## Backup & Recovery

### Environment Mode

| Variable | Default | Description |
|----------|---------|-------------|
| `ENVIRONMENT` | `dev` | Environment mode: `dev` (local) or `prod` (GCS) |

### GCS Settings (Production)

| Variable | Default | Description |
|----------|---------|-------------|
| `GCS_ENABLED` | `false` | Enable GCS persistence (auto-enabled in prod) |
| `GCS_BUCKET_NAME` | `""` | GCS bucket name for snapshots |
| `GCS_VECTOR_PREFIX` | `pathway-vectors/` | Prefix for vector storage |
| `GCS_SNAPSHOT_PREFIX` | `snapshots/` | Prefix for snapshot storage |
| `GCS_CREDENTIALS` | `""` | Base64-encoded service account JSON |
| `GCS_SNAPSHOT_INTERVAL_MS` | `3600000` | Snapshot interval in ms (1 hour) |
| `GCS_RETENTION_DAYS` | `90` | Data retention period in days |

### Local Settings (Development)

| Variable | Default | Description |
|----------|---------|-------------|
| `LOCAL_SNAPSHOT_DIR` | `./snapshots` | Directory for local snapshots |
| `LOCAL_VECTOR_DIR` | `./vectors` | Directory for local vector data |

## Kafka Settings

| Variable | Default | Description |
|----------|---------|-------------|
| `KAFKA_BROKER` | `kafka:9092` | Kafka broker address |
| `KAFKA_GROUP_ID` | `gdelt-processor-group-gold` | Consumer group ID |
| `ENRICHED_GDELT_TOPIC` | `enriched_gdelt_events` | Input topic name |
| `GOLD_OUTPUT_TOPIC` | `NEWS-GOLD-TIER` | Output topic for gold-tier events |
| `BATCH_FLUSH_INTERVAL_MS` | `5000` | Batch processing interval |

## Vector Store Settings

| Variable | Default | Description |
|----------|---------|-------------|
| `VECTOR_STORE_HOST` | `0.0.0.0` | Vector store server host |
| `VECTOR_STORE_PORT` | `8765` | Vector store server port |
| `EMBEDDING_MODEL` | `sentence-transformers/all-MiniLM-L6-v2` | Embedding model |
| `VECTOR_STORE_CACHE_DIR` | `./vector_cache` | Cache directory for vector store |

## Company Tagging

| Variable | Default | Description |
|----------|---------|-------------|
| `COMPANIES_FILE` | `companies_data.json` | Company database file |
| `COMPANY_TAGGER_MODEL` | Same as `EMBEDDING_MODEL` | Model for company tagging |
| `COMPANY_TAGGER_THRESHOLD` | `0.45` | Semantic similarity threshold |
| `COMPANY_TAGGER_TOP_K` | `5` | Max companies to tag per article |

## Content Extraction

| Variable | Default | Description |
|----------|---------|-------------|
| `CONTENT_EXTRACTOR_MODEL` | `deepset/roberta-base-squad2` | QA model for content extraction |
| `CONTENT_EXTRACTOR_MAX_LENGTH` | `1500` | Max extracted content length |
| `CONTENT_EXTRACTOR_BATCH_SIZE` | `32` | Batch size for extraction |
| `USE_SEMANTIC_EXTRACTION` | `false` | Use semantic (fast) vs QA (accurate) |

## Quick Start Configurations

### Development (Local, No Historical Data)
```bash
export ENVIRONMENT=dev
export HISTORICAL_DATA_ENABLED=false
python gold_pipeline.py
```

### Development (Local, With Historical Data)
```bash
export ENVIRONMENT=dev
export HISTORICAL_DATA_ENABLED=true
export HISTORICAL_DATA_MONTHS="11,12"
python gold_pipeline.py
```

### Production (GCS, With Historical Data)
```bash
export ENVIRONMENT=prod
export GCS_ENABLED=true
export GCS_BUCKET_NAME="pathway-vectors-prod"
export GCS_CREDENTIALS="$(cat service-account.json | base64)"
export HISTORICAL_DATA_ENABLED=true
python gold_pipeline.py
```

### Testing (Limited Data)
```bash
export HISTORICAL_DATA_ENABLED=true
export HISTORICAL_DATA_MAX_FILES=100
export HISTORICAL_DATA_MONTHS="11"
python gold_pipeline.py
```

### Force Update Historical Data
```bash
export HISTORICAL_DATA_FORCE_REDOWNLOAD=true
python gold_pipeline.py
```

## Snapshot Schedule

| Mode | Interval | Storage | Auto-Cleanup |
|------|----------|---------|--------------|
| **Dev** | 1 hour | Local filesystem | 90 days |
| **Prod** | 1 hour | Google Cloud Storage | 90 days |

Override interval:
```bash
export GCS_SNAPSHOT_INTERVAL_MS=1800000  # 30 minutes
export GCS_SNAPSHOT_INTERVAL_MS=7200000  # 2 hours
```

## Common Combinations

### Minimal (Streaming Only)
```bash
ENVIRONMENT=dev
HISTORICAL_DATA_ENABLED=false
```

### Full Development
```bash
ENVIRONMENT=dev
HISTORICAL_DATA_ENABLED=true
GCS_SNAPSHOT_INTERVAL_MS=3600000
LOCAL_SNAPSHOT_DIR=./snapshots
```

### Full Production
```bash
ENVIRONMENT=prod
GCS_ENABLED=true
GCS_BUCKET_NAME=your-bucket
GCS_CREDENTIALS=base64-json
GCS_SNAPSHOT_INTERVAL_MS=3600000
HISTORICAL_DATA_ENABLED=true
HISTORICAL_DATA_GDRIVE_URL=https://...
```

## Health Check Endpoints

After startup, vector store serves:
- `POST http://localhost:8765/v1/retrieve` - Similarity search
- `GET http://localhost:8765/v1/statistics` - Index statistics
- `GET http://localhost:8765/v1/inputs` - List documents
