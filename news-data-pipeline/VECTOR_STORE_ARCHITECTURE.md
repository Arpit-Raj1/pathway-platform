# Vector Store Architecture: Ingestion + Dedicated Serving

This setup separates vector store ingestion from query serving for optimal performance.

## Architecture

```
┌─────────────────────────────────────────────────────────────┐
│                     Kafka (Port 9092)                       │
│              enriched_gdelt_events topic                    │
└────────────────────────┬────────────────────────────────────┘
                         │
                         ▼
┌─────────────────────────────────────────────────────────────┐
│            Gold Pipeline (Port 8765)                        │
│  • Reads from Kafka                                         │
│  • Content extraction (QA model)                            │
│  • Company tagging                                          │
│  • Generates embeddings                                     │
│  • Writes to vector cache                                   │
│  • Serves queries (may be slow during processing)           │
└────────────────────────┬────────────────────────────────────┘
                         │
                         │ Writes to
                         ▼
┌─────────────────────────────────────────────────────────────┐
│         pathway-vector-cache (Docker Volume)                │
│              Persistent vector index                        │
└────────────────────────┬────────────────────────────────────┘
                         │
                         │ Reads from (read-only)
                         ▼
┌─────────────────────────────────────────────────────────────┐
│        Vector Store Server (Port 8766)                      │
│  • Loads persisted cache on startup                         │
│  • NO data ingestion or processing                          │
│  • Serves queries only                                      │
│  • Always responsive (no GIL contention)                    │
│  • Can scale horizontally                                   │
└─────────────────────────────────────────────────────────────┘
```

## Components

### 1. Gold Pipeline (Ingestion)
- **Container**: `gdelt-gold-pipeline`
- **Port**: 8765
- **Purpose**: Data ingestion and processing
- **Volume**: `pathway-vector-cache:/data/vector_cache` (read-write)
- **Processing**:
  - Reads enriched events from Kafka
  - Runs heavy ML models (content extraction, embeddings)
  - Updates the vector store cache
  - Can serve queries but may be slow during batch processing

### 2. Vector Store Server (Serving)
- **Container**: `gdelt-vector-server`
- **Port**: 8766
- **Purpose**: Dedicated query serving
- **Volume**: `pathway-vector-cache:/data/vector_cache:ro` (read-only)
- **Benefits**:
  - No CPU-intensive processing (no GIL blocking)
  - Always responsive to queries
  - Can run multiple replicas for load balancing
  - Serves latest persisted index from cache

### 3. Shared Cache Volume
- **Volume**: `pathway-vector-cache`
- **Type**: Named Docker volume
- **Purpose**: Persistent storage of vector index
- **Access**:
  - Gold pipeline: Read-write
  - Vector server: Read-only

## Usage

### Start All Services
```bash
cd /Users/soumyayotimohanta/Developer/Pathway/pathway-platform
docker compose up --build -d
```

### Query the Vector Store
```bash
# Uses the dedicated serving container (port 8766) by default
cd news-data-pipeline
python pathway_query.py --search "AI technology"

# Or connect to the ingestion pipeline
VECTOR_STORE_PORT=8765 python pathway_query.py --search "AI technology"
```

### Check Service Health
```bash
# Serving container (should always be fast)
curl http://localhost:8766/v1/statistics

# Ingestion pipeline (may timeout during heavy processing)
curl http://localhost:8765/v1/statistics
```

### View Logs
```bash
# Ingestion pipeline logs
docker logs gdelt-gold-pipeline -f

# Serving container logs
docker logs gdelt-vector-server -f
```

### Scale Serving Replicas (Optional)
```bash
# Add more serving containers for load balancing
docker compose up --scale news-vector-server=3 -d
```

## Performance Comparison

| Scenario | Ingestion Pipeline (8765) | Serving Container (8766) |
|----------|---------------------------|--------------------------|
| Query during idle | Fast (~100ms) | Fast (~100ms) |
| Query during batch processing | Slow/timeout (10-60s) | Fast (~100ms) |
| CPU usage | High (ML models) | Low (query only) |
| Memory usage | High (embeddings) | Medium (loaded index) |
| Scalability | Single instance | Can run multiple replicas |

## Trade-offs

### Data Freshness
- **Serving container**: Serves from persisted cache, may lag behind real-time by a few seconds
- **Ingestion pipeline**: Has latest data immediately after processing

### Query Latency
- **Serving container**: Consistent low latency
- **Ingestion pipeline**: Variable latency depending on processing load

## Monitoring

### Check Cache Status
```bash
# Inside ingestion container
docker exec gdelt-gold-pipeline ls -lah /data/vector_cache

# Inside serving container
docker exec gdelt-vector-server ls -lah /data/vector_cache
```

### Verify Volume Sharing
```bash
docker volume inspect pathway-platform_pathway-vector-cache
```

## Troubleshooting

### Serving container shows "No data"
**Cause**: Cache hasn't been written yet by ingestion pipeline  
**Solution**: Wait for ingestion pipeline to process first batch and write cache

### Both containers return different results
**Cause**: Serving container using stale cache  
**Solution**: Restart serving container to reload latest cache

### High memory usage
**Cause**: Large vector index loaded into memory  
**Solution**: This is normal; both containers load the full index
