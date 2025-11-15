# Gold Pipeline - Vector Store for RAG

The gold pipeline processes enriched GDELT news events and stores them in a **Qdrant vector database** for retrieval-augmented generation (RAG) applications.

## Overview

The gold pipeline:
1. Reads enriched events from Kafka (`enriched_gdelt_events` topic)
2. Generates embeddings using `sentence-transformers` (all-MiniLM-L6-v2 model)
3. Stores events in Qdrant with rich metadata for semantic search
4. Enables powerful RAG queries with filters by region, category, sentiment, date, etc.

## Architecture

```
┌─────────────────────┐
│  Enriched Events    │
│  (Kafka Topic)      │
└──────────┬──────────┘
           │
           ▼
┌─────────────────────┐
│  Gold Pipeline      │
│  - Read events      │
│  - Generate embed   │
│  - Store in Qdrant  │
└──────────┬──────────┘
           │
           ▼
┌─────────────────────┐
│  Qdrant Vector DB   │
│  - News embeddings  │
│  - Rich metadata    │
│  - Semantic search  │
└─────────────────────┘
```

## Data Stored in Qdrant

Each point in Qdrant contains:

### Vector
- **384-dimensional embedding** from article title + content
- Generated using `all-MiniLM-L6-v2` model

### Metadata (Payload)
```json
{
  "event_id": "unique_event_identifier",
  "event_date": "2025-11-15",
  "timestamp_added": "2025-11-15T14:30:00Z",
  "event_category": "Material Conflict",
  "sentiment_category": "Negative",
  "region": "Middle East",
  "country_code": "SY",
  "actor1_country": "USA",
  "actor2_country": "SYR",
  "avg_tone": -8.5,
  "goldstein_scale": -7.0,
  "article_title": "Full article title",
  "article_content": "First 5000 chars of cleaned article...",
  "article_tags": ["conflict", "military", "diplomacy"],
  "source_url": "https://...",
  "num_mentions": 150,
  "num_articles": 45,
  "latitude": 33.5138,
  "longitude": 36.2765
}
```

## Configuration

Settings in `config.yaml`:

```yaml
qdrant:
  host: "qdrant"
  port: 6333
  collection_name: "gdelt_news_events"
  vector_size: 384  # all-MiniLM-L6-v2 embedding dimension
  distance: "Cosine"
  embedding_model: "all-MiniLM-L6-v2"
```

## Running the Pipeline

### With Docker Compose

```bash
docker-compose up news-gold-pipeline
```

The pipeline will:
- Wait for Kafka and Qdrant to be ready
- Create the Qdrant collection if it doesn't exist
- Start processing enriched events
- Generate embeddings and store in Qdrant

### Standalone

```bash
python gold_pipeline.py
```

## Querying the Vector Store

Use the `query_rag.py` script for semantic search:

### Basic Search
```bash
python query_rag.py "military conflict in Middle East"
```

### Search with Filters
```bash
# Filter by region
python query_rag.py "economic cooperation" --region Asia --limit 10

# Filter by sentiment and category
python query_rag.py "protests" --sentiment Negative --category "Verbal Conflict"

# Filter by date range
python query_rag.py "diplomatic talks" --date-from 2025-11-01 --date-to 2025-11-15

# Combine multiple filters
python query_rag.py "trade negotiations" \
  --region Europe \
  --sentiment Positive \
  --category "Material Cooperation" \
  --limit 5
```

### Collection Statistics
```bash
python query_rag.py --stats
```

## RAG Integration

### Python Example

```python
from qdrant_client import QdrantClient
from sentence_transformers import SentenceTransformer

# Initialize
client = QdrantClient(host="localhost", port=6333)
model = SentenceTransformer("all-MiniLM-L6-v2")

# Search
query = "What conflicts happened in the Middle East?"
query_vector = model.encode(query).tolist()

results = client.search(
    collection_name="gdelt_news_events",
    query_vector=query_vector,
    limit=5,
    query_filter={
        "must": [
            {"key": "region", "match": {"value": "Middle East"}},
            {"key": "event_category", "match": {"value": "Material Conflict"}}
        ]
    }
)

# Use results in RAG
for hit in results:
    context = hit.payload["article_content"]
    title = hit.payload["article_title"]
    # Feed to LLM for answer generation
```

### LangChain Example

```python
from langchain.vectorstores import Qdrant
from langchain.embeddings import HuggingFaceEmbeddings

embeddings = HuggingFaceEmbeddings(model_name="all-MiniLM-L6-v2")

vectorstore = Qdrant(
    client=QdrantClient(host="localhost", port=6333),
    collection_name="gdelt_news_events",
    embeddings=embeddings,
)

# Similarity search
docs = vectorstore.similarity_search(
    "military operations in Syria",
    k=5,
    filter={"region": "Middle East"}
)

# Use in RetrievalQA chain
from langchain.chains import RetrievalQA
from langchain.llms import OpenAI

qa_chain = RetrievalQA.from_chain_type(
    llm=OpenAI(),
    retriever=vectorstore.as_retriever(search_kwargs={"k": 5}),
)

answer = qa_chain.run("What are the recent conflicts in the Middle East?")
```

## Advanced Queries

### Filter by Multiple Criteria

```python
# Events about cooperation in Asia with positive sentiment
results = client.search(
    collection_name="gdelt_news_events",
    query_vector=query_vector,
    limit=10,
    query_filter={
        "must": [
            {"key": "region", "match": {"value": "Asia"}},
            {"key": "sentiment_category", "match": {"value": "Positive"}},
            {"key": "event_category", "match": {"value": "Material Cooperation"}}
        ]
    }
)
```

### Date Range Queries

```python
# Events from last week
results = client.search(
    collection_name="gdelt_news_events",
    query_vector=query_vector,
    limit=10,
    query_filter={
        "must": [
            {"key": "event_date", "range": {"gte": "2025-11-08"}},
            {"key": "event_date", "range": {"lte": "2025-11-15"}}
        ]
    }
)
```

### Goldstein Scale Filtering

```python
# High-impact negative events (Goldstein < -5)
results = client.search(
    collection_name="gdelt_news_events",
    query_vector=query_vector,
    limit=10,
    query_filter={
        "must": [
            {"key": "goldstein_scale", "range": {"lt": -5.0}}
        ]
    }
)
```

## Accessing Qdrant Dashboard

Qdrant provides a web UI for browsing the collection:

```bash
open http://localhost:6333/dashboard
```

## Monitoring

### Check Collection Size
```bash
curl http://localhost:6333/collections/gdelt_news_events
```

### Sample Response
```json
{
  "result": {
    "status": "green",
    "vectors_count": 15420,
    "indexed_vectors_count": 15420,
    "points_count": 15420
  }
}
```

## Performance

- **Embedding Generation**: ~50-100 events/second
- **Qdrant Insertion**: ~1000 points/second
- **Search Latency**: <50ms for most queries
- **Storage**: ~2KB per event (vector + metadata)

## Troubleshooting

### Qdrant Connection Errors
```bash
# Check if Qdrant is running
docker ps | grep qdrant

# Check Qdrant logs
docker logs qdrant
```

### Collection Not Found
The pipeline auto-creates the collection on first run. If you need to recreate:

```python
from qdrant_client import QdrantClient
from qdrant_client.models import Distance, VectorParams

client = QdrantClient(host="localhost", port=6333)
client.recreate_collection(
    collection_name="gdelt_news_events",
    vectors_config=VectorParams(size=384, distance=Distance.COSINE)
)
```

### Slow Embedding Generation
First run downloads the model (~90MB). Subsequent runs use cached model.

## Future Enhancements

- [ ] Add hybrid search (semantic + keyword)
- [ ] Implement incremental updates vs full reprocessing
- [ ] Add entity extraction to metadata
- [ ] Support multiple embedding models
- [ ] Add GraphQL API for queries
- [ ] Implement auto-summarization for long articles
- [ ] Add duplicate detection
- [ ] Support for multimedia embeddings (images from articles)

## References

- [Qdrant Documentation](https://qdrant.tech/documentation/)
- [Sentence Transformers](https://www.sbert.net/)
- [GDELT Project](https://www.gdeltproject.org/)
