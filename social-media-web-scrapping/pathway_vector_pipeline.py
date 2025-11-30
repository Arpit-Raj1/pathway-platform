"""
Pathway Vector Store Pipeline: Real-time ingestion from Gold Layer Kafka topic
Consumes sector analytics from GOLD_SECTOR_TOPIC and serves via Pathway VectorStoreServer

Replaces the Qdrant-based qdrant_pipeline.py with Pathway's native vector store.
"""

import os
import json
import hashlib
from datetime import datetime
from typing import List, Dict, Any

import pathway as pw
from pathway.xpacks.llm.vector_store import VectorStoreServer
from pathway.xpacks.llm import embedders

# ============================================
# CONFIGURATION
# ============================================

# Kafka config
rdkafka_settings = {
    "bootstrap.servers": os.getenv("KAFKA_BROKER", "localhost:9092"),
    "security.protocol": os.getenv("KAFKA_SECURITY_PROTOCOL", "PLAINTEXT"),
    "group.id": "pathway-vector-ingestion-pipeline",
}

GOLD_SECTOR_TOPIC = os.getenv("GOLD_SECTOR_TOPIC", "gold_sector_analytics")

# Pathway Vector Store config
VECTOR_STORE_HOST = os.getenv("VECTOR_STORE_HOST", "0.0.0.0")
VECTOR_STORE_PORT = int(os.getenv("VECTOR_STORE_PORT", "8766"))
EMBEDDING_MODEL = os.getenv("EMBEDDING_MODEL", "all-MiniLM-L6-v2")
CACHE_DIR = os.getenv("CACHE_DIR", "./Cache")

VECTOR_DIM = 384  # all-MiniLM-L6-v2 embedding dimension


# ============================================
# SCHEMA
# ============================================


class GoldSectorSchema(pw.Schema):
    sector: str
    report: str  # JSON string containing the full report
    processing_timestamp: str
    layer: str


class DocumentSchema(pw.Schema):
    """Schema for documents to be indexed in the vector store."""
    data: bytes


# ============================================
# DOCUMENT PROCESSING
# ============================================


def generate_doc_id(text: str) -> str:
    """Generate a unique ID from text."""
    h = hashlib.md5(text.encode()).hexdigest()
    return h[:16]


@pw.udf
def process_sector_report_to_documents(
    sector: str, 
    report_json: str, 
    processing_timestamp: str
) -> bytes:
    """
    Process a sector report from the gold layer and convert to documents.
    Creates multiple document entries: sector summary, companies, and posts.
    Returns serialized JSON documents.
    """
    try:
        report = json.loads(report_json)
    except json.JSONDecodeError as e:
        error_doc = {
            "documents": [{
                "text": f"Error parsing report for sector {sector}",
                "metadata": {"type": "error", "sector": sector, "error": str(e)}
            }]
        }
        return json.dumps(error_doc).encode('utf-8')

    documents = []
    sector_name = report.get("sector_name", sector)
    summary = report.get("summary", {})
    companies = report.get("companies", {})
    top_posts = report.get("top_posts", [])

    # -----------------------------------------
    # 1. SECTOR DOCUMENT
    # -----------------------------------------
    company_names = [
        c.get("company_name", cid) for cid, c in list(companies.items())[:10]
    ]
    headlines = [p.get("title", "") for p in top_posts[:5]]

    sector_text = (
        f"Sector: {sector_name}. "
        f"Companies: {', '.join(company_names)}. "
        f"Headlines: {' '.join(headlines)}"
    )

    sector_doc = {
        "text": sector_text,
        "metadata": {
            "type": "sector",
            "sector": sector_name,
            "total_posts": summary.get("total_posts", 0),
            "total_companies": summary.get("total_companies", len(companies)),
            "average_score": summary.get("average_score", 0),
            "average_upvote_ratio": summary.get("average_upvote_ratio", 0),
            "total_comments": summary.get("total_comments", 0),
            "total_engagement": summary.get("total_engagement", 0),
            "company_ids": list(companies.keys())[:50],
            "company_names": company_names,
            "top_headlines": headlines[:10],
            "generated_at": report.get("generated_at", ""),
            "uploaded_at": datetime.utcnow().isoformat(),
        }
    }
    documents.append(sector_doc)

    # -----------------------------------------
    # 2. COMPANY DOCUMENTS
    # -----------------------------------------
    for company_id, company_data in companies.items():
        company_posts = company_data.get("posts", [])
        company_headlines = [p.get("title", "") for p in company_posts[:5]]

        company_text = (
            f"{company_data.get('company_name', company_id)}. "
            f"Ticker: {company_data.get('ticker', '')}. "
            f"Sector: {company_data.get('sector', sector_name)}. "
            f"{company_data.get('description', '')}. "
            f"Headlines: {' '.join(company_headlines)}"
        )

        metrics = company_data.get("metrics", {})

        company_doc = {
            "text": company_text,
            "metadata": {
                "type": "company",
                "company_id": company_id,
                "name": company_data.get("company_name", company_id),
                "ticker": company_data.get("ticker", ""),
                "sector": company_data.get("sector", sector_name),
                "market": company_data.get("market", ""),
                "description": company_data.get("description", ""),
                "post_count": metrics.get("total_posts", 0),
                "avg_score": metrics.get("avg_score", 0),
                "total_engagement": metrics.get("total_engagement", 0),
                "recent_headlines": company_headlines,
                "uploaded_at": datetime.utcnow().isoformat(),
            }
        }
        documents.append(company_doc)

    # -----------------------------------------
    # 3. POST DOCUMENTS
    # -----------------------------------------
    seen_urls = set()
    for post in top_posts:
        url = post.get("url", "")
        if not url or url in seen_urls:
            continue
        seen_urls.add(url)

        title = post.get("title", "")
        engagement = post.get("engagement", {})
        primary_companies = post.get("primary_companies", [])
        related_companies = post.get("related_companies", [])
        tickers = post.get("tickers_mentioned", [])

        post_text = (
            f"{title}. "
            f"Sector: {sector_name}. "
            f"Tickers: {', '.join(tickers) if isinstance(tickers, list) else tickers}"
        )

        post_doc = {
            "text": post_text,
            "metadata": {
                "type": "post",
                "title": title,
                "url": url,
                "subreddit": post.get("subreddit", ""),
                "sector": sector_name,
                "score": engagement.get("score", 0),
                "upvote_ratio": engagement.get("upvote_ratio", 0),
                "num_comments": engagement.get("comments", 0),
                "total_engagement": engagement.get("total_engagement", 0),
                "posted_at": post.get("posted_at", ""),
                "tickers_mentioned": tickers if isinstance(tickers, list) else [],
                "primary_company_ids": [c.get("company_id", "") for c in primary_companies],
                "primary_company_names": [c.get("company_name", "") for c in primary_companies],
                "related_company_ids": [c.get("company_id", "") for c in related_companies],
                "related_company_names": [c.get("company_name", "") for c in related_companies],
                "uploaded_at": datetime.utcnow().isoformat(),
            }
        }
        documents.append(post_doc)

    result = {"documents": documents}
    return json.dumps(result).encode('utf-8')


def document_parser(content: bytes) -> list[tuple[str, dict]]:
    """
    Parse document content into (text, metadata) tuples.
    This is used by VectorStoreServer to parse incoming documents.
    """
    try:
        data = json.loads(content.decode('utf-8'))
        documents = data.get('documents', [])
        result = []
        for doc in documents:
            text = doc.get('text', '')
            metadata = doc.get('metadata', {})
            if text:  # Only add if there's text
                result.append((text, metadata))
        return result
    except Exception as e:
        print(f"[Parser] Error parsing document: {e}")
        return []


# ============================================
# PATHWAY PIPELINE
# ============================================

print("=" * 60)
print("PATHWAY VECTOR STORE INGESTION PIPELINE")
print("=" * 60)
print(f"Reading from Kafka topic: {GOLD_SECTOR_TOPIC}")
print(f"Vector Store endpoint: {VECTOR_STORE_HOST}:{VECTOR_STORE_PORT}")
print(f"Embedding model: {EMBEDDING_MODEL}")
print(f"Cache directory: {CACHE_DIR}")
print("=" * 60)

# Initialize Pathway embedder
print(f"[Init] Loading embedding model: {EMBEDDING_MODEL}")
embedder = embedders.SentenceTransformerEmbedder(
    model=EMBEDDING_MODEL,
    call_kwargs={"show_progress_bar": False}
)
print("[Init] Embedder initialized")

# Read from Gold Layer Kafka topic
gold_data = pw.io.kafka.read(
    rdkafka_settings=rdkafka_settings,
    topic=GOLD_SECTOR_TOPIC,
    format="json",
    schema=GoldSectorSchema,
)

# Process each sector report into documents
documents = gold_data.select(
    data=process_sector_report_to_documents(
        pw.this.sector,
        pw.this.report,
        pw.this.processing_timestamp,
    )
)

# Create Pathway VectorStoreServer
vector_server = VectorStoreServer(
    documents,
    embedder=embedder,
    parser=document_parser,
)

print(f"[Init] Pathway VectorStoreServer initialized")
print(f"[Init] Starting server on {VECTOR_STORE_HOST}:{VECTOR_STORE_PORT}")
print("")
print("Available endpoints:")
print(f"  - POST {VECTOR_STORE_HOST}:{VECTOR_STORE_PORT}/v1/retrieve  - Similarity search")
print(f"  - POST {VECTOR_STORE_HOST}:{VECTOR_STORE_PORT}/v1/statistics - Get stats")
print(f"  - POST {VECTOR_STORE_HOST}:{VECTOR_STORE_PORT}/v1/inputs    - List documents")
print("=" * 60)

# Start the vector store server
vector_server.run_server(
    host=VECTOR_STORE_HOST,
    port=VECTOR_STORE_PORT,
    with_cache=True,
    cache_backend=pw.persistence.Backend.filesystem(CACHE_DIR),
    threaded=False,  # Run in main thread (blocking)
)
