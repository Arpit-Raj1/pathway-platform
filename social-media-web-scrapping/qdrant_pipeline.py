"""
Qdrant Pipeline: Real-time ingestion from Gold Layer Kafka topic to Qdrant Vector DB
Consumes sector analytics from GOLD_SECTOR_TOPIC and upserts into Qdrant collection
"""

import os
import json
import hashlib
from datetime import datetime
from typing import List, Dict, Any

import pathway as pw
from qdrant_client import QdrantClient
from qdrant_client.http import models
from qdrant_client.http.models import (
    Distance,
    VectorParams,
    PointStruct,
    Filter,
    FieldCondition,
    MatchValue,
)

# ============================================
# CONFIGURATION
# ============================================

# Kafka config
rdkafka_settings = {
    "bootstrap.servers": os.getenv("KAFKA_BROKER", "localhost:9092"),
    "security.protocol": os.getenv("KAFKA_SECURITY_PROTOCOL", "PLAINTEXT"),
    "group.id": "qdrant-ingestion-pipeline",
}

GOLD_SECTOR_TOPIC = os.getenv("GOLD_SECTOR_TOPIC", "gold_sector_analytics")

# Qdrant config
QDRANT_HOST = os.getenv("QDRANT_HOST", "localhost")
QDRANT_PORT = int(os.getenv("QDRANT_PORT", "6333"))
QDRANT_API_KEY = os.getenv("QDRANT_API_KEY", None)
QDRANT_URL = os.getenv("QDRANT_URL", None)  # For Qdrant Cloud

COLLECTION_NAME = os.getenv("QDRANT_COLLECTION", "social_media_analytics")
VECTOR_DIM = 256


# ============================================
# SCHEMA
# ============================================


class GoldSectorSchema(pw.Schema):
    sector: str
    report: str  # JSON string containing the full report
    processing_timestamp: str
    layer: str


# ============================================
# LIGHTWEIGHT EMBEDDING (Hash-based - No ML)
# ============================================


class LightweightEmbedder:
    """
    Fast, lightweight text embeddings using feature hashing.
    No ML models needed - pure Python.
    """

    def __init__(self, dim: int = 256):
        self.dim = dim
        self.stopwords = {
            "the",
            "a",
            "an",
            "is",
            "are",
            "was",
            "were",
            "be",
            "been",
            "being",
            "have",
            "has",
            "had",
            "do",
            "does",
            "did",
            "will",
            "would",
            "could",
            "should",
            "may",
            "might",
            "must",
            "shall",
            "can",
            "need",
            "dare",
            "ought",
            "used",
            "to",
            "of",
            "in",
            "for",
            "on",
            "with",
            "at",
            "by",
            "from",
            "as",
            "into",
            "through",
            "during",
            "before",
            "after",
            "above",
            "below",
            "between",
            "under",
            "again",
            "further",
            "then",
            "once",
            "here",
            "there",
            "when",
            "where",
            "why",
            "how",
            "all",
            "each",
            "few",
            "more",
            "most",
            "other",
            "some",
            "such",
            "no",
            "nor",
            "not",
            "only",
            "own",
            "same",
            "so",
            "than",
            "too",
            "very",
            "just",
            "and",
            "but",
            "if",
            "or",
            "because",
            "until",
            "while",
            "this",
            "that",
            "these",
            "those",
            "it",
        }

    def _tokenize(self, text: str) -> List[str]:
        """Simple tokenization."""
        import re

        text = text.lower()
        tokens = re.findall(r"\b[a-z]{2,}\b", text)
        return [t for t in tokens if t not in self.stopwords]

    def _hash_token(self, token: str) -> int:
        """Hash a token to a bucket index."""
        h = hashlib.md5(token.encode()).hexdigest()
        return int(h, 16) % self.dim

    def embed(self, text: str) -> List[float]:
        """Generate a sparse-ish vector using feature hashing."""
        if not text:
            return [0.0] * self.dim

        tokens = self._tokenize(text)
        if not tokens:
            return [0.0] * self.dim

        # Feature hashing with TF weighting
        vector = [0.0] * self.dim
        token_counts = {}
        for token in tokens:
            token_counts[token] = token_counts.get(token, 0) + 1

        for token, count in token_counts.items():
            idx = self._hash_token(token)
            # Use sign from secondary hash to reduce collisions
            sign = (
                1
                if int(hashlib.sha256(token.encode()).hexdigest(), 16) % 2 == 0
                else -1
            )
            vector[idx] += sign * (1 + count * 0.5)

        # L2 normalize
        magnitude = sum(v * v for v in vector) ** 0.5
        if magnitude > 0:
            vector = [v / magnitude for v in vector]

        return vector


# ============================================
# GLOBAL INSTANCES
# ============================================

EMBEDDER = LightweightEmbedder(dim=VECTOR_DIM)
QDRANT_CLIENT = None


def get_qdrant_client() -> QdrantClient:
    """Get or create Qdrant client singleton."""
    global QDRANT_CLIENT
    if QDRANT_CLIENT is None:
        if QDRANT_URL:
            print(f"[Qdrant] Connecting to cloud: {QDRANT_URL}")
            QDRANT_CLIENT = QdrantClient(url=QDRANT_URL, api_key=QDRANT_API_KEY)
        else:
            print(f"[Qdrant] Connecting to local: {QDRANT_HOST}:{QDRANT_PORT}")
            QDRANT_CLIENT = QdrantClient(host=QDRANT_HOST, port=QDRANT_PORT)
    return QDRANT_CLIENT


def ensure_collection_exists():
    """Ensure the Qdrant collection exists with proper configuration."""
    client = get_qdrant_client()
    existing = {c.name for c in client.get_collections().collections}

    if COLLECTION_NAME not in existing:
        print(f"[Qdrant] Creating collection: {COLLECTION_NAME}")
        client.create_collection(
            collection_name=COLLECTION_NAME,
            vectors_config=VectorParams(
                size=VECTOR_DIM,
                distance=Distance.COSINE,
            ),
        )

        # Create payload indexes for filtering
        client.create_payload_index(
            COLLECTION_NAME, "type", models.PayloadSchemaType.KEYWORD
        )
        client.create_payload_index(
            COLLECTION_NAME, "sector", models.PayloadSchemaType.KEYWORD
        )
        client.create_payload_index(
            COLLECTION_NAME, "company_id", models.PayloadSchemaType.KEYWORD
        )
        client.create_payload_index(
            COLLECTION_NAME, "ticker", models.PayloadSchemaType.KEYWORD
        )
        client.create_payload_index(
            COLLECTION_NAME, "subreddit", models.PayloadSchemaType.KEYWORD
        )
        client.create_payload_index(
            COLLECTION_NAME, "score", models.PayloadSchemaType.INTEGER
        )

        print(f"[Qdrant] Collection '{COLLECTION_NAME}' created with indexes")
    else:
        print(f"[Qdrant] Collection '{COLLECTION_NAME}' already exists")


def generate_point_id(text: str) -> int:
    """Generate a unique integer ID from text."""
    h = hashlib.md5(text.encode()).hexdigest()
    return int(h[:16], 16)


# ============================================
# QDRANT UPSERTION LOGIC
# ============================================


def process_and_upload_sector_report(
    sector: str, report_json: str, processing_timestamp: str
) -> str:
    """
    Process a sector report from the gold layer and upload to Qdrant.
    Returns a status message.
    """
    try:
        report = json.loads(report_json)
    except json.JSONDecodeError as e:
        return f"[Error] Failed to parse report JSON: {e}"

    client = get_qdrant_client()
    points = []

    sector_name = report.get("sector_name", sector)
    summary = report.get("summary", {})
    companies = report.get("companies", {})
    top_posts = report.get("top_posts", [])

    # -----------------------------------------
    # 1. SECTOR POINT
    # -----------------------------------------
    company_names = [
        c.get("company_name", cid) for cid, c in list(companies.items())[:10]
    ]
    headlines = [p.get("title", "") for p in top_posts[:5]]

    sector_embed_text = f"{sector_name}. Companies: {', '.join(company_names)}. Headlines: {' '.join(headlines)}"
    sector_vector = EMBEDDER.embed(sector_embed_text)

    sector_payload = {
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

    points.append(
        PointStruct(
            id=generate_point_id(f"sector_{sector_name}"),
            vector=sector_vector,
            payload=sector_payload,
        )
    )

    # -----------------------------------------
    # 2. COMPANY POINTS
    # -----------------------------------------
    for company_id, company_data in companies.items():
        company_posts = company_data.get("posts", [])
        company_headlines = [p.get("title", "") for p in company_posts[:5]]

        company_embed_text = (
            f"{company_data.get('company_name', company_id)}. "
            f"Ticker: {company_data.get('ticker', '')}. "
            f"Sector: {company_data.get('sector', sector_name)}. "
            f"{company_data.get('description', '')}. "
            f"Headlines: {' '.join(company_headlines)}"
        )
        company_vector = EMBEDDER.embed(company_embed_text)

        metrics = company_data.get("metrics", {})

        company_payload = {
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

        points.append(
            PointStruct(
                id=generate_point_id(f"company_{company_id}"),
                vector=company_vector,
                payload=company_payload,
            )
        )

    # -----------------------------------------
    # 3. POST POINTS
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

        post_embed_text = f"{title}. Sector: {sector_name}. Tickers: {', '.join(tickers) if isinstance(tickers, list) else tickers}"
        post_vector = EMBEDDER.embed(post_embed_text)

        post_payload = {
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
            "primary_company_names": [
                c.get("company_name", "") for c in primary_companies
            ],
            "related_company_ids": [c.get("company_id", "") for c in related_companies],
            "related_company_names": [
                c.get("company_name", "") for c in related_companies
            ],
            "uploaded_at": datetime.utcnow().isoformat(),
        }

        points.append(
            PointStruct(
                id=generate_point_id(f"post_{url}"),
                vector=post_vector,
                payload=post_payload,
            )
        )

    # -----------------------------------------
    # 4. BATCH UPSERT
    # -----------------------------------------
    if points:
        batch_size = 100
        for i in range(0, len(points), batch_size):
            batch = points[i : i + batch_size]
            client.upsert(collection_name=COLLECTION_NAME, points=batch, wait=True)

        status = f"[Qdrant] Uploaded {len(points)} points for sector '{sector_name}' (1 sector, {len(companies)} companies, {len(seen_urls)} posts)"
        print(status)
        return status
    else:
        return f"[Qdrant] No points to upload for sector '{sector_name}'"


# ============================================
# PATHWAY PIPELINE
# ============================================

# Initialize Qdrant collection at startup
ensure_collection_exists()

# Read from Gold Layer Kafka topic
gold_data = pw.io.kafka.read(
    rdkafka_settings=rdkafka_settings,
    topic=GOLD_SECTOR_TOPIC,
    format="json",
    schema=GoldSectorSchema,
)

# Process each sector report and upload to Qdrant
processed = gold_data.with_columns(
    upload_status=pw.apply(
        process_and_upload_sector_report,
        pw.this.sector,
        pw.this.report,
        pw.this.processing_timestamp,
    )
)

# Log the upload status (optional: write to another Kafka topic or file)
pw.io.jsonlines.write(
    processed.select(
        sector=pw.this.sector,
        upload_status=pw.this.upload_status,
        processing_timestamp=pw.this.processing_timestamp,
    ),
    "qdrant_upload_log.jsonl",
)


# ============================================
# MAIN
# ============================================

if __name__ == "__main__":
    print("=" * 60)
    print("QDRANT INGESTION PIPELINE")
    print("=" * 60)
    print(f"Reading from Kafka topic: {GOLD_SECTOR_TOPIC}")
    print(f"Writing to Qdrant collection: {COLLECTION_NAME}")
    print(f"Vector dimensions: {VECTOR_DIM}")
    print(f"Embedding method: Hash-based (no ML dependencies)")
    print("=" * 60)

    pw.run()
