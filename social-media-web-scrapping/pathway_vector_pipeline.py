"""
Pathway Vector Store Pipeline: Real-time ingestion from Gold Layer Kafka topic
Consumes sector analytics from GOLD_SECTOR_TOPIC and serves via Pathway VectorStoreServer

Replaces the Qdrant-based qdrant_pipeline.py with Pathway's native vector store.

Features:
- Title-based deduplication to prevent duplicate posts
- URL-based deduplication as fallback
- Normalized title comparison for fuzzy matching
"""

import os
import json
import hashlib
import re
from datetime import datetime
from typing import List, Dict, Any, Set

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
# GLOBAL DEDUPLICATION STATE
# ============================================
# Track indexed titles and URLs to prevent duplicates across batches
# Using normalized titles for fuzzy matching

DEDUP_STATE_FILE = os.getenv("DEDUP_STATE_FILE", "./dedup_state.json")

_indexed_titles: Set[str] = set()
_indexed_urls: Set[str] = set()


def load_dedup_state() -> None:
    """Load deduplication state from file if it exists."""
    global _indexed_titles, _indexed_urls
    
    if os.path.exists(DEDUP_STATE_FILE):
        try:
            with open(DEDUP_STATE_FILE, 'r') as f:
                state = json.load(f)
                _indexed_titles = set(state.get("titles", []))
                _indexed_urls = set(state.get("urls", []))
                print(f"[Dedup] Loaded state: {len(_indexed_titles)} titles, {len(_indexed_urls)} URLs")
        except Exception as e:
            print(f"[Dedup] Error loading state file: {e}")
            _indexed_titles = set()
            _indexed_urls = set()


def save_dedup_state() -> None:
    """Save deduplication state to file."""
    try:
        state = {
            "titles": list(_indexed_titles),
            "urls": list(_indexed_urls),
            "saved_at": datetime.utcnow().isoformat()
        }
        with open(DEDUP_STATE_FILE, 'w') as f:
            json.dump(state, f)
    except Exception as e:
        print(f"[Dedup] Error saving state file: {e}")


# Load existing state on module import
load_dedup_state()


def normalize_title(title: str) -> str:
    """
    Normalize title for comparison:
    - Lowercase
    - Remove special characters
    - Remove extra whitespace
    - Remove common prefixes/suffixes
    """
    if not title:
        return ""
    
    # Lowercase
    normalized = title.lower()
    
    # Remove special characters, keep alphanumeric and spaces
    normalized = re.sub(r'[^a-z0-9\s]', '', normalized)
    
    # Remove extra whitespace
    normalized = ' '.join(normalized.split())
    
    # Remove common Reddit prefixes
    prefixes_to_remove = ['rate my ', 'weekly ', 'daily ', 'monthly ', 'quarterly ']
    for prefix in prefixes_to_remove:
        if normalized.startswith(prefix):
            normalized = normalized[len(prefix):]
    
    return normalized.strip()


def is_duplicate_title(title: str, existing_titles: Set[str], threshold: float = 0.85) -> bool:
    """
    Check if a title is a duplicate using normalized comparison.
    Uses simple character overlap ratio for fast comparison.
    """
    if not title:
        return False
    
    normalized = normalize_title(title)
    
    # Exact match after normalization
    if normalized in existing_titles:
        return True
    
    # Check for high similarity with existing titles
    # Using simple set-based similarity for speed
    title_words = set(normalized.split())
    if not title_words:
        return False
    
    for existing in existing_titles:
        existing_words = set(existing.split())
        if not existing_words:
            continue
        
        # Jaccard similarity
        intersection = len(title_words & existing_words)
        union = len(title_words | existing_words)
        
        if union > 0 and (intersection / union) >= threshold:
            return True
    
    return False


def register_title(title: str) -> None:
    """Register a title as indexed."""
    normalized = normalize_title(title)
    if normalized:
        _indexed_titles.add(normalized)
        # Save state every 50 new titles
        if len(_indexed_titles) % 50 == 0:
            save_dedup_state()


def register_url(url: str) -> None:
    """Register a URL as indexed."""
    if url:
        _indexed_urls.add(url)
        # Save state every 50 new URLs
        if len(_indexed_urls) % 50 == 0:
            save_dedup_state()


def is_duplicate_url(url: str) -> bool:
    """Check if URL was already indexed."""
    return url in _indexed_urls


def get_dedup_stats() -> Dict[str, int]:
    """Get current deduplication statistics."""
    return {
        "indexed_titles": len(_indexed_titles),
        "indexed_urls": len(_indexed_urls),
    }


def clear_dedup_state() -> None:
    """Clear the deduplication state (useful for testing or reset)."""
    global _indexed_titles, _indexed_urls
    _indexed_titles = set()
    _indexed_urls = set()
    # Remove state file
    if os.path.exists(DEDUP_STATE_FILE):
        os.remove(DEDUP_STATE_FILE)
    print("[Dedup] Cleared deduplication state")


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
    # 3. POST DOCUMENTS (with title-based deduplication)
    # -----------------------------------------
    seen_urls_batch = set()  # Dedup within current batch
    seen_titles_batch = set()  # Dedup titles within current batch
    skipped_duplicates = 0
    
    for post in top_posts:
        url = post.get("url", "")
        title = post.get("title", "")
        
        # Skip if no URL
        if not url:
            continue
        
        # Skip if URL already seen in this batch
        if url in seen_urls_batch:
            skipped_duplicates += 1
            continue
        
        # Skip if URL was already indexed globally
        if is_duplicate_url(url):
            skipped_duplicates += 1
            continue
        
        # Skip if title is a duplicate (using normalized comparison)
        normalized_title = normalize_title(title)
        if normalized_title:
            # Check within current batch
            if normalized_title in seen_titles_batch:
                skipped_duplicates += 1
                continue
            
            # Check against globally indexed titles
            if is_duplicate_title(title, _indexed_titles, threshold=0.85):
                skipped_duplicates += 1
                continue
        
        # Not a duplicate - add to tracking sets
        seen_urls_batch.add(url)
        if normalized_title:
            seen_titles_batch.add(normalized_title)
        
        # Register globally for future deduplication
        register_url(url)
        register_title(title)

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

    # Log deduplication stats
    if skipped_duplicates > 0:
        print(f"[Dedup] Sector '{sector_name}': Skipped {skipped_duplicates} duplicate posts, indexed {len(seen_urls_batch)} unique posts")
    
    # Log global dedup state periodically
    if len(_indexed_titles) % 100 == 0 and len(_indexed_titles) > 0:
        print(f"[Dedup] Global state: {len(_indexed_titles)} titles, {len(_indexed_urls)} URLs tracked")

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
