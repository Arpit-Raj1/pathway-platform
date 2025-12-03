"""
Gold Tier Pipeline - GDELT Event Vector Storage for RAG

Reads enriched GDELT events with article content from Kafka, generates embeddings
using Pathway's VectorStoreServer, and serves HTTP endpoints for retrieval.
Includes metadata: tags, datetime, event details, article content, and company tags.

This pipeline uses Pathway's native vector store instead of Qdrant.
"""

import os
import pathway as pw
import logging
import yaml
import json
from datetime import datetime
import threading
import torch
from transformers import pipeline
from schemas.gdelt_event_schema import EnrichedEventSchema
from pathway.xpacks.llm.vector_store import VectorStoreServer
from pathway.xpacks.llm import embedders
from company_tagger import CompanyTagger, create_qdrant_filter_payload

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s - %(name)s - %(levelname)s - %(message)s"
)
logger = logging.getLogger(__name__)

# 

# Health check Flask app
# app = Flask(__name__)
# HEALTH_PORT = int(os.environ.get('HEALTH_PORT', 8000))

# @app.route('/health', methods=['GET'])
# def health_check():
#     """Simple health check endpoint"""
#     return jsonify({
#         "status": "healthy",
#         "service": "gold-pipeline",
#         "timestamp": datetime.utcnow().isoformat(),
#         "qdrant_collection": COLLECTION_NAME,
#         "kafka_topic": ENRICHED_TOPIC
#     }), 200

# @app.route('/', methods=['GET'])
# def root():
#     """Root endpoint"""
#     return jsonify({
#         "service": "gold-pipeline",
#         "status": "running",
#         "endpoints": ["/", "/health"]
#     }), 200

# def run_health_server():
#     """Run Flask health check server in background thread"""
#     app.run(host='0.0.0.0', port=HEALTH_PORT, threaded=True, use_reloader=False)
# 

# Load configuration
with open('config.yaml', 'r') as file:
    config = yaml.safe_load(file)

# Kafka settings
rdkafka_settings = {
    "bootstrap.servers": os.environ.get('KAFKA_BROKER', config['kafka']['broker']),
    "security.protocol": "plaintext",
    "group.id": os.environ.get('KAFKA_GROUP_ID', config['kafka']['group_id'] + '-gold'),
    "session.timeout.ms": str(config['pipeline']['session_timeout_ms']),
    "auto.offset.reset": "earliest",
}

ENRICHED_TOPIC = os.environ.get('ENRICHED_GDELT_TOPIC', config['kafka']['enriched_topic'])

# Pathway Vector Store settings
VECTOR_STORE_HOST = os.environ.get('VECTOR_STORE_HOST', config.get('pathway', {}).get('host', '0.0.0.0'))
VECTOR_STORE_PORT = int(os.environ.get('VECTOR_STORE_PORT', config.get('pathway', {}).get('port', 8765)))
EMBEDDING_MODEL = os.environ.get('EMBEDDING_MODEL', config.get('pathway', {}).get('embedding_model', 'sentence-transformers/all-MiniLM-L6-v2'))
# Use separate directory for vector store persistence (NOT the scrape cache!)
VECTOR_STORE_CACHE_DIR = os.environ.get('VECTOR_STORE_CACHE_DIR', config.get('pathway', {}).get('vector_store_cache_dir', './vector_cache'))

# Micro-batch settings - should match silver pipeline
BATCH_FLUSH_INTERVAL_MS = int(os.environ.get('BATCH_FLUSH_INTERVAL_MS', '5000'))  # 5 seconds default

# Company tagger settings
COMPANIES_FILE = os.environ.get('COMPANIES_FILE', 'companies_data.json')
COMPANY_TAGGER_MODEL = os.environ.get('COMPANY_TAGGER_MODEL', EMBEDDING_MODEL)
COMPANY_TAGGER_THRESHOLD = float(os.environ.get('COMPANY_TAGGER_THRESHOLD', '0.45'))
COMPANY_TAGGER_TOP_K = int(os.environ.get('COMPANY_TAGGER_TOP_K', '5'))

# Summarization settings (now performed in gold pipeline)
SUMMARY_MODEL = os.environ.get('SUMMARY_MODEL', 'facebook/bart-large-cnn')
SUMMARY_MAX_TOKENS = int(os.environ.get('SUMMARY_MAX_TOKENS', '128'))
SUMMARY_MIN_TOKENS = int(os.environ.get('SUMMARY_MIN_TOKENS', '32'))
SUMMARY_INPUT_MAX_CHARS = int(os.environ.get('SUMMARY_INPUT_MAX_CHARS', '4000'))
SUMMARY_BATCH_SIZE = int(os.environ.get('SUMMARY_BATCH_SIZE', '64'))  # Process N summaries at once

logger.info("=" * 60)
logger.info("GOLD PIPELINE (PATHWAY VECTOR STORE) STARTING")
logger.info("=" * 60)
logger.info(f"  Kafka: {rdkafka_settings['bootstrap.servers']}")
logger.info(f"  Input topic: {ENRICHED_TOPIC}")
logger.info(f"  Vector Store: {VECTOR_STORE_HOST}:{VECTOR_STORE_PORT}")
logger.info(f"  Embedding model: {EMBEDDING_MODEL}")
logger.info(f"  Vector store cache: {VECTOR_STORE_CACHE_DIR}")
logger.info(f"  Companies file: {COMPANIES_FILE}")
logger.info(f"  Company tagger model: {COMPANY_TAGGER_MODEL}")
logger.info(f"  Summary model: {SUMMARY_MODEL}")
logger.info(f"  Summary batch size: {SUMMARY_BATCH_SIZE}")
logger.info(f"  Batch interval: {BATCH_FLUSH_INTERVAL_MS}ms")
logger.info(f"  Max batch processing: {SUMMARY_BATCH_SIZE} items")
logger.info("=" * 60)

# Summarizer cache
_summarizer = None
_summarizer_lock = threading.Lock()


def _prepare_summary_input(title: str, content: str) -> str:
    parts = []
    if title:
        parts.append(title.strip())
    if content:
        parts.append(content.strip())
    combined = "\n\n".join(parts).strip()
    if not combined:
        return ""
    return combined[:SUMMARY_INPUT_MAX_CHARS]


def _get_summarizer():
    global _summarizer
    if _summarizer is None:
        with _summarizer_lock:
            if _summarizer is None:  # Double-check after acquiring lock
                device = 0 if torch.cuda.is_available() else -1
                logger.info(
                    "Loading summarization model %s on %s",
                    SUMMARY_MODEL,
                    "GPU" if device == 0 else "CPU",
                )
                _summarizer = pipeline(
                    "summarization",
                    model=SUMMARY_MODEL,
                    tokenizer=SUMMARY_MODEL,
                    device=device,
                )
    return _summarizer


def _batch_summarize_texts(texts: list[str]) -> list[str]:
    """
    Internal batch summarization function.
    Takes list of prepared texts, returns list of summaries.
    """
    if not texts:
        return []
    
    batch_len = len(texts)
    # Track which indices have valid text for summarization
    valid_indices = [i for i, t in enumerate(texts) if t]
    valid_texts = [texts[i] for i in valid_indices]
    
    results = [""] * batch_len
    
    if not valid_texts:
        return results
    
    logger.info(f"Batch summarizing {len(valid_texts)} valid texts from batch of {batch_len}")
    
    try:
        summarizer = _get_summarizer()
        min_tokens = min(SUMMARY_MIN_TOKENS, max(SUMMARY_MAX_TOKENS - 32, 1))
        # HuggingFace pipeline natively supports list input for batching
        summaries = summarizer(
            valid_texts,
            max_length=SUMMARY_MAX_TOKENS,
            min_length=min_tokens,
            do_sample=False,
            batch_size=SUMMARY_BATCH_SIZE,
            truncation=True,
        )
        for idx, summary_dict in zip(valid_indices, summaries):
            results[idx] = summary_dict["summary_text"].strip()
        logger.info(f"Batch summarization completed: {len(valid_texts)} summaries generated")
    except Exception as exc:
        logger.error(f"Batch summarization failed: {exc}")
        # Fallback: truncate text for each failed item
        for idx in valid_indices:
            results[idx] = texts[idx][:280]
    
    return results


# Pathway batch UDF for summarization - processes all items in a micro-batch together
@pw.udf(max_batch_size=SUMMARY_BATCH_SIZE)
def batch_generate_summary(titles: list[str], contents: list[str]) -> list[str]:
    """
    Pathway batch UDF: Receives lists of titles and contents,
    returns list of summaries. Pathway will batch calls automatically.
    """
    # Prepare all inputs
    texts = [_prepare_summary_input(t or "", c or "") for t, c in zip(titles, contents)]
    return _batch_summarize_texts(texts)

# Initialize company tagger
logger.info(f"Loading company tagger from: {COMPANIES_FILE}")
company_tagger = CompanyTagger(
    companies_file=COMPANIES_FILE,
    embedding_model=COMPANY_TAGGER_MODEL,
    semantic_threshold=COMPANY_TAGGER_THRESHOLD,
    semantic_top_k=COMPANY_TAGGER_TOP_K,
)
logger.info(f"Company tagger loaded successfully")

# Initialize Pathway embedder
logger.info(f"Initializing Pathway embedder with model: {EMBEDDING_MODEL}")
embedder = embedders.SentenceTransformerEmbedder(
    model=EMBEDDING_MODEL,
    call_kwargs={"show_progress_bar": False}
)
logger.info(f"Embedder initialized successfully")


class DocumentSchema(pw.Schema):
    """Schema for documents to be indexed in the vector store."""
    data: bytes


def _build_empty_company_tags() -> dict:
    """Return empty company tags dict for articles without content."""
    return {
        "has_company_mention": False,
        "primary_tickers": [],
        "all_tickers": [],
        "sectors": [],
        "mention_count": 0,
        "company_ids": [],
        "company_tickers": [],
        "company_names": [],
        "markets": [],
        "primary_company_ids": [],
        "related_company_ids": [],
        "matches": [],
        "total_matches": 0,
        "primary_match_count": 0,
    }


def _prepare_tagging_input(
    article_title: str,
    article_context: str,
    article_summary: str,
) -> tuple[str, str, bool]:
    """
    Prepare inputs for company tagging.
    Returns (title_for_tagging, content_for_tagging, has_content).
    """
    summary_text = article_summary or ""
    context_text = article_context or ""
    combined_body = "\n".join(
        part.strip() for part in [summary_text, context_text] if part and part.strip()
    ).strip()
    has_content = bool(combined_body)
    return article_title or "", combined_body, has_content


def _create_embedding_text(
    article_title: str,
    article_context: str,
    article_summary: str,
    event_category: str,
    sentiment_category: str,
    region: str,
    country_code: str,
    source_url: str,
) -> str:
    """Create the text that will be embedded for vector search."""
    summary_text = article_summary or ""
    context_text = article_context or ""
    combined_body = "\n".join(
        part.strip() for part in [summary_text, context_text] if part and part.strip()
    ).strip()
    
    if combined_body:
        text_blocks = []
        if article_title:
            text_blocks.append(article_title.strip())
        if summary_text and summary_text.strip():
            text_blocks.append(f"Summary:\n{summary_text.strip()}")
        if context_text and context_text.strip():
            text_blocks.append(f"Full Content:\n{context_text.strip()}")
        return "\n\n".join(text_blocks) if text_blocks else combined_body
    else:
        # No article content - use event metadata
        return f"News event: {event_category}. Region: {region}. Country: {country_code or 'Unknown'}. Sentiment: {sentiment_category}. Source: {source_url or 'Unknown'}"


# Batch UDF for company tagging - processes all items together
@pw.udf(max_batch_size=SUMMARY_BATCH_SIZE)
def batch_tag_companies(
    titles: list[str],
    contents: list[str],
    summaries: list[str],
) -> list[str]:
    """
    Pathway batch UDF: Tag companies for a batch of articles.
    Returns JSON-encoded company tags for each article.
    """
    batch_size = len(titles)
    logger.info(f"Batch tagging {batch_size} articles for company mentions")
    
    # Prepare all inputs
    prepared = [
        _prepare_tagging_input(t or "", c or "", s or "")
        for t, c, s in zip(titles, contents, summaries)
    ]
    
    # Separate articles with and without content
    articles_with_content = []
    content_indices = []
    
    for idx, (title, content, has_content) in enumerate(prepared):
        if has_content:
            articles_with_content.append((title, content))
            content_indices.append(idx)
    
    # Initialize all results with empty tags
    results = [json.dumps(_build_empty_company_tags()) for _ in range(batch_size)]
    
    # Batch tag articles that have content
    if articles_with_content:
        logger.info(f"Batch tagging {len(articles_with_content)} articles with content")
        tag_results = company_tagger.tag_articles_batch(
            articles_with_content,
            include_sector_related=True,
            include_fuzzy=True,
        )
        for i, tag_result in enumerate(tag_results):
            results[content_indices[i]] = json.dumps(tag_result)
    
    return results


def tag_companies_and_create_text(
    article_title: str,
    article_context: str,
    article_summary: str,
    event_category: str,
    sentiment_category: str,
    region: str,
    country_code: str,
    source_url: str,
) -> tuple[str, dict]:
    """
    Tag article with company mentions and create text for embedding.
    Returns tuple of (embedding_text, company_tags).
    NOTE: This is now only used as a fallback. Batch processing uses batch_tag_companies.
    """
    summary_text = article_summary or ""
    context_text = article_context or ""
    combined_body = "\n".join(part.strip() for part in [summary_text, context_text] if part and part.strip()).strip()
    has_article_content = bool(combined_body)
    
    if has_article_content:
        content_for_tagging = combined_body or context_text
        company_tags = company_tagger.tag_article(
            title=article_title or "",
            content=content_for_tagging,
            include_sector_related=True,
            include_fuzzy=True
        )
        text_blocks = []
        if article_title:
            text_blocks.append(article_title.strip())
        if summary_text and summary_text.strip():
            text_blocks.append(f"Summary:\n{summary_text.strip()}")
        if context_text and context_text.strip():
            text_blocks.append(f"Full Content:\n{context_text.strip()}")
        embedding_text = "\n\n".join(text_blocks) if text_blocks else combined_body
    else:
        company_tags = _build_empty_company_tags()
        # Create embedding from event metadata
        embedding_text = f"News event: {event_category}. Region: {region}. Country: {country_code or 'Unknown'}. Sentiment: {sentiment_category}. Source: {source_url or 'Unknown'}"
    
    return embedding_text, company_tags


@pw.udf
def create_document_content(
    event_id: str,
    event_date: str,
    event_category: str,
    sentiment_category: str,
    region: str,
    country_code: str,
    actor1_country: str,
    actor2_country: str,
    avg_tone: float,
    goldstein_scale: float,
    article_title: str,
    article_context: str,
    article_tags: str,
    source_url: str,
    timestamp_added: str,
    num_mentions: int,
    num_articles: int,
    latitude: float,
    longitude: float,
    article_summary: str,  # Pre-computed by batch UDF
    company_tags_json: str,  # Pre-computed by batch UDF
) -> bytes:
    """
    Create document content with text and metadata for indexing.
    Summary and company tags are pre-computed by batch UDFs.
    Returns bytes that will be parsed by the document parser.
    """
    # Parse article tags from JSON string
    try:
        tags_list = json.loads(article_tags) if article_tags else []
    except:
        tags_list = []

    # Parse pre-computed company tags
    try:
        company_tags = json.loads(company_tags_json) if company_tags_json else _build_empty_company_tags()
    except:
        company_tags = _build_empty_company_tags()

    # Create embedding text
    embedding_text = _create_embedding_text(
        article_title=article_title or "",
        article_context=article_context or "",
        article_summary=article_summary or "",
        event_category=event_category or "",
        sentiment_category=sentiment_category or "",
        region=region or "",
        country_code=country_code or "",
        source_url=source_url or "",
    )
    
    company_payload = create_qdrant_filter_payload(company_tags)
    
    # Create document with metadata
    document = {
        "text": embedding_text,
        "metadata": {
            "event_id": str(event_id),
            "event_date": str(event_date),
            "timestamp_added": str(timestamp_added),
            "event_category": str(event_category),
            "sentiment_category": str(sentiment_category),
            "region": str(region),
            "country_code": str(country_code),
            "actor1_country": str(actor1_country) if actor1_country else "",
            "actor2_country": str(actor2_country) if actor2_country else "",
            "avg_tone": float(avg_tone) if avg_tone is not None else 0.0,
            "goldstein_scale": float(goldstein_scale) if goldstein_scale is not None else 0.0,
            "article_title": str(article_title) if article_title else "",
            "article_content": str(article_context) if article_context else "",
            "article_summary": str(article_summary) if article_summary else "",
            "article_tags": tags_list,
            "source_url": str(source_url) if source_url else "",
            "num_mentions": int(num_mentions) if num_mentions is not None else 0,
            "num_articles": int(num_articles) if num_articles is not None else 0,
            "latitude": float(latitude) if latitude is not None else 0.0,
            "longitude": float(longitude) if longitude is not None else 0.0,
            # Company categorization fields
            **company_payload
        }
    }
    
    if company_tags.get('has_company_mention'):
        logger.debug(
            f"Event {event_id} tagged with companies: "
            f"{company_tags['primary_tickers']}"
        )
    
    logger.debug(f"Indexed event {event_id} - {article_title[:50] if article_title else 'No title'}...")
    
    return json.dumps(document).encode('utf-8')


def document_parser(content: bytes) -> list[tuple[str, dict]]:
    """
    Parse document content into (text, metadata) tuples.
    This is used by VectorStoreServer to parse incoming documents.
    """
    try:
        doc = json.loads(content.decode('utf-8'))
        text = doc.get('text', '')
        metadata = doc.get('metadata', {})
        return [(text, metadata)]
    except Exception as e:
        logger.error(f"Error parsing document: {e}")
        return []


# Read enriched events from Kafka - process batches at the same interval as silver pipeline
# This ensures vector store receives regular updates as batches arrive from silver
enriched_events = pw.io.kafka.read(
    rdkafka_settings,
    topic=ENRICHED_TOPIC,
    format="json",
    schema=EnrichedEventSchema,
    autocommit_duration_ms=BATCH_FLUSH_INTERVAL_MS,  # Match silver pipeline batch interval
)

logger.info("Successfully connected to Kafka for reading enriched events")

# Step 1: Batch generate summaries for all events using Pathway batch UDF
# This processes all items in a micro-batch together for efficiency
events_with_summary = enriched_events.select(
    pw.this.event_id,
    pw.this.event_date,
    pw.this.event_category,
    pw.this.sentiment_category,
    pw.this.region,
    pw.this.country_code,
    pw.this.actor1_country,
    pw.this.actor2_country,
    pw.this.avg_tone,
    pw.this.goldstein_scale,
    pw.this.article_title,
    pw.this.article_context,
    pw.this.article_tags,
    pw.this.source_url,
    pw.this.timestamp_added,
    pw.this.num_mentions,
    pw.this.num_articles,
    pw.this.latitude,
    pw.this.longitude,
    # Batch UDF processes all titles/contents together
    article_summary=batch_generate_summary(
        pw.this.article_title,
        pw.this.article_context,
    ),
)

logger.info("Batch summarization pipeline configured")

# Step 2: Batch tag companies for all events using Pathway batch UDF
# This processes all items in a micro-batch together for efficiency
events_with_tags = events_with_summary.select(
    pw.this.event_id,
    pw.this.event_date,
    pw.this.event_category,
    pw.this.sentiment_category,
    pw.this.region,
    pw.this.country_code,
    pw.this.actor1_country,
    pw.this.actor2_country,
    pw.this.avg_tone,
    pw.this.goldstein_scale,
    pw.this.article_title,
    pw.this.article_context,
    pw.this.article_tags,
    pw.this.source_url,
    pw.this.timestamp_added,
    pw.this.num_mentions,
    pw.this.num_articles,
    pw.this.latitude,
    pw.this.longitude,
    pw.this.article_summary,
    # Batch UDF processes all articles together for company tagging
    company_tags_json=batch_tag_companies(
        pw.this.article_title,
        pw.this.article_context,
        pw.this.article_summary,
    ),
)

logger.info("Batch company tagging pipeline configured")

# Step 3: Transform events with summaries and tags into documents for the vector store
documents = events_with_tags.select(
    data=create_document_content(
        pw.this.event_id,
        pw.this.event_date,
        pw.this.event_category,
        pw.this.sentiment_category,
        pw.this.region,
        pw.this.country_code,
        pw.this.actor1_country,
        pw.this.actor2_country,
        pw.this.avg_tone,
        pw.this.goldstein_scale,
        pw.this.article_title,
        pw.this.article_context,
        pw.this.article_tags,
        pw.this.source_url,
        pw.this.timestamp_added,
        pw.this.num_mentions,
        pw.this.num_articles,
        pw.this.latitude,
        pw.this.longitude,
        pw.this.article_summary,  # Pre-computed summary from batch UDF
        pw.this.company_tags_json,  # Pre-computed company tags from batch UDF
    )
)

# Create Pathway VectorStoreServer
vector_server = VectorStoreServer(
    documents,
    embedder=embedder,
    parser=document_parser,
)

logger.info(f"Pathway VectorStoreServer initialized")
logger.info(f"Starting server on {VECTOR_STORE_HOST}:{VECTOR_STORE_PORT}")
logger.info("")
logger.info("Available endpoints:")
logger.info(f"  - POST http://{VECTOR_STORE_HOST}:{VECTOR_STORE_PORT}/v1/retrieve - Similarity search")
logger.info(f"  - GET  http://{VECTOR_STORE_HOST}:{VECTOR_STORE_PORT}/v1/statistics - Index stats")
logger.info(f"  - GET  http://{VECTOR_STORE_HOST}:{VECTOR_STORE_PORT}/v1/inputs - List documents")
logger.info("")

# Start the vector store server (blocking)
vector_server.run_server(
    host=VECTOR_STORE_HOST,
    port=VECTOR_STORE_PORT,
    with_cache=True,
    cache_backend=pw.persistence.Backend.filesystem(VECTOR_STORE_CACHE_DIR),
    threaded=False,
)
