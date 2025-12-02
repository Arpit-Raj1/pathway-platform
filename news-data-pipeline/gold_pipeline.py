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
EMBEDDING_MODEL = os.environ.get('EMBEDDING_MODEL', config.get('pathway', {}).get('embedding_model', 'all-MiniLM-L6-v2'))
# Use separate directory for vector store persistence (NOT the scrape cache!)
VECTOR_STORE_CACHE_DIR = os.environ.get('VECTOR_STORE_CACHE_DIR', config.get('pathway', {}).get('vector_store_cache_dir', './vector_cache'))

# Micro-batch settings - should match silver pipeline
BATCH_FLUSH_INTERVAL_MS = int(os.environ.get('BATCH_FLUSH_INTERVAL_MS', '5000'))  # 5 seconds default

# Company tagger settings
COMPANIES_FILE = os.environ.get('COMPANIES_FILE', 'companies_data.json')

logger.info("=" * 60)
logger.info("GOLD PIPELINE (PATHWAY VECTOR STORE) STARTING")
logger.info("=" * 60)
logger.info(f"  Kafka: {rdkafka_settings['bootstrap.servers']}")
logger.info(f"  Input topic: {ENRICHED_TOPIC}")
logger.info(f"  Vector Store: {VECTOR_STORE_HOST}:{VECTOR_STORE_PORT}")
logger.info(f"  Embedding model: {EMBEDDING_MODEL}")
logger.info(f"  Vector store cache: {VECTOR_STORE_CACHE_DIR}")
logger.info(f"  Companies file: {COMPANIES_FILE}")
logger.info(f"  Batch interval: {BATCH_FLUSH_INTERVAL_MS}ms")
logger.info("=" * 60)

# Initialize company tagger
logger.info(f"Loading company tagger from: {COMPANIES_FILE}")
company_tagger = CompanyTagger(COMPANIES_FILE)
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


def tag_companies_and_create_text(
    article_title: str,
    article_context: str,
    event_category: str,
    sentiment_category: str,
    region: str,
    country_code: str,
    source_url: str,
) -> tuple[str, dict]:
    """
    Tag article with company mentions and create text for embedding.
    Returns tuple of (embedding_text, company_tags).
    """
    has_article_content = article_context and article_context.strip() != ""
    
    if has_article_content:
        # Tag article with company mentions
        company_tags = company_tagger.tag_article(
            title=article_title or "",
            content=article_context,
            include_sector_related=True,
            include_fuzzy=True
        )
        # Create text for embedding: combine title and content
        embedding_text = f"{article_title}\n\n{article_context}"
    else:
        # No article content - use event metadata for embedding
        company_tags = {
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
) -> bytes:
    """
    Create document content with text and metadata for indexing.
    Returns bytes that will be parsed by the document parser.
    """
    # Parse tags from JSON string
    try:
        tags_list = json.loads(article_tags) if article_tags else []
    except:
        tags_list = []
    
    # Get embedding text and company tags
    embedding_text, company_tags = tag_companies_and_create_text(
        article_title=article_title or "",
        article_context=article_context or "",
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
        logger.info(
            f"Event {event_id} tagged with companies: "
            f"{company_tags['primary_tickers']}"
        )
    
    logger.info(f"Indexed event {event_id} - {article_title[:50] if article_title else 'No title'}...")
    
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

# Transform events into documents for the vector store
documents = enriched_events.select(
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
