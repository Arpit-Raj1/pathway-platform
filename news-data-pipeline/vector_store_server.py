"""
Vector Store Server - Historical + Real-Time Query Serving

This service provides an HTTP interface to the vector store that combines:
1. Historical data loaded from disk (same as gold pipeline)
2. Real-time streaming data from NEWS-GOLD-TIER Kafka topic (already processed)

The gold pipeline processes raw data and writes to NEWS-GOLD-TIER.
This server subscribes to NEWS-GOLD-TIER and ingests the pre-processed data
alongside historical data, maintaining consistency across the vector DB.

Benefits:
- No ML processing (data already processed by gold pipeline)
- Serves both historical and real-time data seamlessly
- Can scale horizontally with multiple replicas
- Lightweight ingestion of pre-processed data

Usage:
    python vector_store_server.py

Environment Variables:
    VECTOR_STORE_CACHE_DIR: Path to shared cache directory (default: /data/vector_cache)
    VECTOR_STORE_HOST: Host to bind to (default: 0.0.0.0)
    VECTOR_STORE_PORT: Port to listen on (default: 8765)
    KAFKA_BROKER: Kafka broker address
    GOLD_OUTPUT_TOPIC: Kafka topic with processed data (default: NEWS-GOLD-TIER)
    HISTORICAL_DATA_*: Same variables as gold pipeline for loading historical data
"""

import os
import pathway as pw
import logging
import yaml
import json
from datetime import datetime
from pathway.xpacks.llm.vector_store import VectorStoreServer
from pathway.xpacks.llm import embedders
from historical_data_loader import HistoricalDataLoader, convert_to_pathway_document

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s - %(name)s - %(levelname)s - %(message)s"
)
logger = logging.getLogger(__name__)

# Load configuration
config_path = os.path.join(os.path.dirname(__file__), 'config.yaml')
with open(config_path, 'r') as file:
    config = yaml.safe_load(file)

# Kafka settings
rdkafka_settings = {
    "bootstrap.servers": os.environ.get('KAFKA_BROKER', config['kafka']['broker']),
    "security.protocol": "plaintext",
    "group.id": os.environ.get('KAFKA_GROUP_ID', config['kafka']['group_id'] + '-vector-server'),
    "session.timeout.ms": str(config['pipeline']['session_timeout_ms']),
    "auto.offset.reset": "earliest",
}

GOLD_OUTPUT_TOPIC = os.environ.get('GOLD_OUTPUT_TOPIC', config['kafka']['gold_topic'])
BATCH_FLUSH_INTERVAL_MS = int(os.environ.get('BATCH_FLUSH_INTERVAL_MS', '5000'))  # 5 seconds default

# Vector Store settings - points to the same cache as the ingestion pipeline
VECTOR_STORE_CACHE_DIR = os.environ.get(
    'VECTOR_STORE_CACHE_DIR', 
    config.get('pathway', {}).get('vector_store_cache_dir', '/data/vector_cache')
)
VECTOR_STORE_HOST = os.environ.get(
    'VECTOR_STORE_HOST', 
    config.get('pathway', {}).get('host', '0.0.0.0')
)
VECTOR_STORE_PORT = int(os.environ.get(
    'VECTOR_STORE_PORT', 
    8765  # Standard port for downstream services
))
EMBEDDING_MODEL = os.environ.get(
    'EMBEDDING_MODEL', 
    config.get('pathway', {}).get('embedding_model', 'sentence-transformers/all-MiniLM-L6-v2')
)

# Historical data loading settings (same as gold pipeline)
HISTORICAL_DATA_ENABLED = str(os.environ.get('HISTORICAL_DATA_ENABLED', config.get('historical_data', {}).get('enabled', 'true'))).lower() == 'true'
HISTORICAL_DATA_GDRIVE_URL = os.environ.get('HISTORICAL_DATA_GDRIVE_URL', config.get('historical_data', {}).get('gdrive_url', ''))
HISTORICAL_DATA_DOWNLOAD_DIR = os.environ.get('HISTORICAL_DATA_DOWNLOAD_DIR', config.get('historical_data', {}).get('download_dir', '/data/historical_data'))
HISTORICAL_DATA_FORCE_REDOWNLOAD = os.environ.get('HISTORICAL_DATA_FORCE_REDOWNLOAD', 'false').lower() == 'true'
HISTORICAL_DATA_MONTHS = os.environ.get('HISTORICAL_DATA_MONTHS', '').split(',') if os.environ.get('HISTORICAL_DATA_MONTHS') else config.get('historical_data', {}).get('months', [])
HISTORICAL_DATA_MAX_FILES = int(os.environ.get('HISTORICAL_DATA_MAX_FILES', config.get('historical_data', {}).get('max_files', 0)))
HISTORICAL_DATA_DAYS = int(os.environ.get('HISTORICAL_DATA_DAYS', config.get('historical_data', {}).get('days', 0)))
HISTORICAL_DATA_COMPANY_ONLY = True  # Filter to company mentions only

logger.info("=" * 60)
logger.info("VECTOR STORE SERVER STARTING (HISTORICAL + REAL-TIME)")
logger.info("=" * 60)
logger.info(f"  Kafka: {rdkafka_settings['bootstrap.servers']}")
logger.info(f"  Kafka topic: {GOLD_OUTPUT_TOPIC}")
logger.info(f"  Cache directory: {VECTOR_STORE_CACHE_DIR}")
logger.info(f"  Server: {VECTOR_STORE_HOST}:{VECTOR_STORE_PORT}")
logger.info(f"  Embedding model: {EMBEDDING_MODEL}")
logger.info(f"  Mode: HYBRID (historical + streaming pre-processed data)")
logger.info(f"  Historical data: {'ENABLED' if HISTORICAL_DATA_ENABLED else 'DISABLED'}")
logger.info("=" * 60)

# ============================================
# LOAD HISTORICAL DATA (same as gold pipeline)
# ============================================

historical_documents_data = []

if HISTORICAL_DATA_ENABLED and HISTORICAL_DATA_GDRIVE_URL:
    try:
        logger.info("")
        logger.info("=" * 60)
        logger.info("LOADING HISTORICAL DATA FOR VECTOR STORE")
        logger.info("=" * 60)
        
        # Initialize loader
        historical_loader = HistoricalDataLoader(
            gdrive_url=HISTORICAL_DATA_GDRIVE_URL,
            download_dir=HISTORICAL_DATA_DOWNLOAD_DIR,
            force_redownload=HISTORICAL_DATA_FORCE_REDOWNLOAD,
        )
        
        # Download and extract if needed
        logger.info("Step 1: Preparing historical data (download + extract)...")
        if historical_loader.prepare_data():
            logger.info("✓ Historical data preparation completed")
            logger.info("")
            
            # Load documents
            logger.info("Step 2: Loading historical documents from disk...")
            months = HISTORICAL_DATA_MONTHS if HISTORICAL_DATA_MONTHS else None
            max_files = HISTORICAL_DATA_MAX_FILES if HISTORICAL_DATA_MAX_FILES > 0 else None
            days = HISTORICAL_DATA_DAYS if HISTORICAL_DATA_DAYS > 0 else None
            
            raw_documents = historical_loader.load_all_documents(
                months=months,
                max_files=max_files,
                days=days,
            )
            logger.info(f"✓ Loaded {len(raw_documents):,} raw documents from JSONL files")
            logger.info("")
            
            # Convert to Pathway format
            logger.info("Step 3: Converting to Pathway vector store format...")
            conversion_start = datetime.now()
            for idx, doc in enumerate(raw_documents, 1):
                converted = convert_to_pathway_document(doc)
                historical_documents_data.append(converted)
                
                if idx % 10000 == 0:
                    logger.info(f"  Converted {idx:,}/{len(raw_documents):,} documents...")
            
            conversion_time = (datetime.now() - conversion_start).total_seconds()
            logger.info(f"✓ Conversion completed in {conversion_time:.2f}s ({len(historical_documents_data):,} documents)")
            logger.info("")
            
            # Filter to company-only documents if enabled
            if HISTORICAL_DATA_COMPANY_ONLY:
                logger.info("Step 4: Filtering to company-mention documents only...")
                original_count = len(historical_documents_data)
                historical_documents_data = [
                    doc for doc in historical_documents_data
                    if doc['metadata'].get('has_company_mention', False)
                ]
                filtered_count = len(historical_documents_data)
                logger.info(f"✓ Filtered from {original_count:,} to {filtered_count:,} documents ({100*filtered_count/original_count:.1f}% retained)")
                logger.info("")
            
            # Log statistics
            logger.info("Historical Data Statistics:")
            with_companies = sum(
                1 for doc in historical_documents_data
                if doc['metadata'].get('has_company_mention', False)
            )
            logger.info(f"  Total documents: {len(historical_documents_data):,}")
            logger.info(f"  With company mentions: {with_companies:,} ({100*with_companies/len(historical_documents_data):.1f}%)")
            logger.info(f"  Without companies: {(len(historical_documents_data) - with_companies):,}")
            logger.info(f"  Filter mode: COMPANY MENTIONS ONLY")
            logger.info("")
            logger.info("✓ Historical data ready for vector store")
            logger.info("=" * 60)
            
        else:
            logger.warning("Historical data preparation failed, continuing without historical data")
            
    except Exception as e:
        logger.error(f"Failed to load historical data: {e}")
        logger.warning("Continuing without historical data")
        historical_documents_data = []
else:
    if not HISTORICAL_DATA_ENABLED:
        logger.info("Historical data loading disabled")
    else:
        logger.warning("Historical data URL not configured, skipping historical data loading")

logger.info("")

# Initialize embedder (needed for query encoding, not for index loading)
logger.info(f"Initializing embedder: {EMBEDDING_MODEL}")
embedder = embedders.SentenceTransformerEmbedder(
    model=EMBEDDING_MODEL,
    call_kwargs={"show_progress_bar": False}
)
logger.info("Embedder initialized successfully")

# Document schema and parser (same as gold_pipeline.py)
class DocumentSchema(pw.Schema):
    data: bytes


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


# ============================================
# READ STREAMING DATA FROM KAFKA
# ============================================

logger.info("")
logger.info("Connecting to Kafka for real-time data ingestion...")

# Schema for gold-tier output (already processed data from gold pipeline)
# Note: Matches EnrichedEventSchema from gold pipeline
class GoldTierSchema(pw.Schema):
    event_id: int  # Comes as int from Kafka
    event_date: str
    timestamp_added: str
    event_category: str
    sentiment_category: str
    region: pw.Optional[str]  # Can be null
    country_code: pw.Optional[str]  # Can be null
    actor1_country: pw.Optional[str]  # Can be null
    actor2_country: pw.Optional[str]  # Can be null
    avg_tone: float
    goldstein_scale: float
    article_title: pw.Optional[str]  # Can be null
    article_content: pw.Optional[str]  # Can be null
    extracted_content: pw.Optional[str]  # Can be null
    article_tags: pw.Optional[str]  # Can be null (JSON string)
    source_url: pw.Optional[str]  # Can be null
    num_mentions: int
    num_articles: int
    latitude: pw.Optional[float]  # Can be null
    longitude: pw.Optional[float]  # Can be null
    company_tags: str  # JSON string with company metadata


# Read already-processed events from Kafka NEWS-GOLD-TIER topic
gold_events = pw.io.kafka.read(
    rdkafka_settings,
    topic=GOLD_OUTPUT_TOPIC,
    format="json",
    schema=GoldTierSchema,
    autocommit_duration_ms=BATCH_FLUSH_INTERVAL_MS,
)

logger.info(f"✓ Connected to Kafka topic: {GOLD_OUTPUT_TOPIC}")
logger.info("✓ Reading pre-processed documents from gold pipeline")


# Convert gold-tier Kafka data to document format (data is already processed)
@pw.udf
def kafka_to_document(
    event_id: int,  # Comes as int from Kafka
    event_date: str,
    timestamp_added: str,
    event_category: str,
    sentiment_category: str,
    region: pw.Optional[str],
    country_code: pw.Optional[str],
    actor1_country: pw.Optional[str],
    actor2_country: pw.Optional[str],
    avg_tone: float,
    goldstein_scale: float,
    article_title: pw.Optional[str],
    article_content: pw.Optional[str],
    extracted_content: pw.Optional[str],
    article_tags: pw.Optional[str],
    source_url: pw.Optional[str],
    num_mentions: int,
    num_articles: int,
    latitude: pw.Optional[float],
    longitude: pw.Optional[float],
    company_tags: str,
) -> bytes:
    """
    Convert Kafka gold-tier event to document format.
    Data is already processed (extracted content, company tags, etc.)
    Just need to restructure into the document format expected by vector store.
    """
    # Parse company tags from JSON string
    try:
        company_tags_dict = json.loads(company_tags)
    except:
        company_tags_dict = {}
    
    # Parse article tags from JSON string
    try:
        article_tags_list = json.loads(article_tags)
    except:
        article_tags_list = []
    
    # Create embedding text from processed data (same as gold pipeline)
    extracted_text = extracted_content or ''
    article_content_text = article_content or ''
    article_title_text = article_title or ''
    
    # Use extracted content if available (it's cleaner and more relevant)
    main_content = extracted_text if extracted_text else article_content_text
    
    if main_content:
        text_blocks = []
        if article_title_text:
            text_blocks.append(f"Title: {article_title_text}")
        text_blocks.append(f"Content: {main_content}")
        text_blocks.append(f"Category: {event_category}")
        text_blocks.append(f"Sentiment: {sentiment_category}")
        text_blocks.append(f"Region: {region} ({country_code})")
        embedding_text = "\n\n".join(text_blocks)
    else:
        # Fallback to event metadata
        embedding_text = f"News event: {event_category}. Region: {region}. Country: {country_code or 'Unknown'}. Sentiment: {sentiment_category}. Source: {source_url or 'Unknown'}"
    
    # Create document with metadata (matching gold pipeline format)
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
            "article_content": str(article_content) if article_content else "",
            "extracted_content": str(extracted_content) if extracted_content else "",
            "article_tags": article_tags_list,
            "source_url": str(source_url) if source_url else "",
            "num_mentions": int(num_mentions) if num_mentions is not None else 0,
            "num_articles": int(num_articles) if num_articles is not None else 0,
            "latitude": float(latitude) if latitude is not None else 0.0,
            "longitude": float(longitude) if longitude is not None else 0.0,
            # Company categorization fields (already computed by gold pipeline)
            **company_tags_dict
        }
    }
    
    return json.dumps(document).encode('utf-8')


# Transform Kafka events into document format
streaming_documents = gold_events.select(
    data=kafka_to_document(
        pw.this.event_id,
        pw.this.event_date,
        pw.this.timestamp_added,
        pw.this.event_category,
        pw.this.sentiment_category,
        pw.this.region,
        pw.this.country_code,
        pw.this.actor1_country,
        pw.this.actor2_country,
        pw.this.avg_tone,
        pw.this.goldstein_scale,
        pw.this.article_title,
        pw.this.article_content,
        pw.this.extracted_content,
        pw.this.article_tags,
        pw.this.source_url,
        pw.this.num_mentions,
        pw.this.num_articles,
        pw.this.latitude,
        pw.this.longitude,
        pw.this.company_tags,
    )
)

logger.info("✓ Kafka streaming pipeline configured")
logger.info("")


# ============================================
# MERGE HISTORICAL + STREAMING DATA
# ============================================

if historical_documents_data:
    logger.info("")
    logger.info("=" * 60)
    logger.info("MERGING HISTORICAL DATA WITH STREAMING PIPELINE")
    logger.info("=" * 60)
    logger.info(f"Historical documents to merge: {len(historical_documents_data):,}")
    
    # Serialize historical documents to bytes format
    logger.info("Serializing historical documents to bytes format...")
    serialization_start = datetime.now()
    serialized_docs = []
    for doc in historical_documents_data:
        # pw.debug.table_from_rows expects tuples, not dicts
        serialized_docs.append((json.dumps(doc).encode('utf-8'),))
    serialization_time = (datetime.now() - serialization_start).total_seconds()
    logger.info(f"✓ Serialization completed in {serialization_time:.2f}s")
    
    # Create static table from historical data
    logger.info("Creating Pathway static table from historical data...")
    table_start = datetime.now()
    historical_table = pw.debug.table_from_rows(schema=DocumentSchema, rows=serialized_docs)
    table_time = (datetime.now() - table_start).total_seconds()
    logger.info(f"✓ Static table created in {table_time:.2f}s")
    
    # Concatenate historical and streaming documents (same as gold_pipeline.py)
    logger.info("Concatenating historical table with streaming documents...")
    # Assert that historical (static) and streaming (dynamic) tables have disjoint universes
    # This is safe because historical data is from static files and streaming is from Kafka
    streaming_documents = streaming_documents.promise_universes_are_disjoint(historical_table)
    docs = pw.Table.concat(historical_table, streaming_documents)
    
    logger.info("")
    logger.info("✓ HISTORICAL + STREAMING DATA MERGED SUCCESSFULLY")
    logger.info(f"  Historical documents: {len(historical_documents_data):,}")
    logger.info(f"  Vector store will serve historical + real-time data")
    logger.info("=" * 60)
else:
    logger.info("No historical data to merge, using streaming documents only")
    docs = streaming_documents

# Create VectorStoreServer with merged data
logger.info("")
logger.info("Initializing VectorStoreServer...")
vector_server = VectorStoreServer(
    docs,
    embedder=embedder,
    parser=document_parser,  # Parse incoming documents
)

logger.info("Vector store server initialized")
logger.info("")
logger.info("Available endpoints:")
logger.info(f"  - POST http://{VECTOR_STORE_HOST}:{VECTOR_STORE_PORT}/v1/retrieve - Similarity search")
logger.info(f"  - POST http://{VECTOR_STORE_HOST}:{VECTOR_STORE_PORT}/v1/statistics - Index stats")
logger.info(f"  - POST http://{VECTOR_STORE_HOST}:{VECTOR_STORE_PORT}/v1/inputs - List documents")
logger.info("")
logger.info("Starting vector store with historical + real-time data...")
if historical_documents_data:
    logger.info(f"Historical documents loaded: {len(historical_documents_data):,}")
logger.info(f"Kafka topic for real-time data: {GOLD_OUTPUT_TOPIC}")
logger.info("This server ingests pre-processed data from gold pipeline (no ML processing).")
logger.info("")

# Start the server in threaded mode for concurrent request handling
# Use same cache directory as gold pipeline for consistency
vector_server.run_server(
    host=VECTOR_STORE_HOST,
    port=VECTOR_STORE_PORT,
    with_cache=True,
    cache_backend=pw.persistence.Backend.filesystem(VECTOR_STORE_CACHE_DIR),
    threaded=True,  # Enable threaded mode for non-blocking requests
)
