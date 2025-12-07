"""
Read-Only Vector Store Server - Dedicated Query Serving

This service provides a lightweight, read-only HTTP interface to the vector store.
It loads the same historical data as the gold pipeline and serves queries
without doing any data ingestion or heavy processing.

Benefits:
- Dedicated serving process that doesn't compete with ingestion
- No GIL contention from ML models (embedding, content extraction)
- Can scale horizontally with multiple replicas
- Always responsive even during heavy ingestion loads
- Shares the same historical data as the ingestion pipeline

Usage:
    python vector_store_server.py

Environment Variables:
    VECTOR_STORE_CACHE_DIR: Path to shared cache directory (default: /data/vector_cache)
    VECTOR_STORE_HOST: Host to bind to (default: 0.0.0.0)
    VECTOR_STORE_PORT: Port to listen on (default: 8766)
    HISTORICAL_DATA_*: Same variables as gold pipeline for loading historical data
"""

import os
import pathway as pw
import logging
import yaml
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
    8767  # Different port from ingestion pipeline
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
logger.info("READ-ONLY VECTOR STORE SERVER STARTING")
logger.info("=" * 60)
logger.info(f"  Cache directory: {VECTOR_STORE_CACHE_DIR}")
logger.info(f"  Server: {VECTOR_STORE_HOST}:{VECTOR_STORE_PORT}")
logger.info(f"  Embedding model: {EMBEDDING_MODEL}")
logger.info(f"  Mode: READ-ONLY (serving from persisted cache)")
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

# Create document table with historical data
class DocumentSchema(pw.Schema):
    data: bytes

if historical_documents_data:
    logger.info(f"Creating document table with {len(historical_documents_data):,} historical documents")
    
    # Serialize historical documents to bytes format
    logger.info("Serializing historical documents to bytes format...")
    serialization_start = datetime.now()
    import json
    serialized_docs = []
    for doc in historical_documents_data:
        # pw.debug.table_from_rows expects tuples, not dicts
        serialized_docs.append((json.dumps(doc).encode('utf-8'),))
    serialization_time = (datetime.now() - serialization_start).total_seconds()
    logger.info(f"✓ Serialization completed in {serialization_time:.2f}s")
    
    # Create static table from historical data
    logger.info("Creating Pathway static table from historical data...")
    table_start = datetime.now()
    docs = pw.debug.table_from_rows(schema=DocumentSchema, rows=serialized_docs)
    table_time = (datetime.now() - table_start).total_seconds()
    logger.info(f"✓ Static table created in {table_time:.2f}s")
else:
    logger.info("Creating empty document table (no historical data)")
    docs = pw.debug.table_from_rows(schema=DocumentSchema, rows=[])

# Create VectorStoreServer with historical data
logger.info("Initializing VectorStoreServer...")
vector_server = VectorStoreServer(
    docs,
    embedder=embedder,
    parser=None,  # Data is already in the correct format
)

logger.info("Vector store server initialized")
logger.info("")
logger.info("Available endpoints:")
logger.info(f"  - POST http://{VECTOR_STORE_HOST}:{VECTOR_STORE_PORT}/v1/retrieve - Similarity search")
logger.info(f"  - POST http://{VECTOR_STORE_HOST}:{VECTOR_STORE_PORT}/v1/statistics - Index stats")
logger.info(f"  - POST http://{VECTOR_STORE_HOST}:{VECTOR_STORE_PORT}/v1/inputs - List documents")
logger.info("")
logger.info("Starting read-only serving mode...")
logger.info(f"Documents in index: {len(historical_documents_data):,}")
logger.info("This server serves historical data only (no real-time streaming data).")
logger.info("")

# Start the server in threaded mode for concurrent request handling
# No persistence needed since we're read-only
vector_server.run_server(
    host=VECTOR_STORE_HOST,
    port=VECTOR_STORE_PORT,
    threaded=True,  # Enable threaded mode for non-blocking requests
)
