import os
import sys
import json
import yaml
import logging
from pathlib import Path

import pathway as pw
from pathway.xpacks.llm.embedders import OpenAIEmbedder
from pathway.xpacks.llm.vector_store import VectorStoreServer
from pathway.udfs import ExponentialBackoffRetryStrategy

logging.basicConfig(level=logging.INFO, format="%(asctime)s - %(levelname)s - %(message)s")
logger = logging.getLogger(__name__)

# Environment
OPENAI_API_KEY = os.getenv("OPENAI_API_KEY")
PATHWAY_LICENSE_KEY = os.getenv("PATHWAY_LICENSE_KEY", "")
KAFKA_BROKER = os.getenv("KAFKA_BROKER", "localhost:9092")

# Paths
CACHE_DIR = Path("./pathway_cache")
JSONL_DIR = Path("./data/filing_stream")
STATE_DIR = Path("./pathway_state")

for d in [CACHE_DIR, JSONL_DIR, STATE_DIR]:
    d.mkdir(parents=True, exist_ok=True)

pw.set_license_key(PATHWAY_LICENSE_KEY)


# ============================================================================
# SCHEMA
# ============================================================================

class ExtractedFilingSchema(pw.Schema):
    filing_id: str
    stock: str
    date: str
    filing_type: str
    timestamp_iso: str
    categories: str
    source_pdf: str
    search_text: str
    full_data: str


# ============================================================================
# METADATA CREATION
# ============================================================================

def create_metadata(filing_id, stock, date, filing_type, timestamp_iso, 
                   categories_str, source_pdf, full_data_str):
    """Create metadata dict with full_data included"""
    try:
        categories = json.loads(categories_str)
    except:
        categories = []
    
    try:
        full_data = json.loads(full_data_str)
    except:
        full_data = {}
    
    return {
        'filing_id': filing_id,
        'stock': stock,
        'date': date,
        'filing_type': filing_type,
        'timestamp_iso': timestamp_iso,
        'categories': categories,
        'source_pdf': source_pdf,
        
        # CRITICAL: Full extracted data in metadata (Option A)
        'full_data': full_data,
        
        # Fuzzy search fields
        'stock_lower': stock.lower(),
        'filing_type_lower': filing_type.lower(),
        'date_year': date[:4] if date and date != "unknown" else "",
        'combined_search': f"{stock} {filing_type} {date}".lower()
    }


# ============================================================================
# MAIN PIPELINE
# ============================================================================

def main():
    import argparse
    
    parser = argparse.ArgumentParser()
    parser.add_argument('--config', default='config.yaml')
    parser.add_argument('--port', type=int, default=8767)
    parser.add_argument('--skip-kafka', action='store_true', 
                       help='Only read from JSONL (for testing)')
    args = parser.parse_args()
    
    if not OPENAI_API_KEY:
        logger.error("ERROR: OPENAI_API_KEY not set!")
        sys.exit(1)
    
    logger.info("="*60)
    logger.info("Pathway RAG Service Starting")
    logger.info("="*60)
    logger.info(f"Kafka Broker: {KAFKA_BROKER}")
    logger.info(f"JSONL Dir: {JSONL_DIR}")
    logger.info(f"Cache Dir: {CACHE_DIR}")
    logger.info(f"State Dir: {STATE_DIR}")
    logger.info(f"Port: {args.port}")
    logger.info("="*60)
    
    # Check for existing JSONL files
    jsonl_files = list(JSONL_DIR.glob("*.jsonl"))
    if jsonl_files:
        logger.info(f"Found {len(jsonl_files)} existing JSONL files")
        total_lines = 0
        for f in jsonl_files[:5]:
            try:
                lines = sum(1 for _ in open(f))
                total_lines += lines
                logger.info(f"  - {f.name}: {lines} filings")
            except:
                pass
        if len(jsonl_files) > 5:
            logger.info(f"  ... and {len(jsonl_files) - 5} more")
        logger.info(f"Total existing filings: ~{total_lines}")
    else:
        logger.warning(f"No existing JSONL files found in {JSONL_DIR}")
        logger.warning("Will wait for new data from processor...")
    
    # Kafka settings
    rdkafka_settings = {
        "bootstrap.servers": KAFKA_BROKER,
        "security.protocol": "plaintext",
        "group.id": "pathway-rag-consumer",
        "session.timeout.ms": "6000",
        "auto.offset.reset": "earliest"
    }
    
    # SOURCE 1: JSONL files (existing 5 years + new appends)
    logger.info("\n[1/6] Setting up JSONL input (streaming mode)...")
    jsonl_source = pw.io.fs.read(
        str(JSONL_DIR),
        format="json",
        mode="streaming",  # Critical: watches for new lines
        schema=ExtractedFilingSchema,
        with_metadata=False
    )
    logger.info("  ✓ JSONL source configured")
    
    # SOURCE 2: Kafka (real-time from processor)
    if not args.skip_kafka:
        logger.info("\n[2/6] Setting up Kafka input (extracted-filings)...")
        try:
            kafka_source = pw.io.kafka.read(
                rdkafka_settings,
                topic="extracted-filings",
                format="json",
                schema=ExtractedFilingSchema,
                autocommit_duration_ms=5000
            )
            logger.info("  ✓ Kafka source configured")
            
            # Union both sources using concatenation  
            logger.info("\n[3/6] Setting up dual input (JSONL + Kafka)...")
            # For now, use JSONL as primary source
            # Kafka provides real-time updates which get written to JSONL
            # So we only need to read from JSONL (streaming mode catches new writes)
            all_filings = jsonl_source
            logger.info("  ✓ Using JSONL (streaming mode catches Kafka writes)")
            logger.info("  Note: Kafka writes to JSONL, which we read in streaming mode")
        except Exception as e:
            logger.warning(f"Kafka connection failed: {e}")
            logger.warning("Falling back to JSONL-only mode")
            all_filings = jsonl_source
    else:
        logger.info("\n[2/6] Skipping Kafka (--skip-kafka flag)")
        all_filings = jsonl_source
    
    # DEDUPLICATION: Keep latest by filing_id
    logger.info("\n[4/6] Deduplicating by filing_id...")
    
    # Group by filing_id and keep the latest (by keeping any, since they're the same)
    # Pathway's deduplicate doesn't exist, so we use groupby + reduce
    unique_filings = all_filings.groupby(pw.this.filing_id).reduce(
        filing_id=pw.this.filing_id,
        stock=pw.reducers.latest(pw.this.stock),
        date=pw.reducers.latest(pw.this.date),
        filing_type=pw.reducers.latest(pw.this.filing_type),
        timestamp_iso=pw.reducers.latest(pw.this.timestamp_iso),
        categories=pw.reducers.latest(pw.this.categories),
        source_pdf=pw.reducers.latest(pw.this.source_pdf),
        search_text=pw.reducers.latest(pw.this.search_text),
        full_data=pw.reducers.latest(pw.this.full_data)
    )
    logger.info("  ✓ Deduplication configured")
    
    # Create documents for vector store
    logger.info("\n[5/6] Creating document table with metadata...")
    documents = unique_filings.select(
        data=pw.this.search_text,
        _metadata=pw.apply(
            create_metadata,
            pw.this.filing_id,
            pw.this.stock,
            pw.this.date,
            pw.this.filing_type,
            pw.this.timestamp_iso,
            pw.this.categories,
            pw.this.source_pdf,
            pw.this.full_data
        )
    )
    logger.info("  ✓ Document table created")
    
    # Embedder with caching
    logger.info("\n[6/6] Initializing embedder...")
    embedder = OpenAIEmbedder(
        api_key=OPENAI_API_KEY,
        model="text-embedding-3-small",
        retry_strategy=ExponentialBackoffRetryStrategy(max_retries=10),
        cache_strategy=pw.udfs.DefaultCache(),
        capacity=20
    )
    logger.info("  ✓ Embedder initialized with disk cache")
    
    # Vector store server
    logger.info("\nCreating vector store server...")
    server = VectorStoreServer(
        documents,
        embedder=embedder,
        parser=None,
        splitter=None
    )
    
    logger.info("")
    logger.info("="*60)
    logger.info(f"RAG Server Ready on port {args.port}")
    logger.info("="*60)
    logger.info("")
    logger.info("Data Sources:")
    logger.info(f"  - JSONL: {JSONL_DIR}")
    logger.info(f"  - Kafka: extracted-filings topic")
    logger.info("")
    logger.info("Query endpoint:")
    logger.info(f"  POST http://localhost:{args.port}/v1/retrieve")
    logger.info("")
    logger.info("Example query:")
    logger.info('  {')
    logger.info('    "query": "revenue growth",')
    logger.info('    "k": 5,')
    logger.info('    "metadata_filter": "stock == \'RELIANCE\'"')
    logger.info('  }')
    logger.info("")
    logger.info("Response includes full_data in metadata!")
    logger.info("")
    
    # Run server with persistence
    server.run_server(
        host="0.0.0.0",
        port=args.port,
        with_cache=True,
        cache_backend=pw.persistence.Backend.filesystem(str(STATE_DIR))
    )


if __name__ == "__main__":
    main()