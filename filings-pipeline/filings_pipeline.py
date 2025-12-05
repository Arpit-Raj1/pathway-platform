import os
import json
import logging
from pathlib import Path
from typing import List, Tuple, Dict

import pathway as pw
from pathway.xpacks.llm.embedders import OpenAIEmbedder
from pathway.xpacks.llm.vector_store import VectorStoreServer
from pathway.udfs import ExponentialBackoffRetryStrategy

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s - %(levelname)s - %(message)s"
)
logger = logging.getLogger(__name__)

# config 
OPENAI_API_KEY = os.getenv("OPENAI_API_KEY")
FILING_JSONL_DIR = Path("data/filing_stream")
FILING_JSONL_DIR.mkdir(parents=True, exist_ok=True)

SERVER_HOST = "0.0.0.0"
SERVER_PORT = 8767

# persistence directories
CACHE_DIR = Path("./Cache")
STATE_DIR = Path("./pipeline_state")
CACHE_DIR.mkdir(parents=True, exist_ok=True)
STATE_DIR.mkdir(parents=True, exist_ok=True)

EMBEDDING_BATCH_SIZE = 20
MAX_RETRIES = 10
INITIAL_RETRY_DELAY = 1.0
MAX_RETRY_DELAY = 60.0

# pathway license
pw.set_license_key(os.getenv("PATHWAY_LICENSE_KEY", ""))


# helper function and fuzzy search utilities
def normalize_string(s: str) -> str:
    """Normalize string for fuzzy matching."""
    if not s:
        return ""
    return " ".join(s.lower().strip().split())


def extract_year(date_str: str) -> str:
    """Extract year from date string."""
    if not date_str:
        return ""
    
    import re
    match = re.search(r'(\d{4})', date_str)
    return match.group(1) if match else ""


def create_search_variants(text: str) -> str:
    """Create searchable variants of text."""
    if not text:
        return ""
    
    normalized = normalize_string(text)
    no_spaces = normalized.replace(" ", "")
    with_dash = normalized.replace(" ", "-")
    
    variants = set([normalized, no_spaces, with_dash])
    return " ".join(variants)


# parser for jsonl
def parse_filing_jsonl(content: bytes) -> List[Tuple[str, Dict]]:
    """
    Enhanced parser for JSONL filing data with fuzzy search support.
    
    Returns list of (search_text, metadata) tuples.
    
    Fuzzy Search Fields:
    - stock_lower: lowercase stock symbol
    - filing_type_lower: lowercase filing type
    - filing_type_variants: multiple format variants
    - date_year: extracted year
    - combined_search: all fields combined
    """
    results = []
    
    try:
        text_content = content.decode('utf-8')
        
        for line_num, line in enumerate(text_content.strip().split('\n'), 1):
            if not line.strip():
                continue
            
            try:
                data = json.loads(line)
                
                # Extract fields
                stock = data.get('stock', '')
                filing_type = data.get('filing_type', '')
                date = data.get('date', '')
                
                # Text to embed
                search_text = data.get('search_text', '')
                
                if not search_text:
                    search_text = " ".join([stock, filing_type, date])
                
                if not search_text.strip():
                    logger.warning(f"Line {line_num}: Empty search_text, skipping")
                    continue
                
                # Create fuzzy search fields
                stock_lower = normalize_string(stock)
                filing_type_lower = normalize_string(filing_type)
                filing_type_variants = create_search_variants(filing_type)
                date_year = extract_year(date)
                combined_search = normalize_string(f"{stock} {filing_type} {date}")
                
                # Metadata with fuzzy fields
                metadata = {
                    # Original fields
                    'stock': stock,
                    'filing_id': data.get('filing_id', ''),
                    'date': date,
                    'filing_type': filing_type,
                    'timestamp_iso': data.get('timestamp_iso', ''),
                    'source_pdf': data.get('source_pdf', ''),
                    'categories': data.get('categories', '[]'),
                    'full_data': data.get('full_data', '{}'),
                    
                    # Fuzzy search fields
                    'stock_lower': stock_lower,
                    'filing_type_lower': filing_type_lower,
                    'filing_type_variants': filing_type_variants,
                    'date_year': date_year,
                    'combined_search': combined_search,
                }
                
                results.append((search_text, metadata))
                
            except json.JSONDecodeError as e:
                logger.warning(f"Line {line_num}: JSON parse error - {e}")
                continue
                
    except UnicodeDecodeError as e:
        logger.error(f"UTF-8 decode error: {e}")
    except Exception as e:
        logger.error(f"Parser error: {e}")
    
    if results:
        logger.info(f"Parsed {len(results)} filings from file")
    
    return results


# main 
def main():
    
    # validate
    if not OPENAI_API_KEY:
        logger.error("ERROR: OPENAI_API_KEY environment variable not set!")
        logger.error("Run: export OPENAI_API_KEY='your-key-here'")
        return
    
    jsonl_files = list(FILING_JSONL_DIR.glob("*.jsonl"))
    if not jsonl_files:
        logger.warning(f"No .jsonl files found in {FILING_JSONL_DIR}")
        logger.warning("Server will start but won't have data.")
        logger.warning(f"Add JSONL files to: {FILING_JSONL_DIR.absolute()}")
    else:
        logger.info(f"Found {len(jsonl_files)} JSONL file(s):")
        for f in jsonl_files[:5]:
            logger.info(f"  - {f.name}")
        if len(jsonl_files) > 5:
            logger.info(f"  ... and {len(jsonl_files) - 5} more")
    
    logger.info("")
    
    # data source (streaming)
    logger.info("[1/5] Setting up data source (streaming mode)...")
    
    data_source = pw.io.fs.read(
        str(FILING_JSONL_DIR),
        format="binary",
        mode="streaming",
        with_metadata=True,
    )
    
    # open ai embedder
    logger.info("[2/5] Initializing OpenAI embedder")
    
    retry_strategy = ExponentialBackoffRetryStrategy(
        max_retries=MAX_RETRIES,
        initial_delay=INITIAL_RETRY_DELAY,
        backoff_factor=2.0,
    )
    
    embedder = OpenAIEmbedder(
        api_key=OPENAI_API_KEY,
        model="text-embedding-3-small",
        retry_strategy=retry_strategy,
        cache_strategy=pw.udfs.DiskCache(),
        capacity=EMBEDDING_BATCH_SIZE,
    )
    
    logger.info(f"Retry strategy: ExponentialBackoff (max {MAX_RETRIES} retries)")
    logger.info(f"Cache strategy: DiskCache ({CACHE_DIR})")
    logger.info(f"Batch size: {EMBEDDING_BATCH_SIZE}")
    
    # vector store server
    logger.info("[3/5] Creating VectorStoreServer...")
    
    vector_server = VectorStoreServer(
        data_source,
        embedder=embedder,
        parser=parse_filing_jsonl,
        splitter=None,
    )
    
    # persistence configuration
    logger.info("[4/5] Setting up persistence...")
    
    logger.info(f"State directory: {STATE_DIR}")
    
    try:
        vector_server.run_server(
            host=SERVER_HOST,
            port=SERVER_PORT,
            threaded=False,
            with_cache=True,
            cache_backend=pw.persistence.Backend.filesystem(str(CACHE_DIR)),
        )
    except KeyboardInterrupt:
        logger.info("\nShutdown requested by user")
    except Exception as e:
        logger.error(f"\nServer error: {e}")
        logger.error("Check logs above for details")
        raise


if __name__ == "__main__":
    main()