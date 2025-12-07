import os
import sys
import json
import yaml
import logging
from pathlib import Path
from datetime import datetime
from typing import Dict, List, Optional, Tuple

import pathway as pw
from pathway.xpacks.llm import llms
from pathway.xpacks.llm.parsers import DoclingParser
from pathway.udfs import ExponentialBackoffRetryStrategy, DefaultCache

logging.basicConfig(level=logging.INFO, format="%(asctime)s - %(levelname)s - %(message)s")
logger = logging.getLogger(__name__)

# Environment
OPENAI_API_KEY = os.getenv("OPENAI_API_KEY")
PATHWAY_LICENSE_KEY = os.getenv("PATHWAY_LICENSE_KEY", "")
KAFKA_BROKER = os.getenv("KAFKA_BROKER", "localhost:9092")

# Paths
CACHE_DIR = Path("./pathway_cache/processor")
JSONL_DIR = Path("./data/filing_stream")
CACHE_DIR.mkdir(parents=True, exist_ok=True)
JSONL_DIR.mkdir(parents=True, exist_ok=True)

pw.set_license_key(PATHWAY_LICENSE_KEY)


# ============================================================================
# SCHEMAS
# ============================================================================

class RawFilingSchema(pw.Schema):
    filing_id: str
    stock: str
    pdf_path: str
    timestamp: str
    subject: str
    desc: str
    categories: str
    source_pdf: str

class ProcessedFilingSchema(pw.Schema):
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
# CONFIG
# ============================================================================

class Config:
    def __init__(self, config_path="config.yaml"):
        with open(config_path) as f:
            cfg = yaml.safe_load(f)
        self.stocks = cfg['data']['stocks']
        self.extraction_queries = cfg['filings']['extraction_queries']
        self.openai_model = cfg['openai'].get('model', 'gpt-4o-mini')
        self.vision_model = cfg['openai'].get('vision_model', 'gpt-4o-mini')


# ============================================================================
# DOCLING PARSER SETUP
# ============================================================================

def create_parser():
    """
    Create DoclingParser optimized for financial documents.
    """
    parser = DoclingParser(
        #image_parsing_strategy="llm",
        
        table_parsing_strategy="docling",
        
        #multimodal_llm=vision_llm,
        chunk=True,
        
        pdf_pipeline_options={
            "do_formula_enrichment": True,
            "image_scale": 1.5,
            "do_ocr": True,
        }
    )
    return parser


# ============================================================================
# GPT EXTRACTION FROM PARSED CHUNKS
# ============================================================================

def extract_structured_data(parsed_chunks: List[Tuple[str, dict]], 
                           categories: List[str], 
                           extraction_queries: Dict,
                           llm) -> Dict:
    """
    Extract structured data from DoclingParser chunks using GPT.
    
    Args:
        parsed_chunks: List of (text, metadata) tuples from DoclingParser
        categories: Filing categories (e.g., ['financials', 'segments'])
        extraction_queries: Config queries for each category
        llm: OpenAI LLM instance
        
    Returns:
        Dict with extracted data per category
    """
    if not parsed_chunks or not categories:
        return {}
    
    # Combine all chunks into context
    # DoclingParser chunks already have headings and structure
    context_parts = []
    for text, metadata in parsed_chunks:
        # Add page information if available
        page_num = metadata.get('page_num', 'unknown')
        context_parts.append(f"[Page {page_num}]\n{text}\n")
    
    full_context = "\n".join(context_parts)
    
    # Extract data for each category
    extracted = {}
    for category in categories:
        if category not in extraction_queries:
            logger.warning(f"No extraction query for category: {category}")
            continue
        
        query_config = extraction_queries[category]
        system_prompt = query_config.get('system', '')
        user_prompt = query_config.get('prompt', '')
        
        if not system_prompt or not user_prompt:
            continue
        
        # Build prompt with context
        full_prompt = f"{system_prompt}\n\n{user_prompt}\n\nDocument Context:\n{full_context[:20000]}"
        
        try:
            # Call LLM
            response = llm(prompt=full_prompt, temperature=0.1, max_tokens=2000)
            
            # Parse JSON response
            try:
                data = json.loads(response)
                extracted[category] = data
            except json.JSONDecodeError:
                # Try to extract JSON from response
                import re
                json_match = re.search(r'\{.*\}', response, re.DOTALL)
                if json_match:
                    try:
                        data = json.loads(json_match.group(0))
                        extracted[category] = data
                    except:
                        extracted[category] = {"raw": response}
                else:
                    extracted[category] = {"raw": response}
                    
            logger.info(f"Extracted {category} data successfully")
            
        except Exception as e:
            logger.error(f"Extraction failed for {category}: {e}")
            extracted[category] = {"error": str(e)}
    
    return extracted


# ============================================================================
# HELPER FUNCTIONS
# ============================================================================

def create_search_text(full_data: Dict, stock: str, filing_type: str, date: str, 
                      parsed_chunks: List[Tuple[str, dict]]) -> str:
    """
    Create comprehensive search text from extracted data + parsed chunks.
    """
    parts = [
        f"Stock: {stock}",
        f"Filing Type: {filing_type}",
        f"Date: {date}",
        "",
        "=== EXTRACTED DATA ===" ,
    ]
    
    # Add extracted structured data
    for category, data in full_data.items():
        parts.append(f"\n{category.upper()}:")
        parts.append(json.dumps(data, indent=2))
    
    # Add full document text from chunks (for comprehensive search)
    parts.append("\n=== FULL DOCUMENT ===")
    for text, _ in parsed_chunks[:10]:  # First 10 chunks
        parts.append(text)
    
    return "\n".join(parts)


def create_summary(full_data: Dict, stock: str, filing_type: str, date: str) -> str:
    """
    Create concise summary for discovery layer (~100 tokens).
    """
    summary_parts = [f"{stock} {filing_type} {date}"]
    
    # Add key financial metrics if available
    if 'financials' in full_data:
        fin = full_data['financials']
        if isinstance(fin, dict):
            revenue = fin.get('revenue_cr')
            pat = fin.get('pat_cr')
            if revenue:
                summary_parts.append(f"Revenue: ₹{revenue} Cr")
            if pat:
                summary_parts.append(f"PAT: ₹{pat} Cr")
    
    # Add event headline if available
    if 'events' in full_data:
        evt = full_data['events']
        if isinstance(evt, dict):
            headline = evt.get('headline')
            if headline:
                summary_parts.append(headline[:100])
    
    summary = ". ".join(summary_parts)
    if len(summary) > 400:
        summary = summary[:397] + "..."
    
    return summary


def normalize_date(timestamp: str) -> str:
    """Normalize various timestamp formats to YYYY-MM-DD."""
    if not timestamp:
        return "unknown"
    
    formats = [
        "%d-%b-%Y %H:%M:%S", "%d-%B-%Y %H:%M:%S", "%Y-%m-%d %H:%M:%S",
        "%d/%m/%Y %H:%M:%S", "%Y-%m-%dT%H:%M:%S", "%d-%m-%Y"
    ]
    
    for fmt in formats:
        try:
            dt = datetime.strptime(timestamp.strip(), fmt)
            return dt.strftime("%Y-%m-%d")
        except ValueError:
            continue
    return "unknown"


def to_iso_timestamp(timestamp: str) -> str:
    """Convert to ISO format timestamp."""
    if not timestamp:
        return ""
    
    formats = [
        "%d-%b-%Y %H:%M:%S", "%d-%B-%Y %H:%M:%S", "%Y-%m-%d %H:%M:%S",
        "%d/%m/%Y %H:%M:%S", "%Y-%m-%dT%H:%M:%S"
    ]
    
    for fmt in formats:
        try:
            dt = datetime.strptime(timestamp.strip(), fmt)
            return dt.isoformat()
        except ValueError:
            continue
    return ""


# ============================================================================
# MAIN PROCESSING FUNCTION
# ============================================================================

def process_filing(filing_id: str, stock: str, pdf_path: str, timestamp: str,
                   subject: str, categories_str: str, source_pdf: str,
                   parser, config, llm) -> Optional[Dict]:
    """
    Main processing function: PDF → DoclingParser → GPT Extract → Output.
    
    Steps:
    1. Read PDF binary from path
    2. Parse with DoclingParser (gets structured chunks)
    3. Extract structured data with GPT
    4. Create search_text and summary
    5. Delete PDF
    6. Return processed record
    """
    
    try:
        categories = json.loads(categories_str)
    except:
        categories = []
    
    logger.info(f"Processing {filing_id}: {stock} - {source_pdf}")
    
    # Step 1: Read PDF binary
    try:
        with open(pdf_path, 'rb') as f:
            pdf_binary = f.read()
    except Exception as e:
        logger.error(f"Failed to read PDF {pdf_path}: {e}")
        return None
    
    # Step 2: Parse with DoclingParser
    try:
        parsed_chunks = parser(pdf_binary)
        logger.info(f"DoclingParser extracted {len(parsed_chunks)} chunks")
    except Exception as e:
        logger.error(f"DoclingParser failed for {filing_id}: {e}")
        return None
    
    if not parsed_chunks:
        logger.warning(f"No content extracted from {filing_id}")
        return None
    
    # Step 3: Extract structured data with GPT
    full_data = extract_structured_data(parsed_chunks, categories, config.extraction_queries, llm)
    
    if not full_data:
        logger.warning(f"No data extracted for {filing_id}")
        return None
    
    # Step 4: Create outputs
    filing_type = subject if subject else (categories[0] if categories else "Unknown")
    date = normalize_date(timestamp)
    search_text = create_search_text(full_data, stock, filing_type, date, parsed_chunks)
    
    # Step 5: Delete PDF
    try:
        os.unlink(pdf_path)
        logger.info(f"Deleted PDF: {pdf_path}")
    except Exception as e:
        logger.warning(f"Failed to delete PDF {pdf_path}: {e}")
    
    # Step 6: Return processed record as tuple (not dict)
    return [
        filing_id,                      # Index 0
        stock,                          # Index 1
        date,                           # Index 2
        filing_type,                    # Index 3
        to_iso_timestamp(timestamp),    # Index 4
        json.dumps(categories),         # Index 5
        source_pdf,                     # Index 6
        search_text,                    # Index 7
        json.dumps(full_data)           # Index 8
    ]


# ============================================================================
# MAIN PIPELINE
# ============================================================================

def main():
    import argparse
    
    parser_arg = argparse.ArgumentParser()
    parser_arg.add_argument('--config', default='config.yaml')
    args = parser_arg.parse_args()
    
    if not OPENAI_API_KEY:
        logger.error("ERROR: OPENAI_API_KEY not set!")
        sys.exit(1)
    
    config = Config(args.config)
    
    logger.info("="*70)
    logger.info("Pathway Processor with DoclingParser Starting")
    logger.info("="*70)
    logger.info(f"Kafka Broker: {KAFKA_BROKER}")
    logger.info(f"Cache Dir: {CACHE_DIR}")
    logger.info(f"JSONL Dir: {JSONL_DIR}")
    logger.info(f"Vision Model: {config.vision_model}")
    logger.info(f"Extraction Model: {config.openai_model}")
    logger.info("="*70)
    
    # Initialize vision LLM for DoclingParser
    # vision_llm = llms.OpenAIChat(
    #     model=config.vision_model,
    #     api_key=OPENAI_API_KEY,
    #     retry_strategy=ExponentialBackoffRetryStrategy(max_retries=5),
    #     cache_strategy=DefaultCache()
    # )
    
    # Initialize extraction LLM
    extraction_llm = llms.OpenAIChat(
        model=config.openai_model,
        api_key=OPENAI_API_KEY,
        retry_strategy=ExponentialBackoffRetryStrategy(max_retries=5),
        cache_strategy=DefaultCache()
    )
    
    # Create DoclingParser
    docling_parser = create_parser()
    logger.info("✓ DoclingParser initialized (table_parsing=docling, image_parsing=llm)")
    
    # Kafka settings
    rdkafka_settings = {
        "bootstrap.servers": KAFKA_BROKER,
        "security.protocol": "plaintext",
        "group.id": "pathway-processor",
        "session.timeout.ms": "6000",
        "auto.offset.reset": "earliest"
    }
    
    # Input: Kafka raw-filings
    logger.info("[1/4] Connecting to Kafka (raw-filings)...")
    raw_filings = pw.io.kafka.read(
        rdkafka_settings,
        topic="raw-filings",
        format="json",
        schema=RawFilingSchema,
        autocommit_duration_ms=5000
    )
    
    # Process filings with DoclingParser
    logger.info("[2/4] Setting up processing pipeline with DoclingParser...")
    
    # 1. Define UDF with simple list[str] return type
    @pw.udf
    def process_filing_udf(filing_id, stock, pdf_path, timestamp, subject, categories, source_pdf) -> list[str]:
        return process_filing(filing_id, stock, pdf_path, timestamp, subject, 
                            categories, source_pdf, docling_parser, config, extraction_llm)

    # 2. Apply UDF
    processed = raw_filings.select(
        result=process_filing_udf(
            pw.this.filing_id,
            pw.this.stock,
            pw.this.pdf_path,
            pw.this.timestamp,
            pw.this.subject,
            pw.this.categories,
            pw.this.source_pdf
        )
    )
    
    # 3. Expand Result using Indexing (Matches the list order above)
    processed_expanded = processed.filter(pw.this.result.is_not_none()).select(
        filing_id=pw.this.result[0],
        stock=pw.this.result[1],
        date=pw.this.result[2],
        filing_type=pw.this.result[3],
        timestamp_iso=pw.this.result[4],
        categories=pw.this.result[5],
        source_pdf=pw.this.result[6],
        search_text=pw.this.result[7],
        full_data=pw.this.result[8]
    )
    
    # Output 1: Kafka (extracted-filings)
    logger.info("[3/4] Setting up Kafka output (extracted-filings)...")
    pw.io.kafka.write(
        processed_expanded,
        rdkafka_settings,
        "extracted-filings",  # topic_name as positional argument
        format="json"
    )
    
    # Output 2: JSONL files (per-stock persistence)
    logger.info("[4/4] Setting up JSONL output (per-stock files)...")
    
    # Write separate JSONL file for each stock (maintains existing file structure)
    for stock in config.stocks:
        stock_filings = processed_expanded.filter(pw.this.stock == stock)
        stock_file = str(JSONL_DIR / f"{stock}.jsonl")
        pw.io.jsonlines.write(stock_filings, stock_file)
        logger.info(f"  • {stock}.jsonl")
    
    logger.info(f"  ✓ {len(config.stocks)} stock-specific JSONL files configured")
    
    logger.info("")
    logger.info("="*70)
    logger.info("✓ Processor Ready - Advanced Financial Document Processing Active")
    logger.info("="*70)
    logger.info("")
    logger.info("Features:")
    logger.info("  • DoclingParser: Structure-aware parsing")
    logger.info("  • Tables: Extracted with Docling engine")
    logger.info("  • Charts: Described with vision LLM")
    logger.info("  • Extraction: Config-driven GPT queries")
    logger.info("  • Output: Kafka + per-stock JSONL files")
    logger.info("")
    logger.info("Consuming: raw-filings topic")
    logger.info(f"Producing: extracted-filings topic + {len(config.stocks)} JSONL files")
    logger.info("")
    
    # Run streaming
    pw.run()


if __name__ == "__main__":
    main()