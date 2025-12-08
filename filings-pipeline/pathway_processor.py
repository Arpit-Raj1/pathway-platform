#!/usr/bin/env python3
"""
Pathway Processor - Kafka Consumer with DoclingParser
======================================================
Consumes from raw-filings Kafka topic, parses PDFs with DoclingParser,
extracts structured data with GPT, outputs to extracted-filings topic + JSONL.

Uses proven static Pathway pattern for DoclingParser (like pathway_chunker.py).
"""

import os
import sys
import gc
import csv
import json
import yaml
import signal
import logging
import tempfile
from pathlib import Path
from datetime import datetime
from typing import Dict, List, Optional, Tuple
from dataclasses import dataclass

from confluent_kafka import Consumer, Producer, KafkaError

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s - %(levelname)s - %(message)s"
)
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

# Graceful shutdown
SHUTDOWN = False

def signal_handler(sig, frame):
    global SHUTDOWN
    logger.info("Shutdown signal received...")
    SHUTDOWN = True

signal.signal(signal.SIGINT, signal_handler)
signal.signal(signal.SIGTERM, signal_handler)


# ============================================================================
# CONFIG
# ============================================================================

@dataclass
class Config:
    stocks: List[str]
    extraction_queries: Dict
    openai_model: str
    vision_model: str
    
    @classmethod
    def from_yaml(cls, path: str) -> "Config":
        with open(path) as f:
            cfg = yaml.safe_load(f)
        return cls(
            stocks=cfg['data']['stocks'],
            extraction_queries=cfg['filings'].get('extraction_queries', {}),
            openai_model=cfg['openai'].get('model', 'gpt-4o-mini'),
            vision_model=cfg['openai'].get('vision_model', 'gpt-4o-mini')
        )


# ============================================================================
# DOCLING PARSER (Static Pathway - Proven Pattern)
# ============================================================================

def parse_pdf_with_docling(pdf_path: str, cache_dir: Path) -> List[Tuple[str, dict]]:
    """
    Parse a single PDF using DoclingParser with static Pathway run.
    This is the proven pattern from pathway_chunker.py.
    
    Returns: List of (text, metadata) tuples
    """
    import pathway as pw
    from pathway.xpacks.llm.parsers import DoclingParser
    
    pw.set_license_key(PATHWAY_LICENSE_KEY)
    
    # Check if PDF exists and is readable
    if not os.path.exists(pdf_path):
        logger.error(f"[DOCLING] PDF not found: {pdf_path}")
        return []
    
    file_size = os.path.getsize(pdf_path)
    if file_size == 0:
        logger.error(f"[DOCLING] PDF is empty: {pdf_path}")
        return []
    
    logger.info(f"[DOCLING] Parsing: {pdf_path} ({file_size} bytes)")
    
    # Create parser
    parser = DoclingParser(
        table_parsing_strategy="docling",
        chunk=True,
        pdf_pipeline_options={
            "do_ocr": True,
        }
    )
    
    # Create temp manifest CSV (pathway pattern)
    pid = os.getpid()
    manifest_path = cache_dir / f"manifest_{pid}.csv"
    temp_out = cache_dir / f"temp_parsed_{pid}.jsonl"
    
    try:
        # Write manifest
        with open(manifest_path, 'w', newline='') as f:
            writer = csv.writer(f)
            writer.writerow(['path'])
            writer.writerow([pdf_path])
        
        # Pathway schema and UDFs
        class Schema(pw.Schema):
            path: str
        
        @pw.udf
        def read_pdf(path: str) -> bytes:
            try:
                with open(path, 'rb') as f:
                    return f.read()
            except Exception as e:
                logger.error(f"[DOCLING] Failed to read PDF: {e}")
                return b""
        
        # Build and run static pipeline
        files = pw.io.csv.read(str(manifest_path), schema=Schema, mode="static")
        with_data = files.select(
            data=read_pdf(pw.this.path),
            path=pw.this.path
        ).filter(pw.this.data != b"")
        
        parsed = with_data.select(
            elements=parser(pw.this.data),
            path=pw.this.path
        )
        
        flattened = parsed.flatten(pw.this.elements).select(
            text=pw.this.elements[0],
            metadata=pw.this.elements[1],
            path=pw.this.path
        )
        
        pw.io.jsonlines.write(flattened, str(temp_out))
        pw.run()
        
        # Read results
        chunks = []
        if temp_out.exists():
            with open(temp_out, 'r') as f:
                for line in f:
                    try:
                        row = json.loads(line)
                        text = row.get('text', '')
                        metadata = row.get('metadata', {})
                        
                        # Handle metadata format
                        if hasattr(metadata, '__dict__'):
                            metadata = dict(metadata)
                        elif not isinstance(metadata, dict):
                            try:
                                metadata = json.loads(str(metadata)) if metadata else {}
                            except:
                                metadata = {}
                        
                        if text and len(text.strip()) > 30:
                            chunks.append((text, metadata))
                    except Exception as e:
                        logger.debug(f"[DOCLING] Skipping malformed line: {e}")
        
        logger.info(f"[DOCLING] ✓ Extracted {len(chunks)} chunks from {pdf_path}")
        return chunks
        
    except Exception as e:
        logger.error(f"[DOCLING] ✗ Failed to parse {pdf_path}: {e}")
        return []
        
    finally:
        # Cleanup temp files
        manifest_path.unlink(missing_ok=True)
        temp_out.unlink(missing_ok=True)
        gc.collect()


# ============================================================================
# GPT EXTRACTION
# ============================================================================

def create_extraction_llm(model: str):
    """Create OpenAI LLM for extraction."""
    from pathway.xpacks.llm import llms
    from pathway.udfs import ExponentialBackoffRetryStrategy, DefaultCache
    
    return llms.OpenAIChat(
        model=model,
        api_key=OPENAI_API_KEY,
        retry_strategy=ExponentialBackoffRetryStrategy(max_retries=5),
        cache_strategy=DefaultCache()
    )


def extract_structured_data(
    parsed_chunks: List[Tuple[str, dict]], 
    categories: List[str], 
    extraction_queries: Dict,
    llm
) -> Dict:
    """
    Extract structured data from DoclingParser chunks using GPT.
    """
    if not parsed_chunks or not categories:
        return {}
    
    # Combine all chunks into context
    context_parts = []
    for text, metadata in parsed_chunks:
        page_num = metadata.get('page_num', metadata.get('page_number', 'unknown'))
        context_parts.append(f"[Page {page_num}]\n{text}\n")
    
    full_context = "\n".join(context_parts)
    
    # Extract data for each category
    extracted = {}
    for category in categories:
        if category not in extraction_queries:
            logger.warning(f"[GPT] No extraction query for category: {category}")
            continue
        
        query_config = extraction_queries[category]
        system_prompt = query_config.get('system', '')
        user_prompt = query_config.get('prompt', '')
        
        if not system_prompt or not user_prompt:
            logger.warning(f"[GPT] Empty prompts for category: {category}")
            continue
        
        # Build prompt with context (truncate to 20k chars)
        full_prompt = f"{system_prompt}\n\n{user_prompt}\n\nDocument Context:\n{full_context[:20000]}"
        
        logger.info(f"[GPT] Extracting {category}... (context: {len(full_context)} chars)")
        
        try:
            response = llm(prompt=full_prompt, temperature=0.1, max_tokens=2000)
            
            # Parse JSON response
            try:
                data = json.loads(response)
                extracted[category] = data
                logger.info(f"[GPT] ✓ {category}: Successfully parsed JSON response")
            except json.JSONDecodeError:
                import re
                json_match = re.search(r'\{.*\}', response, re.DOTALL)
                if json_match:
                    try:
                        data = json.loads(json_match.group(0))
                        extracted[category] = data
                        logger.info(f"[GPT] ✓ {category}: Extracted JSON from response")
                    except:
                        extracted[category] = {"raw": response}
                        logger.warning(f"[GPT] ⚠ {category}: Could not parse JSON")
                else:
                    extracted[category] = {"raw": response}
                    logger.warning(f"[GPT] ⚠ {category}: No JSON found")
                    
        except Exception as e:
            logger.error(f"[GPT] ✗ {category}: Extraction failed - {e}")
            extracted[category] = {"error": str(e)}
    
    logger.info(f"[GPT] Extraction complete: {len(extracted)} categories processed")
    return extracted


# ============================================================================
# HELPER FUNCTIONS
# ============================================================================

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


def create_search_text(
    full_data: Dict, 
    stock: str, 
    filing_type: str, 
    date: str, 
    parsed_chunks: List[Tuple[str, dict]]
) -> str:
    """Create comprehensive search text from extracted data + parsed chunks."""
    parts = [
        f"Stock: {stock}",
        f"Filing Type: {filing_type}",
        f"Date: {date}",
        "",
        "=== EXTRACTED DATA ===",
    ]
    
    for category, data in full_data.items():
        parts.append(f"\n{category.upper()}:")
        parts.append(json.dumps(data, indent=2))
    
    parts.append("\n=== FULL DOCUMENT ===")
    for text, _ in parsed_chunks[:10]:
        parts.append(text)
    
    return "\n".join(parts)


# ============================================================================
# KAFKA CONSUMER/PRODUCER
# ============================================================================

class KafkaProcessor:
    def __init__(self, broker: str, config: Config):
        self.config = config
        
        # Consumer for raw-filings
        self.consumer = Consumer({
            'bootstrap.servers': broker,
            'group.id': 'pathway-processor',
            'auto.offset.reset': 'earliest',
            'enable.auto.commit': True,
            'auto.commit.interval.ms': 5000,
        })
        self.consumer.subscribe(['raw-filings'])
        
        # Producer for extracted-filings
        self.producer = Producer({
            'bootstrap.servers': broker,
            'compression.type': 'snappy',
            'acks': 'all',
        })
        
        # Initialize LLM for extraction
        self.extraction_llm = create_extraction_llm(config.openai_model)
        
        logger.info(f"✓ Kafka connected to {broker}")
        logger.info(f"  Consuming: raw-filings")
        logger.info(f"  Producing: extracted-filings")
    
    def process_filing(self, filing: Dict) -> Optional[Dict]:
        """Process a single filing: parse PDF, extract data, format output."""
        filing_id = filing.get('filing_id', 'unknown')
        stock = filing.get('stock', 'unknown')
        pdf_path = filing.get('pdf_path', '')
        timestamp = filing.get('timestamp', '')
        subject = filing.get('subject', '')
        categories_str = filing.get('categories', '[]')
        source_pdf = filing.get('source_pdf', '')
        
        logger.info(f"[PROCESS] Starting: {filing_id} - {stock} - {source_pdf}")
        
        # Parse categories
        try:
            categories = json.loads(categories_str)
        except:
            categories = []
        
        # Step 1: Parse PDF with DoclingParser
        parsed_chunks = parse_pdf_with_docling(pdf_path, CACHE_DIR)
        
        if not parsed_chunks:
            logger.warning(f"[PROCESS] No chunks extracted for {filing_id}")
            return None
        
        logger.info(f"[PROCESS] Got {len(parsed_chunks)} chunks")
        
        # Step 2: Extract structured data with GPT
        full_data = {}
        if categories and self.config.extraction_queries:
            try:
                full_data = extract_structured_data(
                    parsed_chunks,
                    categories,
                    self.config.extraction_queries,
                    self.extraction_llm
                )
            except Exception as e:
                logger.error(f"[PROCESS] GPT extraction failed: {e}")
                # Continue without GPT extraction - still have chunks
        
        # Step 3: Create output record
        filing_type = subject if subject else (categories[0] if categories else "Unknown")
        date = normalize_date(timestamp)
        search_text = create_search_text(full_data, stock, filing_type, date, parsed_chunks)
        
        result = {
            'filing_id': filing_id,
            'stock': stock,
            'date': date,
            'filing_type': filing_type,
            'timestamp_iso': to_iso_timestamp(timestamp),
            'categories': json.dumps(categories),
            'source_pdf': source_pdf,
            'search_text': search_text,
            'full_data': json.dumps(full_data),
            'chunk_count': len(parsed_chunks),
            'processed_at': datetime.now().isoformat()
        }
        
        # Step 4: Optionally delete source PDF
        try:
            if os.path.exists(pdf_path):
                os.unlink(pdf_path)
                logger.debug(f"[PROCESS] Deleted PDF: {pdf_path}")
        except Exception as e:
            logger.warning(f"[PROCESS] Failed to delete PDF: {e}")
        
        logger.info(f"[PROCESS] ✓ Success: {filing_id}")
        return result
    
    def write_to_jsonl(self, result: Dict):
        """Write result to stock-specific JSONL file."""
        stock = result.get('stock', 'unknown')
        jsonl_path = JSONL_DIR / f"{stock}.jsonl"
        
        with open(jsonl_path, 'a') as f:
            f.write(json.dumps(result) + '\n')
        
        logger.debug(f"[JSONL] Written to {jsonl_path}")
    
    def produce_to_kafka(self, result: Dict):
        """Produce result to extracted-filings topic."""
        key = result['filing_id'].encode('utf-8')
        value = json.dumps(result).encode('utf-8')
        
        self.producer.produce(
            'extracted-filings',
            key=key,
            value=value,
            callback=self._delivery_callback
        )
        self.producer.poll(0)
    
    def _delivery_callback(self, err, msg):
        if err:
            logger.error(f"[KAFKA] Delivery failed: {err}")
        else:
            logger.debug(f"[KAFKA] Delivered to {msg.topic()} [{msg.partition()}]")
    
    def run(self):
        """Main processing loop."""
        logger.info("")
        logger.info("=" * 70)
        logger.info("✓ Processor Running - Waiting for messages...")
        logger.info("=" * 70)
        logger.info("")
        
        processed_count = 0
        failed_count = 0
        
        try:
            while not SHUTDOWN:
                # Poll for message
                msg = self.consumer.poll(timeout=1.0)
                
                if msg is None:
                    continue
                
                if msg.error():
                    if msg.error().code() == KafkaError._PARTITION_EOF:
                        logger.debug(f"Reached end of partition {msg.partition()}")
                    else:
                        logger.error(f"Kafka error: {msg.error()}")
                    continue
                
                # Parse message
                try:
                    filing = json.loads(msg.value().decode('utf-8'))
                    logger.info(f"[KAFKA] Received: {filing.get('filing_id')} - {filing.get('stock')}")
                except Exception as e:
                    logger.error(f"[KAFKA] Failed to parse message: {e}")
                    continue
                
                # Process filing
                try:
                    result = self.process_filing(filing)
                    
                    if result:
                        # Write to Kafka and JSONL
                        self.produce_to_kafka(result)
                        self.write_to_jsonl(result)
                        processed_count += 1
                        logger.info(f"[OUTPUT] ✓ Written: {result['filing_id']} ({processed_count} total)")
                    else:
                        failed_count += 1
                        logger.warning(f"[OUTPUT] ✗ Failed: {filing.get('filing_id')} ({failed_count} failures)")
                        
                except Exception as e:
                    failed_count += 1
                    logger.error(f"[PROCESS] Exception: {e}")
                
                # Periodic flush
                if processed_count % 10 == 0:
                    self.producer.flush()
                    gc.collect()
                    
        except KeyboardInterrupt:
            logger.info("Interrupted by user")
            
        finally:
            logger.info("")
            logger.info("=" * 70)
            logger.info("Shutting down...")
            logger.info(f"  Processed: {processed_count}")
            logger.info(f"  Failed: {failed_count}")
            logger.info("=" * 70)
            
            self.producer.flush()
            self.consumer.close()


# ============================================================================
# MAIN
# ============================================================================

def main():
    import argparse
    
    parser = argparse.ArgumentParser(description="Pathway Processor - Kafka to DoclingParser to GPT")
    parser.add_argument('--config', default='config.yaml', help='Path to config.yaml')
    args = parser.parse_args()
    
    # Check OpenAI key
    if not OPENAI_API_KEY:
        logger.error("ERROR: OPENAI_API_KEY not set!")
        sys.exit(1)
    
    # Load config
    config = Config.from_yaml(args.config)
    
    logger.info("=" * 70)
    logger.info("Pathway Processor Starting")
    logger.info("=" * 70)
    logger.info(f"Kafka Broker: {KAFKA_BROKER}")
    logger.info(f"Cache Dir: {CACHE_DIR}")
    logger.info(f"JSONL Dir: {JSONL_DIR}")
    logger.info(f"Extraction Model: {config.openai_model}")
    logger.info(f"Stocks: {len(config.stocks)}")
    logger.info("=" * 70)
    
    # Create and run processor
    processor = KafkaProcessor(KAFKA_BROKER, config)
    processor.run()


if __name__ == "__main__":
    main()