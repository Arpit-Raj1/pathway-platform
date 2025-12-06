#!/usr/bin/env python3
"""
Backfill Reprocessor - Apply Gold Pipeline Processing to Backfilled Data

This script reads backfilled data from local directory and applies the full gold pipeline
processing that was skipped during fast backfill:
- Text cleaning (clean_text from clean.py)
- Key content extraction (transformer-based QA - deepset/roberta-base-squad2)
- Company tagging (CompanyTagger using extracted content)
- Metadata enrichment (company tickers, sectors, markets)

Output matches gold_pipeline format (before vector embedding and storage).
The reprocessed data is written to a local output directory.

Usage:
    # Reprocess all data in the 12 folder
    python reprocess_backfill.py
    
    # Process specific month subdirectories
    python reprocess_backfill.py --months 01 02 03
"""

import os
import sys
import argparse
import logging
import json
from pathlib import Path
from typing import List, Dict, Optional
from concurrent.futures import ThreadPoolExecutor, as_completed
import time
from glob import glob

# Add parent directory to path for imports
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from company_tagger import CompanyTagger
from content_extractor import extract_key_content, batch_extract_content
from clean import clean_text

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s - %(name)s - %(levelname)s - %(message)s"
)
logger = logging.getLogger(__name__)


# ============================================
# CONFIGURATION
# ============================================

# Local directory settings
INPUT_DIR = os.environ.get('INPUT_DIR', '11')  # Local folder with data
OUTPUT_DIR = os.environ.get('OUTPUT_DIR', 'out/11')  # Output folder

# Company tagger settings
COMPANIES_FILE = os.environ.get('COMPANIES_FILE', './companies_data.json')
COMPANY_TAGGER_MODEL = os.environ.get('COMPANY_TAGGER_MODEL', 'sentence-transformers/all-MiniLM-L6-v2')
COMPANY_TAGGER_THRESHOLD = float(os.environ.get('COMPANY_TAGGER_THRESHOLD', '0.5'))

# Content extraction settings
CONTENT_EXTRACTOR_MODEL = os.environ.get('CONTENT_EXTRACTOR_MODEL', 'deepset/roberta-base-squad2')
CONTENT_EXTRACTOR_MAX_LENGTH = int(os.environ.get('CONTENT_EXTRACTOR_MAX_LENGTH', '1500'))
CONTENT_EXTRACTOR_BATCH_SIZE = int(os.environ.get('CONTENT_EXTRACTOR_BATCH_SIZE', '128'))
BATCH_SIZE = int(os.environ.get('REPROCESS_BATCH_SIZE', '2000'))

# Processing settings
MAX_WORKERS = int(os.environ.get('REPROCESS_MAX_WORKERS', '10'))  # File-level parallelism
DOC_WORKERS = int(os.environ.get('REPROCESS_DOC_WORKERS', '8'))  # Document-level parallelism


# ============================================
# LOCAL FILE CLIENT
# ============================================

class LocalFileClient:
    """Local file client for reading/writing backfill data."""
    
    def __init__(self, input_dir: str, output_dir: str):
        self.input_dir = Path(input_dir)
        self.output_dir = Path(output_dir)
        # Create output directory if it doesn't exist
        self.output_dir.mkdir(parents=True, exist_ok=True)
    
    def list_backfill_files(self, months: Optional[List[str]] = None) -> List[str]:
        """List backfill JSONL files from local directory."""
        files = []
        
        # If specific months specified, only look in those
        if months:
            search_dirs = [self.input_dir / month for month in months if (self.input_dir / month).exists()]
        else:
            # Get all subdirectories (month folders like 01, 02, etc.)
            search_dirs = [d for d in self.input_dir.iterdir() if d.is_dir()]
        
        for month_dir in search_dirs:
            # Find all .jsonl files in the month directory
            jsonl_files = sorted(month_dir.glob('*.jsonl'))
            files.extend([str(f.relative_to(self.input_dir)) for f in jsonl_files])
        
        logger.info(f"Found {len(files)} JSONL files to process")
        return sorted(files)
    
    def read_jsonl(self, file_path: str) -> List[Dict]:
        """Read JSONL file from local directory."""
        full_path = self.input_dir / file_path
        documents = []
        
        with open(full_path, 'r', encoding='utf-8') as f:
            for line in f:
                line = line.strip()
                if line:
                    documents.append(json.loads(line))
        
        return documents
    
    def write_jsonl(self, file_path: str, documents: List[Dict]) -> str:
        """Write documents as JSONL to local output directory."""
        # Preserve directory structure in output
        output_path = self.output_dir / file_path
        output_path.parent.mkdir(parents=True, exist_ok=True)
        
        with open(output_path, 'w', encoding='utf-8') as f:
            for doc in documents:
                f.write(json.dumps(doc) + '\n')
        
        return str(output_path)


# ============================================
# GOLD PIPELINE PROCESSING
# ============================================
class GoldProcessor:
    """Applies gold pipeline processing to backfilled documents."""
    
    def __init__(
        self,
        companies_file: str,
        tagger_model: str,
        tagger_threshold: float,
        batch_size: int = 32,
        content_batch_size: int = 32,
        doc_workers: int = 8,
    ):
        logger.info(f"Initializing GoldProcessor...")
        logger.info(f"  Companies file: {companies_file}")
        logger.info(f"  Tagger model: {tagger_model}")
        logger.info(f"  Tagger threshold: {tagger_threshold}")
        logger.info(f"  Batch size: {batch_size}")
        logger.info(f"  Content extraction batch size: {content_batch_size}")
        logger.info(f"  Document workers: {doc_workers}")
        
        self.batch_size = batch_size
        self.content_batch_size = content_batch_size
        self.doc_workers = doc_workers
        
        # Verify companies file exists
        if not os.path.exists(companies_file):
            raise FileNotFoundError(f"Companies file not found: {companies_file}")
        
        # Initialize company tagger (this downloads embedding model on first run - can take a few minutes)
        logger.info(f"⏳ Loading CompanyTagger (first run downloads ~100MB model, please wait)...")
        self.company_tagger = CompanyTagger(
            companies_file=companies_file,
            embedding_model=tagger_model,
        )
        logger.info("✓ Company tagger initialized successfully")
    
    def _build_empty_company_tags(self) -> dict:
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
    
    def process_single_document(self, doc: Dict) -> Dict:
        """
        Process a single document with gold pipeline transformations.
        
        Applies:
        - Text cleaning (clean_text)
        - Company tagging
        - Updates metadata with company tags
        """
        new_doc = doc.copy()
        
        # Extract fields directly from the document (not nested in metadata)
        title = new_doc.get('article_title', '')
        content = new_doc.get('article_context', '')  # article_context in the data
        
        # Apply text cleaning to content
        if content:
            content = clean_text(content)
            new_doc['article_context'] = content  # Update with cleaned content
        
        # Tag companies if there's content
        if title or content:
            country = new_doc.get('country_code', '')
            category = new_doc.get('event_category', '')
            
            company_tags = self.company_tagger.tag_article(
                title,
                content,
                include_sector_related=True,
                include_fuzzy=True,
                article_country=country,
                event_category=category,
            )
        else:
            company_tags = self._build_empty_company_tags()
        
        # Add company tags directly to document (not nested in metadata)
        new_doc['company_tags'] = company_tags
        new_doc['has_company_mention'] = company_tags.get('has_company_mention', False)
        new_doc['company_tickers'] = company_tags.get('company_tickers', [])
        new_doc['company_names'] = company_tags.get('company_names', [])
        new_doc['sectors'] = company_tags.get('sectors', [])
        new_doc['markets'] = company_tags.get('markets', [])
        
        # Mark as reprocessed
        new_doc['reprocessed'] = True
        
        return new_doc
    
    def process_batch(self, documents: List[Dict]) -> List[Dict]:
        """
        Process a batch of documents using batch company tagging to avoid
        per-document embedding calls (major speedup vs. per-doc tagging).
        Includes content extraction to match gold_pipeline output.
        """
        if not documents:
            return []

        # Step 1: Clean content (cheap compared to tagging)
        cleaned_contents = []
        titles = []
        countries = []
        categories = []
        for doc in documents:
            content = doc.get('article_context', '')
            content = clean_text(content) if content else content
            cleaned_contents.append(content)
            titles.append(doc.get('article_title', ''))
            countries.append(doc.get('country_code', ''))
            categories.append(doc.get('event_category', ''))

        # Step 2: Extract key content using transformer-based QA model (matches gold_pipeline)
        extracted_contents = []
        for i in range(0, len(cleaned_contents), self.content_batch_size):
            batch_titles = titles[i:i + self.content_batch_size]
            batch_contents = cleaned_contents[i:i + self.content_batch_size]
            
            # Use batch_extract_content for efficiency
            batch_extracted = batch_extract_content(
                batch_titles,
                batch_contents,
            )
            extracted_contents.extend(batch_extracted)

        # Step 3: Batch tag using extracted content (matches gold_pipeline tagging input)
        tag_results = self.company_tagger.tag_articles_batch(
            list(zip(titles, extracted_contents)),  # Use extracted_contents, not cleaned_contents
            include_sector_related=True,
            include_fuzzy=True,
            article_countries=countries,
            event_categories=categories,
        )

        # Step 4: Build output documents with all gold_pipeline fields
        processed_docs: List[Dict] = []
        for doc, cleaned_content, extracted_content, tags in zip(
            documents, cleaned_contents, extracted_contents, tag_results
        ):
            new_doc = doc.copy()
            # Keep both raw cleaned content and extracted content (gold_pipeline keeps both)
            new_doc['article_context'] = cleaned_content
            new_doc['extracted_content'] = extracted_content  # Gold pipeline field
            new_doc['company_tags'] = tags
            new_doc['has_company_mention'] = tags.get('has_company_mention', False)
            new_doc['company_tickers'] = tags.get('company_tickers', [])
            new_doc['company_names'] = tags.get('company_names', [])
            new_doc['sectors'] = tags.get('sectors', [])
            new_doc['markets'] = tags.get('markets', [])
            new_doc['reprocessed'] = True
            processed_docs.append(new_doc)

        return processed_docs


# ============================================
# REPROCESSOR ORCHESTRATOR
# ============================================

class ReprocessorOrchestrator:
    """Orchestrates the reprocessing of backfilled data."""
    
    def __init__(
        self,
        input_dir: str,
        output_dir: str,
        companies_file: str,
        tagger_model: str,
        tagger_threshold: float,
        batch_size: int = 32,
        max_workers: int = 4,
        doc_workers: int = 8,
    ):
        self.file_client = LocalFileClient(input_dir, output_dir)
        self.batch_size = batch_size
        self.max_workers = max_workers
        
        self.processor = GoldProcessor(
            companies_file=companies_file,
            tagger_model=tagger_model,
            tagger_threshold=tagger_threshold,
            batch_size=batch_size,
            content_batch_size=CONTENT_EXTRACTOR_BATCH_SIZE,
            doc_workers=doc_workers,
        )
        
        self.stats = {
            "files_processed": 0,
            "documents_processed": 0,
            "documents_with_companies": 0,
            "files_written": 0,
            "errors": 0,
        }
    
    def process_file(self, file_path: str) -> Dict:
        """Process a single backfill file."""
        filename = file_path.split('/')[-1]
        
        try:
            # Read documents
            documents = self.file_client.read_jsonl(file_path)
            logger.info(f"📥 Read {len(documents)} documents from {filename}")
            
            # Process in batches (batch tagging avoids per-doc embedding calls)
            processed_docs = []
            for i in range(0, len(documents), self.batch_size):
                batch = documents[i:i + self.batch_size]
                processed_batch = self.processor.process_batch(batch)
                processed_docs.extend(processed_batch)
            
            # Count documents with company mentions
            docs_with_companies = sum(
                1 for doc in processed_docs
                if doc.get('has_company_mention', False)
            )
            
            # Write reprocessed data
            if processed_docs:
                output_path = self.file_client.write_jsonl(file_path, processed_docs)
                logger.info(f"💾 Wrote {len(processed_docs)} reprocessed docs → {output_path}")
            
            return {
                "file": filename,
                "documents": len(processed_docs),
                "with_companies": docs_with_companies,
                "success": True,
            }
            
        except Exception as e:
            logger.error(f"❌ Error processing {filename}: {e}")
            return {
                "file": filename,
                "documents": 0,
                "with_companies": 0,
                "success": False,
                "error": str(e),
            }
    
    def run(self, months: Optional[List[str]] = None) -> Dict:
        """Run the reprocessor for specified months."""
        logger.info(f"🚀 Starting reprocessor")
        logger.info(f"📋 Configuration:")
        logger.info(f"   ├─ Input directory: {self.file_client.input_dir}")
        logger.info(f"   ├─ Output directory: {self.file_client.output_dir}")
        logger.info(f"   ├─ Batch size: {self.batch_size}")
        logger.info(f"   ├─ File workers: {self.max_workers}")
        logger.info(f"   └─ Doc workers: {self.processor.doc_workers}")
        
        start_time = time.time()
        
        # List backfill files
        logger.info("📂 Listing backfill files...")
        files = self.file_client.list_backfill_files(months=months)
        
        if not files:
            logger.warning("No files found to process")
            return self.stats
        
        logger.info(f"Found {len(files)} backfill files to reprocess")
        
        # Process files
        with ThreadPoolExecutor(max_workers=self.max_workers) as executor:
            futures = {executor.submit(self.process_file, f): f for f in files}
            
            for i, future in enumerate(as_completed(futures)):
                result = future.result()
                
                if result['success']:
                    self.stats['files_processed'] += 1
                    self.stats['documents_processed'] += result['documents']
                    self.stats['documents_with_companies'] += result['with_companies']
                    self.stats['files_written'] += 1
                else:
                    self.stats['errors'] += 1
                
                # Progress logging
                if (i + 1) % 10 == 0:
                    logger.info(f"📊 Progress: {i + 1}/{len(files)} files ({(i+1)*100/len(files):.1f}%)")
        
        elapsed = time.time() - start_time
        logger.info(f"")
        logger.info(f"{'='*60}")
        logger.info(f"🎉 REPROCESSING COMPLETED in {elapsed/60:.2f} minutes")
        logger.info(f"{'='*60}")
        logger.info(f"📈 Final Statistics:")
        logger.info(f"   ├─ Files processed: {self.stats['files_processed']:,}")
        logger.info(f"   ├─ Documents processed: {self.stats['documents_processed']:,}")
        logger.info(f"   ├─ Documents with company mentions: {self.stats['documents_with_companies']:,}")
        logger.info(f"   ├─ Files written: {self.stats['files_written']:,}")
        logger.info(f"   └─ Errors: {self.stats['errors']}")
        
        return self.stats


# ============================================
# CLI ENTRY POINT
# ============================================

def main():
    parser = argparse.ArgumentParser(description="Reprocess backfilled data with gold pipeline")
    parser.add_argument(
        "--months",
        type=str,
        nargs='+',
        help="Specific month folders to process (e.g., 01 02 03)",
        default=None
    )
    parser.add_argument(
        "--input-dir",
        type=str,
        help="Input directory with backfilled data",
        default=INPUT_DIR
    )
    parser.add_argument(
        "--output-dir",
        type=str,
        help="Output directory for reprocessed data",
        default=OUTPUT_DIR
    )
    parser.add_argument(
        "--batch-size",
        type=int,
        help="Batch size for processing",
        default=BATCH_SIZE
    )
    
    args = parser.parse_args()
    
    # Find companies file
    companies_file = COMPANIES_FILE
    if not os.path.exists(companies_file):
        # Try relative to parent directory
        parent_companies = os.path.join(os.path.dirname(os.path.dirname(__file__)), 'companies_data.json')
        if os.path.exists(parent_companies):
            companies_file = parent_companies
        else:
            logger.error(f"Companies file not found: {companies_file}")
            sys.exit(1)
    
    logger.info(f"Using companies file: {companies_file}")
    logger.info(f"Content extractor model: {CONTENT_EXTRACTOR_MODEL}")
    logger.info(f"Content extraction batch size: {CONTENT_EXTRACTOR_BATCH_SIZE}")
    
    # Run reprocessor
    orchestrator = ReprocessorOrchestrator(
        input_dir=args.input_dir,
        output_dir=args.output_dir,
        companies_file=companies_file,
        tagger_model=COMPANY_TAGGER_MODEL,
        tagger_threshold=COMPANY_TAGGER_THRESHOLD,
        batch_size=args.batch_size,
        max_workers=MAX_WORKERS,
        doc_workers=DOC_WORKERS,
    )
    
    stats = orchestrator.run(months=args.months)
    
    print("\n" + "=" * 60)
    print("REPROCESSING COMPLETE")
    print("=" * 60)
    print(json.dumps(stats, indent=2))


if __name__ == "__main__":
    main()
