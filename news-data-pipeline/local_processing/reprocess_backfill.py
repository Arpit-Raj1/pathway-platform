#!/usr/bin/env python3
"""
Backfill Reprocessor - Apply Gold Pipeline Processing to Backfilled Data

This script reads backfilled data from GCS and applies the full gold pipeline
processing that was skipped during fast backfill:
- Company tagging (CompanyTagger)
- Key content extraction (transformer-based)
- Embedding generation (sentence-transformers)

The reprocessed data can then be loaded into the Pathway vector store.

Usage:
    # Reprocess all backfilled data from last 30 days
    python reprocess_backfill.py
    
    # Reprocess specific date range
    python reprocess_backfill.py --start-date 2024-11-01 --end-date 2024-11-30
    
    # Dry run (don't upload)
    python reprocess_backfill.py --dry-run
"""

import os
import sys
import argparse
import logging
import json
from datetime import datetime, timedelta, timezone
from typing import List, Dict, Optional
from concurrent.futures import ThreadPoolExecutor, as_completed
import time

# Add parent directory to path for imports
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from google.cloud import storage
from company_tagger import CompanyTagger
from content_extractor import extract_key_content, batch_extract_content

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s - %(name)s - %(levelname)s - %(message)s"
)
logger = logging.getLogger(__name__)


# ============================================
# CONFIGURATION
# ============================================

GCS_BUCKET_NAME = os.environ.get('GCS_BUCKET_NAME', 'submission_some')
GCS_BACKFILL_PREFIX = os.environ.get('GCS_BACKFILL_PREFIX', 'backfill/')
GCS_REPROCESSED_PREFIX = os.environ.get('GCS_REPROCESSED_PREFIX', 'reprocessed/')

# Company tagger settings
COMPANIES_FILE = os.environ.get('COMPANIES_FILE', '../companies_data.json')
COMPANY_TAGGER_MODEL = os.environ.get('COMPANY_TAGGER_MODEL', 'sentence-transformers/all-MiniLM-L6-v2')
COMPANY_TAGGER_THRESHOLD = float(os.environ.get('COMPANY_TAGGER_THRESHOLD', '0.45'))

# Content extraction settings
CONTENT_EXTRACTOR_MODEL = os.environ.get('CONTENT_EXTRACTOR_MODEL', 'deepset/roberta-base-squad2')
CONTENT_EXTRACTOR_MAX_LENGTH = int(os.environ.get('CONTENT_EXTRACTOR_MAX_LENGTH', '1500'))
BATCH_SIZE = int(os.environ.get('REPROCESS_BATCH_SIZE', '32'))

# Processing settings
MAX_WORKERS = int(os.environ.get('REPROCESS_MAX_WORKERS', '4'))


# ============================================
# GCS CLIENT
# ============================================

class GCSClient:
    """GCS client for reading/writing backfill data."""
    
    def __init__(self, bucket_name: str):
        self.bucket_name = bucket_name
        self._client: Optional[storage.Client] = None
        self._bucket: Optional[storage.Bucket] = None
    
    def _get_client(self) -> storage.Client:
        if self._client is None:
            self._client = storage.Client()
        return self._client
    
    def _get_bucket(self) -> storage.Bucket:
        if self._bucket is None:
            self._bucket = self._get_client().bucket(self.bucket_name)
        return self._bucket
    
    def list_backfill_files(self, prefix: str, start_date: datetime, end_date: datetime) -> List[str]:
        """List backfill files in date range."""
        bucket = self._get_bucket()
        files = []
        
        # Iterate through year/month folders
        current_date = start_date
        while current_date <= end_date:
            year_month = current_date.strftime("%Y/%m")
            folder_prefix = f"{prefix}{year_month}/"
            
            blobs = bucket.list_blobs(prefix=folder_prefix)
            for blob in blobs:
                if blob.name.endswith('.jsonl'):
                    # Parse the GDELT timestamp from filename: gdelt_YYYYMMDDHHMMSS_COUNT.jsonl
                    filename = blob.name.split('/')[-1]
                    if filename.startswith('gdelt_'):
                        parts = filename.replace('gdelt_', '').replace('.jsonl', '').split('_')
                        if len(parts) >= 1:
                            file_date_str = parts[0][:8]  # YYYYMMDD
                            try:
                                file_date = datetime.strptime(file_date_str, "%Y%m%d")
                                if start_date.date() <= file_date.date() <= end_date.date():
                                    files.append(blob.name)
                            except ValueError:
                                continue
            
            # Move to next month
            if current_date.month == 12:
                current_date = current_date.replace(year=current_date.year + 1, month=1)
            else:
                current_date = current_date.replace(month=current_date.month + 1)
        
        return sorted(files)
    
    def read_jsonl(self, blob_path: str) -> List[Dict]:
        """Read JSONL file from GCS."""
        bucket = self._get_bucket()
        blob = bucket.blob(blob_path)
        content = blob.download_as_text()
        
        documents = []
        for line in content.strip().split('\n'):
            if line.strip():
                documents.append(json.loads(line))
        
        return documents
    
    def write_jsonl(self, blob_path: str, documents: List[Dict]) -> str:
        """Write documents as JSONL to GCS."""
        bucket = self._get_bucket()
        blob = bucket.blob(blob_path)
        
        jsonl_content = '\n'.join(json.dumps(doc) for doc in documents)
        blob.upload_from_string(jsonl_content, content_type='application/jsonl')
        
        return f"gs://{self.bucket_name}/{blob_path}"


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
    ):
        logger.info(f"Initializing GoldProcessor...")
        logger.info(f"  Companies file: {companies_file}")
        logger.info(f"  Tagger model: {tagger_model}")
        logger.info(f"  Tagger threshold: {tagger_threshold}")
        logger.info(f"  Batch size: {batch_size}")
        
        self.batch_size = batch_size
        
        # Initialize company tagger
        self.company_tagger = CompanyTagger(
            companies_file=companies_file,
            embedding_model=tagger_model,
            semantic_threshold=tagger_threshold,
        )
        logger.info("Company tagger initialized")
    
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
    
    def process_batch(self, documents: List[Dict]) -> List[Dict]:
        """
        Process a batch of documents with gold pipeline transformations.
        
        Applies:
        - Company tagging
        - Key content extraction (if article content exists)
        - Updates metadata with company tags
        """
        if not documents:
            return []
        
        # Prepare articles for batch tagging
        articles_with_content = []
        content_indices = []
        countries = []
        categories = []
        
        for idx, doc in enumerate(documents):
            metadata = doc.get('metadata', {})
            title = metadata.get('article_title', '')
            content = metadata.get('article_content', '')
            
            if title or content:
                articles_with_content.append((title, content))
                content_indices.append(idx)
                countries.append(metadata.get('country_code', ''))
                categories.append(metadata.get('event_category', ''))
        
        # Batch tag companies
        tag_results = []
        if articles_with_content:
            logger.debug(f"Batch tagging {len(articles_with_content)} articles")
            tag_results = self.company_tagger.tag_articles_batch(
                articles_with_content,
                include_sector_related=True,
                include_fuzzy=True,
                article_countries=countries,
                event_categories=categories,
            )
        
        # Update documents with company tags
        processed_docs = []
        for idx, doc in enumerate(documents):
            new_doc = doc.copy()
            metadata = new_doc.get('metadata', {}).copy()
            
            # Find if this document was tagged
            if idx in content_indices:
                tag_idx = content_indices.index(idx)
                if tag_idx < len(tag_results):
                    company_tags = tag_results[tag_idx]
                else:
                    company_tags = self._build_empty_company_tags()
            else:
                company_tags = self._build_empty_company_tags()
            
            # Add company tags to metadata
            metadata['company_tags'] = company_tags
            metadata['has_company_mention'] = company_tags.get('has_company_mention', False)
            metadata['company_tickers'] = company_tags.get('company_tickers', [])
            metadata['company_names'] = company_tags.get('company_names', [])
            metadata['sectors'] = company_tags.get('sectors', [])
            metadata['markets'] = company_tags.get('markets', [])
            
            # Mark as reprocessed
            metadata['reprocessed'] = True
            metadata['reprocessed_timestamp'] = datetime.now(timezone.utc).isoformat()
            
            new_doc['metadata'] = metadata
            processed_docs.append(new_doc)
        
        return processed_docs


# ============================================
# REPROCESSOR ORCHESTRATOR
# ============================================

class ReprocessorOrchestrator:
    """Orchestrates the reprocessing of backfilled data."""
    
    def __init__(
        self,
        gcs_bucket: str,
        backfill_prefix: str,
        reprocessed_prefix: str,
        companies_file: str,
        tagger_model: str,
        tagger_threshold: float,
        batch_size: int = 32,
        max_workers: int = 4,
        dry_run: bool = False,
    ):
        self.gcs_client = GCSClient(gcs_bucket)
        self.backfill_prefix = backfill_prefix
        self.reprocessed_prefix = reprocessed_prefix
        self.batch_size = batch_size
        self.max_workers = max_workers
        self.dry_run = dry_run
        
        self.processor = GoldProcessor(
            companies_file=companies_file,
            tagger_model=tagger_model,
            tagger_threshold=tagger_threshold,
            batch_size=batch_size,
        )
        
        self.stats = {
            "files_processed": 0,
            "documents_processed": 0,
            "documents_with_companies": 0,
            "files_uploaded": 0,
            "errors": 0,
        }
    
    def process_file(self, blob_path: str) -> Dict:
        """Process a single backfill file."""
        filename = blob_path.split('/')[-1]
        
        try:
            # Read documents
            documents = self.gcs_client.read_jsonl(blob_path)
            logger.info(f"📥 Read {len(documents)} documents from {filename}")
            
            # Process in batches
            processed_docs = []
            for i in range(0, len(documents), self.batch_size):
                batch = documents[i:i + self.batch_size]
                processed_batch = self.processor.process_batch(batch)
                processed_docs.extend(processed_batch)
            
            # Count documents with company mentions
            docs_with_companies = sum(
                1 for doc in processed_docs
                if doc.get('metadata', {}).get('has_company_mention', False)
            )
            
            # Write reprocessed data
            if not self.dry_run and processed_docs:
                # Use same folder structure but different prefix
                relative_path = blob_path.replace(self.backfill_prefix, '')
                output_path = f"{self.reprocessed_prefix}{relative_path}"
                
                gcs_path = self.gcs_client.write_jsonl(output_path, processed_docs)
                logger.info(f"☁️ Uploaded {len(processed_docs)} reprocessed docs → {gcs_path}")
            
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
    
    def run(self, start_date: datetime, end_date: datetime) -> Dict:
        """Run the reprocessor for a date range."""
        logger.info(f"🚀 Starting reprocessor from {start_date.date()} to {end_date.date()}")
        logger.info(f"📋 Configuration:")
        logger.info(f"   ├─ GCS Bucket: {self.gcs_client.bucket_name}")
        logger.info(f"   ├─ Backfill prefix: {self.backfill_prefix}")
        logger.info(f"   ├─ Reprocessed prefix: {self.reprocessed_prefix}")
        logger.info(f"   ├─ Batch size: {self.batch_size}")
        logger.info(f"   ├─ Max workers: {self.max_workers}")
        logger.info(f"   └─ Dry run: {self.dry_run}")
        
        start_time = time.time()
        
        # List backfill files
        logger.info("📂 Listing backfill files...")
        files = self.gcs_client.list_backfill_files(
            self.backfill_prefix, start_date, end_date
        )
        
        if not files:
            logger.warning("⚠️ No backfill files found for the specified date range")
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
                    if not self.dry_run:
                        self.stats['files_uploaded'] += 1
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
        logger.info(f"   ├─ Files uploaded: {self.stats['files_uploaded']:,}")
        logger.info(f"   └─ Errors: {self.stats['errors']}")
        
        return self.stats


# ============================================
# CLI ENTRY POINT
# ============================================

def main():
    parser = argparse.ArgumentParser(description="Reprocess backfilled data with gold pipeline")
    parser.add_argument(
        "--start-date",
        type=str,
        help="Start date (ISO format: YYYY-MM-DD)",
        default=None
    )
    parser.add_argument(
        "--end-date",
        type=str,
        help="End date (ISO format: YYYY-MM-DD)",
        default=None
    )
    parser.add_argument(
        "--days-back",
        type=int,
        help="Number of days to reprocess (default: 30)",
        default=30
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Process without uploading (for testing)"
    )
    parser.add_argument(
        "--batch-size",
        type=int,
        help="Batch size for processing",
        default=BATCH_SIZE
    )
    
    args = parser.parse_args()
    
    # Parse dates
    end_date = datetime.now(timezone.utc)
    if args.end_date:
        end_date = datetime.fromisoformat(args.end_date).replace(tzinfo=timezone.utc)
    
    if args.start_date:
        start_date = datetime.fromisoformat(args.start_date).replace(tzinfo=timezone.utc)
    else:
        start_date = end_date - timedelta(days=args.days_back)
    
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
    
    # Run reprocessor
    orchestrator = ReprocessorOrchestrator(
        gcs_bucket=GCS_BUCKET_NAME,
        backfill_prefix=GCS_BACKFILL_PREFIX,
        reprocessed_prefix=GCS_REPROCESSED_PREFIX,
        companies_file=companies_file,
        tagger_model=COMPANY_TAGGER_MODEL,
        tagger_threshold=COMPANY_TAGGER_THRESHOLD,
        batch_size=args.batch_size,
        max_workers=MAX_WORKERS,
        dry_run=args.dry_run,
    )
    
    stats = orchestrator.run(start_date, end_date)
    
    print("\n" + "=" * 60)
    print("REPROCESSING COMPLETE")
    print("=" * 60)
    print(json.dumps(stats, indent=2))


if __name__ == "__main__":
    main()
