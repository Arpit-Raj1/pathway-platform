#!/usr/bin/env python3
"""
GDELT Backfill Runner - Fetch and Process Last Month's News Data

This script is designed to run on Google Cloud Run to backfill the last month
of GDELT news data through the bronze -> silver -> gold pipeline and store
directly to GCS.

Features:
- Fetches GDELT data for the past 30 days
- Processes through bronze tier (event categorization, sentiment)
- Processes through silver tier (article content extraction)
- Processes through gold tier (company tagging, embeddings)
- Stores JSON snapshots to GCS

Usage:
    # Local development
    python backfill_runner.py
    
    # With custom date range (ISO format)
    python backfill_runner.py --start-date 2024-11-01 --end-date 2024-11-30
    
    # Cloud Run will invoke via HTTP endpoint
"""

import os
import sys
import argparse
import logging
import json
import base64
from datetime import datetime, timedelta, timezone
from typing import List, Dict, Optional, Tuple
from concurrent.futures import ThreadPoolExecutor, as_completed
import requests
import zipfile
import io
import hashlib
import time

# Add parent directory to path for imports
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from google.cloud import storage
from google.oauth2 import service_account

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s - %(name)s - %(levelname)s - %(message)s"
)
logger = logging.getLogger(__name__)


# ============================================
# CONFIGURATION
# ============================================

# GCS Settings
GCS_BUCKET_NAME = os.environ.get('GCS_BUCKET_NAME', 'submission_some')
GCS_CREDENTIALS = os.environ.get('GCS_CREDENTIALS', '')  # Base64-encoded service account JSON (leave empty to use ADC)
GCS_BACKFILL_PREFIX = os.environ.get('GCS_BACKFILL_PREFIX', 'backfill/')

# GDELT Settings
GDELT_BASE_URL = "http://data.gdeltproject.org/gdeltv2"
GDELT_MASTER_FILE_URL = f"{GDELT_BASE_URL}/masterfilelist.txt"

# Processing Settings
MAX_WORKERS = int(os.environ.get('BACKFILL_MAX_WORKERS', '10'))
BATCH_SIZE = int(os.environ.get('BACKFILL_BATCH_SIZE', '50'))
FIRECRAWL_URLS = os.environ.get('FIRECRAWL_URLS', 'http://52.154.71.229:3002;http://34.131.147.79:3002')
SKIP_SCRAPING = False

# Target countries (same as main fetcher)
TARGET_COUNTRIES = {"IN", "CH", "RS", "US", "AS"}
CRITICAL_EVENT_ROOT_CODES = {"19", "20"}
CRITICAL_GOLDSTEIN_THRESHOLD = -7.0


# ============================================
# GCS CLIENT
# ============================================

class GCSClient:
    """GCS client for storing backfill data."""
    
    def __init__(self, bucket_name: str, credentials_base64: str = ""):
        self.bucket_name = bucket_name
        self._client: Optional[storage.Client] = None
        self._bucket: Optional[storage.Bucket] = None
        self._credentials_base64 = credentials_base64
    
    def _get_client(self) -> storage.Client:
        if self._client is None:
            if self._credentials_base64:
                credentials_json = base64.b64decode(self._credentials_base64).decode('utf-8')
                credentials_dict = json.loads(credentials_json)
                credentials = service_account.Credentials.from_service_account_info(credentials_dict)
                self._client = storage.Client(credentials=credentials)
            else:
                self._client = storage.Client()
        return self._client
    
    def _get_bucket(self) -> storage.Bucket:
        if self._bucket is None:
            self._bucket = self._get_client().bucket(self.bucket_name)
        return self._bucket
    
    def upload_json(self, blob_path: str, data: Dict) -> str:
        """Upload a single JSON document."""
        bucket = self._get_bucket()
        blob = bucket.blob(blob_path)
        blob.upload_from_string(
            json.dumps(data),
            content_type="application/json"
        )
        return f"gs://{self.bucket_name}/{blob_path}"
    
    def upload_jsonl(self, blob_path: str, documents: List[Dict]) -> str:
        """Upload documents as JSON Lines."""
        bucket = self._get_bucket()
        blob = bucket.blob(blob_path)
        jsonl_content = "\n".join(json.dumps(doc) for doc in documents)
        blob.upload_from_string(
            jsonl_content,
            content_type="application/jsonl"
        )
        logger.info(f"Uploaded {len(documents)} documents to gs://{self.bucket_name}/{blob_path}")
        return f"gs://{self.bucket_name}/{blob_path}"


# ============================================
# GDELT DATA FETCHER
# ============================================

class GDELTBackfillFetcher:
    """Fetches historical GDELT data for backfilling."""
    
    # GDELT 2.0 field names (61 fields)
    FIELD_NAMES = [
        "GLOBALEVENTID", "SQLDATE", "MonthYear", "Year", "FractionDate",
        "Actor1Code", "Actor1Name", "Actor1CountryCode", "Actor1KnownGroupCode",
        "Actor1EthnicCode", "Actor1Religion1Code", "Actor1Religion2Code",
        "Actor1Type1Code", "Actor1Type2Code", "Actor1Type3Code",
        "Actor2Code", "Actor2Name", "Actor2CountryCode", "Actor2KnownGroupCode",
        "Actor2EthnicCode", "Actor2Religion1Code", "Actor2Religion2Code",
        "Actor2Type1Code", "Actor2Type2Code", "Actor2Type3Code",
        "IsRootEvent", "EventCode", "EventBaseCode", "EventRootCode", "QuadClass",
        "GoldsteinScale", "NumMentions", "NumSources", "NumArticles", "AvgTone",
        "Actor1Geo_Type", "Actor1Geo_FullName", "Actor1Geo_CountryCode",
        "Actor1Geo_ADM1Code", "Actor1Geo_ADM2Code", "Actor1Geo_Lat", "Actor1Geo_Long",
        "Actor1Geo_FeatureID", "Actor2Geo_Type", "Actor2Geo_FullName",
        "Actor2Geo_CountryCode", "Actor2Geo_ADM1Code", "Actor2Geo_ADM2Code",
        "Actor2Geo_Lat", "Actor2Geo_Long", "Actor2Geo_FeatureID",
        "ActionGeo_Type", "ActionGeo_FullName", "ActionGeo_CountryCode",
        "ActionGeo_ADM1Code", "ActionGeo_ADM2Code", "ActionGeo_Lat", "ActionGeo_Long",
        "ActionGeo_FeatureID", "DATEADDED", "SOURCEURL"
    ]
    
    INT_FIELDS = {
        "GLOBALEVENTID", "SQLDATE", "MonthYear", "Year", "IsRootEvent",
        "QuadClass", "NumMentions", "NumSources", "NumArticles",
        "Actor1Geo_Type", "Actor2Geo_Type", "ActionGeo_Type", "DATEADDED"
    }
    
    FLOAT_FIELDS = {
        "FractionDate", "GoldsteinScale", "AvgTone",
        "Actor1Geo_Lat", "Actor1Geo_Long",
        "Actor2Geo_Lat", "Actor2Geo_Long",
        "ActionGeo_Lat", "ActionGeo_Long"
    }
    
    def __init__(self):
        self._master_file_cache = None
    
    def get_file_urls_for_date_range(
        self,
        start_date: datetime,
        end_date: datetime
    ) -> List[str]:
        """
        Get GDELT export file URLs for a date range.
        GDELT files are named: YYYYMMDDHHMMSS.export.CSV.zip
        """
        # Fetch master file list
        if self._master_file_cache is None:
            logger.info("Fetching GDELT master file list...")
            response = requests.get(GDELT_MASTER_FILE_URL, timeout=60)
            response.raise_for_status()
            self._master_file_cache = response.text.split("\n")
            logger.info(f"Master file list contains {len(self._master_file_cache)} entries")
        
        # Filter for export files in date range
        urls = []
        start_str = start_date.strftime("%Y%m%d")
        end_str = end_date.strftime("%Y%m%d")
        
        for line in self._master_file_cache:
            parts = line.strip().split()
            if len(parts) >= 3 and "export.CSV.zip" in parts[2]:
                url = parts[2]
                # Extract date from URL: .../YYYYMMDDHHMMSS.export.CSV.zip
                filename = url.split("/")[-1]
                file_date = filename[:8]  # YYYYMMDD
                
                if start_str <= file_date <= end_str:
                    urls.append(url)
        
        logger.info(f"Found {len(urls)} export files for date range {start_str} to {end_str}")
        return urls
    
    def download_and_parse_events(self, url: str) -> List[Dict]:
        """Download and parse a single GDELT export file."""
        try:
            response = requests.get(url, timeout=120)
            response.raise_for_status()
            
            with zipfile.ZipFile(io.BytesIO(response.content)) as z:
                csv_filename = [n for n in z.namelist() if n.endswith(".CSV")][0]
                csv_content = z.read(csv_filename).decode("utf-8")
            
            events = []
            for line in csv_content.strip().split("\n"):
                if not line.strip():
                    continue
                
                fields = line.split("\t")
                if len(fields) != len(self.FIELD_NAMES):
                    continue
                
                event = {}
                for i, field_name in enumerate(self.FIELD_NAMES):
                    value = fields[i].strip() if fields[i] else None
                    
                    if not value:
                        event[field_name] = None
                    elif field_name in self.INT_FIELDS:
                        try:
                            event[field_name] = int(value)
                        except (ValueError, TypeError):
                            event[field_name] = None
                    elif field_name in self.FLOAT_FIELDS:
                        try:
                            event[field_name] = float(value)
                        except (ValueError, TypeError):
                            event[field_name] = None
                    else:
                        event[field_name] = value
                
                events.append(event)
            
            return events
            
        except Exception as e:
            logger.error(f"Error downloading {url}: {e}")
            return []
    
    def is_target_event(self, event: Dict) -> bool:
        """Check if event matches target criteria."""
        # Check target countries
        country_fields = [
            "Actor1CountryCode", "Actor2CountryCode",
            "Actor1Geo_CountryCode", "Actor2Geo_CountryCode",
            "ActionGeo_CountryCode"
        ]
        
        is_target_country = any(
            event.get(f) in TARGET_COUNTRIES for f in country_fields
        )
        
        # Check critical events
        event_root = event.get("EventRootCode")
        is_critical_code = str(event_root) in CRITICAL_EVENT_ROOT_CODES if event_root else False
        
        goldstein = event.get("GoldsteinScale")
        is_critical_goldstein = goldstein is not None and goldstein <= CRITICAL_GOLDSTEIN_THRESHOLD
        
        return is_target_country or is_critical_code or is_critical_goldstein


# ============================================
# EVENT PROCESSING (BRONZE -> SILVER -> GOLD)
# ============================================

# CAMEO event code categories
CAMEO_CATEGORIES = {
    "01": "MAKE PUBLIC STATEMENT",
    "02": "APPEAL",
    "03": "EXPRESS INTENT TO COOPERATE",
    "04": "CONSULT",
    "05": "ENGAGE IN DIPLOMATIC COOPERATION",
    "06": "ENGAGE IN MATERIAL COOPERATION",
    "07": "PROVIDE AID",
    "08": "YIELD",
    "09": "INVESTIGATE",
    "10": "DEMAND",
    "11": "DISAPPROVE",
    "12": "REJECT",
    "13": "THREATEN",
    "14": "PROTEST",
    "15": "EXHIBIT MILITARY POSTURE",
    "16": "REDUCE RELATIONS",
    "17": "COERCE",
    "18": "ASSAULT",
    "19": "FIGHT",
    "20": "ENGAGE IN UNCONVENTIONAL MASS VIOLENCE"
}


def get_event_category(event_root_code: Optional[str]) -> str:
    """Get human-readable event category from CAMEO root code."""
    if not event_root_code:
        return "UNKNOWN"
    code = str(event_root_code).zfill(2)
    return CAMEO_CATEGORIES.get(code, f"CODE_{code}")


def get_sentiment_category(avg_tone: Optional[float]) -> str:
    """Classify sentiment based on AvgTone."""
    if avg_tone is None:
        return "neutral"
    if avg_tone >= 3:
        return "positive"
    elif avg_tone <= -3:
        return "negative"
    return "neutral"


def get_region(country_code: Optional[str]) -> str:
    """Map country code to region."""
    regions = {
        "IN": "South Asia",
        "CH": "East Asia",
        "RS": "Europe",
        "US": "North America",
        "AS": "Oceania",
    }
    return regions.get(country_code, "Other") if country_code else "Unknown"


def format_date(sqldate: int) -> str:
    """Convert GDELT SQLDATE to ISO format."""
    date_str = str(sqldate)
    if len(date_str) == 8:
        return f"{date_str[:4]}-{date_str[4:6]}-{date_str[6:8]}"
    return date_str


def format_timestamp(dateadded: int) -> str:
    """Convert GDELT DATEADDED to ISO format."""
    date_str = str(dateadded)
    if len(date_str) == 14:
        return f"{date_str[:4]}-{date_str[4:6]}-{date_str[6:8]}T{date_str[8:10]}:{date_str[10:12]}:{date_str[12:14]}Z"
    return date_str


def process_bronze(event: Dict) -> Dict:
    """Bronze tier processing: basic event transformation."""
    return {
        "event_id": str(event.get("GLOBALEVENTID", "")),
        "event_date": format_date(event.get("SQLDATE", 0)),
        "event_code": str(event.get("EventCode", "")),
        "event_root_code": str(event.get("EventRootCode", "")),
        "event_category": get_event_category(event.get("EventRootCode")),
        "quad_class": event.get("QuadClass"),
        "goldstein_scale": event.get("GoldsteinScale"),
        "avg_tone": event.get("AvgTone"),
        "sentiment_category": get_sentiment_category(event.get("AvgTone")),
        "num_mentions": event.get("NumMentions"),
        "num_sources": event.get("NumSources"),
        "num_articles": event.get("NumArticles"),
        "actor1_country": event.get("Actor1CountryCode"),
        "actor2_country": event.get("Actor2CountryCode"),
        "country_code": event.get("ActionGeo_CountryCode") or event.get("Actor1Geo_CountryCode"),
        "region": get_region(event.get("ActionGeo_CountryCode") or event.get("Actor1Geo_CountryCode")),
        "latitude": event.get("ActionGeo_Lat"),
        "longitude": event.get("ActionGeo_Long"),
        "source_url": event.get("SOURCEURL"),
        "timestamp_added": format_timestamp(event.get("DATEADDED", 0)),
    }


def scrape_article(url: str, firecrawl_urls: List[str], timeout: int = 30) -> Tuple[str, str, List[str]]:
    """Scrape article content using Firecrawl (if available)."""
    if not url or not firecrawl_urls:
        return "", "", []
    
    # Simple round-robin or random selection could work, but let's try one then the other
    import random
    # Shuffle to distribute load
    urls_to_try = list(firecrawl_urls)
    random.shuffle(urls_to_try)
    
    for firecrawl_url in urls_to_try:
        try:
            response = requests.post(
                f"{firecrawl_url}/v1/scrape",
                json={"url": url, "formats": ["markdown"]},
                timeout=timeout
            )
            
            if response.status_code == 200:
                data = response.json()
                if data.get("success"):
                    content = data.get("data", {})
                    title = content.get("metadata", {}).get("title", "")
                    text = content.get("markdown", "")
                    tags = content.get("metadata", {}).get("keywords", [])
                    return title, text[:5000], tags if isinstance(tags, list) else []
        except Exception as e:
            logger.debug(f"Scrape failed for {url} on {firecrawl_url}: {e}")
            continue # Try next URL
    
    return "", "", []


def process_silver(bronze_event: Dict, skip_scraping: bool = True, firecrawl_urls: List[str] = []) -> Dict:
    """Silver tier processing: article enrichment."""
    article_title = ""
    article_context = ""
    article_tags = []
    
    if not skip_scraping and firecrawl_urls:
        article_title, article_context, article_tags = scrape_article(
            bronze_event.get("source_url", ""),
            firecrawl_urls
        )
    
    return {
        **bronze_event,
        "article_title": article_title,
        "article_context": article_context,
        "article_tags": json.dumps(article_tags),
    }


def process_gold(silver_event: Dict) -> Dict:
    """
    Gold tier processing: prepare document for vector storage.
    
    Note: Company tagging and embeddings are SKIPPED in backfill for speed.
    The 'needs_reprocessing' flag indicates this document should be run through
    reprocess_backfill.py to add company tags before loading into the vector store.
    """
    # Create text for potential embedding
    title = silver_event.get("article_title", "")
    content = silver_event.get("article_context", "")
    
    if content:
        text = f"Title: {title}\n\nContent:\n{content[:2000]}" if title else content[:2000]
    else:
        text = f"News event: {silver_event.get('event_category', '')}. Region: {silver_event.get('region', '')}. Country: {silver_event.get('country_code', 'Unknown')}."
    
    return {
        "text": text,
        "metadata": {
            "event_id": silver_event.get("event_id", ""),
            "event_date": silver_event.get("event_date", ""),
            "event_category": silver_event.get("event_category", ""),
            "sentiment_category": silver_event.get("sentiment_category", ""),
            "region": silver_event.get("region", ""),
            "country_code": silver_event.get("country_code", ""),
            "actor1_country": silver_event.get("actor1_country", ""),
            "actor2_country": silver_event.get("actor2_country", ""),
            "avg_tone": silver_event.get("avg_tone", 0.0),
            "goldstein_scale": silver_event.get("goldstein_scale", 0.0),
            "article_title": silver_event.get("article_title", ""),
            "article_content": silver_event.get("article_context", ""),
            "source_url": silver_event.get("source_url", ""),
            "num_mentions": silver_event.get("num_mentions", 0),
            "num_articles": silver_event.get("num_articles", 0),
            "latitude": silver_event.get("latitude", 0.0),
            "longitude": silver_event.get("longitude", 0.0),
            "timestamp_added": silver_event.get("timestamp_added", ""),
            # Backfill markers
            "backfill": True,
            "backfill_timestamp": datetime.now(timezone.utc).isoformat(),
            "needs_reprocessing": True,  # Flag: needs company tagging via reprocess_backfill.py
            # Empty company tags (will be populated by reprocess_backfill.py)
            "has_company_mention": False,
            "company_tickers": [],
            "company_names": [],
            "sectors": [],
            "markets": [],
        }
    }


# ============================================
# MAIN BACKFILL ORCHESTRATOR
# ============================================

class BackfillOrchestrator:
    """Orchestrates the backfill process."""
    
    def __init__(
        self,
        gcs_bucket: str,
        gcs_credentials: str = "",
        firecrawl_urls: List[str] = [],
        skip_scraping: bool = True,
        max_workers: int = 5,
        batch_size: int = 100,
    ):
        self.fetcher = GDELTBackfillFetcher()
        self.gcs_client = GCSClient(gcs_bucket, gcs_credentials) if gcs_bucket else None
        self.firecrawl_urls = firecrawl_urls
        self.skip_scraping = skip_scraping
        self.max_workers = max_workers
        self.batch_size = batch_size
        
        self.stats = {
            "files_processed": 0,
            "events_fetched": 0,
            "events_filtered": 0,
            "events_processed": 0,
            "batches_uploaded": 0,
            "errors": 0,
        }
    
    def process_file(self, url: str) -> Tuple[str, List[Dict]]:
        """Process a single GDELT file through the pipeline.
        
        Returns:
            Tuple of (gdelt_timestamp, processed_documents)
            gdelt_timestamp is extracted from filename like '20251205144500' from '20251205144500.export.CSV.zip'
        """
        filename = url.split("/")[-1]
        # Extract GDELT timestamp from filename: 20251205144500.export.CSV.zip -> 20251205144500
        gdelt_timestamp = filename.split(".")[0] if "." in filename else filename
        
        try:
            # Fetch and parse events
            logger.debug(f"📥 Downloading: {filename}")
            raw_events = self.fetcher.download_and_parse_events(url)
            self.stats["events_fetched"] += len(raw_events)
            logger.debug(f"   └─ Parsed {len(raw_events)} raw events from {filename}")
            
            # Filter for target events
            filtered_events = [e for e in raw_events if self.fetcher.is_target_event(e)]
            self.stats["events_filtered"] += len(filtered_events)
            logger.debug(f"   └─ Filtered to {len(filtered_events)} target events (countries: {TARGET_COUNTRIES})")
            
            # Process through pipeline
            processed = []
            scrape_count = 0
            for event in filtered_events:
                try:
                    bronze = process_bronze(event)
                    silver = process_silver(bronze, self.skip_scraping, self.firecrawl_urls)
                    if silver.get("article_context"):
                        scrape_count += 1
                    gold = process_gold(silver)
                    processed.append(gold)
                except Exception as e:
                    logger.error(f"Error processing event {event.get('GLOBALEVENTID', 'unknown')}: {e}")
                    self.stats["errors"] += 1
            
            self.stats["events_processed"] += len(processed)
            self.stats["files_processed"] += 1
            
            if not self.skip_scraping:
                logger.debug(f"   └─ Scraped {scrape_count}/{len(processed)} articles")
            
            logger.info(f"✅ Processed {filename}: {len(raw_events)} raw → {len(filtered_events)} filtered → {len(processed)} gold events")
            
            return (gdelt_timestamp, processed)
            
        except Exception as e:
            logger.error(f"❌ Error processing file {filename}: {e}")
            self.stats["errors"] += 1
            return (gdelt_timestamp, [])
    
    def run(self, start_date: datetime, end_date: datetime) -> Dict:
        """Run the backfill process for a date range."""
        logger.info(f"🚀 Starting backfill from {start_date.date()} to {end_date.date()}")
        logger.info(f"📋 Configuration:")
        logger.info(f"   ├─ GCS Bucket: {self.gcs_client.bucket_name if self.gcs_client else 'None'}")
        logger.info(f"   ├─ Skip Scraping: {self.skip_scraping}")
        logger.info(f"   ├─ Firecrawl URLs: {self.firecrawl_urls or 'Not configured'}")
        logger.info(f"   ├─ Max Workers: {self.max_workers}")
        logger.info(f"   └─ Batch Size: {self.batch_size}")
        start_time = time.time()
        
        # Get file URLs
        file_urls = self.fetcher.get_file_urls_for_date_range(start_date, end_date)
        
        if not file_urls:
            logger.warning("⚠️ No files found for the specified date range")
            return self.stats
        
        logger.info(f"📂 Processing {len(file_urls)} files with {self.max_workers} workers")
        logger.info(f"   └─ Estimated time: ~{len(file_urls) * 2 / self.max_workers / 60:.1f} minutes (varies by network)")
        
        # Process files in parallel - each file uploads separately with its GDELT timestamp
        with ThreadPoolExecutor(max_workers=self.max_workers) as executor:
            futures = {executor.submit(self.process_file, url): url for url in file_urls}
            
            for i, future in enumerate(as_completed(futures)):
                url = futures[future]
                try:
                    gdelt_timestamp, documents = future.result()
                    
                    # Upload each file's documents with the GDELT source timestamp
                    if documents:
                        self._upload_batch(documents, gdelt_timestamp)
                    
                    # Progress logging
                    if (i + 1) % 10 == 0:
                        elapsed_so_far = time.time() - start_time
                        rate = (i + 1) / elapsed_so_far if elapsed_so_far > 0 else 0
                        remaining = (len(file_urls) - i - 1) / rate if rate > 0 else 0
                        logger.info(f"📊 Progress: {i + 1}/{len(file_urls)} files ({(i+1)*100/len(file_urls):.1f}%)")
                        logger.info(f"   ├─ Events: {self.stats['events_fetched']:,} fetched → {self.stats['events_filtered']:,} filtered → {self.stats['events_processed']:,} processed")
                        logger.info(f"   ├─ Batches uploaded: {self.stats['batches_uploaded']}")
                        logger.info(f"   ├─ Errors: {self.stats['errors']}")
                        logger.info(f"   └─ ETA: ~{remaining/60:.1f} minutes remaining")
                        
                except Exception as e:
                    logger.error(f"❌ Error in future for {url}: {e}")
                    self.stats["errors"] += 1
        
        elapsed = time.time() - start_time
        logger.info(f"")
        logger.info(f"{'='*60}")
        logger.info(f"🎉 BACKFILL COMPLETED in {elapsed/60:.2f} minutes")
        logger.info(f"{'='*60}")
        logger.info(f"📈 Final Statistics:")
        logger.info(f"   ├─ Files processed: {self.stats['files_processed']:,}")
        logger.info(f"   ├─ Events fetched: {self.stats['events_fetched']:,}")
        logger.info(f"   ├─ Events filtered: {self.stats['events_filtered']:,}")
        logger.info(f"   ├─ Events processed: {self.stats['events_processed']:,}")
        logger.info(f"   ├─ Batches uploaded: {self.stats['batches_uploaded']}")
        logger.info(f"   └─ Errors: {self.stats['errors']}")
        
        return self.stats
    
    def _upload_batch(self, documents: List[Dict], gdelt_timestamp: str):
        """Upload a batch of documents to GCS.
        
        Args:
            documents: List of processed documents to upload
            gdelt_timestamp: GDELT source file timestamp (e.g., '20251205144500')
                           This comes from the source file like 20251205144500.export.CSV.zip
        """
        if not self.gcs_client or not documents:
            logger.debug(f"⏭️ Skipping batch upload (client: {bool(self.gcs_client)}, docs: {len(documents)})")
            return
        
        # Store all data in backfill/2025/01/ folder
        date_str = "2025/01"
        
        # Use GDELT source timestamp in filename for easy debugging
        # Format: gdelt_YYYYMMDDHHMMSS_COUNT.jsonl
        blob_path = f"{GCS_BACKFILL_PREFIX}{date_str}/gdelt_{gdelt_timestamp}_{len(documents)}.jsonl"
        
        try:
            logger.info(f"☁️ Uploading: {len(documents)} docs from GDELT {gdelt_timestamp} → gs://{self.gcs_client.bucket_name}/{blob_path}")
            self.gcs_client.upload_jsonl(blob_path, documents)
            self.stats["batches_uploaded"] += 1
            logger.info(f"   └─ ✅ Batch #{self.stats['batches_uploaded']} uploaded successfully")
        except Exception as e:
            logger.error(f"❌ Error uploading batch to {blob_path}: {e}")
            self.stats["errors"] += 1


# ============================================
# CLOUD RUN HTTP HANDLER
# ============================================

def create_app():
    """Create Flask app for Cloud Run."""
    from flask import Flask, request, jsonify
    
    app = Flask(__name__)
    
    @app.route("/", methods=["GET"])
    def health():
        return jsonify({
            "status": "healthy",
            "service": "gdelt-backfill",
            "timestamp": datetime.now(timezone.utc).isoformat()
        })
    
    @app.route("/backfill", methods=["POST"])
    def backfill():
        """Trigger backfill job."""
        data = request.get_json() or {}
        
        # Parse date range
        days_back = data.get("days_back", 30)
        end_date = datetime.now(timezone.utc)
        start_date = end_date - timedelta(days=days_back)
        
        if "start_date" in data:
            start_date = datetime.fromisoformat(data["start_date"])
        if "end_date" in data:
            end_date = datetime.fromisoformat(data["end_date"])
        
        # Run backfill
        orchestrator = BackfillOrchestrator(
            gcs_bucket=GCS_BUCKET_NAME,
            gcs_credentials=GCS_CREDENTIALS,
            firecrawl_urls=FIRECRAWL_URLS,
            skip_scraping=SKIP_SCRAPING,
            max_workers=MAX_WORKERS,
            batch_size=BATCH_SIZE,
        )
        
        stats = orchestrator.run(start_date, end_date)
        
        return jsonify({
            "status": "completed",
            "start_date": start_date.isoformat(),
            "end_date": end_date.isoformat(),
            "stats": stats
        })
    
    return app


# ============================================
# CLI ENTRY POINT
# ============================================

def main():
    parser = argparse.ArgumentParser(description="GDELT Backfill Runner")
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
        help="Number of days to backfill (default: 30)",
        default=30
    )
    parser.add_argument(
        "--serve",
        action="store_true",
        help="Run as HTTP server (for Cloud Run)"
    )
    parser.add_argument(
        "--port",
        type=int,
        help="HTTP server port",
        default=int(os.environ.get("PORT", 8080))
    )
    
    args = parser.parse_args()
    
    if args.serve:
        app = create_app()
        app.run(host="0.0.0.0", port=args.port)
    else:
        # Parse dates
        end_date = datetime.now(timezone.utc)
        if args.end_date:
            end_date = datetime.fromisoformat(args.end_date)
        
        if args.start_date:
            start_date = datetime.fromisoformat(args.start_date)
        else:
            start_date = end_date - timedelta(days=args.days_back)
        
        # Validate GCS config
        if not GCS_BUCKET_NAME:
            logger.error("GCS_BUCKET_NAME environment variable is required")
            sys.exit(1)
        
        # Run backfill
        orchestrator = BackfillOrchestrator(
            gcs_bucket=GCS_BUCKET_NAME,
            gcs_credentials=GCS_CREDENTIALS,
            firecrawl_urls=FIRECRAWL_URLS,
            skip_scraping=SKIP_SCRAPING,
            max_workers=MAX_WORKERS,
            batch_size=BATCH_SIZE,
        )
        
        stats = orchestrator.run(start_date, end_date)
        
        print("\n" + "=" * 60)
        print("BACKFILL COMPLETE")
        print("=" * 60)
        print(json.dumps(stats, indent=2))


if __name__ == "__main__":
    main()
