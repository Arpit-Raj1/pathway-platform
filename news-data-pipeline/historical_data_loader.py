"""
Historical Data Loader for Gold Pipeline

Downloads and loads pre-processed historical GDELT data from Google Drive.
The data is in the same format as the Pathway vector store dump, allowing
instant recovery and historical data availability.

The historical data structure:
    out/
    ├── 11/  (November 2025)
    │   ├── 01/
    │   │   ├── gdelt_20251101000000_50.jsonl
    │   │   ├── gdelt_20251101001500_50.jsonl
    │   │   └── ...
    │   ├── 02/
    │   └── ...
    └── 12/  (December 2025)
        └── ...

Each JSONL file contains documents already processed by reprocess_backfill.py
with all metadata, company tags, and extracted content ready for vector indexing.
"""

import os
import logging
import json
import zipfile
import gdown
from pathlib import Path
from typing import List, Dict, Optional
from datetime import datetime, timedelta

logger = logging.getLogger(__name__)


class HistoricalDataLoader:
    """
    Handles downloading, unzipping, and loading historical GDELT data
    for immediate vector store initialization.
    """
    
    def __init__(
        self,
        gdrive_url: str,
        download_dir: str = "./historical_data",
        force_redownload: bool = False,
    ):
        """
        Initialize the historical data loader.
        
        Args:
            gdrive_url: Google Drive share URL for the historical data zip
            download_dir: Local directory to download and extract data
            force_redownload: If True, re-download even if data exists
        """
        self.gdrive_url = gdrive_url
        self.download_dir = Path(download_dir)
        self.force_redownload = force_redownload
        
        # Create download directory if it doesn't exist
        self.download_dir.mkdir(parents=True, exist_ok=True)
        
        self.zip_path = self.download_dir / "out.zip"
        self.data_path = self.download_dir / "out"
        
    def _extract_file_id(self, url: str) -> str:
        """Extract Google Drive file ID from various URL formats."""
        # Handle different Google Drive URL formats
        if "/file/d/" in url:
            return url.split("/file/d/")[1].split("/")[0]
        elif "id=" in url:
            return url.split("id=")[1].split("&")[0]
        else:
            raise ValueError(f"Cannot extract file ID from URL: {url}")
    
    def download_data(self) -> bool:
        """
        Download historical data from Google Drive.
        
        Returns:
            True if download successful, False if skipped (already exists)
        """
        # Skip download if data already exists and not forcing redownload
        if self.zip_path.exists() and not self.force_redownload:
            logger.info(f"Historical data zip already exists: {self.zip_path}")
            return False
        
        try:
            logger.info("=" * 60)
            logger.info("DOWNLOADING HISTORICAL DATA FROM GOOGLE DRIVE")
            logger.info("=" * 60)
            logger.info(f"Source: {self.gdrive_url}")
            logger.info(f"Target: {self.zip_path}")
            
            # Extract file ID and download using gdown
            file_id = self._extract_file_id(self.gdrive_url)
            download_url = f"https://drive.google.com/uc?id={file_id}"
            
            gdown.download(download_url, str(self.zip_path), quiet=False)
            
            logger.info(f"✓ Download completed: {self.zip_path}")
            logger.info(f"  Size: {self.zip_path.stat().st_size / (1024**2):.2f} MB")
            return True
            
        except Exception as e:
            logger.error(f"Failed to download historical data: {e}")
            raise
    
    def extract_data(self) -> bool:
        """
        Extract the downloaded zip file.
        
        Returns:
            True if extraction successful, False if skipped (already extracted)
        """
        # Skip extraction if data directory already exists and not forcing
        if self.data_path.exists() and not self.force_redownload:
            logger.info(f"Historical data already extracted: {self.data_path}")
            return False
        
        if not self.zip_path.exists():
            raise FileNotFoundError(f"Zip file not found: {self.zip_path}")
        
        try:
            logger.info("=" * 60)
            logger.info("EXTRACTING HISTORICAL DATA")
            logger.info("=" * 60)
            logger.info(f"Source: {self.zip_path}")
            logger.info(f"Target: {self.download_dir}")
            
            with zipfile.ZipFile(self.zip_path, 'r') as zip_ref:
                zip_ref.extractall(self.download_dir)
            
            logger.info(f"✓ Extraction completed: {self.data_path}")
            
            # Verify structure
            if self.data_path.exists():
                month_dirs = sorted([d for d in self.data_path.iterdir() if d.is_dir()])
                logger.info(f"  Found {len(month_dirs)} month directories: {[d.name for d in month_dirs]}")
                
                # Count total files
                total_files = sum(
                    len(list(month_dir.rglob("*.jsonl")))
                    for month_dir in month_dirs
                )
                logger.info(f"  Total JSONL files: {total_files:,}")
            
            return True
            
        except Exception as e:
            logger.error(f"Failed to extract historical data: {e}")
            raise
    
    def list_data_files(self, months: Optional[List[str]] = None, days: Optional[int] = None) -> List[Path]:
        """
        List all historical data files.
        
        Args:
            months: Optional list of month directories to include (e.g., ["11", "12"])
            days: Optional number of days to include (counts backward from most recent file)
        
        Returns:
            List of Path objects for all JSONL files
        """
        if not self.data_path.exists():
            logger.warning(f"Historical data path does not exist: {self.data_path}")
            return []
        
        files = []
        
        # Get month directories to process
        if months:
            month_dirs = [self.data_path / m for m in months if (self.data_path / m).exists()]
        else:
            month_dirs = sorted([d for d in self.data_path.iterdir() if d.is_dir()])
        
        # Collect all JSONL files
        for month_dir in month_dirs:
            jsonl_files = sorted(month_dir.rglob("*.jsonl"))
            files.extend(jsonl_files)
        
        # Filter by days if specified
        if days is not None and days > 0:
            files = self._filter_files_by_days(files, days)
        
        logger.info(f"Found {len(files):,} historical data files")
        return files
    
    def _filter_files_by_days(self, files: List[Path], days: int) -> List[Path]:
        """
        Filter files to include only the last N days of data.
        
        Files are named like: gdelt_20251101000000_50.jsonl
        Extract date from filename and filter.
        
        Args:
            files: List of JSONL file paths
            days: Number of days to include (from most recent)
        
        Returns:
            Filtered list of files
        """
        if not files:
            return files
        
        # Extract dates from filenames
        file_dates = []
        for file_path in files:
            try:
                # Extract timestamp from filename: gdelt_YYYYMMDDHHMMSS_*.jsonl
                filename = file_path.stem
                if filename.startswith('gdelt_'):
                    timestamp_str = filename.split('_')[1][:8]  # Get YYYYMMDD
                    file_date = datetime.strptime(timestamp_str, '%Y%m%d').date()
                    file_dates.append((file_path, file_date))
            except Exception as e:
                logger.warning(f"Could not parse date from filename {file_path.name}: {e}")
                continue
        
        if not file_dates:
            logger.warning("No files with parseable dates found")
            return files
        
        # Find the most recent date
        most_recent_date = max(date for _, date in file_dates)
        cutoff_date = most_recent_date - timedelta(days=days - 1)
        
        # Filter files within the date range
        filtered_files = [
            file_path for file_path, file_date in file_dates
            if file_date >= cutoff_date
        ]
        
        logger.info(f"Filtered to last {days} days: {cutoff_date} to {most_recent_date}")
        logger.info(f"Reduced from {len(files):,} to {len(filtered_files):,} files")
        
        return sorted(filtered_files)
    
    def load_documents_from_file(self, file_path: Path) -> List[Dict]:
        """
        Load documents from a single JSONL file.
        
        Args:
            file_path: Path to the JSONL file
        
        Returns:
            List of document dictionaries
        """
        documents = []
        
        try:
            with open(file_path, 'r', encoding='utf-8') as f:
                for line in f:
                    line = line.strip()
                    if line:
                        documents.append(json.loads(line))
        except Exception as e:
            logger.error(f"Error reading {file_path}: {e}")
        
        return documents
    
    def load_all_documents(
        self,
        months: Optional[List[str]] = None,
        max_files: Optional[int] = None,
        days: Optional[int] = None,
    ) -> List[Dict]:
        """
        Load all historical documents.
        
        Args:
            months: Optional list of month directories to include
            max_files: Optional limit on number of files to load (for testing)
            days: Optional number of days to include (from most recent)
        
        Returns:
            List of all document dictionaries
        """
        logger.info("=" * 60)
        logger.info("LOADING HISTORICAL DOCUMENTS")
        logger.info("=" * 60)
        
        if days is not None and days > 0:
            logger.info(f"Loading last {days} days of historical data")
        
        files = self.list_data_files(months=months, days=days)
        
        if max_files:
            files = files[:max_files]
            logger.info(f"Limited to first {max_files} files for testing")
        
        all_documents = []
        
        for i, file_path in enumerate(files, 1):
            documents = self.load_documents_from_file(file_path)
            all_documents.extend(documents)
            
            if i % 100 == 0:
                logger.info(f"Loaded {i:,}/{len(files):,} files ({len(all_documents):,} documents so far)")
        
        logger.info("=" * 60)
        logger.info(f"✓ LOADED {len(all_documents):,} HISTORICAL DOCUMENTS")
        logger.info(f"  From {len(files):,} files")
        logger.info("=" * 60)
        
        return all_documents
    
    def prepare_data(self) -> bool:
        """
        Download and extract historical data if needed.
        
        Returns:
            True if data is ready, False otherwise
        """
        try:
            # Download if needed
            self.download_data()
            
            # Extract if needed
            self.extract_data()
            
            # Verify data exists
            if not self.data_path.exists():
                logger.error("Historical data path does not exist after preparation")
                return False
            
            return True
            
        except Exception as e:
            logger.error(f"Failed to prepare historical data: {e}")
            return False


def convert_to_pathway_document(doc: Dict) -> Dict:
    """
    Convert a reprocessed document to Pathway vector store format.
    
    The reprocessed documents already have all the required fields:
    - article_title, article_context, extracted_content
    - company_tags, has_company_mention, company_tickers, etc.
    - event metadata (event_id, event_date, category, sentiment, etc.)
    
    This function creates the embedding text and metadata structure
    that matches what create_document_content() produces in gold_pipeline.py
    """
    # Create embedding text (same logic as _create_embedding_text in gold_pipeline)
    article_title = doc.get('article_title', '')
    article_context = doc.get('article_context', '')
    extracted_content = doc.get('extracted_content', '')
    event_category = doc.get('event_category', '')
    sentiment_category = doc.get('sentiment_category', '')
    region = doc.get('region', '')
    country_code = doc.get('country_code', '')
    source_url = doc.get('source_url', '')
    
    # Prefer extracted content
    main_content = extracted_content if extracted_content else article_context
    
    if main_content:
        text_blocks = []
        if article_title:
            text_blocks.append(f"Title: {article_title.strip()}")
        if extracted_content and extracted_content.strip():
            text_blocks.append(f"Key Content:\n{extracted_content.strip()}")
        elif article_context and article_context.strip():
            text_blocks.append(f"Content:\n{article_context.strip()[:2000]}")
        embedding_text = "\n\n".join(text_blocks) if text_blocks else main_content
    else:
        # No article content - use event metadata
        embedding_text = f"News event: {event_category}. Region: {region}. Country: {country_code or 'Unknown'}. Sentiment: {sentiment_category}. Source: {source_url or 'Unknown'}"
    
    # Parse article tags
    article_tags = doc.get('article_tags', [])
    if isinstance(article_tags, str):
        try:
            article_tags = json.loads(article_tags)
        except:
            article_tags = []
    
    # Get company tags
    company_tags = doc.get('company_tags', {})
    
    # Create metadata matching gold_pipeline format
    metadata = {
        "event_id": str(doc.get('event_id', '')),
        "event_date": str(doc.get('event_date', '')),
        "timestamp_added": str(doc.get('timestamp_added', '')),
        "event_category": str(doc.get('event_category', '')),
        "sentiment_category": str(doc.get('sentiment_category', '')),
        "region": str(doc.get('region', '')),
        "country_code": str(doc.get('country_code', '')),
        "actor1_country": str(doc.get('actor1_country', '') or ''),
        "actor2_country": str(doc.get('actor2_country', '') or ''),
        "avg_tone": float(doc.get('avg_tone', 0.0) or 0.0),
        "goldstein_scale": float(doc.get('goldstein_scale', 0.0) or 0.0),
        "article_title": str(article_title or ''),
        "article_content": str(article_context or ''),
        "extracted_content": str(extracted_content or ''),
        "article_tags": article_tags,
        "source_url": str(source_url or ''),
        "num_mentions": int(doc.get('num_mentions', 0) or 0),
        "num_articles": int(doc.get('num_articles', 0) or 0),
        "latitude": float(doc.get('latitude', 0.0) or 0.0),
        "longitude": float(doc.get('longitude', 0.0) or 0.0),
        # Company categorization fields
        "has_company_mention": company_tags.get('has_company_mention', False),
        "primary_tickers": company_tags.get('primary_tickers', []),
        "all_tickers": company_tags.get('all_tickers', []),
        "sectors": company_tags.get('sectors', []),
        "company_ids": company_tags.get('company_ids', []),
        "company_tickers": company_tags.get('company_tickers', []),
        "company_names": company_tags.get('company_names', []),
        "markets": company_tags.get('markets', []),
        "primary_company_ids": company_tags.get('primary_company_ids', []),
        "related_company_ids": company_tags.get('related_company_ids', []),
    }
    
    return {
        "text": embedding_text,
        "metadata": metadata,
    }
