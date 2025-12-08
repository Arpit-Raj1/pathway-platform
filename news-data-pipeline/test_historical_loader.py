#!/usr/bin/env python3
"""
Test script for historical data loader.

Usage:
    python test_historical_loader.py
"""

import os
import sys
import logging

# Add parent directory to path
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from historical_data_loader import HistoricalDataLoader, convert_to_pathway_document

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s - %(name)s - %(levelname)s - %(message)s"
)
logger = logging.getLogger(__name__)


def test_loader():
    """Test the historical data loader."""
    
    # Configuration
    gdrive_url = "https://drive.google.com/file/d/1IAf0Mb8iQ5k_WFaP29F12I7GqxqjN4A7/view?usp=sharing"
    download_dir = "./historical_data_test"
    
    logger.info("=" * 60)
    logger.info("TESTING HISTORICAL DATA LOADER")
    logger.info("=" * 60)
    
    # Initialize loader
    loader = HistoricalDataLoader(
        gdrive_url=gdrive_url,
        download_dir=download_dir,
        force_redownload=False,
    )
    
    # Test preparation
    logger.info("\n1. Testing data preparation...")
    if loader.prepare_data():
        logger.info("✓ Data preparation successful")
    else:
        logger.error("✗ Data preparation failed")
        return False
    
    # Test file listing
    logger.info("\n2. Testing file listing...")
    files = loader.list_data_files()
    logger.info(f"✓ Found {len(files):,} JSONL files")
    
    if files:
        logger.info(f"  First file: {files[0]}")
        logger.info(f"  Last file: {files[-1]}")
    
    # Test loading a single file
    if files:
        logger.info("\n3. Testing single file loading...")
        test_file = files[0]
        docs = loader.load_documents_from_file(test_file)
        logger.info(f"✓ Loaded {len(docs)} documents from {test_file.name}")
        
        if docs:
            logger.info(f"\n4. Testing document conversion...")
            converted = convert_to_pathway_document(docs[0])
            logger.info(f"✓ Converted document:")
            logger.info(f"  Text length: {len(converted['text'])} chars")
            logger.info(f"  Metadata keys: {list(converted['metadata'].keys())}")
            logger.info(f"  Event ID: {converted['metadata'].get('event_id', 'N/A')}")
            logger.info(f"  Has company mention: {converted['metadata'].get('has_company_mention', False)}")
            if converted['metadata'].get('has_company_mention'):
                logger.info(f"  Companies: {converted['metadata'].get('company_tickers', [])}")
    
    # Test loading with limits
    logger.info("\n5. Testing limited loading (max 10 files)...")
    limited_docs = loader.load_all_documents(max_files=10)
    logger.info(f"✓ Loaded {len(limited_docs):,} documents from 10 files")
    
    # Statistics
    if limited_docs:
        with_companies = sum(
            1 for doc in limited_docs
            if doc['metadata'].get('has_company_mention', False)
        )
        logger.info(f"  Documents with companies: {with_companies:,}")
        logger.info(f"  Documents without companies: {(len(limited_docs) - with_companies):,}")
    
    logger.info("\n" + "=" * 60)
    logger.info("✓ ALL TESTS PASSED")
    logger.info("=" * 60)
    
    return True


if __name__ == "__main__":
    try:
        success = test_loader()
        sys.exit(0 if success else 1)
    except Exception as e:
        logger.error(f"Test failed with error: {e}", exc_info=True)
        sys.exit(1)
