import os
import sys
import json
import time
import yaml
import hashlib
import argparse
import logging
from pathlib import Path
from datetime import datetime, timedelta
from typing import List, Dict, Optional
from dataclasses import dataclass

import pandas as pd
from curl_cffi import requests as crequests
from rapidfuzz import fuzz, process
from confluent_kafka import Producer

# Logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger("NSE_Fetcher")


@dataclass
class Config:
    """Configuration from YAML"""
    stocks: List[str]
    csv_dir: str
    pdf_dir: str
    fuzzy_threshold: int
    filter_keywords: Dict
    kafka_broker: str
    
    @classmethod
    def from_yaml(cls, path: str):
        with open(path) as f:
            cfg = yaml.safe_load(f)
        
        return cls(
            stocks=cfg['data']['stocks'],
            csv_dir=cfg['filings']['csv_dir'],
            pdf_dir=cfg['filings']['pdf_dir'],
            fuzzy_threshold=cfg['filings'].get('fuzzy_threshold', 70),
            filter_keywords=cfg['filings']['filter_keywords'],
            kafka_broker=os.getenv('KAFKA_BROKER', 'localhost:9092')
        )


class StateManager:
    """Manages last fetch timestamps per stock"""
    
    def __init__(self, state_file: str = "data/fetcher_state.json"):
        self.state_file = Path(state_file)
        self.state_file.parent.mkdir(parents=True, exist_ok=True)
        self.state = self._load()
    
    def _load(self) -> Dict:
        if self.state_file.exists():
            try:
                with open(self.state_file) as f:
                    return json.load(f)
            except:
                pass
        return {}
    
    def _save(self):
        with open(self.state_file, 'w') as f:
            json.dump(self.state, f, indent=2)
    
    def get_last_fetch(self, stock: str) -> Optional[datetime]:
        """Get last fetch time for stock"""
        ts = self.state.get(stock)
        if ts:
            try:
                return datetime.fromisoformat(ts)
            except:
                pass
        return None
    
    def update_fetch(self, stock: str):
        """Update last fetch time to now"""
        self.state[stock] = datetime.now().isoformat()
        self._save()


class FuzzyMatcher:
    """Fuzzy matching for filing categories"""
    
    def __init__(self, filter_keywords: Dict, threshold: int = 70):
        self.threshold = threshold
        self.keywords = []
        self.keyword_to_category = {}
        
        for category, info in filter_keywords.items():
            for kw in info.get('keywords', []):
                kw_lower = kw.lower()
                self.keywords.append(kw_lower)
                self.keyword_to_category[kw_lower] = category
    
    def match(self, text: str) -> List[str]:
        """Return matched categories for text"""
        if not text:
            return []
        
        text_lower = text.lower()
        matched = set()
        
        # Exact substring match
        for kw in self.keywords:
            if kw in text_lower:
                matched.add(self.keyword_to_category[kw])
        
        # Fuzzy match if no exact matches
        if not matched:
            result = process.extractOne(
                text_lower, 
                self.keywords, 
                scorer=fuzz.partial_ratio
            )
            if result and result[1] >= self.threshold:
                matched.add(self.keyword_to_category[result[0]])
        
        return list(matched)


class NSESession:
    """NSE browser session with cookies"""
    
    def __init__(self):
        self.base_url = "https://www.nseindia.com"
        self.session = crequests.Session(impersonate="chrome110")
        self.headers = {
            "authority": "www.nseindia.com",
            "accept": "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
            "referer": "https://www.nseindia.com/",
            "user-agent": "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36"
        }
        self.session.headers.update(self.headers)
        self._init_cookies()
    
    def _init_cookies(self):
        try:
            self.session.get(self.base_url, timeout=10)
        except:
            pass
    
    def get(self, endpoint: str, params: dict = None):
        url = f"{self.base_url}{endpoint}" if endpoint.startswith("/") else endpoint
        try:
            return self.session.get(url, params=params, timeout=20)
        except Exception as e:
            logger.error(f"Request error: {e}")
            return None


class NSEFetcher:
    """Fetch filings from NSE"""
    
    def __init__(self, session: NSESession, matcher: FuzzyMatcher, pdf_dir: str):
        self.session = session
        self.matcher = matcher
        self.pdf_dir = Path(pdf_dir)
        self.pdf_dir.mkdir(parents=True, exist_ok=True)
    
    def fetch_new_filings(self, stock: str, start_date: datetime) -> List[Dict]:
        """Fetch filings since start_date"""
        end_date = datetime.now()
        
        if start_date >= end_date:
            return []
        
        logger.info(f"{stock}: Fetching from {start_date.date()} to {end_date.date()}")
        
        current = start_date
        all_items = []
        
        while current < end_date:
            next_step = min(current + timedelta(days=90), end_date)
            
            params = {
                'index': 'equities',
                'symbol': stock,
                'from_date': current.strftime("%d-%m-%Y"),
                'to_date': next_step.strftime("%d-%m-%Y")
            }
            
            resp = self.session.get('/api/corporate-announcements', params=params)
            
            if resp and resp.status_code == 200:
                try:
                    data = resp.json()
                    if isinstance(data, list):
                        all_items.extend(data)
                except:
                    pass
            
            current = next_step
            time.sleep(0.3)  # Rate limit
        
        return all_items
    
    def process_filing(self, stock: str, item: Dict) -> Optional[Dict]:
        """Process single filing: match categories, download PDF"""
        timestamp = item.get('an_dt', '')
        subject = item.get('subject', '')
        desc = item.get('desc', '')
        pdf_name = item.get('attchmntFile', '')
        
        if not timestamp or not pdf_name or pdf_name == '-':
            return None
        
        # Category matching
        categories = self.matcher.match(f"{subject} {desc}")
        
        # Extract filename from URL or use as-is
        if pdf_name.startswith('http'):
            # Full URL provided (new NSE API format)
            url = pdf_name
            filename = pdf_name.split('/')[-1]
            logger.debug(f"Full URL format: {filename}")
        else:
            # Just filename provided (old format)
            url = f"https://nsearchives.nseindia.com/corporate/{pdf_name}"
            filename = pdf_name
            logger.debug(f"Filename format: {filename}")
        
        logger.info(f"Filing: {subject[:50]} | Categories: {categories}")
        
        # Download PDF
        stock_pdf_dir = self.pdf_dir / stock
        stock_pdf_dir.mkdir(exist_ok=True)
        
        pdf_path = stock_pdf_dir / filename
        
        if not pdf_path.exists():
            try:
                r = self.session.session.get(url, timeout=15)
                if r.status_code == 200:
                    with open(pdf_path, 'wb') as f:
                        f.write(r.content)
                    logger.info(f"✓ Downloaded: {filename}")
                else:
                    logger.warning(f"✗ PDF download failed: {filename} (HTTP {r.status_code})")
                    return None
            except Exception as e:
                logger.error(f"✗ Download exception for {filename}: {e}")
                return None
        else:
            logger.debug(f"PDF already exists: {filename}")
        
        # Create filing record
        filing_id = hashlib.md5(filename.encode()).hexdigest()[:12]
        
        return {
            'filing_id': filing_id,
            'stock': stock,
            'pdf_path': str(pdf_path),
            'timestamp': timestamp,
            'subject': subject,
            'desc': desc,
            'categories': json.dumps(categories),
            'source_pdf': filename,
            'source_url': url if pdf_name.startswith('http') else f"https://nsearchives.nseindia.com/corporate/{pdf_name}"
        }


class KafkaProducerWrapper:
    """Kafka producer for raw filings"""
    
    def __init__(self, broker: str):
        self.producer = Producer({
            'bootstrap.servers': broker,
            'compression.type': 'snappy',
            'acks': 'all',
            'retries': 10,
            'enable.idempotence': True
        })
        self.topic = 'raw-filings'
    
    def produce(self, filing: Dict):
        """Produce filing to Kafka"""
        key = filing['filing_id'].encode('utf-8')
        value = json.dumps(filing).encode('utf-8')
        
        self.producer.produce(
            self.topic,
            key=key,
            value=value,
            callback=self._delivery_callback
        )
    
    def _delivery_callback(self, err, msg):
        if err:
            logger.error(f"Kafka delivery failed: {err}")
        else:
            logger.debug(f"Delivered to {msg.topic()} [{msg.partition()}]")
    
    def flush(self):
        self.producer.flush()


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('--config', default='config.yaml')
    parser.add_argument('--stock', help='Process single stock')
    parser.add_argument('--test', action='store_true', help='Test mode (7 days only)')
    parser.add_argument('--from-today', action='store_true', help='Only fetch from today (skip historical data)')
    args = parser.parse_args()
    
    # Load config
    config = Config.from_yaml(args.config)
    
    # Initialize components
    state_mgr = StateManager()
    matcher = FuzzyMatcher(config.filter_keywords, config.fuzzy_threshold)
    session = NSESession()
    fetcher = NSEFetcher(session, matcher, config.pdf_dir)
    kafka_producer = KafkaProducerWrapper(config.kafka_broker)
    
    # Determine stocks to process
    stocks = [args.stock] if args.stock else config.stocks
    
    logger.info(f"Starting NSE Fetcher for {len(stocks)} stocks")
    logger.info(f"Kafka broker: {config.kafka_broker}")
    
    total_new = 0
    total_processed = 0
    total_failed = 0
    
    for stock in stocks:
        logger.info(f"\n{'='*50}")
        logger.info(f"Processing: {stock}")
        logger.info(f"{'='*50}")
        
        # Determine start date
        if args.test:
            start_date = datetime.now() - timedelta(days=7)
            logger.info(f"Test mode: fetching last 7 days")
        elif args.from_today:
            # Only fetch from today onwards (for users with existing historical data)
            start_date = datetime.now().replace(hour=0, minute=0, second=0, microsecond=0)
            logger.info(f"From-today mode: fetching from {start_date.date()}")
        else:
            last_fetch = state_mgr.get_last_fetch(stock)
            if last_fetch:
                start_date = last_fetch + timedelta(hours=1)
                logger.info(f"Resuming from: {start_date}")
            else:
                start_date = datetime.now() - timedelta(days=365)
                logger.info(f"First run, fetching last year")
        
        # Fetch filings
        raw_items = fetcher.fetch_new_filings(stock, start_date)
        logger.info(f"Found {len(raw_items)} raw filings")
        
        # Debug: show first filing structure
        if raw_items and logger.level <= logging.INFO:
            logger.info(f"Sample filing keys: {list(raw_items[0].keys())}")
            logger.info(f"Sample PDF name: {raw_items[0].get('attchmntFile', 'N/A')}")
        
        # Process and produce
        new_count = 0
        failed_count = 0
        for item in raw_items:
            filing = fetcher.process_filing(stock, item)
            if filing:
                kafka_producer.produce(filing)
                new_count += 1
            else:
                failed_count += 1
        
        kafka_producer.flush()
        
        # Update state and log results
        if new_count > 0:
            state_mgr.update_fetch(stock)
            logger.info(f"✓ Produced {new_count} filings to Kafka")
            total_new += new_count
        else:
            logger.info(f"No new filings produced")
        
        if failed_count > 0:
            logger.warning(f"✗ {failed_count} filings failed (likely PDF download issues)")
        
        total_processed += len(raw_items)
        total_failed += failed_count
    
    logger.info(f"\n{'='*50}")
    logger.info(f"SUMMARY")
    logger.info(f"{'='*50}")
    logger.info(f"Total filings found: {total_processed}")
    logger.info(f"✓ Successfully produced: {total_new}")
    logger.info(f"✗ Failed to process: {total_failed}")
    logger.info(f"{'='*50}")


if __name__ == "__main__":
    main()