#!/usr/bin/env python3
"""
Pathway Vector Store Query Script - Test and query the GDELT news vector database

By default, connects to the dedicated read-only serving container on port 8766.
You can also connect to the ingestion pipeline on port 8765 using environment variables.

Usage:
    python pathway_query.py                          # Run all tests
    python pathway_query.py --count                  # Get collection count
    python pathway_query.py --sample 5               # Get 5 sample records
    python pathway_query.py --search "AI news"       # Semantic search
    python pathway_query.py --search "AI" --k 10     # Semantic search with k results
    
    # Connect to ingestion pipeline instead of serving container:
    VECTOR_STORE_PORT=8765 python pathway_query.py
"""

import argparse
import json
import os
import sys
from typing import List, Dict, Optional

import requests

# Configuration - defaults to the dedicated read-only serving container
VECTOR_STORE_HOST = os.environ.get('VECTOR_STORE_HOST', 'localhost')
VECTOR_STORE_PORT = int(os.environ.get('VECTOR_STORE_PORT', 8765))  # Serving container port
BASE_URL = f"http://{VECTOR_STORE_HOST}:{VECTOR_STORE_PORT}"


class PathwayVectorStoreClient:
    """
    Client for querying Pathway VectorStoreServer.
    
    Provides methods to:
    - Retrieve similar documents by query
    - Get statistics about indexed documents
    - List all indexed documents with metadata
    """
    
    def __init__(self, host: str = 'localhost', port: int = 8765, timeout: int = 60):
        self.host = host
        self.port = port
        self.base_url = f"http://{host}:{port}"
        self.timeout = timeout
    
    def retrieve(
        self,
        query: str,
        k: int = 5,
        metadata_filter: Optional[str] = None,
        filepath_globpattern: Optional[str] = None
    ) -> List[Dict]:
        """
        Retrieve documents similar to the query.
        
        Args:
            query: Text query for similarity search
            k: Number of results to return
            metadata_filter: JMESPath expression to filter by metadata
            filepath_globpattern: Glob pattern to filter by file path
        
        Returns:
            List of matching documents with content and metadata
        """
        payload = {
            "query": query,
            "k": k,
        }
        
        if metadata_filter:
            payload["metadata_filter"] = metadata_filter
        if filepath_globpattern:
            payload["filepath_globpattern"] = filepath_globpattern
        
        response = requests.post(
            f"{self.base_url}/v1/retrieve",
            json=payload,
            timeout=self.timeout
        )
        response.raise_for_status()
        return response.json()
    
    def get_statistics(self) -> Dict:
        """
        Get statistics about the indexed documents.
        
        Returns:
            Dict with count and last update time
        """
        response = requests.post(
            f"{self.base_url}/v1/statistics",
            json={},
            timeout=self.timeout
        )
        response.raise_for_status()
        return response.json()
    
    def list_inputs(
        self,
        metadata_filter: Optional[str] = None,
        filepath_globpattern: Optional[str] = None
    ) -> List[Dict]:
        """
        List all indexed documents with their metadata.
        
        Args:
            metadata_filter: JMESPath expression to filter by metadata
            filepath_globpattern: Glob pattern to filter by file path
        
        Returns:
            List of document metadata objects
        """
        payload = {}
        if metadata_filter:
            payload["metadata_filter"] = metadata_filter
        if filepath_globpattern:
            payload["filepath_globpattern"] = filepath_globpattern
        
        response = requests.post(
            f"{self.base_url}/v1/inputs",
            json=payload,
            timeout=self.timeout
        )
        response.raise_for_status()
        return response.json()


def check_connection() -> bool:
    """Check if Pathway Vector Store is reachable"""
    try:
        client = PathwayVectorStoreClient(VECTOR_STORE_HOST, VECTOR_STORE_PORT)
        client.get_statistics()
        print(f"✅ Connected to Pathway Vector Store at {VECTOR_STORE_HOST}:{VECTOR_STORE_PORT}")
        return True
    except Exception as e:
        print(f"❌ Failed to connect to Pathway Vector Store: {e}")
        return False


def get_statistics() -> Dict:
    """Get vector store statistics"""
    client = PathwayVectorStoreClient(VECTOR_STORE_HOST, VECTOR_STORE_PORT)
    
    try:
        stats = client.get_statistics()
        # Handle both possible field names
        count = stats.get('file_count', stats.get('count', 'N/A'))
        last_update = stats.get('last_indexed', stats.get('last_update', stats.get('last_modified', 'N/A')))
        print(f"\n📊 Vector Store Statistics:")
        print(f"   Documents count: {count}")
        print(f"   Last update: {last_update}")
        return stats
    except Exception as e:
        print(f"❌ Error getting statistics: {e}")
        return {}


def get_sample_records(limit: int = 5) -> List[Dict]:
    """Fetch sample records from the vector store using a generic search query"""
    client = PathwayVectorStoreClient(VECTOR_STORE_HOST, VECTOR_STORE_PORT)
    
    try:
        # Use retrieve with a generic query to get sample documents
        # The list_inputs endpoint doesn't return document metadata in Pathway VectorStoreServer
        # when documents are created inline (e.g., from Kafka streams)
        results = client.retrieve(query="news event", k=limit)
        
        print(f"\n📄 Sample Records ({len(results)} items):")
        print("=" * 80)
        
        records = []
        for i, result in enumerate(results, 1):
            # Parse the result - Pathway returns list of dicts with 'text', 'metadata', and 'dist'
            if isinstance(result, dict):
                metadata = result.get('metadata', {})
            else:
                metadata = {}
            
            record = {
                "title": metadata.get("article_title") or "N/A",
                "event_id": metadata.get("event_id"),
                "event_date": metadata.get("event_date"),
                "event_category": metadata.get("event_category"),
                "sentiment": metadata.get("sentiment_category"),
                "region": metadata.get("region"),
                "source_url": metadata.get("source_url"),
                "primary_tickers": metadata.get("primary_tickers", []),
                "sectors": metadata.get("sectors", []),
            }
            records.append(record)
            
            title = record['title']
            print(f"\n[{i}] Event ID: {record['event_id']}")
            print(f"    Title: {title[:100]}..." if len(str(title)) > 100 else f"    Title: {title}")
            print(f"    Date: {record['event_date']}")
            print(f"    Category: {record['event_category']}")
            print(f"    Sentiment: {record['sentiment']}")
            print(f"    Region: {record['region']}")
            print(f"    Primary Tickers: {record['primary_tickers']}")
            print(f"    Sectors: {record['sectors']}")
            url = record['source_url']
            print(f"    URL: {url[:80]}..." if url and len(str(url)) > 80 else f"    URL: {url}")
        
        return records
    
    except Exception as e:
        print(f"❌ Error fetching records: {e}")
        return []


def semantic_search(query: str, limit: int = 5) -> List[Dict]:
    """Perform semantic search on the vector store"""
    client = PathwayVectorStoreClient(VECTOR_STORE_HOST, VECTOR_STORE_PORT)
    
    print(f"\n🔍 Semantic Search: '{query}'")
    print("=" * 80)
    
    try:
        results = client.retrieve(query=query, k=limit)
        
        print(f"\n   Found {len(results)} results:")
        
        records = []
        for i, result in enumerate(results, 1):
            # Parse the result - Pathway returns list of dicts with 'text' and 'metadata'
            if isinstance(result, dict):
                text = result.get('text', result.get('content', ''))
                metadata = result.get('metadata', result)
            else:
                text = str(result)
                metadata = {}
            
            record = {
                "text": text,
                "title": metadata.get("article_title", "N/A"),
                "event_id": metadata.get("event_id"),
                "event_date": metadata.get("event_date"),
                "event_category": metadata.get("event_category"),
                "sentiment": metadata.get("sentiment_category"),
                "region": metadata.get("region"),
                "source_url": metadata.get("source_url"),
                "primary_tickers": metadata.get("primary_tickers", []),
                "sectors": metadata.get("sectors", []),
            }
            records.append(record)
            
            title = record['title']
            print(f"\n[{i}] Title: {title[:80]}..." if len(str(title)) > 80 else f"\n[{i}] Title: {title}")
            print(f"    Event ID: {record['event_id']}")
            print(f"    Date: {record['event_date']}")
            print(f"    Category: {record['event_category']}")
            print(f"    Sentiment: {record['sentiment']}")
            print(f"    Region: {record['region']}")
            print(f"    Tickers: {record['primary_tickers']}")
            
            # Show snippet of text
            text_preview = record['text'][:200] + '...' if len(record['text']) > 200 else record['text']
            print(f"    Preview: {text_preview}")
        
        return records
    
    except Exception as e:
        print(f"❌ Error during search: {e}")
        return []


def search_by_ticker(ticker: str, limit: int = 10) -> List[Dict]:
    """
    Search for news related to a specific company ticker.
    Uses semantic search with the ticker name and metadata filter.
    """
    client = PathwayVectorStoreClient(VECTOR_STORE_HOST, VECTOR_STORE_PORT)
    
    print(f"\n🏢 Ticker Search: '{ticker}'")
    print("=" * 80)
    
    try:
        # Use retrieve with metadata filter for primary_tickers containing the ticker
        # JMESPath filter for primary_tickers containing the ticker
        metadata_filter = f"contains(primary_tickers || `[]`, '{ticker.upper()}')"
        
        # Search with the ticker as query and apply metadata filter
        results = client.retrieve(
            query=f"{ticker} company news stock",
            k=limit,
            metadata_filter=metadata_filter
        )
        
        print(f"\n   Found {len(results)} news items for ticker {ticker.upper()}:")
        
        records = []
        for i, result in enumerate(results, 1):
            metadata = result.get('metadata', {}) if isinstance(result, dict) else {}
            record = {
                "title": metadata.get("article_title") or "N/A",
                "event_id": metadata.get("event_id"),
                "event_date": metadata.get("event_date"),
                "event_category": metadata.get("event_category"),
                "sentiment": metadata.get("sentiment_category"),
                "region": metadata.get("region"),
                "source_url": metadata.get("source_url"),
                "primary_tickers": metadata.get("primary_tickers", []),
                "sectors": metadata.get("sectors", []),
            }
            records.append(record)
            
            title = record['title']
            print(f"\n[{i}] Title: {title[:80]}..." if len(str(title)) > 80 else f"\n[{i}] Title: {title}")
            print(f"    Date: {record['event_date']}")
            print(f"    Sentiment: {record['sentiment']}")
            print(f"    Tickers: {record['primary_tickers']}")
        
        return records
    
    except Exception as e:
        print(f"❌ Error during ticker search: {e}")
        return []


def search_by_sector(sector: str, limit: int = 10) -> List[Dict]:
    """
    Search for news related to a specific sector.
    Uses semantic search with the sector name and metadata filter.
    """
    client = PathwayVectorStoreClient(VECTOR_STORE_HOST, VECTOR_STORE_PORT)
    
    print(f"\n📈 Sector Search: '{sector}'")
    print("=" * 80)
    
    try:
        # Use retrieve with metadata filter for sectors
        metadata_filter = f"contains(sectors || `[]`, '{sector}')"
        
        results = client.retrieve(
            query=f"{sector} industry news",
            k=limit,
            metadata_filter=metadata_filter
        )
        
        print(f"\n   Found {len(results)} news items for sector '{sector}':")
        
        records = []
        for i, result in enumerate(results, 1):
            metadata = result.get('metadata', {}) if isinstance(result, dict) else {}
            record = {
                "title": metadata.get("article_title") or "N/A",
                "event_id": metadata.get("event_id"),
                "event_date": metadata.get("event_date"),
                "primary_tickers": metadata.get("primary_tickers", []),
                "sectors": metadata.get("sectors", []),
            }
            records.append(record)
            
            title = record['title']
            print(f"\n[{i}] Title: {title[:80]}..." if len(str(title)) > 80 else f"\n[{i}] Title: {title}")
            print(f"    Tickers: {record['primary_tickers']}")
        
        return records
    
    except Exception as e:
        print(f"❌ Error during sector search: {e}")
        return []


def run_all_tests():
    """Run comprehensive tests"""
    print("\n" + "=" * 80)
    print("PATHWAY VECTOR STORE - GDELT NEWS DATABASE")
    print("=" * 80)
    
    # Test connection
    if not check_connection():
        print("\n⚠️  Cannot proceed without connection to Vector Store")
        return
    
    # Get statistics
    get_statistics()
    
    # Get samples
    get_sample_records(3)
    
    # Semantic search
    semantic_search("AI technology investments", 3)
    
    print("\n" + "=" * 80)
    print("Tests completed!")
    print("=" * 80)


def main():
    global VECTOR_STORE_HOST, VECTOR_STORE_PORT, BASE_URL
    
    parser = argparse.ArgumentParser(
        description="Query the Pathway Vector Store for GDELT news"
    )
    parser.add_argument('--count', action='store_true', help='Get document count')
    parser.add_argument('--sample', type=int, help='Get N sample records')
    parser.add_argument('--search', type=str, help='Semantic search query')
    parser.add_argument('--k', type=int, default=5, help='Number of results for search')
    parser.add_argument('--ticker', type=str, help='Search by ticker symbol')
    parser.add_argument('--sector', type=str, help='Search by sector')
    parser.add_argument('--host', type=str, default=None, help='Vector store host')
    parser.add_argument('--port', type=int, default=None, help='Vector store port')
    
    args = parser.parse_args()
    
    # Update global settings if provided
    if args.host:
        VECTOR_STORE_HOST = args.host
    if args.port:
        VECTOR_STORE_PORT = args.port
    BASE_URL = f"http://{VECTOR_STORE_HOST}:{VECTOR_STORE_PORT}"
    
    if args.count:
        get_statistics()
    elif args.sample:
        get_sample_records(args.sample)
    elif args.search:
        semantic_search(args.search, args.k)
    elif args.ticker:
        search_by_ticker(args.ticker, args.k)
    elif args.sector:
        search_by_sector(args.sector, args.k)
    else:
        run_all_tests()


if __name__ == "__main__":
    main()
