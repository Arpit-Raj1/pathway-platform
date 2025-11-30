#!/usr/bin/env python3
"""
Qdrant Query Script - Test and query the GDELT news vector database

Usage:
    python qdrant_query.py                     # Run all tests
    python qdrant_query.py --count             # Get collection count
    python qdrant_query.py --sample 5          # Get 5 sample records
    python qdrant_query.py --search "AI news"  # Semantic search
    python qdrant_query.py --ticker INFY       # Query by ticker
"""

import argparse
import json
import os
import sys
from typing import List, Dict, Optional

from qdrant_client import QdrantClient
from qdrant_client.models import Filter, FieldCondition, MatchAny, MatchValue
from sentence_transformers import SentenceTransformer

# Configuration
QDRANT_HOST = os.environ.get('QDRANT_HOST', 'localhost')
QDRANT_PORT = int(os.environ.get('QDRANT_PORT', 6333))
COLLECTION_NAME = os.environ.get('QDRANT_COLLECTION', 'gdelt_news_events')
EMBEDDING_MODEL = os.environ.get('EMBEDDING_MODEL', 'all-MiniLM-L6-v2')


def get_client() -> QdrantClient:
    """Create and return Qdrant client"""
    return QdrantClient(host=QDRANT_HOST, port=QDRANT_PORT)


def check_connection() -> bool:
    """Check if Qdrant is reachable"""
    try:
        client = get_client()
        client.get_collections()
        print(f"✅ Connected to Qdrant at {QDRANT_HOST}:{QDRANT_PORT}")
        return True
    except Exception as e:
        print(f"❌ Failed to connect to Qdrant: {e}")
        return False


def get_collection_info() -> Dict:
    """Get collection info and stats"""
    client = get_client()
    
    try:
        collection_info = client.get_collection(COLLECTION_NAME)
        print(f"\n📊 Collection: {COLLECTION_NAME}")
        print(f"   Points count: {collection_info.points_count}")
        print(f"   Vectors count: {collection_info.vectors_count}")
        print(f"   Status: {collection_info.status}")
        print(f"   Vector size: {collection_info.config.params.vectors.size}")
        print(f"   Distance: {collection_info.config.params.vectors.distance}")
        
        return {
            "name": COLLECTION_NAME,
            "points_count": collection_info.points_count,
            "vectors_count": collection_info.vectors_count,
            "status": str(collection_info.status),
        }
    except Exception as e:
        print(f"❌ Collection '{COLLECTION_NAME}' not found or error: {e}")
        
        # List available collections
        collections = client.get_collections().collections
        if collections:
            print(f"\n📋 Available collections:")
            for c in collections:
                print(f"   - {c.name}")
        else:
            print("   No collections found.")
        return {}


def get_sample_records(limit: int = 5) -> List[Dict]:
    """Fetch sample records from the collection"""
    client = get_client()
    
    try:
        results, _ = client.scroll(
            collection_name=COLLECTION_NAME,
            limit=limit,
            with_payload=True,
            with_vectors=False
        )
        
        print(f"\n📄 Sample Records ({len(results)} items):")
        print("=" * 80)
        
        records = []
        for i, point in enumerate(results, 1):
            payload = point.payload
            record = {
                "id": point.id,
                "event_id": payload.get("event_id"),
                "title": payload.get("article_title", "N/A"),
                "event_date": payload.get("event_date"),
                "event_category": payload.get("event_category"),
                "sentiment": payload.get("sentiment_category"),
                "region": payload.get("region"),
                "source_url": payload.get("source_url"),
                "company_tickers": payload.get("company_tickers", []),
                "primary_tickers": payload.get("primary_tickers", []),
                "sectors": payload.get("sectors", []),
            }
            records.append(record)
            
            print(f"\n[{i}] ID: {point.id}")
            print(f"    Event ID: {record['event_id']}")
            print(f"    Title: {record['title'][:100]}..." if len(record['title']) > 100 else f"    Title: {record['title']}")
            print(f"    Date: {record['event_date']}")
            print(f"    Category: {record['event_category']}")
            print(f"    Sentiment: {record['sentiment']}")
            print(f"    Region: {record['region']}")
            print(f"    Tickers: {record['company_tickers']}")
            print(f"    Primary Tickers: {record['primary_tickers']}")
            print(f"    Sectors: {record['sectors']}")
            print(f"    URL: {record['source_url'][:80]}..." if record['source_url'] and len(record['source_url']) > 80 else f"    URL: {record['source_url']}")
        
        return records
    
    except Exception as e:
        print(f"❌ Error fetching records: {e}")
        return []


def semantic_search(query: str, limit: int = 5) -> List[Dict]:
    """Perform semantic search on the collection"""
    client = get_client()
    
    print(f"\n🔍 Semantic Search: '{query}'")
    print("=" * 80)
    
    try:
        # Load embedding model
        print(f"   Loading embedding model: {EMBEDDING_MODEL}")
        model = SentenceTransformer(EMBEDDING_MODEL)
        
        # Generate query embedding
        query_embedding = model.encode(query).tolist()
        
        # Search
        results = client.search(
            collection_name=COLLECTION_NAME,
            query_vector=query_embedding,
            limit=limit,
            with_payload=True
        )
        
        print(f"\n   Found {len(results)} results:\n")
        
        records = []
        for i, point in enumerate(results, 1):
            payload = point.payload
            record = {
                "id": point.id,
                "score": point.score,
                "title": payload.get("article_title", "N/A"),
                "event_date": payload.get("event_date"),
                "sentiment": payload.get("sentiment_category"),
                "content_preview": payload.get("article_content", "")[:200],
                "tickers": payload.get("company_tickers", []),
            }
            records.append(record)
            
            print(f"[{i}] Score: {point.score:.4f}")
            print(f"    Title: {record['title'][:100]}..." if len(record['title']) > 100 else f"    Title: {record['title']}")
            print(f"    Date: {record['event_date']} | Sentiment: {record['sentiment']}")
            print(f"    Tickers: {record['tickers']}")
            print(f"    Content: {record['content_preview']}...")
            print()
        
        return records
    
    except Exception as e:
        print(f"❌ Error during search: {e}")
        return []


def query_by_ticker(ticker: str, limit: int = 5) -> List[Dict]:
    """Query records by company ticker"""
    client = get_client()
    
    print(f"\n🏢 Query by Ticker: '{ticker}'")
    print("=" * 80)
    
    try:
        results, _ = client.scroll(
            collection_name=COLLECTION_NAME,
            scroll_filter=Filter(
                must=[
                    FieldCondition(
                        key="company_tickers",
                        match=MatchAny(any=[ticker.upper()])
                    )
                ]
            ),
            limit=limit,
            with_payload=True,
            with_vectors=False
        )
        
        print(f"\n   Found {len(results)} results:\n")
        
        records = []
        for i, point in enumerate(results, 1):
            payload = point.payload
            record = {
                "id": point.id,
                "title": payload.get("article_title", "N/A"),
                "event_date": payload.get("event_date"),
                "sentiment": payload.get("sentiment_category"),
                "primary_tickers": payload.get("primary_tickers", []),
                "sectors": payload.get("sectors", []),
            }
            records.append(record)
            
            print(f"[{i}] {record['title'][:80]}...")
            print(f"    Date: {record['event_date']} | Sentiment: {record['sentiment']}")
            print(f"    Primary Tickers: {record['primary_tickers']} | Sectors: {record['sectors']}")
            print()
        
        return records
    
    except Exception as e:
        print(f"❌ Error querying by ticker: {e}")
        return []


def query_by_sector(sector: str, limit: int = 5) -> List[Dict]:
    """Query records by sector"""
    client = get_client()
    
    print(f"\n🏭 Query by Sector: '{sector}'")
    print("=" * 80)
    
    try:
        results, _ = client.scroll(
            collection_name=COLLECTION_NAME,
            scroll_filter=Filter(
                must=[
                    FieldCondition(
                        key="sectors",
                        match=MatchAny(any=[sector])
                    )
                ]
            ),
            limit=limit,
            with_payload=True,
            with_vectors=False
        )
        
        print(f"\n   Found {len(results)} results:\n")
        
        records = []
        for i, point in enumerate(results, 1):
            payload = point.payload
            record = {
                "id": point.id,
                "title": payload.get("article_title", "N/A"),
                "event_date": payload.get("event_date"),
                "tickers": payload.get("company_tickers", []),
            }
            records.append(record)
            
            print(f"[{i}] {record['title'][:80]}...")
            print(f"    Date: {record['event_date']} | Tickers: {record['tickers']}")
            print()
        
        return records
    
    except Exception as e:
        print(f"❌ Error querying by sector: {e}")
        return []


def query_with_company_mentions(limit: int = 5) -> List[Dict]:
    """Query only records that have company mentions"""
    client = get_client()
    
    print(f"\n🏢 Records with Company Mentions")
    print("=" * 80)
    
    try:
        results, _ = client.scroll(
            collection_name=COLLECTION_NAME,
            scroll_filter=Filter(
                must=[
                    FieldCondition(
                        key="has_company_mention",
                        match=MatchValue(value=True)
                    )
                ]
            ),
            limit=limit,
            with_payload=True,
            with_vectors=False
        )
        
        print(f"\n   Found {len(results)} results:\n")
        
        records = []
        for i, point in enumerate(results, 1):
            payload = point.payload
            record = {
                "id": point.id,
                "title": payload.get("article_title", "N/A"),
                "primary_tickers": payload.get("primary_tickers", []),
                "sectors": payload.get("sectors", []),
            }
            records.append(record)
            
            print(f"[{i}] {record['title'][:80]}...")
            print(f"    Primary Tickers: {record['primary_tickers']}")
            print(f"    Sectors: {record['sectors']}")
            print()
        
        return records
    
    except Exception as e:
        print(f"❌ Error querying company mentions: {e}")
        return []


def run_all_tests():
    """Run all query tests"""
    print("\n" + "=" * 80)
    print("🧪 QDRANT VECTOR DATABASE QUERY TESTS")
    print("=" * 80)
    print(f"Host: {QDRANT_HOST}:{QDRANT_PORT}")
    print(f"Collection: {COLLECTION_NAME}")
    print("=" * 80)
    
    # Test 1: Connection
    if not check_connection():
        print("\n⚠️  Cannot proceed without connection. Exiting.")
        sys.exit(1)
    
    # Test 2: Collection info
    info = get_collection_info()
    if not info:
        print("\n⚠️  Collection not found. Make sure the gold pipeline has run.")
        sys.exit(1)
    
    if info.get("points_count", 0) == 0:
        print("\n⚠️  Collection is empty. Run the gold pipeline to ingest data first.")
        sys.exit(0)
    
    # Test 3: Sample records
    print("\n" + "-" * 80)
    get_sample_records(limit=3)
    
    # Test 4: Records with company mentions
    print("\n" + "-" * 80)
    query_with_company_mentions(limit=3)
    
    # Test 5: Semantic search (if we have data)
    print("\n" + "-" * 80)
    semantic_search("technology investment news", limit=3)
    
    print("\n" + "=" * 80)
    print("✅ All tests completed!")
    print("=" * 80)


def main():
    parser = argparse.ArgumentParser(
        description="Query and test the Qdrant vector database",
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog="""
Examples:
    python qdrant_query.py                          # Run all tests
    python qdrant_query.py --count                  # Get collection count
    python qdrant_query.py --sample 10              # Get 10 sample records
    python qdrant_query.py --search "AI technology" # Semantic search
    python qdrant_query.py --ticker INFY            # Query by ticker
    python qdrant_query.py --sector "IT Services"  # Query by sector
    python qdrant_query.py --with-companies         # Only records with company mentions
        """
    )
    
    parser.add_argument("--host", default=QDRANT_HOST, help=f"Qdrant host (default: {QDRANT_HOST})")
    parser.add_argument("--port", type=int, default=QDRANT_PORT, help=f"Qdrant port (default: {QDRANT_PORT})")
    parser.add_argument("--collection", default=COLLECTION_NAME, help=f"Collection name (default: {COLLECTION_NAME})")
    parser.add_argument("--count", action="store_true", help="Show collection count only")
    parser.add_argument("--sample", type=int, metavar="N", help="Get N sample records")
    parser.add_argument("--search", type=str, metavar="QUERY", help="Semantic search query")
    parser.add_argument("--ticker", type=str, help="Query by company ticker")
    parser.add_argument("--sector", type=str, help="Query by sector")
    parser.add_argument("--with-companies", action="store_true", help="Only records with company mentions")
    parser.add_argument("--limit", type=int, default=5, help="Number of results (default: 5)")
    
    args = parser.parse_args()
    
    # Update config if provided via args
    host = args.host
    port = args.port
    collection = args.collection
    
    # Override module-level defaults for this run
    import qdrant_query
    qdrant_query.QDRANT_HOST = host
    qdrant_query.QDRANT_PORT = port
    qdrant_query.COLLECTION_NAME = collection
    
    # Check connection first
    if not check_connection():
        sys.exit(1)
    
    # Execute requested action
    if args.count:
        get_collection_info()
    elif args.sample:
        get_sample_records(limit=args.sample)
    elif args.search:
        semantic_search(args.search, limit=args.limit)
    elif args.ticker:
        query_by_ticker(args.ticker, limit=args.limit)
    elif args.sector:
        query_by_sector(args.sector, limit=args.limit)
    elif args.with_companies:
        query_with_company_mentions(limit=args.limit)
    else:
        # Run all tests
        run_all_tests()


if __name__ == "__main__":
    main()
