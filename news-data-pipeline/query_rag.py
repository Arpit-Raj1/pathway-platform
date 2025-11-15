"""
Query RAG - Search GDELT News Events in Qdrant

Provides semantic search capabilities over stored news events.
Use this for retrieval-augmented generation (RAG) applications.
"""

import yaml
from qdrant_client import QdrantClient
from sentence_transformers import SentenceTransformer
import argparse
import json
from datetime import datetime

# Load configuration
with open('config.yaml', 'r') as file:
    config = yaml.safe_load(file)

QDRANT_HOST = config['qdrant']['host']
QDRANT_PORT = config['qdrant']['port']
COLLECTION_NAME = config['qdrant']['collection_name']
EMBEDDING_MODEL = config['qdrant']['embedding_model']


def search_news_events(
    query: str,
    limit: int = 5,
    region_filter: str = None,
    event_category_filter: str = None,
    sentiment_filter: str = None,
    date_from: str = None,
    date_to: str = None,
):
    """
    Semantic search for news events in Qdrant.
    
    Args:
        query: Natural language search query
        limit: Number of results to return
        region_filter: Filter by region (e.g., 'Asia', 'Europe')
        event_category_filter: Filter by event category (e.g., 'Material Conflict')
        sentiment_filter: Filter by sentiment ('Positive', 'Negative', 'Neutral')
        date_from: Filter events from this date (YYYY-MM-DD)
        date_to: Filter events to this date (YYYY-MM-DD)
    
    Returns:
        List of matching events with scores and metadata
    """
    # Initialize client and model
    client = QdrantClient(host=QDRANT_HOST, port=QDRANT_PORT)
    model = SentenceTransformer(EMBEDDING_MODEL)
    
    # Generate query embedding
    query_vector = model.encode(query).tolist()
    
    # Build filter conditions
    filter_conditions = []
    
    if region_filter:
        filter_conditions.append({
            "key": "region",
            "match": {"value": region_filter}
        })
    
    if event_category_filter:
        filter_conditions.append({
            "key": "event_category",
            "match": {"value": event_category_filter}
        })
    
    if sentiment_filter:
        filter_conditions.append({
            "key": "sentiment_category",
            "match": {"value": sentiment_filter}
        })
    
    if date_from:
        filter_conditions.append({
            "key": "event_date",
            "range": {"gte": date_from}
        })
    
    if date_to:
        filter_conditions.append({
            "key": "event_date",
            "range": {"lte": date_to}
        })
    
    # Build filter object
    search_filter = None
    if filter_conditions:
        search_filter = {"must": filter_conditions}
    
    # Search
    results = client.search(
        collection_name=COLLECTION_NAME,
        query_vector=query_vector,
        limit=limit,
        query_filter=search_filter,
    )
    
    return results


def format_results(results):
    """Format search results for display"""
    print(f"\n{'='*80}")
    print(f"Found {len(results)} results")
    print(f"{'='*80}\n")
    
    for i, result in enumerate(results, 1):
        payload = result.payload
        score = result.score
        
        print(f"Result {i} (Score: {score:.4f})")
        print(f"{'─'*80}")
        print(f"Title: {payload.get('article_title', 'N/A')}")
        print(f"Date: {payload.get('event_date', 'N/A')}")
        print(f"Region: {payload.get('region', 'N/A')} ({payload.get('country_code', 'N/A')})")
        print(f"Category: {payload.get('event_category', 'N/A')}")
        print(f"Sentiment: {payload.get('sentiment_category', 'N/A')} (Tone: {payload.get('avg_tone', 0):.2f})")
        print(f"Tags: {', '.join(payload.get('article_tags', []))}")
        print(f"\nContent Preview:")
        content = payload.get('article_content', '')
        preview = content[:300] + "..." if len(content) > 300 else content
        print(preview)
        print(f"\nSource: {payload.get('source_url', 'N/A')}")
        print(f"{'─'*80}\n")


def get_collection_stats():
    """Get statistics about the collection"""
    client = QdrantClient(host=QDRANT_HOST, port=QDRANT_PORT)
    
    try:
        collection_info = client.get_collection(COLLECTION_NAME)
        print(f"\nCollection: {COLLECTION_NAME}")
        print(f"Total Points: {collection_info.points_count}")
        print(f"Vector Size: {collection_info.config.params.vectors.size}")
        print(f"Distance: {collection_info.config.params.vectors.distance}")
        return collection_info
    except Exception as e:
        print(f"Error getting collection stats: {e}")
        return None


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Query GDELT news events for RAG")
    parser.add_argument("query", nargs="?", help="Search query")
    parser.add_argument("--limit", type=int, default=5, help="Number of results")
    parser.add_argument("--region", help="Filter by region")
    parser.add_argument("--category", help="Filter by event category")
    parser.add_argument("--sentiment", help="Filter by sentiment")
    parser.add_argument("--date-from", help="Filter events from date (YYYY-MM-DD)")
    parser.add_argument("--date-to", help="Filter events to date (YYYY-MM-DD)")
    parser.add_argument("--stats", action="store_true", help="Show collection statistics")
    
    args = parser.parse_args()
    
    if args.stats:
        get_collection_stats()
    elif args.query:
        print(f"Searching for: '{args.query}'")
        if args.region:
            print(f"Region filter: {args.region}")
        if args.category:
            print(f"Category filter: {args.category}")
        if args.sentiment:
            print(f"Sentiment filter: {args.sentiment}")
        if args.date_from:
            print(f"Date from: {args.date_from}")
        if args.date_to:
            print(f"Date to: {args.date_to}")
        
        results = search_news_events(
            query=args.query,
            limit=args.limit,
            region_filter=args.region,
            event_category_filter=args.category,
            sentiment_filter=args.sentiment,
            date_from=args.date_from,
            date_to=args.date_to,
        )
        
        format_results(results)
    else:
        parser.print_help()
        print("\nExamples:")
        print("  python query_rag.py 'military conflict in Middle East'")
        print("  python query_rag.py 'economic cooperation' --region Asia --limit 10")
        print("  python query_rag.py 'protests' --sentiment Negative --category 'Verbal Conflict'")
        print("  python query_rag.py --stats")
