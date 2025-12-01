"""
Pathway Vector Store Query Utility: Search and retrieve data from the social media analytics vector DB
Supports semantic search, filtering by type/sector/company, and structured queries

Replaces query_qdrant.py with Pathway VectorStoreServer REST API client.
"""

import os
import json
import argparse
from typing import List, Dict, Any, Optional

import requests

# ============================================
# CONFIGURATION
# ============================================

VECTOR_STORE_HOST = os.getenv("VECTOR_STORE_HOST", "localhost")
VECTOR_STORE_PORT = int(os.getenv("VECTOR_STORE_PORT", "8766"))


# ============================================
# PATHWAY QUERY CLIENT
# ============================================


class PathwayQueryClient:
    """Client for querying the social media analytics Pathway Vector Store."""

    def __init__(
        self,
        host: str = 'localhost',
        port: int = 8766,
        timeout: int = 30
    ):
        self.host = host
        self.port = port
        self.base_url = f"http://{host}:{port}"
        self.timeout = timeout

    def retrieve(
        self,
        query: str,
        k: int = 10,
        metadata_filter: Optional[str] = None
    ) -> List[Dict]:
        """
        Retrieve documents similar to the query.
        
        Args:
            query: Text query for similarity search
            k: Number of results to return
            metadata_filter: JMESPath expression to filter by metadata
        
        Returns:
            List of matching documents with content and metadata
        """
        payload = {
            "query": query,
            "k": k,
        }
        if metadata_filter:
            payload["metadata_filter"] = metadata_filter
        
        response = requests.post(
            f"{self.base_url}/v1/retrieve",
            json=payload,
            timeout=self.timeout
        )
        response.raise_for_status()
        return response.json()

    def get_statistics(self) -> Dict[str, Any]:
        """Get vector store statistics."""
        # The API accepts both GET and POST
        response = requests.get(
            f"{self.base_url}/v1/statistics",
            timeout=self.timeout
        )
        response.raise_for_status()
        return response.json()

    def list_inputs(
        self,
        metadata_filter: Optional[str] = None
    ) -> List[Dict]:
        """
        List all indexed documents with their metadata.
        
        Args:
            metadata_filter: JMESPath expression to filter by metadata
        
        Returns:
            List of document metadata objects
        """
        payload = {}
        if metadata_filter:
            payload["metadata_filter"] = metadata_filter
        
        response = requests.post(
            f"{self.base_url}/v1/inputs",
            json=payload,
            timeout=self.timeout
        )
        response.raise_for_status()
        return response.json()

    def _format_result(self, result: Dict) -> Dict:
        """Format a result for consistent output."""
        if isinstance(result, dict):
            # Handle both nested metadata and flat structure
            metadata = result.get('metadata', {})
            if not metadata:
                # If no nested metadata, treat the result itself as metadata
                metadata = result
            text = result.get('text', result.get('content', metadata.get('text', '')))
        else:
            metadata = {}
            text = str(result)
        
        return {
            "text": text,
            "type": metadata.get("type", "unknown"),
            "sector": metadata.get("sector", ""),
            "title": metadata.get("title", metadata.get("name", "")),
            "company_id": metadata.get("company_id", ""),
            "ticker": metadata.get("ticker", ""),
            "url": metadata.get("url", ""),
            "subreddit": metadata.get("subreddit", ""),
            "score": metadata.get("score", 0),
            "total_engagement": metadata.get("total_engagement", 0),
            "num_comments": metadata.get("num_comments", 0),
            "tickers_mentioned": metadata.get("tickers_mentioned", []),
            "primary_company_names": metadata.get("primary_company_names", []),
            "uploaded_at": metadata.get("uploaded_at", ""),
            "_raw": result,  # Keep raw result for debugging
        }

    def search(
        self,
        query: str,
        limit: int = 10,
        doc_type: Optional[str] = None,
        sector: Optional[str] = None,
        company_id: Optional[str] = None,
        ticker: Optional[str] = None,
        subreddit: Optional[str] = None,
        min_score: Optional[int] = None
    ) -> List[Dict]:
        """
        Semantic search with optional filters.
        
        Args:
            query: Search query text
            limit: Maximum results to return
            doc_type: Filter by document type ('sector', 'company', 'post')
            sector: Filter by sector name
            company_id: Filter by company ID
            ticker: Filter by ticker symbol
            subreddit: Filter by subreddit
            min_score: Filter posts with score >= this value
        
        Returns:
            List of matching documents
        """
        filters = []
        
        if doc_type:
            filters.append(f"type == '{doc_type}'")
        if sector:
            filters.append(f"sector == '{sector}'")
        if company_id:
            filters.append(f"company_id == '{company_id}'")
        if ticker:
            # Check in ticker field or tickers_mentioned array
            filters.append(f"(ticker == '{ticker}' || contains(tickers_mentioned || `[]`, '{ticker}'))")
        if subreddit:
            filters.append(f"subreddit == '{subreddit}'")
        if min_score is not None:
            filters.append(f"score >= `{min_score}`")
        
        metadata_filter = " && ".join(filters) if filters else None
        
        results = self.retrieve(query=query, k=limit, metadata_filter=metadata_filter)
        
        return [self._format_result(r) for r in results]

    def get_sectors(self) -> List[Dict]:
        """Get all sector documents."""
        metadata_filter = "type == 'sector'"
        results = self.list_inputs(metadata_filter=metadata_filter)
        return [self._format_result(r) for r in results]

    def get_companies(self, sector: Optional[str] = None) -> List[Dict]:
        """Get all company documents, optionally filtered by sector."""
        filters = ["type == 'company'"]
        if sector:
            filters.append(f"sector == '{sector}'")
        metadata_filter = " && ".join(filters)
        
        results = self.list_inputs(metadata_filter=metadata_filter)
        return [self._format_result(r) for r in results]

    def get_posts(
        self,
        sector: Optional[str] = None,
        subreddit: Optional[str] = None,
        min_score: Optional[int] = None,
        limit: int = 50
    ) -> List[Dict]:
        """Get post documents with optional filters."""
        filters = ["type == 'post'"]
        if sector:
            filters.append(f"sector == '{sector}'")
        if subreddit:
            filters.append(f"subreddit == '{subreddit}'")
        if min_score is not None:
            filters.append(f"score >= `{min_score}`")
        
        metadata_filter = " && ".join(filters)
        
        results = self.list_inputs(metadata_filter=metadata_filter)
        return [self._format_result(r) for r in results[:limit]]

    def get_company_info(self, company_id: str) -> Optional[Dict]:
        """Get info for a specific company."""
        metadata_filter = f"type == 'company' && company_id == '{company_id}'"
        results = self.list_inputs(metadata_filter=metadata_filter)
        
        if results:
            return self._format_result(results[0])
        return None

    def get_sector_info(self, sector_name: str) -> Optional[Dict]:
        """Get info for a specific sector."""
        metadata_filter = f"type == 'sector' && sector == '{sector_name}'"
        results = self.list_inputs(metadata_filter=metadata_filter)
        
        if results:
            return self._format_result(results[0])
        return None


# ============================================
# CLI FUNCTIONS
# ============================================


def print_result(result: Dict, index: int, show_text: bool = False):
    """Pretty print a result."""
    doc_type = result.get('type', 'unknown')
    
    if doc_type == 'sector':
        print(f"\n[{index}] 📊 SECTOR: {result.get('sector', 'N/A')}")
        print(f"    Total Engagement: {result.get('total_engagement', 0)}")
    elif doc_type == 'company':
        print(f"\n[{index}] 🏢 COMPANY: {result.get('title', 'N/A')}")
        print(f"    Ticker: {result.get('ticker', 'N/A')}")
        print(f"    Sector: {result.get('sector', 'N/A')}")
        print(f"    Engagement: {result.get('total_engagement', 0)}")
    elif doc_type == 'post':
        title = result.get('title', 'N/A')
        print(f"\n[{index}] 📝 POST: {title[:70]}..." if len(str(title)) > 70 else f"\n[{index}] 📝 POST: {title}")
        print(f"    Subreddit: r/{result.get('subreddit', 'N/A')}")
        print(f"    Score: {result.get('score', 0)} | Comments: {result.get('num_comments', 0)}")
        print(f"    Tickers: {result.get('tickers_mentioned', [])}")
        if result.get('url'):
            url = result['url']
            print(f"    URL: {url[:60]}..." if len(url) > 60 else f"    URL: {url}")
    else:
        print(f"\n[{index}] {doc_type.upper()}: {result.get('title', 'N/A')}")
    
    if show_text and result.get('text'):
        text = result['text']
        print(f"    Text: {text[:150]}..." if len(text) > 150 else f"    Text: {text}")


def cmd_info(args):
    """Show collection info and statistics."""
    client = PathwayQueryClient(host=args.host, port=args.port)
    
    try:
        stats = client.get_statistics()
        print("\n📊 Vector Store Statistics:")
        print(f"   File count: {stats.get('file_count', 'N/A')}")
        print(f"   Last modified: {stats.get('last_modified', 'N/A')}")
        print(f"   Last indexed: {stats.get('last_indexed', 'N/A')}")
        
        # Get counts by type using list_inputs
        try:
            all_docs = client.list_inputs()
            sectors = [d for d in all_docs if d.get('metadata', {}).get('type') == 'sector' or d.get('type') == 'sector']
            companies = [d for d in all_docs if d.get('metadata', {}).get('type') == 'company' or d.get('type') == 'company']
            posts = [d for d in all_docs if d.get('metadata', {}).get('type') == 'post' or d.get('type') == 'post']
            
            print(f"\n📈 Document Breakdown:")
            print(f"   Total documents: {len(all_docs)}")
            print(f"   Sectors: {len(sectors)}")
            print(f"   Companies: {len(companies)}")
            print(f"   Posts: {len(posts)}")
        except Exception as e:
            print(f"\n📈 Document Breakdown: Could not fetch ({e})")
        
    except Exception as e:
        print(f"❌ Error: {e}")


def cmd_search(args):
    """Perform semantic search."""
    client = PathwayQueryClient(host=args.host, port=args.port)
    
    print(f"\n🔍 Searching: '{args.query}'")
    print("=" * 60)
    
    try:
        results = client.search(
            query=args.query,
            limit=args.limit,
            doc_type=args.type,
            sector=args.sector,
            ticker=args.ticker,
            subreddit=args.subreddit,
            min_score=args.min_score
        )
        
        if not results:
            print("   No results found.")
            return
        
        print(f"   Found {len(results)} results:")
        
        for i, result in enumerate(results, 1):
            print_result(result, i, show_text=args.verbose)
        
    except Exception as e:
        print(f"❌ Error: {e}")


def cmd_sectors(args):
    """List all sectors."""
    client = PathwayQueryClient(host=args.host, port=args.port)
    
    print("\n📊 Sectors:")
    print("=" * 60)
    
    try:
        sectors = client.get_sectors()
        
        if not sectors:
            print("   No sectors found.")
            return
        
        for i, sector in enumerate(sectors, 1):
            print_result(sector, i)
        
    except Exception as e:
        print(f"❌ Error: {e}")


def cmd_companies(args):
    """List companies."""
    client = PathwayQueryClient(host=args.host, port=args.port)
    
    print(f"\n🏢 Companies{' in ' + args.sector if args.sector else ''}:")
    print("=" * 60)
    
    try:
        companies = client.get_companies(sector=args.sector)
        
        if not companies:
            print("   No companies found.")
            return
        
        for i, company in enumerate(companies[:args.limit], 1):
            print_result(company, i)
        
    except Exception as e:
        print(f"❌ Error: {e}")


def cmd_posts(args):
    """List posts."""
    client = PathwayQueryClient(host=args.host, port=args.port)
    
    filters = []
    if args.sector:
        filters.append(f"sector={args.sector}")
    if args.subreddit:
        filters.append(f"subreddit={args.subreddit}")
    if args.min_score:
        filters.append(f"min_score={args.min_score}")
    
    filter_str = ", ".join(filters) if filters else "none"
    print(f"\n📝 Posts (filters: {filter_str}):")
    print("=" * 60)
    
    try:
        posts = client.get_posts(
            sector=args.sector,
            subreddit=args.subreddit,
            min_score=args.min_score,
            limit=args.limit
        )
        
        if not posts:
            print("   No posts found.")
            return
        
        for i, post in enumerate(posts, 1):
            print_result(post, i, show_text=args.verbose)
        
    except Exception as e:
        print(f"❌ Error: {e}")


def cmd_raw(args):
    """Show raw API responses for debugging."""
    client = PathwayQueryClient(host=args.host, port=args.port)
    
    print(f"\n🔧 Raw API Response for /{args.endpoint}:")
    print("=" * 60)
    
    try:
        if args.endpoint == 'statistics':
            response = client.get_statistics()
        elif args.endpoint == 'inputs':
            response = client.list_inputs()
        elif args.endpoint == 'retrieve':
            response = client.retrieve(query=args.query, k=5)
        
        print(json.dumps(response, indent=2, default=str))
        
    except Exception as e:
        print(f"❌ Error: {e}")
        import traceback
        traceback.print_exc()


def main():
    parser = argparse.ArgumentParser(
        description="Query the Pathway Vector Store for social media analytics"
    )
    parser.add_argument('--host', default=VECTOR_STORE_HOST, help='Vector store host')
    parser.add_argument('--port', type=int, default=VECTOR_STORE_PORT, help='Vector store port')
    
    subparsers = parser.add_subparsers(dest='command', help='Commands')
    
    # Info command
    info_parser = subparsers.add_parser('info', help='Show collection statistics')
    info_parser.set_defaults(func=cmd_info)
    
    # Search command
    search_parser = subparsers.add_parser('search', help='Semantic search')
    search_parser.add_argument('query', help='Search query')
    search_parser.add_argument('-n', '--limit', type=int, default=10, help='Max results')
    search_parser.add_argument('-t', '--type', choices=['sector', 'company', 'post'], help='Filter by type')
    search_parser.add_argument('-s', '--sector', help='Filter by sector')
    search_parser.add_argument('--ticker', help='Filter by ticker')
    search_parser.add_argument('--subreddit', help='Filter by subreddit')
    search_parser.add_argument('--min-score', type=int, help='Minimum post score')
    search_parser.add_argument('-v', '--verbose', action='store_true', help='Show full text')
    search_parser.set_defaults(func=cmd_search)
    
    # Sectors command
    sectors_parser = subparsers.add_parser('sectors', help='List all sectors')
    sectors_parser.set_defaults(func=cmd_sectors)
    
    # Companies command
    companies_parser = subparsers.add_parser('companies', help='List companies')
    companies_parser.add_argument('-s', '--sector', help='Filter by sector')
    companies_parser.add_argument('-n', '--limit', type=int, default=20, help='Max results')
    companies_parser.set_defaults(func=cmd_companies)
    
    # Posts command
    posts_parser = subparsers.add_parser('posts', help='List posts')
    posts_parser.add_argument('-s', '--sector', help='Filter by sector')
    posts_parser.add_argument('--subreddit', help='Filter by subreddit')
    posts_parser.add_argument('--min-score', type=int, help='Minimum score')
    posts_parser.add_argument('-n', '--limit', type=int, default=20, help='Max results')
    posts_parser.add_argument('-v', '--verbose', action='store_true', help='Show full text')
    posts_parser.set_defaults(func=cmd_posts)
    
    # Raw debug command
    raw_parser = subparsers.add_parser('raw', help='Show raw API responses for debugging')
    raw_parser.add_argument('endpoint', choices=['statistics', 'inputs', 'retrieve'], help='API endpoint to call')
    raw_parser.add_argument('-q', '--query', default='test', help='Query for retrieve endpoint')
    raw_parser.set_defaults(func=cmd_raw)
    
    args = parser.parse_args()
    
    if args.command is None:
        # Default: show info
        args.func = cmd_info
        cmd_info(args)
    else:
        args.func(args)


if __name__ == "__main__":
    main()
