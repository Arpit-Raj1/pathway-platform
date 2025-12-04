"""
Pathway Vector Store Query Utility: Search and retrieve data from the social media analytics vector DB
Supports semantic search, filtering by type/sector/company, and structured queries

Features:
- Strict ticker filtering first, then semantic search fallback
- Deduplication of results based on URL or unique identifiers
- Similarity threshold filtering for semantic search
- Full content display options

Replaces query_qdrant.py with Pathway VectorStoreServer REST API client.
"""

import os
import json
import argparse
from typing import List, Dict, Any, Optional, Set

import requests

# ============================================
# CONFIGURATION
# ============================================

VECTOR_STORE_HOST = os.getenv("VECTOR_STORE_HOST", "localhost")
VECTOR_STORE_PORT = int(os.getenv("VECTOR_STORE_PORT", "8766"))

# Similarity threshold for semantic search results (0.0 to 1.0)
# Results below this threshold are filtered out when using semantic search fallback
SIMILARITY_THRESHOLD = float(os.getenv("SIMILARITY_THRESHOLD", "0.5"))


# ============================================
# PATHWAY QUERY CLIENT
# ============================================


class PathwayQueryClient:
    """Client for querying the social media analytics Pathway Vector Store."""

    def __init__(
        self,
        host: str = 'localhost',
        port: int = 8766,
        timeout: int = 30,
        similarity_threshold: float = SIMILARITY_THRESHOLD
    ):
        self.host = host
        self.port = port
        self.base_url = f"http://{host}:{port}"
        self.timeout = timeout
        self.similarity_threshold = similarity_threshold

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

    def retrieve_with_filter_only(
        self,
        k: int = 10,
        metadata_filter: Optional[str] = None
    ) -> List[Dict]:
        """
        Retrieve documents using only metadata filter (no semantic query).
        Uses a generic query since we're filtering by metadata.
        
        Args:
            k: Number of results to return
            metadata_filter: JMESPath expression to filter by metadata
        
        Returns:
            List of matching documents
        """
        payload = {"query": "social media", "k": k}  # Generic query, filtering is done by metadata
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

    def _calculate_similarity(self, distance: float) -> float:
        """Convert L2 distance to similarity score (0-1 scale)."""
        # For L2 distance, lower is better. Convert to similarity score.
        # Using the formula: similarity = max(0, 1 - (distance / 2))
        return max(0, 1 - (distance / 2))

    def _deduplicate_results(self, results: List[Dict]) -> List[Dict]:
        """
        Remove duplicate results based on URL or unique identifiers.
        
        Args:
            results: List of result dictionaries
            
        Returns:
            Deduplicated list of results
        """
        seen_ids: Set[str] = set()
        deduplicated = []
        
        for result in results:
            if isinstance(result, dict):
                metadata = result.get('metadata', {})
                if not metadata:
                    metadata = result
                
                # Create unique ID based on URL, or fallback to text hash
                url = metadata.get('url', '')
                company_id = metadata.get('company_id', '')
                doc_type = metadata.get('type', '')
                text = result.get('text', result.get('content', ''))
                
                # Generate unique ID
                if url:
                    unique_id = url
                elif company_id and doc_type == 'company':
                    unique_id = f"company:{company_id}"
                elif doc_type == 'sector':
                    unique_id = f"sector:{metadata.get('sector', '')}"
                else:
                    # Fallback to text hash
                    unique_id = str(hash(text[:200] if text else str(result)))
                
                if unique_id not in seen_ids:
                    seen_ids.add(unique_id)
                    deduplicated.append(result)
            else:
                deduplicated.append(result)
        
        return deduplicated

    def _format_result(self, result: Dict) -> Dict:
        """Format a result for consistent output."""
        if isinstance(result, dict):
            # Handle both nested metadata and flat structure
            metadata = result.get('metadata', {})
            if not metadata:
                # If no nested metadata, treat the result itself as metadata
                metadata = result
            text = result.get('text', result.get('content', metadata.get('text', '')))
            
            # Calculate similarity score if distance is available
            distance = result.get('dist', result.get('distance', None))
            similarity = self._calculate_similarity(distance) if distance is not None else None
        else:
            metadata = {}
            text = str(result)
            similarity = None
        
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
            "similarity_score": similarity,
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
        min_score: Optional[int] = None,
        deduplicate: bool = True,
        apply_similarity_threshold: bool = True
    ) -> List[Dict]:
        """
        Semantic search with optional filters.
        Uses strict ticker filtering first, then falls back to semantic search.
        
        Args:
            query: Search query text
            limit: Maximum results to return
            doc_type: Filter by document type ('sector', 'company', 'post')
            sector: Filter by sector name
            company_id: Filter by company ID
            ticker: Filter by ticker symbol (uses strict filtering first)
            subreddit: Filter by subreddit
            min_score: Filter posts with score >= this value
            deduplicate: Whether to remove duplicate results
            apply_similarity_threshold: Whether to filter results below similarity threshold
        
        Returns:
            List of matching documents with similarity scores
        """
        results = []
        search_method = "SEMANTIC_SEARCH"
        
        # Request more results to account for deduplication
        request_limit = limit * 3 if deduplicate else limit
        
        # Step 1: Try strict ticker-based metadata filtering first
        if ticker:
            ticker_upper = ticker.upper()
            search_method = "STRICT_TICKER_FILTER"
            
            # Build filter for ticker in various fields
            # For posts: tickers_mentioned array and primary_company_names
            # For companies: ticker field
            ticker_filter = f"(ticker == `{ticker_upper}` || contains(tickers_mentioned || `[]`, `{ticker_upper}`) || contains(primary_company_names || `[]`, `{ticker}`))"
            
            # Add other filters
            filters = [ticker_filter]
            if doc_type:
                filters.append(f"type == '{doc_type}'")
            if sector:
                filters.append(f"sector == '{sector}'")
            if company_id:
                filters.append(f"company_id == '{company_id}'")
            if subreddit:
                filters.append(f"subreddit == '{subreddit}'")
            if min_score is not None:
                filters.append(f"score >= `{min_score}`")
            
            metadata_filter = " && ".join(filters)
            
            results = self.retrieve_with_filter_only(k=request_limit, metadata_filter=metadata_filter)
        
        # Step 2: If no ticker filter or no strict results, fall back to semantic search
        if not results:
            search_method = "SEMANTIC_SEARCH"
            filters = []
            
            if doc_type:
                filters.append(f"type == '{doc_type}'")
            if sector:
                filters.append(f"sector == '{sector}'")
            if company_id:
                filters.append(f"company_id == '{company_id}'")
            if subreddit:
                filters.append(f"subreddit == '{subreddit}'")
            if min_score is not None:
                filters.append(f"score >= `{min_score}`")
            
            metadata_filter = " && ".join(filters) if filters else None
            
            results = self.retrieve(query=query, k=request_limit, metadata_filter=metadata_filter)
            
            # Apply similarity threshold filtering for semantic search
            if apply_similarity_threshold and results:
                filtered_results = []
                for result in results:
                    if isinstance(result, dict):
                        distance = result.get('dist', result.get('distance', None))
                        if distance is not None:
                            similarity = self._calculate_similarity(distance)
                            if similarity >= self.similarity_threshold:
                                filtered_results.append(result)
                        else:
                            # If no distance info, include the result
                            filtered_results.append(result)
                    else:
                        filtered_results.append(result)
                results = filtered_results
        
        # Deduplicate results
        if deduplicate:
            results = self._deduplicate_results(results)
        
        # Apply limit after deduplication
        results = results[:limit]
        
        formatted_results = [self._format_result(r) for r in results]
        
        # Add search method info to first result if available
        if formatted_results:
            formatted_results[0]['_search_method'] = search_method
        
        return formatted_results

    def search_by_ticker(
        self,
        ticker: str,
        limit: int = 10,
        doc_type: Optional[str] = None,
        deduplicate: bool = True
    ) -> List[Dict]:
        """
        Search specifically by ticker symbol with strict filtering first.
        
        Args:
            ticker: Ticker symbol to search for
            limit: Maximum results to return
            doc_type: Filter by document type
            deduplicate: Whether to remove duplicate results
        
        Returns:
            List of matching documents
        """
        return self.search(
            query=f"{ticker} stock discussion",
            limit=limit,
            doc_type=doc_type,
            ticker=ticker,
            deduplicate=deduplicate
        )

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


def print_result(result: Dict, index: int, show_text: bool = False, show_full: bool = False):
    """Pretty print a result with similarity score."""
    doc_type = result.get('type', 'unknown')
    similarity = result.get('similarity_score')
    similarity_str = f" (similarity: {similarity:.3f})" if similarity is not None else ""
    
    if doc_type == 'sector':
        print(f"\n[{index}] 📊 SECTOR: {result.get('sector', 'N/A')}{similarity_str}")
        print(f"    Total Engagement: {result.get('total_engagement', 0)}")
    elif doc_type == 'company':
        print(f"\n[{index}] 🏢 COMPANY: {result.get('title', 'N/A')}{similarity_str}")
        print(f"    Ticker: {result.get('ticker', 'N/A')}")
        print(f"    Sector: {result.get('sector', 'N/A')}")
        print(f"    Engagement: {result.get('total_engagement', 0)}")
    elif doc_type == 'post':
        title = result.get('title', 'N/A')
        if not show_full and len(str(title)) > 70:
            title = title[:70] + "..."
        print(f"\n[{index}] 📝 POST: {title}{similarity_str}")
        print(f"    Subreddit: r/{result.get('subreddit', 'N/A')}")
        print(f"    Score: {result.get('score', 0)} | Comments: {result.get('num_comments', 0)}")
        print(f"    Tickers: {result.get('tickers_mentioned', [])}")
        if result.get('url'):
            url = result['url']
            if not show_full and len(url) > 60:
                url = url[:60] + "..."
            print(f"    URL: {url}")
    else:
        print(f"\n[{index}] {doc_type.upper()}: {result.get('title', 'N/A')}{similarity_str}")
    
    if show_text and result.get('text'):
        text = result['text']
        if not show_full and len(text) > 150:
            text = text[:150] + "..."
        print(f"    Text: {text}")
    elif show_full and result.get('text'):
        print(f"    Full Text: {result['text']}")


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
    """Perform semantic search with strict ticker filtering fallback."""
    client = PathwayQueryClient(
        host=args.host, 
        port=args.port,
        similarity_threshold=args.threshold
    )
    
    print(f"\n🔍 Searching: '{args.query}'")
    print(f"   Similarity Threshold: {args.threshold}")
    print("=" * 60)
    
    try:
        results = client.search(
            query=args.query,
            limit=args.limit,
            doc_type=args.type,
            sector=args.sector,
            ticker=args.ticker,
            subreddit=args.subreddit,
            min_score=args.min_score,
            deduplicate=not args.no_dedup
        )
        
        if not results:
            print("   No results found.")
            return
        
        # Show search method if available
        search_method = results[0].get('_search_method', 'UNKNOWN')
        print(f"   Search Method: {search_method}")
        print(f"   Found {len(results)} results:")
        
        for i, result in enumerate(results, 1):
            print_result(result, i, show_text=args.verbose, show_full=args.full)
        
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
    
    response = None
    try:
        if args.endpoint == 'statistics':
            response = client.get_statistics()
        elif args.endpoint == 'inputs':
            response = client.list_inputs()
        elif args.endpoint == 'retrieve':
            response = client.retrieve(query=args.query, k=5)
        
        if response is not None:
            print(json.dumps(response, indent=2, default=str))
        else:
            print("No response received")
        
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
    search_parser = subparsers.add_parser('search', help='Semantic search with strict ticker filtering')
    search_parser.add_argument('query', help='Search query')
    search_parser.add_argument('-n', '--limit', type=int, default=10, help='Max results')
    search_parser.add_argument('-t', '--type', choices=['sector', 'company', 'post'], help='Filter by type')
    search_parser.add_argument('-s', '--sector', help='Filter by sector')
    search_parser.add_argument('--ticker', help='Filter by ticker (uses strict filtering first)')
    search_parser.add_argument('--subreddit', help='Filter by subreddit')
    search_parser.add_argument('--min-score', type=int, help='Minimum post score')
    search_parser.add_argument('--threshold', type=float, default=SIMILARITY_THRESHOLD, 
                               help=f'Similarity threshold for semantic search (default: {SIMILARITY_THRESHOLD})')
    search_parser.add_argument('--no-dedup', action='store_true', help='Disable result deduplication')
    search_parser.add_argument('-v', '--verbose', action='store_true', help='Show text preview')
    search_parser.add_argument('-f', '--full', action='store_true', help='Show full text content')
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
