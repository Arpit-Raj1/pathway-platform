"""
Pathway Vector Store Query Helper - Easy company-based news retrieval

Provides convenient methods to query news by company, ticker, sector, etc.
using the Pathway VectorStoreServer REST API.
"""

from typing import List, Dict, Optional
import requests
import json


class PathwayNewsQueryHelper:
    """
    Helper class for querying company-tagged news from Pathway Vector Store.
    
    Usage:
        helper = PathwayNewsQueryHelper('localhost', 8765)
        
        # Semantic search
        results = helper.semantic_search("AI investment news")
        
        # Query by company ticker (via semantic search + filter)
        results = helper.query_by_ticker('INFY')
        
        # Query by sector
        results = helper.query_by_sector('IT Services')
        
        # Semantic search with company filter
        results = helper.semantic_search(
            query="AI investment news",
            tickers=['INFY', 'TCS', 'WIPRO']
        )
    """
    
    def __init__(
        self,
        host: str = 'localhost',
        port: int = 8765,
        companies_file: str = 'companies_data.json',
        timeout: int = 30
    ):
        self.host = host
        self.port = port
        self.base_url = f"http://{host}:{port}"
        self.timeout = timeout
        
        # Load companies for alias resolution
        self.companies = self._load_companies(companies_file)
    
    def _load_companies(self, filepath: str) -> Dict:
        """Load companies data for alias resolution"""
        try:
            with open(filepath, 'r') as f:
                data = json.load(f)
            
            companies = {}
            for company in data.get('companies', []):
                companies[company['id']] = company
                # Also index by ticker and aliases
                companies[company['ticker'].upper()] = company
                for alias in company.get('aliases', []):
                    companies[alias.upper()] = company
            
            return companies
        except Exception:
            return {}
    
    def _resolve_to_ticker(self, query: str) -> Optional[str]:
        """Resolve any company identifier to its ticker"""
        query_upper = query.upper()
        if query_upper in self.companies:
            return self.companies[query_upper].get('ticker', query_upper)
        return query_upper
    
    def _retrieve(
        self,
        query: str,
        k: int = 10,
        metadata_filter: Optional[str] = None
    ) -> List[Dict]:
        """
        Make a retrieve request to the vector store.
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
    
    def _list_inputs(
        self,
        metadata_filter: Optional[str] = None
    ) -> List[Dict]:
        """
        List documents matching a metadata filter.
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
    
    def get_statistics(self) -> Dict:
        """Get vector store statistics."""
        response = requests.post(
            f"{self.base_url}/v1/statistics",
            json={},
            timeout=self.timeout
        )
        response.raise_for_status()
        return response.json()
    
    def _format_result(self, result: Dict) -> Dict:
        """Format a result for consistent output."""
        if isinstance(result, dict):
            metadata = result.get('metadata', result)
            text = result.get('text', result.get('content', ''))
        else:
            metadata = {}
            text = str(result)
        
        return {
            "text": text,
            "event_id": metadata.get("event_id"),
            "event_date": metadata.get("event_date"),
            "article_title": metadata.get("article_title", ""),
            "article_content": metadata.get("article_content", ""),
            "event_category": metadata.get("event_category"),
            "sentiment_category": metadata.get("sentiment_category"),
            "region": metadata.get("region"),
            "country_code": metadata.get("country_code"),
            "source_url": metadata.get("source_url"),
            "primary_tickers": metadata.get("primary_tickers", []),
            "all_tickers": metadata.get("all_tickers", []),
            "sectors": metadata.get("sectors", []),
            "has_company_mention": metadata.get("has_company_mention", False),
            "avg_tone": metadata.get("avg_tone", 0.0),
            "goldstein_scale": metadata.get("goldstein_scale", 0.0),
        }
    
    def query_by_ticker(
        self,
        ticker: str,
        limit: int = 10,
        include_related: bool = False
    ) -> List[Dict]:
        """
        Query news by company ticker symbol.
        
        Args:
            ticker: Company ticker (e.g., 'INFY', 'TCS')
            limit: Maximum results to return
            include_related: Include sector-related company news
        """
        resolved_ticker = self._resolve_to_ticker(ticker)
        
        # Use JMESPath filter for ticker
        field = 'all_tickers' if include_related else 'primary_tickers'
        metadata_filter = f"contains({field} || `[]`, '{resolved_ticker}')"
        
        results = self._list_inputs(metadata_filter=metadata_filter)
        
        return [self._format_result(r) for r in results[:limit]]
    
    def query_by_company_id(
        self,
        company_id: str,
        limit: int = 10,
        include_related: bool = False
    ) -> List[Dict]:
        """
        Query news by company ID (e.g., 'IN_INFOSYS').
        """
        field = 'company_ids' if not include_related else 'all_company_ids'
        metadata_filter = f"contains({field} || `[]`, '{company_id}')"
        
        results = self._list_inputs(metadata_filter=metadata_filter)
        
        return [self._format_result(r) for r in results[:limit]]
    
    def query_by_sector(
        self,
        sector: str,
        limit: int = 10
    ) -> List[Dict]:
        """
        Query news by sector (e.g., 'IT Services', 'Banking').
        """
        metadata_filter = f"contains(sectors || `[]`, '{sector}')"
        
        results = self._list_inputs(metadata_filter=metadata_filter)
        
        return [self._format_result(r) for r in results[:limit]]
    
    def query_by_sentiment(
        self,
        sentiment: str,
        limit: int = 10
    ) -> List[Dict]:
        """
        Query news by sentiment category.
        
        Args:
            sentiment: Sentiment value (e.g., 'positive', 'negative', 'neutral')
        """
        metadata_filter = f"sentiment_category == '{sentiment}'"
        
        results = self._list_inputs(metadata_filter=metadata_filter)
        
        return [self._format_result(r) for r in results[:limit]]
    
    def query_by_region(
        self,
        region: str,
        limit: int = 10
    ) -> List[Dict]:
        """
        Query news by region.
        """
        metadata_filter = f"region == '{region}'"
        
        results = self._list_inputs(metadata_filter=metadata_filter)
        
        return [self._format_result(r) for r in results[:limit]]
    
    def semantic_search(
        self,
        query: str,
        limit: int = 10,
        tickers: Optional[List[str]] = None,
        sectors: Optional[List[str]] = None,
        sentiment: Optional[str] = None,
        only_with_companies: bool = False
    ) -> List[Dict]:
        """
        Semantic search with optional company/sector filters.
        
        Args:
            query: Search query text
            limit: Maximum results to return
            tickers: Filter by specific tickers
            sectors: Filter by specific sectors
            sentiment: Filter by sentiment
            only_with_companies: Only return news with company mentions
        
        Returns:
            List of matching news documents
        """
        # Build metadata filter
        filters = []
        
        if only_with_companies:
            filters.append("has_company_mention == `true`")
        
        if tickers:
            ticker_conditions = []
            for ticker in tickers:
                resolved = self._resolve_to_ticker(ticker)
                ticker_conditions.append(f"contains(primary_tickers || `[]`, '{resolved}')")
            if ticker_conditions:
                filters.append(f"({' || '.join(ticker_conditions)})")
        
        if sectors:
            sector_conditions = []
            for sector in sectors:
                sector_conditions.append(f"contains(sectors || `[]`, '{sector}')")
            if sector_conditions:
                filters.append(f"({' || '.join(sector_conditions)})")
        
        if sentiment:
            filters.append(f"sentiment_category == '{sentiment}'")
        
        metadata_filter = " && ".join(filters) if filters else None
        
        results = self._retrieve(
            query=query,
            k=limit,
            metadata_filter=metadata_filter
        )
        
        return [self._format_result(r) for r in results]
    
    def get_company_news_summary(
        self,
        ticker: str,
        limit: int = 20
    ) -> Dict:
        """
        Get a summary of news for a company.
        
        Returns:
            Dict with company info and news summary
        """
        resolved_ticker = self._resolve_to_ticker(ticker)
        company_info = self.companies.get(resolved_ticker, {})
        
        # Get news for this company
        news = self.query_by_ticker(ticker, limit=limit)
        
        # Summarize
        sentiment_counts = {'positive': 0, 'negative': 0, 'neutral': 0}
        regions = set()
        
        for item in news:
            sentiment = item.get('sentiment_category', '').lower()
            if sentiment in sentiment_counts:
                sentiment_counts[sentiment] += 1
            if item.get('region'):
                regions.add(item['region'])
        
        return {
            "ticker": resolved_ticker,
            "company_name": company_info.get('name', resolved_ticker),
            "sector": company_info.get('sector', 'Unknown'),
            "news_count": len(news),
            "sentiment_distribution": sentiment_counts,
            "regions": list(regions),
            "recent_news": news[:5]
        }


# Convenience function for quick queries
def query_news(
    query: str,
    host: str = 'localhost',
    port: int = 8765,
    limit: int = 10,
    **kwargs
) -> List[Dict]:
    """
    Quick function to search news.
    
    Usage:
        results = query_news("AI investments in India")
        results = query_news("tech stocks", tickers=['INFY', 'TCS'])
    """
    helper = PathwayNewsQueryHelper(host=host, port=port)
    return helper.semantic_search(query=query, limit=limit, **kwargs)


if __name__ == "__main__":
    # Example usage
    helper = PathwayNewsQueryHelper()
    
    print("=== Testing Pathway News Query Helper ===\n")
    
    # Get statistics
    print("📊 Statistics:")
    try:
        stats = helper.get_statistics()
        print(f"   Count: {stats.get('count', 'N/A')}")
    except Exception as e:
        print(f"   Error: {e}")
    
    # Semantic search
    print("\n🔍 Semantic Search: 'AI technology'")
    try:
        results = helper.semantic_search("AI technology", limit=3)
        for r in results:
            print(f"   - {r.get('article_title', 'N/A')[:60]}...")
    except Exception as e:
        print(f"   Error: {e}")
    
    print("\n✅ Done!")
