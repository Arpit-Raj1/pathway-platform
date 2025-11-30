"""
Qdrant Query Helper - Easy company-based news retrieval

Provides convenient methods to query news by company, ticker, sector, etc.
"""

from typing import List, Dict, Optional, Union
from qdrant_client import QdrantClient
from qdrant_client.models import Filter, FieldCondition, MatchAny, MatchValue
from sentence_transformers import SentenceTransformer
import json


class NewsQueryHelper:
    """
    Helper class for querying company-tagged news from Qdrant.
    
    Usage:
        helper = NewsQueryHelper('localhost', 6333, 'gdelt_events')
        
        # Query by company ticker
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
        port: int = 6333,
        collection_name: str = 'gdelt_events',
        embedding_model: str = 'all-MiniLM-L6-v2',
        companies_file: str = 'companies_data.json'
    ):
        self.client = QdrantClient(host=host, port=port)
        self.collection_name = collection_name
        self.embedding_model = SentenceTransformer(embedding_model)
        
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
        
        field = 'company_tickers' if include_related else 'primary_tickers'
        
        results = self.client.scroll(
            collection_name=self.collection_name,
            scroll_filter=Filter(
                must=[
                    FieldCondition(
                        key=field,
                        match=MatchAny(any=[resolved_ticker])
                    )
                ]
            ),
            limit=limit,
            with_payload=True,
            with_vectors=False
        )
        
        return [self._format_result(point) for point in results[0]]
    
    def query_by_company_id(
        self,
        company_id: str,
        limit: int = 10,
        include_related: bool = False
    ) -> List[Dict]:
        """
        Query news by company ID (e.g., 'IN_INFOSYS').
        """
        field = 'company_ids' if include_related else 'primary_company_ids'
        
        results = self.client.scroll(
            collection_name=self.collection_name,
            scroll_filter=Filter(
                must=[
                    FieldCondition(
                        key=field,
                        match=MatchAny(any=[company_id])
                    )
                ]
            ),
            limit=limit,
            with_payload=True,
            with_vectors=False
        )
        
        return [self._format_result(point) for point in results[0]]
    
    def query_by_sector(
        self,
        sector: str,
        limit: int = 10
    ) -> List[Dict]:
        """
        Query news by sector (e.g., 'IT Services', 'Banking').
        """
        results = self.client.scroll(
            collection_name=self.collection_name,
            scroll_filter=Filter(
                must=[
                    FieldCondition(
                        key='sectors',
                        match=MatchAny(any=[sector])
                    )
                ]
            ),
            limit=limit,
            with_payload=True,
            with_vectors=False
        )
        
        return [self._format_result(point) for point in results[0]]
    
    def query_by_market(
        self,
        market: str,
        limit: int = 10
    ) -> List[Dict]:
        """
        Query news by market (e.g., 'NSE', 'NASDAQ', 'NYSE').
        """
        results = self.client.scroll(
            collection_name=self.collection_name,
            scroll_filter=Filter(
                must=[
                    FieldCondition(
                        key='markets',
                        match=MatchAny(any=[market])
                    )
                ]
            ),
            limit=limit,
            with_payload=True,
            with_vectors=False
        )
        
        return [self._format_result(point) for point in results[0]]
    
    def semantic_search(
        self,
        query: str,
        limit: int = 10,
        tickers: Optional[List[str]] = None,
        sectors: Optional[List[str]] = None,
        markets: Optional[List[str]] = None,
        company_ids: Optional[List[str]] = None,
        only_with_companies: bool = False
    ) -> List[Dict]:
        """
        Semantic search with optional company/sector filters.
        
        Args:
            query: Search query text
            limit: Maximum results
            tickers: Filter to specific tickers
            sectors: Filter to specific sectors
            markets: Filter to specific markets
            company_ids: Filter to specific company IDs
            only_with_companies: Only return results with company mentions
        """
        # Generate query embedding
        query_embedding = self.embedding_model.encode(query).tolist()
        
        # Build filter conditions
        must_conditions = []
        
        if tickers:
            resolved_tickers = [self._resolve_to_ticker(t) for t in tickers]
            must_conditions.append(
                FieldCondition(
                    key='company_tickers',
                    match=MatchAny(any=resolved_tickers)
                )
            )
        
        if sectors:
            must_conditions.append(
                FieldCondition(
                    key='sectors',
                    match=MatchAny(any=sectors)
                )
            )
        
        if markets:
            must_conditions.append(
                FieldCondition(
                    key='markets',
                    match=MatchAny(any=markets)
                )
            )
        
        if company_ids:
            must_conditions.append(
                FieldCondition(
                    key='company_ids',
                    match=MatchAny(any=company_ids)
                )
            )
        
        if only_with_companies:
            must_conditions.append(
                FieldCondition(
                    key='has_company_mention',
                    match=MatchValue(value=True)
                )
            )
        
        # Build filter
        query_filter = Filter(must=must_conditions) if must_conditions else None
        
        # Execute search
        results = self.client.search(
            collection_name=self.collection_name,
            query_vector=query_embedding,
            query_filter=query_filter,
            limit=limit,
            with_payload=True
        )
        
        return [self._format_search_result(point) for point in results]
    
    def query_by_any_identifier(
        self,
        identifier: str,
        limit: int = 10
    ) -> List[Dict]:
        """
        Smart query - accepts ticker, company name, alias, or company ID.
        
        Example:
            query_by_any_identifier('Infosys')
            query_by_any_identifier('INFY')
            query_by_any_identifier('IN_INFOSYS')
        """
        identifier_upper = identifier.upper()
        
        # Try to resolve to company info
        if identifier_upper in self.companies:
            company = self.companies[identifier_upper]
            ticker = company.get('ticker')
            company_id = company.get('id')
            
            # Query by ticker (most specific)
            return self.query_by_ticker(ticker, limit, include_related=True)
        
        # Fallback: try as ticker directly
        return self.query_by_ticker(identifier, limit, include_related=True)
    
    def _format_result(self, point) -> Dict:
        """Format a scroll result point"""
        payload = point.payload
        return {
            'id': point.id,
            'event_id': payload.get('event_id'),
            'title': payload.get('article_title'),
            'content': payload.get('article_content', '')[:500] + '...',
            'event_date': payload.get('event_date'),
            'source_url': payload.get('source_url'),
            'sentiment': payload.get('sentiment_category'),
            'companies': {
                'primary_tickers': payload.get('primary_tickers', []),
                'all_tickers': payload.get('company_tickers', []),
                'sectors': payload.get('sectors', []),
                'markets': payload.get('markets', [])
            }
        }
    
    def _format_search_result(self, point) -> Dict:
        """Format a search result point (includes score)"""
        result = self._format_result(point)
        result['score'] = point.score
        return result


# Convenience functions for quick usage
def query_company_news(
    identifier: str,
    host: str = 'localhost',
    port: int = 6333,
    limit: int = 10
) -> List[Dict]:
    """Quick function to query news by any company identifier"""
    helper = NewsQueryHelper(host, port)
    return helper.query_by_any_identifier(identifier, limit)


def search_company_news(
    query: str,
    tickers: Optional[List[str]] = None,
    sectors: Optional[List[str]] = None,
    host: str = 'localhost',
    port: int = 6333,
    limit: int = 10
) -> List[Dict]:
    """Quick function for semantic search with company filters"""
    helper = NewsQueryHelper(host, port)
    return helper.semantic_search(query, limit, tickers=tickers, sectors=sectors)