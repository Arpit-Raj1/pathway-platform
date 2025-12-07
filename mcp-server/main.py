import logging
import os
import requests
from typing import Optional
import pathway as pw
from pathway.xpacks.llm.mcp_server import McpServable, McpServer, PathwayMcp
from schemas.enriched_schema import EnrichedSchema
from schemas.filings_schema import FilingSearchSchema
from search_tool import web_search

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s - %(levelname)s - %(message)s"
)
logger = logging.getLogger(__name__)

# Pathway Vector Store configuration for news data
VECTOR_STORE_HOST = os.environ.get('VECTOR_STORE_HOST', 'localhost')
VECTOR_STORE_PORT = int(os.environ.get('VECTOR_STORE_PORT', 8765))
VECTOR_STORE_URL = f"http://{VECTOR_STORE_HOST}:{VECTOR_STORE_PORT}"

# Social media vector store configuration (Reddit data)
SOCIAL_VECTOR_STORE_HOST = os.environ.get('SOCIAL_VECTOR_STORE_HOST', 'localhost')
SOCIAL_VECTOR_STORE_PORT = int(os.environ.get('SOCIAL_VECTOR_STORE_PORT', 8766))
SOCIAL_VECTOR_STORE_URL = f"http://{SOCIAL_VECTOR_STORE_HOST}:{SOCIAL_VECTOR_STORE_PORT}"

# filing vector store configuration
FILING_VECTOR_STORE_HOST = os.environ.get('FILING_VECTOR_STORE_HOST', 'localhost')
FILING_VECTOR_STORE_PORT = int(os.environ.get('FILING_VECTOR_STORE_PORT', 8767))
FILING_VECTOR_STORE_URL = f"http://{FILING_VECTOR_STORE_HOST}:{FILING_VECTOR_STORE_PORT}"
FILING_SIMILARITY_THRESHOLD = float(os.environ.get('FILING_SIMILARITY_THRESHOLD', 0.3))


# Similarity threshold for semantic search results (0.0 to 1.0)
# Results below this threshold are filtered out when using semantic search fallback
# Only applies when news/social is NOT filtered by metadata (tickers/sectors)
SIMILARITY_THRESHOLD = float(os.environ.get('SIMILARITY_THRESHOLD', 0.5))

# Social media similarity threshold (can be different from news)
SOCIAL_SIMILARITY_THRESHOLD = float(os.environ.get('SOCIAL_SIMILARITY_THRESHOLD', 0.5))

pw.set_license_key("53D6D3-E64618-EE9F61-E2599C-DA31DB-V3")

rdkafka_settings = {
    "bootstrap.servers": os.environ.get('KAFKA_BROKER','http://localhost:9092'),
    "security.protocol": "plaintext",
    "group.id": "stock-processor-group",
    "session.timeout.ms": "6000",
}

enriched_olhc = pw.io.kafka.read(
    rdkafka_settings,
    topic="gold_stock_data",
    format="json",
    schema=EnrichedSchema,
    autocommit_duration_ms=100
)

logger.info("HI FROM MCP SERVER!")

class RequestSchema(pw.Schema):
    ticker: str
    # TODO make this include stock prediction window size (aka "granularity")


class NewsRequestSchema(pw.Schema):
    ticker: str
    k: int  # Number of news results to return


class SocialRequestSchema(pw.Schema):
    ticker: str
    k: int  # Number of social media results to return

class WebRequestSchema(pw.Schema):
    query: str
    k: int  # Number of social media results to return


def query_vector_store_with_filter(k: int = 5, metadata_filter: Optional[str] = None) -> list:
    """
    Query the Pathway Vector Store with strict metadata filter (no semantic query).
    Uses a generic query since we're filtering by metadata.
    
    Args:
        k: Number of results to return
        metadata_filter: JMESPath filter expression for ticker-based filtering
    
    Returns:
        List of matching documents with text, metadata, and distance scores
    """
    payload = {"query": "news", "k": k}  # Generic query, filtering is done by metadata
    if metadata_filter:
        payload["metadata_filter"] = metadata_filter
    
    try:
        response = requests.post(
            f"{VECTOR_STORE_URL}/v1/retrieve",
            json=payload,
            timeout=30
        )
        response.raise_for_status()
        return response.json()
    except Exception as e:
        logger.error(f"Error querying vector store with filter: {e}")
        return []


def query_vector_store(query: str, k: int = 5, metadata_filter: Optional[str] = None) -> list:
    """
    Query the Pathway Vector Store for relevant news documents using semantic search.
    
    Args:
        query: Text query for similarity search
        k: Number of results to return
        metadata_filter: Optional JMESPath filter expression
    
    Returns:
        List of matching documents with text, metadata, and distance scores
    """
    payload = {"query": query, "k": k}
    if metadata_filter:
        payload["metadata_filter"] = metadata_filter
    
    try:
        response = requests.post(
            f"{VECTOR_STORE_URL}/v1/retrieve",
            json=payload,
            timeout=30
        )
        response.raise_for_status()
        return response.json()
    except Exception as e:
        logger.error(f"Error querying vector store: {e}")
        return []


def query_social_vector_store(query: str, k: int = 5, metadata_filter: Optional[str] = None) -> list:
    """
    Query the Social Media Pathway Vector Store for relevant Reddit posts/discussions.
    
    Args:
        query: Text query for similarity search
        k: Number of results to return
        metadata_filter: Optional JMESPath filter expression
    
    Returns:
        List of matching documents with text and metadata
    """
    payload = {"query": query, "k": k}
    if metadata_filter:
        payload["metadata_filter"] = metadata_filter
    
    try:
        response = requests.post(
            f"{SOCIAL_VECTOR_STORE_URL}/v1/retrieve",
            json=payload,
            timeout=30
        )
        response.raise_for_status()
        return response.json()
    except Exception as e:
        logger.error(f"Error querying social vector store: {e}")
        return []

def query_filing_vector_store(query: str, k: int = 5, metadata_filter: Optional[str] = None) -> list:
    """
    Query the Filing Pathway Vector Store for relevant filings using semantic search.
    
    Args:
        query: Text query for similarity search
        k: Number of results to return
        metadata_filter: Optional JMESPath filter expression
    Returns:
        List of matching documents with text, metadata, and distance scores
    """
    payload = {"query": query, "k": k}
    if metadata_filter:
        payload["metadata_filter"] = metadata_filter
    
    try:
        response = requests.post(
            f"{FILING_VECTOR_STORE_URL}/v1/retrieve",
            json=payload,
            timeout=30
        )
        response.raise_for_status()
        return response.json()
    except Exception as e:
        logger.error(f"Error querying filing vector store: {e}")
        return []

def query_social_vector_store_with_filter(k: int = 5, metadata_filter: Optional[str] = None) -> list:
    """
    Query the Social Media Pathway Vector Store with strict metadata filter (no semantic query).
    Uses a generic query since we're filtering by metadata.
    
    Args:
        k: Number of results to return
        metadata_filter: JMESPath filter expression for ticker-based filtering
    
    Returns:
        List of matching documents with text, metadata, and distance scores
    """
    payload = {"query": "social media", "k": k}  # Generic query, filtering is done by metadata
    if metadata_filter:
        payload["metadata_filter"] = metadata_filter
    
    try:
        response = requests.post(
            f"{SOCIAL_VECTOR_STORE_URL}/v1/retrieve",
            json=payload,
            timeout=30
        )
        response.raise_for_status()
        return response.json()
    except Exception as e:
        logger.error(f"Error querying social vector store with filter: {e}")
        return []


def deduplicate_results(results: list) -> list:
    """
    Remove duplicate results based on URL or unique identifiers.
    
    Args:
        results: List of result dictionaries
        
    Returns:
        Deduplicated list of results
    """
    seen_ids = set()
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


class StockDataTool(McpServable):
    def get_price_and_suggested_action(self, input_from_client: pw.Table) -> pw.Table:
        """
        Return current price and suggested buy/sell/hold action based on stock data ML model
        """

        @pw.udf
        def stringify(tup):
            ret = ''
            for k, v in zip(enriched_olhc.column_names(), tup):
                # Skip this for now
                if k == 'ta_score':
                    continue

                ret += f"{k}: {v}, "

            return ret

        filered = enriched_olhc.join(input_from_client,
            pw.left.ticker == pw.right.ticker
        ).select(result=stringify(pw.make_tuple(*enriched_olhc)))

        single_row = filered.reduce(
            result=pw.reducers.latest(pw.this.result)
        )

        return input_from_client.join_left(single_row, id=pw.left.id).select(
            result=pw.right.result
        )
    
    def get_news(self, input_from_client: pw.Table) -> pw.Table:
        """
        Return relevant news articles for a given ticker by querying the Pathway Vector Store.
        First tries strict ticker metadata filtering, then falls back to semantic search.
        Includes deduplication to prevent multiple same results.
        """

        @pw.udf
        def fetch_news(ticker: str, k: int) -> str:
            """UDF to query the vector store for news related to the ticker."""
            if not ticker:
                return "No ticker provided"
            
            ticker_upper = ticker.upper()
            search_method = "STRICT_TICKER_FILTER"
            
            # Step 1: Try strict ticker-based metadata filtering first
            # This searches for exact ticker matches in primary_tickers or company_tickers
            ticker_filter = f"(contains(primary_tickers || `[]`, `{ticker_upper}`) || contains(company_tickers || `[]`, `{ticker_upper}`))"
            results = query_vector_store_with_filter(
                k=k,
                metadata_filter=ticker_filter
            )
            
            # Step 2: If no strict ticker matches, fall back to semantic search
            if not results:
                search_method = "SEMANTIC_SEARCH"
                logger.info(f"No strict ticker matches for {ticker_upper}, falling back to semantic search")
                results = query_vector_store(
                    query=f"{ticker} company stock news financial earnings",
                    k=k
                )
                
                # Filter out results below similarity threshold for semantic search
                if results:
                    filtered_results = []
                    for result in results:
                        if isinstance(result, dict):
                            distance = result.get('dist', result.get('distance', None))
                            if distance is not None:
                                similarity = max(0, 1 - (distance / 2))
                                if similarity >= SIMILARITY_THRESHOLD:
                                    filtered_results.append(result)
                            else:
                                # If no distance info, include the result
                                filtered_results.append(result)
                        else:
                            filtered_results.append(result)
                    results = filtered_results
                    
                    if not results:
                        return f"No news found for ticker {ticker_upper} above similarity threshold ({SIMILARITY_THRESHOLD})"
            
            if not results:
                return f"No news found for ticker {ticker_upper}"
            
            # Deduplicate results to prevent multiple same entries
            results = deduplicate_results(results)
            
            # Format results with similarity scores
            formatted = [f"🔍 Search Method: {search_method}\n"]
            for i, result in enumerate(results, 1):
                if isinstance(result, dict):
                    metadata = result.get('metadata', {})
                    
                    # Get similarity score (distance) - lower is better for L2, convert to similarity
                    distance = result.get('dist', result.get('distance', None))
                    if distance is not None:
                        # Convert L2 distance to similarity score (0-1 scale)
                        similarity = max(0, 1 - (distance / 2))
                        similarity_str = f"{similarity:.3f}"
                    else:
                        similarity_str = "N/A"
                    
                    title = metadata.get('article_title', 'N/A')
                    event_date = metadata.get('event_date', 'N/A')
                    sentiment = metadata.get('sentiment_category', 'N/A')
                    source_url = metadata.get('source_url', 'N/A')
                    tickers = metadata.get('primary_tickers', [])
                    sectors = metadata.get('sectors', [])
                    
                    # Use full article_summary from metadata (not truncated)
                    summary = metadata.get('article_summary', '')
                    if not summary:
                        # Fallback to text field if no summary in metadata
                        summary = result.get('text', result.get('content', ''))
                    
                    formatted.append(
                        f"[{i}] Title: {title}\n"
                        f"     Date: {event_date}\n"
                        f"     Sentiment: {sentiment}\n"
                        f"     Tickers: {tickers}\n"
                        f"     Sectors: {sectors}\n"
                        f"     Similarity Score: {similarity_str}\n"
                        f"     URL: {source_url}\n"
                        f"     Summary: {summary}"  # Full summary, no truncation
                    )
                else:
                    formatted.append(f"[{i}] {str(result)}")
            
            return "\n\n".join(formatted)

        # Apply the UDF to fetch news for each request row
        return input_from_client.select(
            result=fetch_news(pw.this.ticker, pw.this.k)
        )

    def get_social(self, input_from_client: pw.Table) -> pw.Table:
        """
        Return relevant social media posts (Reddit) for a given ticker by querying the Social Media Vector Store.
        Uses strict ticker filtering first, then falls back to semantic search with similarity threshold.
        Includes deduplication to prevent multiple same results.
        """

        @pw.udf
        def fetch_social(ticker: str, k: int) -> str:
            """UDF to query the social vector store for Reddit discussions related to the ticker."""
            if not ticker:
                return "No ticker provided"
            
            ticker_upper = ticker.upper()
            search_method = "STRICT_TICKER_FILTER"
            
            # Step 1: Try strict ticker-based metadata filtering first
            # For posts: check tickers_mentioned array
            # For companies: check ticker field
            # For sectors: no ticker filter applies
            ticker_filter = f"(contains(tickers_mentioned || `[]`, `{ticker_upper}`) || ticker == `{ticker_upper}` || contains(primary_company_names || `[]`, `{ticker}`))"
            results = query_social_vector_store_with_filter(
                k=k * 3,  # Request more to account for deduplication
                metadata_filter=ticker_filter
            )
            
            # Step 2: If no strict ticker matches, fall back to semantic search
            if not results:
                search_method = "SEMANTIC_SEARCH"
                logger.info(f"No strict ticker matches for {ticker_upper} in social data, falling back to semantic search")
                results = query_social_vector_store(
                    query=f"{ticker} stock investment discussion analysis",
                    k=k * 3  # Request more to account for deduplication
                )
                
                # Filter out results below similarity threshold for semantic search
                if results:
                    filtered_results = []
                    for result in results:
                        if isinstance(result, dict):
                            distance = result.get('dist', result.get('distance', None))
                            if distance is not None:
                                # Convert L2 distance to similarity score (0-1 scale)
                                similarity = max(0, 1 - (distance / 2))
                                if similarity >= SOCIAL_SIMILARITY_THRESHOLD:
                                    filtered_results.append(result)
                            else:
                                # If no distance info, include the result
                                filtered_results.append(result)
                        else:
                            filtered_results.append(result)
                    results = filtered_results
                    
                    if not results:
                        return f"No social media discussions found for ticker {ticker_upper} above similarity threshold ({SOCIAL_SIMILARITY_THRESHOLD})"
            
            if not results:
                return f"No social media discussions found for ticker {ticker_upper}"
            
            # Deduplicate results to prevent multiple same entries
            results = deduplicate_results(results)
            
            # Limit to requested k after deduplication
            results = results[:k]
            
            if not results:
                return f"No unique social media discussions found for ticker {ticker_upper} after deduplication"
            
            # Format results with similarity scores
            formatted = [f"🔍 Search Method: {search_method}\n📊 Found {len(results)} unique results for {ticker_upper}\n"]
            for i, result in enumerate(results, 1):
                if isinstance(result, dict):
                    metadata = result.get('metadata', {})
                    
                    # Handle both nested metadata and flat structure
                    if not metadata:
                        metadata = result
                    
                    # Get similarity score (distance) - lower is better for L2, convert to similarity
                    distance = result.get('dist', result.get('distance', None))
                    if distance is not None:
                        similarity = max(0, 1 - (distance / 2))
                        similarity_str = f"{similarity:.3f}"
                    else:
                        similarity_str = "N/A"
                    
                    # Get full text content instead of truncating
                    text = result.get('text', result.get('content', ''))
                    
                    doc_type = metadata.get('type', 'post')
                    title = metadata.get('title', metadata.get('name', 'N/A'))
                    subreddit = metadata.get('subreddit', 'N/A')
                    score = metadata.get('score', 0)
                    num_comments = metadata.get('num_comments', 0)
                    url = metadata.get('url', 'N/A')
                    tickers_mentioned = metadata.get('tickers_mentioned', [])
                    sector = metadata.get('sector', 'N/A')
                    total_engagement = metadata.get('total_engagement', 0)
                    
                    if doc_type == 'sector':
                        formatted.append(
                            f"[{i}] 📊 SECTOR: {sector}\n"
                            f"     Total Engagement: {total_engagement}\n"
                            f"     Similarity Score: {similarity_str}\n"
                            f"     Summary: {text}"
                        )
                    elif doc_type == 'company':
                        company_ticker = metadata.get('ticker', 'N/A')
                        company_name = metadata.get('name', title)
                        description = metadata.get('description', '')
                        formatted.append(
                            f"[{i}] 🏢 COMPANY: {company_name}\n"
                            f"     Ticker: {company_ticker}\n"
                            f"     Sector: {sector}\n"
                            f"     Engagement: {total_engagement}\n"
                            f"     Similarity Score: {similarity_str}\n"
                            f"     Description: {description}\n"
                            f"     Summary: {text}"
                        )
                    else:  # post
                        formatted.append(
                            f"[{i}] 📝 POST: {title}\n"
                            f"     Subreddit: r/{subreddit}\n"
                            f"     Score: {score} | Comments: {num_comments}\n"
                            f"     Tickers Mentioned: {tickers_mentioned}\n"
                            f"     Similarity Score: {similarity_str}\n"
                            f"     URL: {url}\n"
                            f"     Content: {text}"
                        )
                else:
                    formatted.append(f"[{i}] {str(result)}")
            
            return "\n\n".join(formatted)

        # Apply the UDF to fetch social media data for each request row
        return input_from_client.select(
            result=fetch_social(pw.this.ticker, pw.this.k)
        )
    
    # search filings
    def search_filings(self, input_from_client: pw.Table) -> pw.Table:
        """
        Search NSE filings using semantic search.
        
        Supports filtering by:
        - stock: Filter by stock symbol (e.g., "ADANIENT")
        - filing_type: Filter by type (e.g., "Annual", "Quarterly")
        
        Note: Date range filtering uses contains() not >= or <=
        Example: contains(date, `2024`) for year filtering
        """
        @pw.udf
        def do_search(query: str, k: int, metadata_filter: str | None) -> str:            
            if not query:
                return "No query provided"
            
            logger.info(f"Searching filings: query='{query}', k={k}, filter='{metadata_filter}'")
            
            # Query the filing vector store
            results = query_filing_vector_store(
                query=query,
                k=k,
                metadata_filter=metadata_filter
            )
            
            if not results:
                filter_desc = f" with filter: {metadata_filter}" if metadata_filter else ""
                return f"No filings found for query '{query}'{filter_desc}"
            
            # Filter by similarity threshold
            filtered_results = []
            for result in results:
                if isinstance(result, dict):
                    distance = result.get('dist', result.get('distance', None))
                    if distance is not None:
                        similarity = max(0, 1 - (distance / 2))
                        if similarity >= FILING_SIMILARITY_THRESHOLD:
                            result['_similarity'] = similarity
                            filtered_results.append(result)
                    else:
                        filtered_results.append(result)
                else:
                    filtered_results.append(result)
            
            results = filtered_results
            
            if not results:
                return f"No filings found for query '{query}' above similarity threshold ({FILING_SIMILARITY_THRESHOLD})"
            
            # Deduplicate
            results = deduplicate_results(results)
            
            # Format results
            formatted = [f"Filing Search Results\n Query: {query}\n Found {len(results)} filings\n"]
            
            for i, result in enumerate(results, 1):
                if isinstance(result, dict):
                    metadata = result.get('metadata', {})
                    if not metadata:
                        metadata = result
                    
                    # Get similarity score
                    similarity = result.get('_similarity')
                    if similarity is None:
                        distance = result.get('dist', result.get('distance', None))
                        if distance is not None:
                            similarity = max(0, 1 - (distance / 2))
                    similarity_str = f"{similarity:.3f}" if similarity else "N/A"
                    
                    # Extract filing metadata
                    stock_symbol = metadata.get('stock', 'N/A')
                    filing_id = metadata.get('filing_id', 'N/A')
                    date = metadata.get('date', 'N/A')
                    f_type = metadata.get('filing_type', 'N/A')
                    source_pdf = metadata.get('source_pdf', 'N/A')
                    categories = metadata.get('categories', '[]')
                    
                    # 1. Retrieve the Full JSON Data from metadata
                    full_data = metadata.get('full_data', {})
                    import json
                    # Pretty print the JSON data so it's readable
                    full_data_str = json.dumps(full_data, indent=2) if full_data else "N/A"

                    # Get text content
                    text = result.get('text', '') 
                    
                    formatted.append(
                        f"[{i}]Filing: {stock_symbol} - {f_type}\n"
                        f"     Filing ID: {filing_id}\n"
                        f"     Date: {date}\n"
                        f"     Categories: {categories}\n"
                        f"     Source: {source_pdf}\n"
                        f"     Similarity: {similarity_str}\n"
                        f"     Search Context: {text}\n"
                        f"     STRUCTURED DATA \n{full_data_str}"
                    )
                else:
                    formatted.append(f"[{i}] {str(result)}")
            
            return "\n\n".join(formatted)

        return input_from_client.select(
            result=do_search(pw.this.query, pw.this.k, pw.this.metadata_filter)
        )


    def get_web(self, input_from_client: pw.Table) -> pw.Table:
        @pw.udf
        def call_web_search(query: str, k: int):
            return web_search(query, k)

        return input_from_client.select(
            result=call_web_search(pw.this.query, pw.this.k))
    
    def register_mcp(self, server: McpServer):
        server.tool(
          "get_price_and_suggested_action",
          request_handler=self.get_price_and_suggested_action,
          schema=RequestSchema,
        )
        
        server.tool(
            "get_news",
            request_handler=self.get_news,
            schema=NewsRequestSchema,
        )
        server.tool(
            "get_social",
            request_handler=self.get_social,
            schema=SocialRequestSchema,
        )
        server.tool(
            "web_search",
            request_handler=self.get_web,
            schema=WebRequestSchema,
        )
        server.tool(
            "search_filings",
            request_handler=self.search_filings,
            schema=FilingSearchSchema,
        )
        
    

pathway_mcp_server = PathwayMcp(
    name="Pathway MCP Server",
    transport='streamable-http',
    host="0.0.0.0",
    port=8123,
    serve=[StockDataTool()],
)

pw.run()
