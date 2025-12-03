import logging
import os
import requests
from typing import Optional
import pathway as pw
from pathway.xpacks.llm.mcp_server import McpServable, McpServer, PathwayMcp
from schemas.enriched_schema import EnrichedSchema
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

pw.set_license_key("53D6D3-E64618-EE9F61-E2599C-DA31DB-V3")

rdkafka_settings = {
    "bootstrap.servers": os.environ.get('KAFKA_BROKER','http://localhost:9092'),
    "security.protocol": "plaintext",
    "group.id": "stock-processor-group",
    "session.timeout.ms": "6000",
}

enriched_olhc = pw.io.kafka.read(
    rdkafka_settings,
    topic="signals_stock_data",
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

def query_vector_store(query: str, k: int = 5, metadata_filter: Optional[str] = None) -> list:
    """
    Query the Pathway Vector Store for relevant news documents.
    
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


class StockDataTool(McpServable):
    def get_olhc_and_prediction(self, input_from_client: pw.Table) -> pw.Table:
        """
        Return the stock OLHC data along with prediction
        """

        @pw.udf
        def stringify(tup):
            ret = ''
            for k, v in zip(enriched_olhc.column_names(), tup):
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
        """

        @pw.udf
        def fetch_news(ticker: str, k: int) -> str:
            """UDF to query the vector store for news related to the ticker."""
            if not ticker:
                return "No ticker provided"
            
            # Query the vector store with ticker-related search
            results = query_vector_store(
                query=f"{ticker} company stock news",
                k=k,
                metadata_filter=f"contains(primary_tickers || `[]`, `{ticker.upper()}`)"
            )
            
            if not results:
                # Fallback: try semantic search without metadata filter
                results = query_vector_store(
                    query=f"{ticker} company stock news financial",
                    k=k
                )
            
            if not results:
                return f"No news found for ticker {ticker}"
            
            # Format results as a readable string
            formatted = []
            for i, result in enumerate(results, 1):
                if isinstance(result, dict):
                    text = result.get('text', result.get('content', ''))[:500]
                    metadata = result.get('metadata', {})
                    title = metadata.get('article_title', 'N/A')
                    event_date = metadata.get('event_date', 'N/A')
                    sentiment = metadata.get('sentiment_category', 'N/A')
                    source_url = metadata.get('source_url', 'N/A')
                    tickers = metadata.get('primary_tickers', [])
                    
                    formatted.append(
                        f"[{i}] Title: {title}\n"
                        f"    Date: {event_date}\n"
                        f"    Sentiment: {sentiment}\n"
                        f"    Tickers: {tickers}\n"
                        f"    URL: {source_url}\n"
                        f"    Summary: {text[:300]}..."
                    )
                else:
                    formatted.append(f"[{i}] {str(result)[:300]}")
            
            return "\n\n".join(formatted)

        # Apply the UDF to fetch news for each request row
        return input_from_client.select(
            result=fetch_news(pw.this.ticker, pw.this.k)
        )

    def get_social(self, input_from_client: pw.Table) -> pw.Table:
        """
        Return relevant social media posts (Reddit) for a given ticker by querying the Social Media Vector Store.
        """

        @pw.udf
        def fetch_social(ticker: str, k: int) -> str:
            """UDF to query the social vector store for Reddit discussions related to the ticker."""
            if not ticker:
                return "No ticker provided"
            
            # Query the social vector store with ticker-related search
            # First try filtering by ticker in tickers_mentioned or ticker field
            results = query_social_vector_store(
                query=f"{ticker} stock discussion reddit",
                k=k,
                metadata_filter=f"(ticker == `{ticker.upper()}` || contains(tickers_mentioned || `[]`, `{ticker.upper()}`))"
            )
            
            if not results:
                # Fallback: try semantic search without metadata filter
                results = query_social_vector_store(
                    query=f"{ticker} company stock investment reddit discussion",
                    k=k
                )
            
            if not results:
                return f"No social media discussions found for ticker {ticker}"
            
            # Format results as a readable string
            formatted = []
            for i, result in enumerate(results, 1):
                if isinstance(result, dict):
                    text = result.get('text', result.get('content', ''))
                    metadata = result.get('metadata', {})
                    
                    # Handle both nested metadata and flat structure
                    if not metadata:
                        metadata = result
                    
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
                            f"    Total Engagement: {total_engagement}\n"
                            f"    Summary: {text[:300]}..."
                        )
                    elif doc_type == 'company':
                        company_ticker = metadata.get('ticker', 'N/A')
                        formatted.append(
                            f"[{i}] 🏢 COMPANY: {title}\n"
                            f"    Ticker: {company_ticker}\n"
                            f"    Sector: {sector}\n"
                            f"    Engagement: {total_engagement}\n"
                            f"    Summary: {text[:300]}..."
                        )
                    else:  # post
                        formatted.append(
                            f"[{i}] 📝 POST: {title[:80] + '...' if len(str(title)) > 80 else title}\n"
                            f"    Subreddit: r/{subreddit}\n"
                            f"    Score: {score} | Comments: {num_comments}\n"
                            f"    Tickers Mentioned: {tickers_mentioned}\n"
                            f"    URL: {url[:60] + '...' if len(str(url)) > 60 else url}\n"
                            f"    Content: {text[:250]}..."
                        )
                else:
                    formatted.append(f"[{i}] {str(result)[:300]}")
            
            return "\n\n".join(formatted)

        # Apply the UDF to fetch social media data for each request row
        return input_from_client.select(
            result=fetch_social(pw.this.ticker, pw.this.k)
        )

    def get_web(self, input_from_client: pw.Table) -> pw.Table:
        @pw.udf
        def call_web_search(query: str, k: int):
            return web_search(query, k)

        return input_from_client.select(
            result=call_web_search(pw.this.query, pw.this.k))
    
    def register_mcp(self, server: McpServer):
        server.tool(
            "get_olhc_and_prediction",
            request_handler=self.get_olhc_and_prediction,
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
        
    

pathway_mcp_server = PathwayMcp(
    name="Pathway MCP Server",
    transport="streamable-http",
    host="0.0.0.0",
    port=8123,
    serve=[StockDataTool()],
)

pw.run()