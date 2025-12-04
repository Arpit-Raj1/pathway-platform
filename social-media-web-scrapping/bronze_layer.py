"""
Bronze Layer: Automated Reddit Financial Data Ingestion via Search
Searches Reddit for company names, stock tickers, and financial news
Streams results to Kafka for downstream processing
Exposes Prometheus metrics for monitoring
"""

import os
import json
from confluent_kafka import Producer
from datetime import datetime, timezone
import time
import schedule
from dotenv import load_dotenv
import praw
from typing import List, Dict, Set, Tuple
from prometheus_client import start_http_server, Counter, Gauge, Histogram, Summary
import threading

load_dotenv()

# -----------------------------------------
# PROMETHEUS METRICS
# -----------------------------------------
# Counters (always increasing)
POSTS_FETCHED_TOTAL = Counter(
    'bronze_reddit_posts_fetched_total',
    'Total number of Reddit posts fetched',
    ['company_id', 'subreddit', 'query_type']
)

COMMENTS_FETCHED_TOTAL = Counter(
    'bronze_reddit_comments_fetched_total',
    'Total number of Reddit comments fetched',
    ['subreddit']
)

SEARCH_QUERIES_TOTAL = Counter(
    'bronze_reddit_search_queries_total',
    'Total number of search queries executed',
    ['query_type', 'status']
)

KAFKA_MESSAGES_SENT_TOTAL = Counter(
    'bronze_kafka_messages_sent_total',
    'Total number of messages sent to Kafka',
    ['topic', 'status']
)

FETCH_CYCLES_TOTAL = Counter(
    'bronze_fetch_cycles_total',
    'Total number of fetch cycles completed',
    ['status']
)

POSTS_FILTERED_TOTAL = Counter(
    'bronze_reddit_posts_filtered_total',
    'Total number of posts filtered out as irrelevant',
    ['reason']
)

# Gauges (current values)
POSTS_LAST_FETCH = Gauge(
    'bronze_reddit_posts_last_fetch',
    'Number of posts fetched in last fetch cycle'
)

COMMENTS_LAST_FETCH = Gauge(
    'bronze_reddit_comments_last_fetch',
    'Number of comments fetched in last fetch cycle'
)

UNIQUE_SUBREDDITS_LAST_FETCH = Gauge(
    'bronze_reddit_unique_subreddits_last_fetch',
    'Number of unique subreddits in last fetch'
)

COMPANIES_COVERED_LAST_FETCH = Gauge(
    'bronze_reddit_companies_covered_last_fetch',
    'Number of companies with posts in last fetch'
)

PROCESSED_POST_IDS_COUNT = Gauge(
    'bronze_reddit_processed_post_ids_count',
    'Number of post IDs in deduplication cache'
)

# Histograms (distributions)
FETCH_DURATION_SECONDS = Histogram(
    'bronze_fetch_duration_seconds',
    'Time spent on fetch cycles',
    buckets=[10, 30, 60, 120, 300, 600, 1200, 1800]
)

SEARCH_DURATION_SECONDS = Histogram(
    'bronze_search_duration_seconds',
    'Time spent on individual searches',
    ['query_type'],
    buckets=[0.5, 1, 2, 5, 10, 30]
)

POSTS_PER_SEARCH_HISTOGRAM = Histogram(
    'bronze_posts_per_search',
    'Number of posts returned per search query',
    ['query_type'],
    buckets=[0, 1, 5, 10, 15, 20, 25, 50]
)

# Summary (quantiles)
POST_SCORE_SUMMARY = Summary(
    'bronze_reddit_post_score',
    'Summary of Reddit post scores'
)

POST_COMMENTS_SUMMARY = Summary(
    'bronze_reddit_post_num_comments',
    'Summary of number of comments per post'
)

# Metrics server configuration
METRICS_PORT = int(os.getenv("PROMETHEUS_METRICS_PORT", "8000"))

# Reddit API Configuration
reddit = praw.Reddit(
    client_id=os.getenv("REDDIT_CLIENT_ID", "stfQv-7DgTT_h6kveEkfFw"),
    client_secret=os.getenv("REDDIT_CLIENT_SECRET", "8BuhNJ0duAcR4QeqfULxGdBXtfsFWw"),
    user_agent=os.getenv("REDDIT_USER_AGENT", "Calamity/0.1 by SplendidSurvivor"),
)

# Configuration
KAFKA_BROKER = os.getenv("KAFKA_BROKER", "localhost:9092")
FETCH_INTERVAL_MINUTES = int(os.getenv("FETCH_INTERVAL_MINUTES", "240"))

# Bronze Layer Topics
BRONZE_POST_TOPIC = os.getenv("BRONZE_POST_TOPIC", "bronze_reddit_posts")
BRONZE_COMMENT_TOPIC = os.getenv("BRONZE_COMMENT_TOPIC", "bronze_reddit_comments")
BRONZE_METADATA_TOPIC = os.getenv("BRONZE_METADATA_TOPIC", "bronze_reddit_metadata")

# Search Configuration
POSTS_PER_SEARCH = int(os.getenv("POSTS_PER_SEARCH", "25"))
SEARCH_TIME_FILTER = os.getenv("SEARCH_TIME_FILTER", "week")  # hour, day, week, month, year, all
SEARCH_SORT = os.getenv("SEARCH_SORT", "relevance")  # relevance, hot, top, new, comments


# -----------------------------------------
# COMPANY DATA LOADING
# -----------------------------------------
def load_companies() -> List[Dict]:
    """
    Load company data from JSON config file.
    Returns list of company dictionaries with search terms.
    """
    config_path = os.getenv("COMPANIES_CONFIG_PATH", "companies_data.json")
    
    if os.path.exists(config_path):
        try:
            with open(config_path, "r") as f:
                config = json.load(f)
                companies = config.get("companies", [])
                print(f"[Bronze] Loaded {len(companies)} companies from {config_path}")
                return companies
        except Exception as e:
            print(f"[Bronze] Error loading companies from JSON: {e}")
    
    # Fallback: try company_subreddits.json format
    alt_config_path = os.getenv("SUBREDDITS_CONFIG_PATH", "company_subreddits.json")
    if os.path.exists(alt_config_path):
        try:
            with open(alt_config_path, "r") as f:
                config = json.load(f)
                companies = config.get("companies", [])
                # Convert to search-friendly format
                converted = []
                for c in companies:
                    converted.append({
                        "id": c.get("symbol", c.get("company_name", "")),
                        "name": c.get("company_name", ""),
                        "ticker": c.get("symbol", ""),
                        "sector": c.get("industry", ""),
                        "aliases": [c.get("company_name", ""), c.get("symbol", "")],
                        "sector_tags": c.get("sector_tags", [])
                    })
                print(f"[Bronze] Loaded {len(converted)} companies from {alt_config_path}")
                return converted
        except Exception as e:
            print(f"[Bronze] Error loading from alt config: {e}")
    
    print("[Bronze] No company config found, using defaults")
    return DEFAULT_COMPANIES


# Default companies for fallback
DEFAULT_COMPANIES = [
    {"id": "RELIANCE", "name": "Reliance Industries", "ticker": "RELIANCE", "aliases": ["Reliance", "RIL"]},
    {"id": "TCS", "name": "Tata Consultancy Services", "ticker": "TCS", "aliases": ["TCS", "Tata Consultancy"]},
    {"id": "INFY", "name": "Infosys", "ticker": "INFY", "aliases": ["Infosys", "INFY"]},
    {"id": "HDFCBANK", "name": "HDFC Bank", "ticker": "HDFCBANK", "aliases": ["HDFC", "HDFC Bank"]},
    {"id": "ICICIBANK", "name": "ICICI Bank", "ticker": "ICICIBANK", "aliases": ["ICICI", "ICICI Bank"]},
]


# Company-specific critical news keywords for filtering
COMPANY_CRITICAL_KEYWORDS = [
    # Stock & Trading
    "stock", "share", "shares", "trading", "buy", "sell", "hold",
    # Financial Performance
    "earnings", "revenue", "profit", "loss", "quarterly", "annual", "results",
    "q1", "q2", "q3", "q4", "fy", "guidance", "forecast", "outlook",
    # Corporate Events
    "dividend", "bonus", "split", "buyback", "ipo", "fpo", "ofs",
    "merger", "acquisition", "takeover", "deal", "partnership",
    # Management & Governance
    "ceo", "cfo", "cto", "board", "director", "management", "resign", "appoint",
    # Market Impact
    "upgrade", "downgrade", "target", "rating", "analyst", "recommendation",
    "bullish", "bearish", "breakout", "support", "resistance",
    # News & Events
    "news", "update", "announcement", "breaking", "alert", "report",
    # Regulatory
    "sebi", "rbi", "sec", "regulation", "compliance", "investigation", "fraud",
    # Financials
    "debt", "equity", "valuation", "pe", "eps", "roe", "margin",
]


def generate_search_queries(companies: List[Dict]) -> List[Dict]:
    """
    Generate COMPANY-SPECIFIC search queries for stock news and critical events.
    Focuses only on company-related searches to avoid general market noise.
    """
    queries = []
    seen_queries = set()
    
    for company in companies:
        company_id = company.get("id", company.get("name", ""))
        company_name = company.get("name", company.get("company_name", ""))
        ticker = company.get("ticker", company.get("symbol", ""))
        sector = company.get("sector", company.get("industry", ""))
        aliases = company.get("aliases", [])
        
        # Build search terms - ONLY company-specific queries
        search_terms = []
        
        # Priority 1: Ticker + stock context (most relevant)
        if ticker:
            ticker_stock_queries = [
                f"{ticker} stock",
                f"{ticker} shares",
                f"${ticker}",  # Common stock mention format
            ]
            for q in ticker_stock_queries:
                if q not in seen_queries:
                    search_terms.append({
                        "query": q,
                        "type": "ticker_stock",
                        "priority": 1
                    })
                    seen_queries.add(q)
                    break  # Only add one ticker+stock query per company
        
        # Priority 2: Ticker + critical news events
        if ticker:
            critical_queries = [
                f"{ticker} earnings",
                f"{ticker} results",
                f"{ticker} news",
            ]
            for q in critical_queries:
                if q not in seen_queries:
                    search_terms.append({
                        "query": q,
                        "type": "ticker_news",
                        "priority": 2
                    })
                    seen_queries.add(q)
                    break  # Only add one critical query per company
        
        # Priority 3: Company name + stock (for better matching)
        if company_name and len(company_name) > 3:  # Skip very short names
            # Extract short name for search (e.g., "Infosys" from "Infosys Limited")
            short_name = company_name.split()[0] if company_name else ""
            if short_name and short_name not in seen_queries and short_name != ticker:
                search_terms.append({
                    "query": f"{short_name} stock",
                    "type": "company_stock",
                    "priority": 3
                })
                seen_queries.add(short_name)
        
        # Priority 4: Corporate action queries (mergers, dividends, etc.)
        if ticker:
            action_queries = [
                f"{ticker} dividend",
                f"{ticker} merger",
                f"{ticker} acquisition",
            ]
            for q in action_queries:
                if q not in seen_queries:
                    search_terms.append({
                        "query": q,
                        "type": "corporate_action",
                        "priority": 4
                    })
                    seen_queries.add(q)
                    break  # Only add one action query per company
        
        for term in search_terms:
            queries.append({
                "company_id": company_id,
                "company_name": company_name,
                "ticker": ticker,
                "sector": sector,
                "search_query": term["query"],
                "query_type": term["type"],
                "priority": term["priority"]
            })
    
    # Sort by priority (lower = more important)
    queries.sort(key=lambda x: x["priority"])
    
    return queries


def is_company_relevant(title: str, selftext: str, ticker: str, company_name: str) -> bool:
    """
    Check if a post is actually relevant to the specific company.
    Filters out noise by requiring company-specific keywords.
    """
    text = f"{title} {selftext}".lower()
    ticker_lower = ticker.lower() if ticker else ""
    company_lower = company_name.lower() if company_name else ""
    
    # Must contain the ticker or company name
    has_company_mention = False
    if ticker_lower and (ticker_lower in text or f"${ticker_lower}" in text):
        has_company_mention = True
    if company_lower:
        # Check for company name (first word at least)
        short_name = company_lower.split()[0] if company_lower else ""
        if short_name and short_name in text:
            has_company_mention = True
    
    if not has_company_mention:
        return False
    
    # Must also contain at least one critical keyword
    has_critical_keyword = any(kw in text for kw in COMPANY_CRITICAL_KEYWORDS)
    
    return has_critical_keyword


# REMOVED: General financial searches that add noise
# Only company-specific searches are now used
# To add back general searches, uncomment below:
# GENERAL_FINANCIAL_SEARCHES = [
#     {"query": "stock market news", "type": "market_news", "priority": 10},
#     ...
# ]


# -----------------------------------------
# DYNAMIC SUBREDDIT LOADING (LEGACY - kept for compatibility)
# -----------------------------------------
def load_subreddits():
    """
    Load subreddits from JSON config file or environment variable.
    This allows the list to be updated dynamically without code changes.
    """
    # Option 1: From JSON file (preferred for large lists)
    config_path = os.getenv("SUBREDDITS_CONFIG_PATH", "scripts/company_subreddits.json")
    if os.path.exists(config_path):
        try:
            with open(config_path, "r") as f:
                config = json.load(f)
                subreddits = config.get("subreddits", [])
                print(
                    f"[Bronze] Loaded {len(subreddits)} subreddits from {config_path}"
                )
                return subreddits
        except Exception as e:
            print(f"[Bronze] Error loading subreddits from JSON: {e}")

    # Option 2: From environment variable (comma-separated)
    env_subreddits = os.getenv("FINANCIAL_SUBREDDITS", "")
    if env_subreddits:
        subreddits = [s.strip() for s in env_subreddits.split(",") if s.strip()]
        if subreddits:
            print(f"[Bronze] Loaded {len(subreddits)} subreddits from environment")
            return subreddits

    # Option 3: Fallback to default list
    print("[Bronze] Using default subreddit list")
    return DEFAULT_SUBREDDITS


# Default fallback subreddits
DEFAULT_SUBREDDITS = [
   "IndianStockMarket",
    "IndiaInvestments",
    "IndianStreetBets",
    "DalalStreetTalks",
    "stockmarketindia",
    "NSEIndia",
    "BSEIndia",
    "IndianEconomy",
    "FintechIndia",
    "IndiaTax",
    "PersonalFinanceIndia",
    "CreditCardsIndia",
    "IPOIndia",
    "MutualFundsIndia",
    "developersIndia",
    "IndianProgrammers",
    "IndiaTech",
    "IndianStartups",
    "CarsIndia",
    "IndianBikes",
    "indianmedschool",
    "indianrealestate",
    "ConstructionIndia",
    "IndianDefense",
    "IndianRailways",
    "IndiaInfrastructure",
    "RelianceIndustries",
    "TataMotors",
    "TCS",
    "Infosys",
    "Wipro",
    "HDFCBank",
    "ICICIBank",
    "SBI",
    "Zomato",
    "Paytm",
    "AdaniGroup",
    "Adani",
    "OlaElectric",
    "RoyalEnfield",
    "investing",
    "stocks",
    "ValueInvesting",
    "securityanalysis",
    "dividends",
    "wallstreetbets",
    "options",
    "thetagang",
    "algotrading",
    "forex",
    "globalmarkets",
    "emergingmarkets",
    "economics",
    "finance",
    "Banking",
    "Fintech",
    "Insurance",
    "OilandGas",
    "Energy",
    "renewableenergy",
    "GreenEnergy",
    "solar",
    "ElectricVehicles",
    "automotive",
    "cars",
    "motorcycles",
    "technology",
    "tech",
    "programming",
    "softwareengineering",
    "csmajors",
    "consulting",
    "accounting",
    "biotech",
    "Pharma",
    "medicine",
    "Chemicals",
    "chemicalengineering",
    "chemistry",
    "Engineering",
    "civilengineering",
    "mechanicalengineering",
    "Construction",
    "Aerospace",
    "Defense",
    "SupplyChain",
    "Logistics",
    "telecom",
    "networking",
    "5g",
    "Mining",
    "Metals",
    "Steel",
    "commodities",
    "Agriculture",
    "Farming",
    "RealEstate",
    "startups",
    "entrepreneur",
    "marketing",
    "sales",
    "legaladviceindia",
    "CharteredAccountants",
    "India",
    "IndiaSpeaks",
    "UnitedStatesOfIndia"
]


# Load subreddits at startup
FINANCIAL_SUBREDDITS = load_subreddits()


# Keywords to filter relevant posts
FINANCIAL_KEYWORDS = [
    "stock",
    "market",
    "trading",
    "investment",
    "portfolio",
    "earnings",
    "revenue",
    "profit",
    "loss",
    "shares",
    "ipo",
    "merger",
    "acquisition",
    "dividend",
    "nasdaq",
    "dow",
    "s&p",
    "bull",
    "bear",
    "calls",
    "puts",
    "fintech",
    "crypto",
    "bitcoin",
    "ethereum",
    "blockchain",
    "fed",
    "interest rate",
    "inflation",
    "recession",
    "growth",
    "forecast",
]

# Kafka Producer
producer = Producer(
    {
        "bootstrap.servers": KAFKA_BROKER,
        "message.max.bytes": 10485760,
        "compression.type": "gzip",
    }
)


def search_reddit(
    query: str,
    limit: int = POSTS_PER_SEARCH,
    time_filter: str = SEARCH_TIME_FILTER,
    sort: str = SEARCH_SORT,
    subreddit: str = None,  # type: ignore
    query_type: str = "unknown"
) -> List:
    """
    Search Reddit for posts matching the query.
    
    Args:
        query: Search query string
        limit: Maximum number of results
        time_filter: Time filter (hour, day, week, month, year, all)
        sort: Sort method (relevance, hot, top, new, comments)
        subreddit: Optional - limit search to specific subreddit
        query_type: Type of query for metrics tracking
    
    Returns:
        List of submission objects
    """
    start_time = time.time()
    try:
        if subreddit:
            # Search within specific subreddit
            search_target = reddit.subreddit(subreddit)
        else:
            # Search all of Reddit
            search_target = reddit.subreddit("all")
        
        results = list(search_target.search(
            query=query,
            sort=sort,
            time_filter=time_filter,
            limit=limit
        ))
        
        # Track metrics
        duration = time.time() - start_time
        SEARCH_DURATION_SECONDS.labels(query_type=query_type).observe(duration)
        SEARCH_QUERIES_TOTAL.labels(query_type=query_type, status="success").inc()
        POSTS_PER_SEARCH_HISTOGRAM.labels(query_type=query_type).observe(len(results))
        
        return results
    
    except Exception as e:
        print(f"  [Search Error] Query '{query}': {e}")
        SEARCH_QUERIES_TOTAL.labels(query_type=query_type, status="error").inc()
        return []


def process_submission(
    submission,
    search_metadata: Dict,
    processed_post_ids: Set[str]
) -> Tuple[Dict, List[Dict]]:  # type: ignore
    """
    Process a single Reddit submission and its comments.
    Filters posts to ensure they are actually relevant to the company.
    
    Returns:
        Tuple of (post_data, list of comment_data) or (None, []) if filtered out
    """
    # Skip if already processed
    if submission.id in processed_post_ids:
        POSTS_FILTERED_TOTAL.labels(reason="duplicate").inc()
        return None, []  # type: ignore
    
    # Get company info for relevance filtering
    ticker = search_metadata.get("ticker", "")
    company_name = search_metadata.get("company_name", "")
    company_id = search_metadata.get("company_id", "unknown")
    query_type = search_metadata.get("query_type", "unknown")
    
    # Filter: Check if post is actually relevant to this company
    if ticker or company_name:  # Only filter if we have company context
        if not is_company_relevant(
            submission.title,
            submission.selftext,
            ticker,
            company_name
        ):
            # Post doesn't seem relevant to the company - skip
            POSTS_FILTERED_TOTAL.labels(reason="irrelevant").inc()
            return None, []  # type: ignore
    
    processed_post_ids.add(submission.id)
    subreddit_name = str(submission.subreddit)
    
    # Bronze: Store RAW post data with search context
    post_data = {
        "post_id": submission.id,
        "title": submission.title,
        "selftext": submission.selftext,
        "score": submission.score,
        "upvote_ratio": submission.upvote_ratio,
        "num_comments": submission.num_comments,
        "created_utc": datetime.fromtimestamp(
            submission.created_utc, tz=timezone.utc
        ).isoformat(),
        "subreddit": subreddit_name,
        "url": submission.url,
        "author": str(submission.author) if submission.author else "[deleted]",
        "permalink": f"https://reddit.com{submission.permalink}",
        "is_self": submission.is_self,
        "link_flair_text": submission.link_flair_text or "",
        # Search context - helps downstream processing
        "search_query": search_metadata.get("search_query", ""),
        "search_type": search_metadata.get("query_type", ""),
        "matched_company_id": search_metadata.get("company_id", ""),
        "matched_company_name": search_metadata.get("company_name", ""),
        "matched_ticker": search_metadata.get("ticker", ""),
        "matched_sector": search_metadata.get("sector", ""),
        # Bronze metadata
        "ingestion_timestamp": datetime.now(timezone.utc).isoformat(),
        "source": "reddit_search_api",
        "fetch_type": "search",
        "layer": "bronze",
    }
    
    # Track post metrics
    POSTS_FETCHED_TOTAL.labels(
        company_id=company_id,
        subreddit=subreddit_name,
        query_type=query_type
    ).inc()
    POST_SCORE_SUMMARY.observe(submission.score)
    POST_COMMENTS_SUMMARY.observe(submission.num_comments)
    
    # Send post to Kafka
    try:
        producer.produce(
            BRONZE_POST_TOPIC,
            key=post_data["post_id"].encode("utf-8"),
            value=json.dumps(post_data).encode("utf-8"),
        )
        KAFKA_MESSAGES_SENT_TOTAL.labels(topic=BRONZE_POST_TOPIC, status="success").inc()
    except Exception as e:
        KAFKA_MESSAGES_SENT_TOTAL.labels(topic=BRONZE_POST_TOPIC, status="error").inc()
        print(f"    Error sending post to Kafka: {e}")
    
    # Fetch top comments
    comments_data = []
    try:
        submission.comments.replace_more(limit=0)
        for comment in submission.comments[:5]:  # Top 5 comments
            if hasattr(comment, "body"):
                comment_data = {
                    "comment_id": comment.id,
                    "post_id": submission.id,
                    "body": comment.body,
                    "score": comment.score,
                    "created_utc": datetime.fromtimestamp(
                        comment.created_utc, tz=timezone.utc
                    ).isoformat(),
                    "author": str(comment.author) if comment.author else "[deleted]",
                    "parent_id": comment.parent_id,
                    "subreddit": subreddit_name,
                    # Search context
                    "search_query": search_metadata.get("search_query", ""),
                    "matched_company_id": search_metadata.get("company_id", ""),
                    "matched_ticker": search_metadata.get("ticker", ""),
                    # Bronze metadata
                    "ingestion_timestamp": datetime.now(timezone.utc).isoformat(),
                    "source": "reddit_search_api",
                    "layer": "bronze",
                }
                
                try:
                    producer.produce(
                        BRONZE_COMMENT_TOPIC,
                        key=comment_data["comment_id"].encode("utf-8"),
                        value=json.dumps(comment_data).encode("utf-8"),
                    )
                    KAFKA_MESSAGES_SENT_TOTAL.labels(topic=BRONZE_COMMENT_TOPIC, status="success").inc()
                    COMMENTS_FETCHED_TOTAL.labels(subreddit=subreddit_name).inc()
                except Exception as e:
                    KAFKA_MESSAGES_SENT_TOTAL.labels(topic=BRONZE_COMMENT_TOPIC, status="error").inc()
                    print(f"    Error sending comment to Kafka: {e}")
                
                comments_data.append(comment_data)
    
    except Exception as e:
        print(f"    Warning: Error fetching comments for post {submission.id}: {e}")
    
    return post_data, comments_data


def is_financial_relevant(title, selftext=""):
    """Check if post is financially relevant"""
    text = f"{title} {selftext}".lower()
    return any(keyword in text for keyword in FINANCIAL_KEYWORDS)


def fetch_subreddit_posts(subreddit_name, limit=10, time_filter="month"):
    """Fetch posts from a single subreddit (Legacy function - kept for compatibility)"""
    posts_data = []
    comments_data = []

    try:
        subreddit = reddit.subreddit(subreddit_name)

        # Fetch hot posts
        for submission in subreddit.hot(limit=limit):
            # Check if financially relevant
            if not is_financial_relevant(submission.title, submission.selftext):
                continue

            # Bronze: Store RAW post data
            post_data = {
                "post_id": submission.id,
                "title": submission.title,
                "selftext": submission.selftext,
                "score": submission.score,
                "upvote_ratio": submission.upvote_ratio,
                "num_comments": submission.num_comments,
                "created_utc": datetime.fromtimestamp(
                    submission.created_utc, tz=timezone.utc
                ).isoformat(),
                "subreddit": subreddit_name,
                "url": submission.url,
                "author": str(submission.author) if submission.author else "[deleted]",
                "permalink": f"{submission.permalink}",
                "is_self": submission.is_self,
                "link_flair_text": submission.link_flair_text or "",
                # Bronze metadata
                "ingestion_timestamp": datetime.now(timezone.utc).isoformat(),
                "source": "reddit_api",
                "fetch_type": "hot",
                "layer": "bronze",
            }
            # print(post_data)
            # Send to Kafka
            producer.produce(
                BRONZE_POST_TOPIC,
                key=post_data["post_id"].encode("utf-8"),
                value=json.dumps(post_data).encode("utf-8"),
            )
            posts_data.append(post_data)

            # Fetch top comments
            try:
                submission.comments.replace_more(limit=0)
                for comment in submission.comments[:5]:  # Top 5 comments
                    if hasattr(comment, "body"):
                        comment_data = {
                            "comment_id": comment.id,
                            "post_id": submission.id,
                            "body": comment.body,
                            "score": comment.score,
                            "created_utc": datetime.fromtimestamp(
                                comment.created_utc, tz=timezone.utc
                            ).isoformat(),
                            "author": (
                                str(comment.author) if comment.author else "[deleted]"
                            ),
                            "parent_id": comment.parent_id,
                            "subreddit": subreddit_name,
                            # Bronze metadata
                            "ingestion_timestamp": datetime.now(
                                timezone.utc
                            ).isoformat(),
                            "source": "reddit_api",
                            "layer": "bronze",
                        }

                        producer.produce(
                            BRONZE_COMMENT_TOPIC,
                            key=comment_data["comment_id"].encode("utf-8"),
                            value=json.dumps(comment_data).encode("utf-8"),
                        )
                        comments_data.append(comment_data)
            except Exception as e:
                print(
                    f"  Warning: Error fetching comments for post {submission.id}: {e}"
                )

            time.sleep(0.5)  # Rate limiting

    except Exception as e:
        print(f"  Error fetching {subreddit_name}: {e}")

    return posts_data, comments_data


def fetch_reddit_news():
    """
    Main fetch function: Search Reddit for company-specific stock news.
    Uses search API to find relevant company news and critical events.
    Filters out general market noise.
    """
    print(f"\n[{datetime.now(timezone.utc).isoformat()}] Starting Reddit search fetch...")
    fetch_start_time = time.time()
    
    # Load company data
    companies = load_companies()
    
    # Generate search queries - ONLY company-specific queries
    search_queries = generate_search_queries(companies)
    print(f"[Bronze] Generated {len(search_queries)} company-specific search queries")
    print(f"[Bronze] Focus: Company-specific stock news and critical events only")
    
    # Limit queries to avoid rate limiting (can be configured)
    max_queries = int(os.getenv("MAX_SEARCH_QUERIES", "100"))
    search_queries = search_queries[:max_queries]
    print(f"[Bronze] Will execute {len(search_queries)} searches (max: {max_queries})")
    
    # Track processed posts to avoid duplicates
    processed_post_ids: Set[str] = set()
    
    all_posts = []
    all_comments = []
    
    metadata = {
        "fetch_timestamp": datetime.now(timezone.utc).isoformat(),
        "search_queries_executed": [],
        "total_posts": 0,
        "total_comments": 0,
        "posts_by_query": {},
        "posts_by_company": {},
        "posts_by_subreddit": {},
        "layer": "bronze",
        "fetch_mode": "search",
    }
    
    # Execute searches
    for i, query_info in enumerate(search_queries):
        search_query = query_info["search_query"]
        company_id = query_info["company_id"]
        query_type = query_info.get("query_type", "unknown")
        
        print(f"  [{i+1}/{len(search_queries)}] Searching: '{search_query}' ({query_type})")
        
        # Execute search with query_type for metrics
        results = search_reddit(
            query=search_query,
            limit=POSTS_PER_SEARCH,
            time_filter=SEARCH_TIME_FILTER,
            sort=SEARCH_SORT,
            query_type=query_type
        )
        
        posts_from_query = 0
        comments_from_query = 0
        
        for submission in results:
            post_data, comments_data = process_submission(
                submission,
                query_info,
                processed_post_ids
            )
            
            if post_data:
                all_posts.append(post_data)
                all_comments.extend(comments_data)
                posts_from_query += 1
                comments_from_query += len(comments_data)
                
                # Track by subreddit
                sr = post_data["subreddit"]
                if sr not in metadata["posts_by_subreddit"]:
                    metadata["posts_by_subreddit"][sr] = 0
                metadata["posts_by_subreddit"][sr] += 1
        
        # Update metadata
        metadata["search_queries_executed"].append(search_query)
        metadata["posts_by_query"][search_query] = posts_from_query
        
        if company_id not in metadata["posts_by_company"]:
            metadata["posts_by_company"][company_id] = 0
        metadata["posts_by_company"][company_id] += posts_from_query
        
        print(f"    → Found {posts_from_query} posts, {comments_from_query} comments")
        
        # Rate limiting - Reddit API allows ~60 requests/minute
        time.sleep(1.5)
    
    # Update final metadata
    metadata["total_posts"] = len(all_posts)
    metadata["total_comments"] = len(all_comments)
    metadata["unique_subreddits"] = len(metadata["posts_by_subreddit"])
    
    # Send metadata to Kafka
    try:
        producer.produce(
            BRONZE_METADATA_TOPIC,
            value=json.dumps(metadata).encode("utf-8")
        )
        KAFKA_MESSAGES_SENT_TOTAL.labels(topic=BRONZE_METADATA_TOPIC, status="success").inc()
    except Exception as e:
        KAFKA_MESSAGES_SENT_TOTAL.labels(topic=BRONZE_METADATA_TOPIC, status="error").inc()
        print(f"Error sending metadata to Kafka: {e}")
    
    producer.flush()
    
    # Update Prometheus gauges for last fetch
    fetch_duration = time.time() - fetch_start_time
    FETCH_DURATION_SECONDS.observe(fetch_duration)
    POSTS_LAST_FETCH.set(len(all_posts))
    COMMENTS_LAST_FETCH.set(len(all_comments))
    UNIQUE_SUBREDDITS_LAST_FETCH.set(len(metadata["posts_by_subreddit"]))
    COMPANIES_COVERED_LAST_FETCH.set(len(metadata["posts_by_company"]))
    PROCESSED_POST_IDS_COUNT.set(len(processed_post_ids))
    FETCH_CYCLES_TOTAL.labels(status="success").inc()
    
    print(f"\n  ✓ Fetched {len(all_posts)} unique posts and {len(all_comments)} comments")
    print(f"  ✓ From {len(metadata['posts_by_subreddit'])} different subreddits")
    print(f"  ✓ Covering {len(metadata['posts_by_company'])} companies/topics")
    print(f"  ✓ Fetch completed in {fetch_duration:.2f} seconds")
    
    return all_posts, all_comments


def fetch_all_reddit_data():
    """
    Wrapper that calls the new search-based fetch.
    Kept for backward compatibility.
    """
    return fetch_reddit_news()


def scheduled_fetch():
    """Wrapper for scheduled execution with error tracking"""
    try:
        fetch_reddit_news()
    except Exception as e:
        FETCH_CYCLES_TOTAL.labels(status="error").inc()
        print(f"Error during scheduled fetch: {e}")
        import traceback
        traceback.print_exc()


def start_metrics_server():
    """Start the Prometheus metrics HTTP server in a background thread"""
    try:
        start_http_server(METRICS_PORT)
        print(f"[Metrics] Prometheus metrics server started on port {METRICS_PORT}")
        print(f"[Metrics] Metrics available at http://localhost:{METRICS_PORT}/metrics")
    except Exception as e:
        print(f"[Metrics] Warning: Could not start metrics server: {e}")


def main():
    """Main execution loop"""
    print("=" * 70)
    print("Reddit Financial News Fetcher - Bronze Layer (Search Mode)")
    print("=" * 70)
    print(f"Kafka Broker: {KAFKA_BROKER}")
    print(f"Fetch Interval: {FETCH_INTERVAL_MINUTES} minutes")
    print(f"Posts per Search: {POSTS_PER_SEARCH}")
    print(f"Search Time Filter: {SEARCH_TIME_FILTER}")
    print(f"Search Sort: {SEARCH_SORT}")
    print(f"Output Topics: {BRONZE_POST_TOPIC}, {BRONZE_COMMENT_TOPIC}")
    print(f"Prometheus Metrics Port: {METRICS_PORT}")
    print("=" * 70)

    # Start Prometheus metrics server
    start_metrics_server()

    # Initial fetch
    print("\n[Scheduler] Running initial fetch...")
    fetch_reddit_news()

    # Schedule recurring fetches
    schedule.every(FETCH_INTERVAL_MINUTES).minutes.do(scheduled_fetch)

    print(f"\n[Scheduler] ✓ Scheduled to run every {FETCH_INTERVAL_MINUTES} minutes")
    print("[Scheduler] Press Ctrl+C to stop\n")

    # Run scheduler
    try:
        while True:
            schedule.run_pending()
            time.sleep(30)  # Check every 30 seconds
    except KeyboardInterrupt:
        print("\n\n[Shutdown] Stopping fetcher...")
        producer.flush()
        print("[Shutdown] ✓ Gracefully shut down")


if __name__ == "__main__":
    main()
