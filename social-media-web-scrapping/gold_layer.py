"""
Enhanced Gold Layer: Direct Human-Readable Report Generation
Combines aggregation and report generation into a single pipeline
Output: Clean, hierarchical JSON organized by Sector -> Companies -> Posts
Exposes Prometheus metrics for monitoring
"""

import os
import json
import pathway as pw
from datetime import datetime
from collections import defaultdict
from typing import List, Dict, Any
from company_tagger import CompanyTagger
from prometheus_client import start_http_server, Counter, Gauge, Histogram, Summary
import threading
import time

# -----------------------------------------
# PROMETHEUS METRICS
# -----------------------------------------
# Counters (always increasing)
POSTS_PROCESSED_TOTAL = Counter(
    'gold_posts_processed_total',
    'Total number of posts processed by gold layer',
    ['sector']
)

SECTORS_GENERATED_TOTAL = Counter(
    'gold_sectors_generated_total',
    'Total number of sector reports generated',
    ['sector']
)

COMPANIES_TAGGED_TOTAL = Counter(
    'gold_companies_tagged_total',
    'Total number of company tagging operations',
    ['status']
)

KAFKA_MESSAGES_WRITTEN_TOTAL = Counter(
    'gold_kafka_messages_written_total',
    'Total number of messages written to Kafka',
    ['topic', 'status']
)

SECTOR_INFERENCE_TOTAL = Counter(
    'gold_sector_inference_total',
    'Total number of sector inference operations',
    ['method']  # company_lookup, tagger_discovery, keyword_inference
)

# Gauges (current values)
POSTS_PER_SECTOR = Gauge(
    'gold_posts_per_sector',
    'Number of posts in each sector',
    ['sector']
)

COMPANIES_PER_SECTOR = Gauge(
    'gold_companies_per_sector',
    'Number of companies in each sector',
    ['sector']
)

TOTAL_SECTORS_ACTIVE = Gauge(
    'gold_total_sectors_active',
    'Total number of active sectors'
)

TOTAL_POSTS_IN_PIPELINE = Gauge(
    'gold_total_posts_in_pipeline',
    'Total posts currently in gold pipeline'
)

TOTAL_COMPANIES_DISCOVERED = Gauge(
    'gold_total_companies_discovered',
    'Total unique companies discovered'
)

LAST_REPORT_GENERATION_TIME = Gauge(
    'gold_last_report_generation_timestamp',
    'Timestamp of last report generation'
)

# Histograms (distributions)
REPORT_GENERATION_DURATION = Histogram(
    'gold_report_generation_duration_seconds',
    'Time spent generating sector reports',
    ['sector'],
    buckets=[0.1, 0.5, 1, 2, 5, 10, 30, 60]
)

POSTS_PER_REPORT = Histogram(
    'gold_posts_per_report',
    'Number of posts per sector report',
    buckets=[1, 5, 10, 25, 50, 100, 250, 500, 1000]
)

COMPANIES_PER_REPORT = Histogram(
    'gold_companies_per_report',
    'Number of companies per sector report',
    buckets=[1, 2, 5, 10, 20, 50, 100]
)

# Summary (quantiles)
POST_ENGAGEMENT_SUMMARY = Summary(
    'gold_post_engagement',
    'Summary of post engagement scores in gold layer'
)

SECTOR_AVG_SCORE_SUMMARY = Summary(
    'gold_sector_avg_score',
    'Summary of average scores per sector'
)

# Metrics server configuration
METRICS_PORT = int(os.getenv("GOLD_PROMETHEUS_METRICS_PORT", "8002"))

# Kafka config
rdkafka_settings = {
    "bootstrap.servers": os.getenv("KAFKA_BROKER", "localhost:9092"),
    "security.protocol": os.getenv("KAFKA_SECURITY_PROTOCOL", "PLAINTEXT"),
    "group.id": "gold-layer-enhanced",
}

POST_TOPIC = os.getenv("SILVER_POST_TOPIC", "silver_reddit_posts")
GOLD_SECTOR_TOPIC = os.getenv("GOLD_SECTOR_TOPIC", "gold_sector_analytics")
COMPANIES_FILE = os.getenv("COMPANIES_DATA_FILE", "companies_data.json")
FINAL_REPORT = os.getenv("FINAL_REPORT_FILE", "final_report.json")


# -----------------------------------------
# COMPANY DATA LOADER
# -----------------------------------------
def load_company_data():
    """Load company metadata for enrichment."""
    try:
        with open(COMPANIES_FILE, "r") as f:
            data = json.load(f)
        lookup = {}
        for c in data.get("companies", []):
            lookup[c["id"]] = {
                "name": c["name"],
                "ticker": c["ticker"],
                "sector": c["sector"],
                "market": c["market"],
                "description": c.get("description", ""),
                "related_companies": c.get("related_companies", []),
            }
        return lookup
    except Exception as e:
        print(f"[Gold] Error loading company data: {e}")
        return {}


COMPANY_LOOKUP = load_company_data()

# Initialize Company Tagger for sector-related discovery
try:
    COMPANY_TAGGER = CompanyTagger(COMPANIES_FILE)
    print("[Gold] CompanyTagger initialized successfully")
except Exception as e:
    print(f"[Gold] Warning: CompanyTagger not available: {e}")
    COMPANY_TAGGER = None


# -----------------------------------------
# SCHEMAS
# -----------------------------------------
class SilverPostSchema(pw.Schema):
    post_id: str
    title: str
    selftext: str
    score: int
    upvote_ratio: float
    num_comments: int
    created_utc: str
    subreddit: str
    author: str
    permalink: str
    tickers: str
    primary_companies: str
    affected_companies: str
    is_quality_post: bool
    ingestion_timestamp: str
    processing_timestamp: str
    layer: str


class PostSchema(pw.Schema):
    title: str
    url: str
    subreddit: str
    score: float
    comments: Any
    posted_at: str


class MetricSchema(pw.Schema):
    total_posts: int
    total_engagement: float
    avg_score: float


class EngagementSchema(pw.Schema):
    score: Any
    comments: Any
    upvote_ratio: Any
    total_engagement: Any


class TopPostSchema(pw.Schema):
    title: str
    url: str
    subreddit: str
    posted_at: str
    engagement: pw.Json  # EnagagementSchema
    tickers_mentioned: Dict[str, Any]
    primary_companies: Dict[str, Any]
    related_companies: Dict[str, Any]


class SummarySchema(pw.Schema):
    total_posts: int
    total_companies: int
    average_score: float
    average_upvote_ratio: float
    total_comments: int
    total_engagement: float


class CompanySchema(pw.Schema):
    company_name: str
    ticker: str
    market: str
    sector: str
    description: str
    posts: pw.Json  # Post Schema
    metrics: pw.Json  # Metric Schema
    top_posts: pw.Json  # Top Post Schema
    generated_at: str


class ReportSchema(pw.Schema):

    sector_name: str
    summary: pw.Json
    companies: pw.Json
    processing_timestamp: str
    layer: str
    diff: int
    time: float


# -----------------------------------------
# HELPER FUNCTIONS
# -----------------------------------------
def split_pipe(s: str) -> list:
    """Split pipe-separated string into list."""
    if not s:
        return []
    return [x.strip() for x in s.split("|") if x.strip()]


# Keyword-based sector inference for posts without company matches
# Sectors: Information Technology, Financial Services, Healthcare, Consumer Staples,
# Consumer Discretionary, Energy, Industrials, Materials, Communication Services,
# Utilities, Real Estate, Defence
SECTOR_KEYWORDS = {
    "Information Technology": [
        "tech",
        "software",
        "saas",
        "cloud",
        "ai",
        "artificial intelligence",
        "machine learning",
        "ml",
        "data",
        "cybersecurity",
        "semiconductor",
        "chip",
        "nvidia",
        "amd",
        "intel",
        "microsoft",
        "google",
        "apple",
        "meta",
        "aws",
        "azure",
        "coding",
        "programming",
        "developer",
        "startup",
        "silicon valley",
        "it services",
        "digital",
        "automation",
        "api",
        "platform",
        "app",
        "mobile",
        "web",
        "internet",
        "crypto",
        "blockchain",
        "edtech",
        "healthtech",
        "deeptech",
        "tcs",
        "infosys",
        "wipro",
        "hcl",
        "cognizant",
        "accenture",
        "ibm",
        "oracle",
        "sap",
        "salesforce",
        "adobe",
        "servicenow",
        "workday",
        "computer",
        "server",
    ],
    "Financial Services": [
        "bank",
        "banking",
        "finance",
        "financial",
        "investment",
        "stock",
        "trading",
        "hedge fund",
        "mutual fund",
        "etf",
        "portfolio",
        "dividend",
        "interest rate",
        "fed",
        "federal reserve",
        "rbi",
        "inflation",
        "credit",
        "loan",
        "mortgage",
        "insurance",
        "fintech",
        "payment",
        "wallet",
        "upi",
        "visa",
        "mastercard",
        "jpmorgan",
        "goldman",
        "wall street",
        "ipo",
        "merger",
        "acquisition",
        "private equity",
        "venture capital",
        "vc",
        "funding",
        "valuation",
        "market cap",
        "hdfc",
        "icici",
        "sbi",
        "kotak",
        "axis bank",
        "blackrock",
        "nifty",
        "sensex",
        "dow jones",
        "nasdaq",
        "s&p 500",
        "bse",
        "nse",
    ],
    "Healthcare": [
        "health",
        "healthcare",
        "medical",
        "medicine",
        "pharma",
        "pharmaceutical",
        "drug",
        "fda",
        "clinical trial",
        "biotech",
        "biotechnology",
        "vaccine",
        "hospital",
        "patient",
        "doctor",
        "therapy",
        "treatment",
        "cancer",
        "diabetes",
        "covid",
        "pandemic",
        "pfizer",
        "moderna",
        "johnson",
        "eli lilly",
        "merck",
        "abbvie",
        "wellness",
        "fitness",
        "mental health",
        "sun pharma",
        "dr reddy",
        "cipla",
        "lupin",
        "biocon",
        "diagnosis",
    ],
    "Consumer Staples": [
        "fmcg",
        "food",
        "beverage",
        "grocery",
        "supermarket",
        "walmart",
        "costco",
        "coca-cola",
        "pepsi",
        "nestle",
        "unilever",
        "procter",
        "colgate",
        "household",
        "personal care",
        "tobacco",
        "alcohol",
        "itc",
        "hul",
        "britannia",
        "dabur",
        "marico",
        "godrej consumer",
        "maggi",
        "nescafe",
        "dairy",
        "packaged food",
        "snacks",
        "detergent",
    ],
    "Consumer Discretionary": [
        "tesla",
        "ev",
        "electric vehicle",
        "automotive",
        "car",
        "vehicle",
        "automobile",
        "motor",
        "retail",
        "e-commerce",
        "ecommerce",
        "shopping",
        "luxury",
        "fashion",
        "apparel",
        "nike",
        "adidas",
        "restaurant",
        "hotel",
        "travel",
        "tourism",
        "entertainment",
        "gaming",
        "uber",
        "lyft",
        "airbnb",
        "tata motors",
        "maruti",
        "mahindra",
        "bajaj auto",
        "hero",
        "tvs",
        "hyundai",
        "honda",
        "toyota",
        "bmw",
        "mercedes",
        "audi",
        "porsche",
        "ferrari",
        "lamborghini",
        "rolex",
        "gucci",
        "louis vuitton",
        "prada",
        "zara",
        "h&m",
        "starbucks",
    ],
    "Energy": [
        "oil",
        "gas",
        "petroleum",
        "energy",
        "crude",
        "opec",
        "drilling",
        "refinery",
        "exxon",
        "chevron",
        "shell",
        "bp",
        "reliance",
        "ongc",
        "renewable",
        "solar",
        "wind",
        "clean energy",
        "green energy",
        "ev charging",
        "battery",
        "lithium",
        "hydrogen",
        "nuclear",
        "ioc",
        "bpcl",
        "hpcl",
        "gail",
        "adani green",
        "tata power energy",
        "coal",
        "natural gas",
        "lng",
        "fuel",
        "petrol",
        "diesel",
    ],
    "Industrials": [
        "manufacturing",
        "industrial",
        "construction",
        "infrastructure",
        "engineering",
        "machinery",
        "equipment",
        "logistics",
        "shipping",
        "freight",
        "railway",
        "airline",
        "aviation",
        "caterpillar",
        "3m",
        "honeywell",
        "siemens",
        "abb",
        "larsen",
        "l&t",
        "bhel",
        "ups",
        "fedex",
        "dhl",
        "maersk",
        "ge",
        "general electric",
        "factory",
        "automation",
        "robotics",
        "supply chain",
        "warehouse",
    ],
    "Materials": [
        "steel",
        "metal",
        "mining",
        "gold",
        "silver",
        "copper",
        "aluminum",
        "iron ore",
        "chemical",
        "cement",
        "paper",
        "packaging",
        "tata steel",
        "jsw",
        "vedanta",
        "hindalco",
        "commodity",
        "raw material",
        "bhp",
        "rio tinto",
        "vale",
        "freeport",
        "nucor",
        "ultratech",
        "ambuja",
        "acc",
        "asian paints",
        "berger",
        "pidilite",
    ],
    "Communication Services": [
        "telecom",
        "telecommunications",
        "5g",
        "network",
        "broadband",
        "internet service",
        "media",
        "advertising",
        "social media",
        "facebook",
        "instagram",
        "twitter",
        "youtube",
        "tiktok",
        "snapchat",
        "airtel",
        "jio",
        "verizon",
        "at&t",
        "t-mobile",
        "content",
        "streaming",
        "netflix",
        "disney",
        "spotify",
        "amazon prime",
        "hotstar",
        "vodafone",
        "idea",
        "bsnl",
        "news",
        "broadcast",
        "entertainment",
    ],
    "Utilities": [
        "utility",
        "utilities",
        "power",
        "electricity",
        "water",
        "gas utility",
        "grid",
        "transmission",
        "distribution",
        "renewable power",
        "hydro",
        "thermal",
        "ntpc",
        "power grid",
        "tata power",
        "adani power",
        "torrent power",
        "cesc",
        "jsw energy",
        "nhpc",
        "sjvn",
        "electric utility",
        "water utility",
        "sewage",
        "waste management",
    ],
    "Real Estate": [
        "real estate",
        "property",
        "housing",
        "residential",
        "commercial",
        "office space",
        "mall",
        "reit",
        "rent",
        "lease",
        "builder",
        "developer",
        "dlf",
        "godrej properties",
        "brigade",
        "sobha",
        "prestige",
        "oberoi realty",
        "lodha",
        "embassy",
        "brookfield",
        "prologis",
        "simon property",
        "apartment",
        "condo",
        "mortgage",
        "home loan",
        "plot",
        "land",
        "township",
    ],
    "Defence": [
        "defence",
        "defense",
        "military",
        "army",
        "navy",
        "air force",
        "weapon",
        "missile",
        "fighter jet",
        "tank",
        "submarine",
        "warship",
        "lockheed",
        "boeing defence",
        "northrop",
        "raytheon",
        "general dynamics",
        "bae systems",
        "hal",
        "hindustan aeronautics",
        "bharat electronics",
        "bel",
        "bdl",
        "bharat dynamics",
        "mazagon dock",
        "cochin shipyard",
        "drdo",
        "isro",
        "space",
        "satellite",
        "ammunition",
        "explosive",
        "palantir",
        "surveillance",
        "security",
        "cybersecurity defense",
        "border",
        "national security",
        "armed forces",
        "pentagon",
    ],
}


def infer_sector_from_text(title: str, content: str = "") -> str:
    """
    Infer sector from text using keyword matching.
    Returns the sector with the most keyword matches.
    """
    text = f"{title} {content}".lower()

    sector_scores = {}
    for sector, keywords in SECTOR_KEYWORDS.items():
        score = sum(1 for kw in keywords if kw in text)
        if score > 0:
            sector_scores[sector] = score

    if sector_scores:
        # Return sector with highest score
        return max(sector_scores, key=lambda s: sector_scores[s])

    return "Other"

def get_first_company(primary: str, affected: str) -> str:
    """Get the first (most relevant) company."""
    primary_list = split_pipe(primary)
    if primary_list:
        return primary_list[0]
    affected_list = split_pipe(affected)
    if affected_list:
        return affected_list[0]
    return "UNKNOWN"


def get_sector_for_company(company_id: str) -> str:
    """Get sector for a company ID."""
    if company_id in COMPANY_LOOKUP:
        return COMPANY_LOOKUP[company_id]["sector"]
    return "Other"


def get_company_name(company_id: str) -> str:
    """Get display name for a company ID."""
    if company_id in COMPANY_LOOKUP:
        return COMPANY_LOOKUP[company_id]["name"]
    return company_id


def get_company_ticker(company_id: str) -> str:
    """Get ticker for a company ID."""
    if company_id in COMPANY_LOOKUP:
        return COMPANY_LOOKUP[company_id]["ticker"]
    return ""


def get_company_market(company_id: str) -> str:
    """Get market for a company ID."""
    if company_id in COMPANY_LOOKUP:
        return COMPANY_LOOKUP[company_id]["market"]
    return ""


def discover_sectors_from_content(title: str, content: str) -> dict:
    """
    Use CompanyTagger to discover companies and sectors from post content.
    Returns dict with sectors, primary_companies, and related_companies.
    """
    if COMPANY_TAGGER is None:
        COMPANIES_TAGGED_TOTAL.labels(status="skipped").inc()
        return {"sectors": [], "primary_companies": [], "related_companies": []}

    try:
        result = COMPANY_TAGGER.tag_article(
            title=title,
            content=content,
            include_sector_related=True
        )
        COMPANIES_TAGGED_TOTAL.labels(status="success").inc()
        return {
            "sectors": result.get("sectors", []),
            "primary_company_ids": result.get("primary_company_ids", []),
            "related_company_ids": result.get("related_company_ids", []),
            "all_company_ids": result.get("company_ids", []),
            "matches": result.get("matches", []),
        }
    except Exception as e:
        print(f"[Gold] Error in discover_sectors_from_content: {e}")
        COMPANIES_TAGGED_TOTAL.labels(status="error").inc()
        return {"sectors": [], "primary_companies": [], "related_companies": []}


def determine_sector_smart(
    primary_companies: str,
    affected_companies: str,
    title: str,
    selftext: str,
) -> str:
    """
    Smart sector determination using multiple strategies:
    1. First try company lookup from primary/affected companies
    2. Then use CompanyTagger to discover from content
    3. Finally fall back to keyword-based inference
    """
    # Strategy 1: Get sector from primary/affected companies
    primary_list = split_pipe(primary_companies)
    for cid in primary_list:
        if cid in COMPANY_LOOKUP:
            SECTOR_INFERENCE_TOTAL.labels(method="company_lookup").inc()
            return COMPANY_LOOKUP[cid]["sector"]

    affected_list = split_pipe(affected_companies)
    for cid in affected_list:
        if cid in COMPANY_LOOKUP:
            SECTOR_INFERENCE_TOTAL.labels(method="company_lookup").inc()
            return COMPANY_LOOKUP[cid]["sector"]

    # Strategy 2: Use CompanyTagger to discover from content
    discovered = discover_sectors_from_content(title, selftext)
    discovered_sectors = discovered.get("sectors", [])
    if discovered_sectors:
        SECTOR_INFERENCE_TOTAL.labels(method="tagger_discovery").inc()
        return discovered_sectors[0]  # Return first discovered sector

    # Strategy 3: Keyword-based inference
    inferred_sector = infer_sector_from_text(title, selftext)
    SECTOR_INFERENCE_TOTAL.labels(method="keyword_inference").inc()
    return inferred_sector


def get_lead_company_and_sector(
    primary_companies: str,
    affected_companies: str,
    title: str,
    selftext: str,
) -> str:
    """
    Get lead company, falling back to discovered companies from content.
    Returns pipe-separated: "company_id|sector"
    """
    # Try primary companies first
    primary_list = split_pipe(primary_companies)
    for cid in primary_list:
        if cid in COMPANY_LOOKUP:
            return f"{cid}|{COMPANY_LOOKUP[cid]['sector']}"

    # Try affected companies
    affected_list = split_pipe(affected_companies)
    for cid in affected_list:
        if cid in COMPANY_LOOKUP:
            return f"{cid}|{COMPANY_LOOKUP[cid]['sector']}"

    # Try CompanyTagger discovery
    discovered = discover_sectors_from_content(title, selftext)
    discovered_companies = discovered.get("primary_company_ids", [])
    if discovered_companies:
        cid = discovered_companies[0]
        if cid in COMPANY_LOOKUP:
            return f"{cid}|{COMPANY_LOOKUP[cid]['sector']}"

    # All company discovery - check if tagger found any
    all_companies = discovered.get("all_company_ids", [])
    if all_companies:
        cid = all_companies[0]
        if cid in COMPANY_LOOKUP:
            return f"{cid}|{COMPANY_LOOKUP[cid]['sector']}"

    # Fall back to keyword inference for sector
    inferred_sector = infer_sector_from_text(title, selftext)
    return f"UNKNOWN|{inferred_sector}"


def parse_company_sector(company_sector_str: str) -> tuple:
    """Parse 'company_id|sector' string into tuple."""
    parts = company_sector_str.split("|", 1)
    if len(parts) == 2:
        return parts[0], parts[1]
    return "UNKNOWN", "Other"


def get_sector_from_combined(company_sector_str: str) -> str:
    """Extract sector from combined string."""
    _, sector = parse_company_sector(company_sector_str)
    return sector


def get_company_from_combined(company_sector_str: str) -> str:
    """Extract company from combined string."""
    company, _ = parse_company_sector(company_sector_str)
    return company


def build_readable_post(
    title: str,
    permalink: str,
    score: int,
    num_comments: int,
    upvote_ratio: float,
    subreddit: str,
    created_utc: str,
    tickers: str,
    primary_companies: str,
    affected_companies: str,
    selftext: str = "",
) -> str:
    """Build a clean, human-readable post object with sector-related discovery."""
    primary_list = split_pipe(primary_companies)
    affected_list = split_pipe(affected_companies)

    # Use CompanyTagger to discover additional companies from content
    discovered = discover_sectors_from_content(title, selftext)
    discovered_sectors = discovered.get("sectors", [])

    # Add discovered companies that aren't already in primary/affected
    all_known_ids = set(primary_list + affected_list)
    sector_related_ids = [
        cid
        for cid in discovered.get("related_company_ids", [])
        if cid not in all_known_ids
    ]

    # Enrich primary companies
    primary_details = []
    for cid in primary_list:
        primary_details.append(
            {
                "company_id": cid,
                "company_name": get_company_name(cid),
                "ticker": get_company_ticker(cid),
                "sector": get_sector_for_company(cid),
            }
        )

    # Enrich affected companies (exclude duplicates)
    affected_details = []
    for cid in affected_list:
        if cid not in primary_list:
            affected_details.append(
                {
                    "company_id": cid,
                    "company_name": get_company_name(cid),
                    "ticker": get_company_ticker(cid),
                    "sector": get_sector_for_company(cid),
                }
            )

    # Add sector-related companies discovered by tagger
    sector_related_details = []
    for cid in sector_related_ids[:5]:  # Limit to top 5 related
        sector_related_details.append(
            {
                "company_id": cid,
                "company_name": get_company_name(cid),
                "ticker": get_company_ticker(cid),
                "sector": get_sector_for_company(cid),
                "match_type": "sector_related",
            }
        )

    # Truncate very long content but keep meaningful amount
    content = selftext.strip() if selftext else ""
    content_preview = content[:2000] + "..." if len(content) > 2000 else content
    
    post = {
        "title": title,
        "content": content,  # Full post content
        "content_preview": content_preview,  # Truncated for display
        "url": f"https://reddit.com{permalink}",
        "subreddit": f"r/{subreddit}",
        "posted_at": created_utc,
        "engagement": {
            "score": score,
            "comments": num_comments,
            "upvote_ratio": round(upvote_ratio, 2),
            "total_engagement": score + (num_comments * 2),
        },
        "tickers_mentioned": split_pipe(tickers),
        "primary_companies": primary_details,
        "related_companies": affected_details,
        "sector_related_companies": sector_related_details,
        "discovered_sectors": discovered_sectors,
    }

    return json.dumps(post)


def build_human_readable_sector(
    sector: str,
    post_count: int,
    avg_score: float,
    avg_upvote_ratio: float,
    total_comments: int,
    company_ids_tuple: tuple,
    post_details_tuple: tuple,
) -> str:
    """Build final human-readable sector report."""
    start_time = time.time()

    # Deduplicate and enrich companies
    company_ids = list(company_ids_tuple) if company_ids_tuple else []
    seen_companies = set()
    companies = {}

    for cid in company_ids:
        if cid and cid not in seen_companies and cid != "UNKNOWN":
            seen_companies.add(cid)
            companies[cid] = {
                "company_name": get_company_name(cid),
                "ticker": get_company_ticker(cid),
                "market": get_company_market(cid),
                "sector": sector,
                "description": COMPANY_LOOKUP.get(cid, {}).get("description", ""),
                "posts": [],
                "metrics": {
                    "total_posts": 0,
                    "total_engagement": 0,
                    "avg_score": 0,
                },
            }

    # Parse and organize posts
    posts = []
    if post_details_tuple:
        for pd in post_details_tuple:
            try:
                post = json.loads(pd)
                posts.append(post)
                
                # Track engagement metrics
                engagement = post.get("engagement", {}).get("total_engagement", 0)
                POST_ENGAGEMENT_SUMMARY.observe(engagement)

                # Add post to relevant companies
                for pc in post.get("primary_companies", []):
                    cid = pc.get("company_id", "")
                    if cid in companies:
                        companies[cid]["posts"].append(
                            {
                                "title": post["title"],
                                "content": post.get("content", ""),
                                "content_preview": post.get("content_preview", ""),
                                "url": post["url"],
                                "subreddit": post["subreddit"],
                                "score": post["engagement"]["score"],
                                "comments": post["engagement"]["comments"],
                                "upvote_ratio": post["engagement"]["upvote_ratio"],
                                "posted_at": post["posted_at"],
                                "tickers_mentioned": post.get("tickers_mentioned", []),
                            }
                        )
                        companies[cid]["metrics"]["total_posts"] += 1
                        companies[cid]["metrics"]["total_engagement"] += post[
                            "engagement"
                        ]["total_engagement"]
            except:
                pass

    # Calculate company metrics
    for cid, company in companies.items():
        if company["metrics"]["total_posts"] > 0:
            total_score = sum(p["score"] for p in company["posts"])
            company["metrics"]["avg_score"] = round(
                total_score / company["metrics"]["total_posts"], 2
            )

        # Sort company posts by engagement
        company["posts"].sort(
            key=lambda x: x["score"] + (x["comments"] * 2), reverse=True
        )
        # Keep top 20 posts per company
        company["posts"] = company["posts"][:20]

    # Sort all posts by engagement
    posts.sort(key=lambda x: x["engagement"]["total_engagement"], reverse=True)
    
    # Keep top 100 posts with full content for sector
    top_posts_with_content = []
    for p in posts[:100]:
        top_posts_with_content.append({
            "title": p.get("title", ""),
            "content": p.get("content", ""),
            "content_preview": p.get("content_preview", ""),
            "url": p.get("url", ""),
            "subreddit": p.get("subreddit", ""),
            "posted_at": p.get("posted_at", ""),
            "engagement": p.get("engagement", {}),
            "tickers_mentioned": p.get("tickers_mentioned", []),
            "primary_companies": p.get("primary_companies", []),
            "related_companies": p.get("related_companies", []),
        })

    # Build final output
    output = {
        "sector_name": sector,
        "summary": {
            "total_posts": post_count,
            "total_companies": len(companies),
            "average_score": round(avg_score, 2) if avg_score else 0,
            "average_upvote_ratio": (
                round(avg_upvote_ratio, 2) if avg_upvote_ratio else 0
            ),
            "total_comments": total_comments or 0,
            "total_engagement": sum(p["engagement"]["total_engagement"] for p in posts),
        },
        "companies": companies,
        "top_posts": top_posts_with_content[:50],  # Top 50 posts with full content
        "generated_at": datetime.utcnow().strftime("%Y-%m-%d %H:%M:%S UTC"),
    }

    # Update Prometheus metrics
    duration = time.time() - start_time
    REPORT_GENERATION_DURATION.labels(sector=sector).observe(duration)
    SECTORS_GENERATED_TOTAL.labels(sector=sector).inc()
    POSTS_PER_SECTOR.labels(sector=sector).set(post_count)
    COMPANIES_PER_SECTOR.labels(sector=sector).set(len(companies))
    POSTS_PER_REPORT.observe(post_count)
    COMPANIES_PER_REPORT.observe(len(companies))
    LAST_REPORT_GENERATION_TIME.set(time.time())
    
    if avg_score:
        SECTOR_AVG_SCORE_SUMMARY.observe(avg_score)
    
    # Track posts processed
    POSTS_PROCESSED_TOTAL.labels(sector=sector).inc(post_count)

    print(output)

    return json.dumps(output)


# -----------------------------------------
# PIPELINE
# -----------------------------------------
posts = pw.io.kafka.read(
    rdkafka_settings=rdkafka_settings,
    topic=POST_TOPIC,
    format="json",
    schema=SilverPostSchema,
)

# Deduplicate
posts_deduplicated = posts.groupby(pw.this.permalink).reduce(
    post_id=pw.reducers.latest(pw.this.post_id),
    subreddit=pw.reducers.latest(pw.this.subreddit),
    score=pw.reducers.latest(pw.this.score),
    upvote_ratio=pw.reducers.latest(pw.this.upvote_ratio),
    num_comments=pw.reducers.latest(pw.this.num_comments),
    title=pw.reducers.latest(pw.this.title),
    selftext=pw.reducers.latest(pw.this.selftext),
    permalink=pw.this.permalink,
    created_utc=pw.reducers.latest(pw.this.created_utc),
    tickers=pw.reducers.latest(pw.this.tickers),
    primary_companies=pw.reducers.latest(pw.this.primary_companies),
    affected_companies=pw.reducers.latest(pw.this.affected_companies),
)

# Enrich with SMART sector detection and build readable posts
posts_enriched = posts_deduplicated.with_columns(
    # Use smart combined detection that returns "company|sector"
    company_sector_combined=pw.apply(
        get_lead_company_and_sector,
        pw.this.primary_companies,
        pw.this.affected_companies,
        pw.this.title,
        pw.this.selftext,
    ),
).with_columns(
    # Extract sector from combined result
    sector=pw.apply(get_sector_from_combined, pw.this.company_sector_combined),
    lead_company=pw.apply(get_company_from_combined, pw.this.company_sector_combined),
    post_detail=pw.apply(
        build_readable_post,
        pw.this.title,
        pw.this.permalink,
        pw.this.score,
        pw.this.num_comments,
        pw.this.upvote_ratio,
        pw.this.subreddit,
        pw.this.created_utc,
        pw.this.tickers,
        pw.this.primary_companies,
        pw.this.affected_companies,
        pw.this.selftext,  # Pass selftext for sector discovery
    ),
)

# Aggregate by sector with human-readable output
sector_analytics = posts_enriched.groupby(pw.this.sector).reduce(
    sector=pw.this.sector,
    post_count=pw.reducers.count(),
    avg_score=pw.reducers.avg(pw.this.score),
    avg_upvote_ratio=pw.reducers.avg(pw.this.upvote_ratio),
    total_comments=pw.reducers.sum(pw.this.num_comments),
    company_ids=pw.reducers.tuple(pw.this.lead_company),
    post_details=pw.reducers.tuple(pw.this.post_detail),
)

sector_final = sector_analytics.with_columns(
    readable_report=pw.apply(
        build_human_readable_sector,
        pw.this.sector,
        pw.this.post_count,
        pw.this.avg_score,
        pw.this.avg_upvote_ratio,
        pw.this.total_comments,
        pw.this.company_ids,
        pw.this.post_details,
    ),
    processing_timestamp=pw.apply(
        lambda _: datetime.utcnow().isoformat(), pw.this.sector
    ),
    layer=pw.apply(lambda _: "gold", pw.this.sector),
).select(
    sector=pw.this.sector,
    report=pw.this.readable_report,
    processing_timestamp=pw.this.processing_timestamp,
    layer=pw.this.layer,
)

# -----------------------------------------
# OUTPUT
# -----------------------------------------
# Write to Kafka
pw.io.kafka.write(
    table=sector_final,
    rdkafka_settings=rdkafka_settings,
    topic_name=GOLD_SECTOR_TOPIC,
    format="json",
)

# Write human-readable JSONL
# pw.io.jsonlines.write(sector_final, "gold_readable_output.jsonl")


# -----------------------------------------
# METRICS SERVER
# -----------------------------------------
def start_metrics_server():
    """Start the Prometheus metrics HTTP server in a background thread"""
    try:
        start_http_server(METRICS_PORT)
        print(f"[Gold Metrics] Prometheus metrics server started on port {METRICS_PORT}")
        print(f"[Gold Metrics] Metrics available at http://localhost:{METRICS_PORT}/metrics")
    except Exception as e:
        print(f"[Gold Metrics] Warning: Could not start metrics server: {e}")


if __name__ == "__main__":
    print("=" * 70)
    print("Gold Layer Pipeline - Sector Analytics Generator")
    print("=" * 70)
    print(f"Kafka Broker: {rdkafka_settings['bootstrap.servers']}")
    print(f"Input Topic: {POST_TOPIC}")
    print(f"Output Topic: {GOLD_SECTOR_TOPIC}")
    print(f"Companies File: {COMPANIES_FILE}")
    print(f"Prometheus Metrics Port: {METRICS_PORT}")
    print("=" * 70)
    
    # Start Prometheus metrics server
    start_metrics_server()
    
    print("\n[Gold] Starting Pathway pipeline...")
    pw.run()
