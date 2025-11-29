"""
Gold Layer: Hierarchical Aggregations by Sector -> Company -> Posts
Final output structure: { sector: { companies: [...], posts: [...], metrics: {...} } }
"""
import os
import json
import pathway as pw
from datetime import datetime

# Kafka config
rdkafka_settings = {
    "bootstrap.servers": os.getenv("KAFKA_BROKER", "localhost:9092"),
    "security.protocol": os.getenv("KAFKA_SECURITY_PROTOCOL", "PLAINTEXT"),
    "group.id": "gold-layer-aggregator",
}

POST_TOPIC = os.getenv("SILVER_POST_TOPIC", "silver_reddit_posts")
META_TOPIC = os.getenv("SILVER_METADATA_TOPIC", "silver_reddit_metadata")
GOLD_TOPIC = os.getenv("GOLD_ANALYTICS_TOPIC", "gold_reddit_analytics")
GOLD_SECTOR_TOPIC = os.getenv("GOLD_SECTOR_TOPIC", "gold_sector_analytics")

# -----------------------------------------
# COMPANY DATA LOADER (for sector mapping)
# -----------------------------------------
COMPANIES_FILE = os.getenv("COMPANIES_DATA_FILE", "companies_data.json")

def load_company_data():
    """Load company data for sector mapping."""
    try:
        with open(COMPANIES_FILE, "r") as f:
            data = json.load(f)
        # Build lookup: company_id -> {name, ticker, sector, market}
        lookup = {}
        for c in data.get("companies", []):
            lookup[c["id"]] = {
                "name": c["name"],
                "ticker": c["ticker"],
                "sector": c["sector"],
                "market": c["market"],
            }
        return lookup
    except Exception as e:
        print(f"[Gold] Error loading company data: {e}")
        return {}

COMPANY_LOOKUP = load_company_data()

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
    primary_companies: str      # "IN_INFOSYS|IN_TCS"
    affected_companies: str     # "IN_WIPRO|IN_HCLTECH"
    is_quality_post: bool
    ingestion_timestamp: str
    processing_timestamp: str
    layer: str


class SilverMetadataSchema(pw.Schema):
    fetch_timestamp: str
    subreddits_fetched: str
    total_posts: int
    total_comments: int
    posts_by_subreddit: str
    comments_by_subreddit: str
    processing_timestamp: str
    layer: str


# -----------------------------------------
# HELPER FUNCTIONS
# -----------------------------------------
def split_pipe(s: str) -> list:
    """Split pipe-separated string into list."""
    if not s:
        return []
    return [x.strip() for x in s.split("|") if x.strip()]


def get_all_companies(primary: str, affected: str) -> str:
    """Merge primary and affected companies, deduplicated."""
    primary_list = split_pipe(primary)
    affected_list = split_pipe(affected)
    all_companies = []
    seen = set()
    for c in primary_list + affected_list:
        if c not in seen:
            all_companies.append(c)
            seen.add(c)
    return "|".join(all_companies)


def get_first_company(primary: str, affected: str) -> str:
    """Get the first (most relevant) company."""
    all_str = get_all_companies(primary, affected)
    if not all_str:
        return "UNKNOWN"
    return all_str.split("|")[0]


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


def build_post_detail(
    title: str, 
    permalink: str, 
    score: int, 
    num_comments: int,
    upvote_ratio: float,
    subreddit: str,
    created_utc: str,
    tickers: str,
    primary_companies: str,
    affected_companies: str
) -> str:
    """Build a JSON string with full post details."""
    # Get company details
    primary_list = split_pipe(primary_companies)
    affected_list = split_pipe(affected_companies)
    
    primary_details = []
    for cid in primary_list:
        primary_details.append({
            "id": cid,
            "name": get_company_name(cid),
            "ticker": get_company_ticker(cid),
            "sector": get_sector_for_company(cid),
        })
    
    affected_details = []
    for cid in affected_list:
        if cid not in primary_list:  # Don't duplicate
            affected_details.append({
                "id": cid,
                "name": get_company_name(cid),
                "ticker": get_company_ticker(cid),
                "sector": get_sector_for_company(cid),
            })
    
    post = {
        "title": title,
        "permalink": f"https://reddit.com{permalink}",
        "subreddit": subreddit,
        "created_utc": created_utc,
        "metrics": {
            "score": score,
            "num_comments": num_comments,
            "upvote_ratio": upvote_ratio,
            "engagement_score": score + (num_comments * 2),
        },
        "tickers_mentioned": split_pipe(tickers),
        "primary_companies": primary_details,
        "affected_companies": affected_details,
    }
    return json.dumps(post)


def build_sector_summary(
    sector: str,
    post_count: int,
    avg_score: float,
    avg_upvote_ratio: float,
    total_engagement: int,
    company_ids_tuple: tuple,
    post_details_tuple: tuple,
) -> str:
    """Build final sector-level JSON output."""
    # Deduplicate and enrich company list
    company_ids = list(company_ids_tuple) if company_ids_tuple else []
    seen_companies = set()
    companies = []
    
    for cid in company_ids:
        if cid and cid not in seen_companies:
            seen_companies.add(cid)
            companies.append({
                "id": cid,
                "name": get_company_name(cid),
                "ticker": get_company_ticker(cid),
                "market": get_company_market(cid),
            })
    
    # Parse post details
    posts = []
    if post_details_tuple:
        for pd in post_details_tuple:
            try:
                posts.append(json.loads(pd))
            except:
                pass
    
    # Sort posts by engagement score
    posts.sort(key=lambda x: x.get("metrics", {}).get("engagement_score", 0), reverse=True)
    
    output = {
        "sector": sector,
        "summary": {
            "total_posts": post_count,
            "total_companies": len(companies),
            "avg_score": round(avg_score, 2) if avg_score else 0,
            "avg_upvote_ratio": round(avg_upvote_ratio, 4) if avg_upvote_ratio else 0,
            "total_engagement": total_engagement or 0,
        },
        "companies": companies,
        "posts": posts,
        "generated_at": datetime.utcnow().isoformat(),
    }
    return json.dumps(output)


# -----------------------------------------
# READ FROM KAFKA
# -----------------------------------------
posts = pw.io.kafka.read(
    rdkafka_settings=rdkafka_settings,
    topic=POST_TOPIC,
    format="json",
    schema=SilverPostSchema,
)

metadata = pw.io.kafka.read(
    rdkafka_settings=rdkafka_settings,
    topic=META_TOPIC,
    format="json",
    schema=SilverMetadataSchema,
)


# -----------------------------------------
# DEDUPLICATE POSTS
# -----------------------------------------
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
    ingestion_timestamp=pw.reducers.latest(pw.this.ingestion_timestamp),
)


# -----------------------------------------
# ENRICH WITH SECTOR AND BUILD POST DETAILS
# -----------------------------------------
posts_enriched = posts_deduplicated.with_columns(
    # Get lead company and its sector
    lead_company=pw.apply(
        get_first_company,
        pw.this.primary_companies,
        pw.this.affected_companies,
    ),
).with_columns(
    # Get sector from lead company
    sector=pw.apply(get_sector_for_company, pw.this.lead_company),
    # Build full post detail JSON
    post_detail=pw.apply(
        build_post_detail,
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
    ),
)


# -----------------------------------------
# SECTOR-LEVEL AGGREGATION (Primary Output)
# -----------------------------------------
sector_analytics = posts_enriched.groupby(pw.this.sector).reduce(
    sector=pw.this.sector,
    post_count=pw.reducers.count(),
    avg_score=pw.reducers.avg(pw.this.score),
    avg_upvote_ratio=pw.reducers.avg(pw.this.upvote_ratio),
    total_engagement=pw.reducers.sum(pw.this.num_comments),
    # Collect all companies and posts in this sector
    company_ids=pw.reducers.tuple(pw.this.lead_company),
    post_details=pw.reducers.tuple(pw.this.post_detail),
)

# Build final sector output with full structure
sector_final = sector_analytics.with_columns(
    sector_data=pw.apply(
        build_sector_summary,
        pw.this.sector,
        pw.this.post_count,
        pw.this.avg_score,
        pw.this.avg_upvote_ratio,
        pw.this.total_engagement,
        pw.this.company_ids,
        pw.this.post_details,
    ),
    processing_timestamp=pw.apply(lambda _: datetime.utcnow().isoformat(), pw.this.sector),
    layer=pw.apply(lambda _: "gold", pw.this.sector),
).select(
    sector=pw.this.sector,
    sector_data=pw.this.sector_data,
    post_count=pw.this.post_count,
    processing_timestamp=pw.this.processing_timestamp,
    layer=pw.this.layer,
)


# -----------------------------------------
# COMPANY-LEVEL AGGREGATION (Secondary Output)
# -----------------------------------------
company_analytics = posts_enriched.groupby(pw.this.lead_company).reduce(
    company_id=pw.this.lead_company,
    sector=pw.reducers.latest(pw.this.sector),
    post_count=pw.reducers.count(),
    avg_score=pw.reducers.avg(pw.this.score),
    avg_upvote_ratio=pw.reducers.avg(pw.this.upvote_ratio),
    total_engagement=pw.reducers.sum(pw.this.num_comments),
    subreddits=pw.reducers.tuple(pw.this.subreddit),
    titles=pw.reducers.tuple(pw.this.title),
    permalinks=pw.reducers.tuple(pw.this.permalink),
    post_details=pw.reducers.tuple(pw.this.post_detail),
)

company_final = company_analytics.with_columns(
    company_name=pw.apply(get_company_name, pw.this.company_id),
    ticker=pw.apply(get_company_ticker, pw.this.company_id),
    market=pw.apply(get_company_market, pw.this.company_id),
    processing_timestamp=pw.apply(lambda _: datetime.utcnow().isoformat(), pw.this.company_id),
    layer=pw.apply(lambda _: "gold", pw.this.company_id),
)


# -----------------------------------------
# SUBREDDIT-LEVEL AGGREGATION (Keep existing)
# -----------------------------------------
subreddit_analytics = posts_enriched.groupby(pw.this.subreddit).reduce(
    subreddit=pw.this.subreddit,
    post_count=pw.reducers.count(),
    avg_score=pw.reducers.avg(pw.this.score),
    avg_upvote_ratio=pw.reducers.avg(pw.this.upvote_ratio),
    total_engagement=pw.reducers.sum(pw.this.num_comments),
    sectors=pw.reducers.tuple(pw.this.sector),
    companies=pw.reducers.tuple(pw.this.lead_company),
    titles=pw.reducers.tuple(pw.this.title),
    post_details=pw.reducers.tuple(pw.this.post_detail),
)

subreddit_final = subreddit_analytics.with_columns(
    processing_timestamp=pw.apply(lambda _: datetime.utcnow().isoformat(), pw.this.subreddit),
    layer=pw.apply(lambda _: "gold", pw.this.subreddit),
)


# -----------------------------------------
# WRITE TO KAFKA
# -----------------------------------------
# Sector analytics (primary - hierarchical)
pw.io.kafka.write(
    table=sector_final,
    rdkafka_settings=rdkafka_settings,
    topic_name=GOLD_SECTOR_TOPIC,
    format="json",
)

# Company analytics
pw.io.kafka.write(
    table=company_final,
    rdkafka_settings=rdkafka_settings,
    topic_name=os.getenv("GOLD_COMPANY_TOPIC", "gold_company_analytics"),
    format="json",
)

# Subreddit analytics
pw.io.kafka.write(
    table=subreddit_final,
    rdkafka_settings=rdkafka_settings,
    topic_name=GOLD_TOPIC,
    format="json",
)


# -----------------------------------------
# LOCAL DEBUG OUTPUT (JSONL)
# -----------------------------------------
pw.io.jsonlines.write(sector_final, "gold_sector_output.jsonl")
pw.io.jsonlines.write(company_final, "gold_company_output.jsonl")
pw.io.jsonlines.write(subreddit_final, "gold_subreddit_output.jsonl")


if __name__ == "__main__":
    print("[Gold Layer] Starting hierarchical aggregations...")
    print(f"  Input: {POST_TOPIC}")
    print(f"  Outputs:")
    print(f"    - Sector analytics   -> {GOLD_SECTOR_TOPIC}")
    print(f"    - Company analytics  -> gold_company_analytics")
    print(f"    - Subreddit analytics-> {GOLD_TOPIC}")
    print("  Debug files: gold_sector_output.jsonl, gold_company_output.jsonl, gold_subreddit_output.jsonl")
    pw.run()
