"""
Enhanced Gold Layer: Direct Human-Readable Report Generation
Combines aggregation and report generation into a single pipeline
Output: Clean, hierarchical JSON organized by Sector -> Companies -> Posts
"""

import os
import json
import pathway as pw
from datetime import datetime
from collections import defaultdict
from typing import List, Dict, Any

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
) -> str:
    """Build a clean, human-readable post object."""
    primary_list = split_pipe(primary_companies)
    affected_list = split_pipe(affected_companies)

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

    post = {
        "title": title,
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
    }

    # print(post)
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

                # Add post to relevant companies
                for pc in post.get("primary_companies", []):
                    cid = pc.get("company_id", "")
                    if cid in companies:
                        companies[cid]["posts"].append(
                            {
                                "title": post["title"],
                                "url": post["url"],
                                "subreddit": post["subreddit"],
                                "score": post["engagement"]["score"],
                                "comments": post["engagement"]["comments"],
                                "posted_at": post["posted_at"],
                            }
                        )
                        # print(companies[cid]["posts"][-1].url)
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
        "top_posts": posts[:50],  # Top 50 posts across sector
        "generated_at": datetime.utcnow().strftime("%Y-%m-%d %H:%M:%S UTC"),
    }

    # print(output)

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

# Enrich with sector and build readable posts
posts_enriched = posts_deduplicated.with_columns(
    lead_company=pw.apply(
        get_first_company,
        pw.this.primary_companies,
        pw.this.affected_companies,
    ),
).with_columns(
    sector=pw.apply(get_sector_for_company, pw.this.lead_company),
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

if __name__ == "__main__":
    print("Gold Pipeline Started")
    pw.run()
