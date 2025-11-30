import os
import pathway as pw
from datetime import datetime
import re
from html import unescape
import requests

# Kafka configuration
rdkafka_settings = {
    "bootstrap.servers": os.environ.get("KAFKA_BROKER", "localhost:9092"),
    "security.protocol": os.environ.get("KAFKA_SECURITY_PROTOCOL", "PLAINTEXT"),
    "group.id": os.environ.get("KAFKA_GROUP_ID", "silver-layer-reddit-processor"),
    "session.timeout.ms": os.environ.get("KAFKA_SESSION_TIMEOUT", "6000"),
}

# Topics
BRONZE_POST_TOPIC = os.environ.get("BRONZE_POST_TOPIC", "bronze_reddit_posts")
SILVER_POST_TOPIC = os.environ.get("SILVER_POST_TOPIC", "silver_reddit_posts")

# Company Model Service endpoint
MODEL_ENDPOINT = os.environ.get("COMPANY_MODEL_URL", "http://localhost:8000/infer")
MODEL_TIMEOUT = float(os.environ.get("MODEL_TIMEOUT", "0.5"))


# Post Schema (KEEP ONLY POSTS)
class RedditPostSchema(pw.Schema):
    post_id: str
    title: str
    selftext: str
    score: int
    upvote_ratio: float
    num_comments: int
    created_utc: str
    subreddit: str
    url: str
    author: str
    permalink: str
    is_self: bool
    link_flair_text: str
    ingestion_timestamp: str
    source: str
    fetch_type: str
    layer: str


# -----------------------------------------
# TEXT CLEANING
# -----------------------------------------
def clean_text(text):
    if not text:
        return ""
    text = unescape(text)
    text = re.sub(r"https?://\S+", "", text)
    text = re.sub(r"\[([^\]]+)\]$$[^$$]+\)", r"\1", text)
    text = re.sub(r"[*_~`]", "", text)
    text = re.sub(r"\s+", " ", text)
    text = re.sub(r"[^\w\s.,!?;:()\-\'\"$%]", "", text)
    return text.strip()


# -----------------------------------------
# TICKER EXTRACTION
# -----------------------------------------
def extract_ticker_symbols(text):
    tickers = re.findall(r"\$([A-Z]{1,5})\b", text)
    tickers += re.findall(r"\b([A-Z]{2,5})\b", text)

    exclude = {
        "THE",
        "AND",
        "FOR",
        "ARE",
        "BUT",
        "NOT",
        "YOU",
        "ALL",
        "CAN",
        "HER",
        "WAS",
        "ONE",
        "OUR",
        "OUT",
        "DAY",
        "GET",
        "HAS",
        "HIM",
        "HIS",
        "HOW",
        "ITS",
        "MAY",
        "NEW",
        "NOW",
        "OLD",
        "SEE",
        "TWO",
        "WHO",
        "BOY",
        "DID",
        "LET",
        "PUT",
        "SAY",
        "SHE",
        "TOO",
        "USE",
        "WAY",
        "YES",
    }

    tickers = [t for t in set(tickers) if t not in exclude]
    return "|".join(tickers[:10]) if tickers else ""


# -----------------------------------------
# COMPANY IMPACT MODEL (external service)
# -----------------------------------------
def infer_companies(text: str) -> dict:
    """
    Call your model service and return:
    - primary company IDs   (pipe-separated string)
    - affected company IDs  (pipe-separated string)

    Returns dict with 'primary' and 'affected' keys.
    """
    if not text or len(text.strip()) < 10:
        return {"primary": "", "affected": ""}

    try:
        payload = {"text": text}
        resp = requests.post(MODEL_ENDPOINT, json=payload, timeout=MODEL_TIMEOUT)
        resp.raise_for_status()
        data = resp.json()

        # Expected response example:
        # {
        #   "primary": ["IN_INFOSYS", "IN_TCS"],
        #   "affected": ["IN_WIPRO", "IN_HCLTECH"]
        # }
        primary = data.get("primary", [])
        affected = data.get("affected", [])

        primary_str = "|".join(primary) if isinstance(primary, list) else str(primary)
        affected_str = (
            "|".join(affected) if isinstance(affected, list) else str(affected)
        )

        return {"primary": primary_str, "affected": affected_str}

    except requests.exceptions.Timeout:
        # Fail-soft: don't break the pipeline if model is slow
        return {"primary": "", "affected": ""}
    except requests.exceptions.ConnectionError:
        # Model service not available
        return {"primary": "", "affected": ""}
    except Exception as e:
        # Fail-soft: don't break the pipeline if model/API is down
        print(f"[Silver] Company model error: {e}")
        return {"primary": "", "affected": ""}


def infer_primary_companies(text: str) -> str:
    """Extract primary companies from text."""
    result = infer_companies(text)
    return result["primary"]


def infer_affected_companies(text: str) -> str:
    """Extract affected companies from text."""
    result = infer_companies(text)
    return result["affected"]


# -----------------------------------------
# QUALITY FILTER (optional)
# -----------------------------------------
def validate_post_quality(score, num_comments):
    return score >= 5 or num_comments >= 3


def now():
    return datetime.utcnow().isoformat()


# -----------------------------------------
# PROCESS POSTS WITH COMPANY INFERENCE
# -----------------------------------------
def process_posts():
    print("[Silver] Processing Reddit posts with company inference...")

    bronze_posts = pw.io.kafka.read(
        rdkafka_settings,
        topic=BRONZE_POST_TOPIC,
        format="json",
        schema=RedditPostSchema,
        autocommit_duration_ms=1000,
    )

    silver_posts = bronze_posts.with_columns(
        title_cleaned=pw.apply(clean_text, pw.this.title),
        selftext_cleaned=pw.apply(clean_text, pw.this.selftext),
        tickers=pw.apply(
            lambda t, s: extract_ticker_symbols(f"{t} {s}"),
            pw.this.title,
            pw.this.selftext,
        ),
        # Company inference - primary companies mentioned
        primary_companies=pw.apply(
            lambda t, s: infer_primary_companies(f"{t} {s}"),
            pw.this.title,
            pw.this.selftext,
        ),
        # Company inference - other affected companies
        affected_companies=pw.apply(
            lambda t, s: infer_affected_companies(f"{t} {s}"),
            pw.this.title,
            pw.this.selftext,
        ),
        is_quality_post=pw.apply_with_type(
            validate_post_quality, bool, pw.this.score, pw.this.num_comments
        ),
        processing_timestamp=pw.apply(lambda _: now(), pw.this.post_id),
        layer="silver",
    ).select(
        post_id=pw.this.post_id,
        title=pw.this.title_cleaned,
        selftext=pw.this.selftext_cleaned,
        score=pw.this.score,
        upvote_ratio=pw.this.upvote_ratio,
        num_comments=pw.this.num_comments,
        created_utc=pw.this.created_utc,
        subreddit=pw.this.subreddit,
        author=pw.this.author,
        permalink=pw.this.permalink,
        tickers=pw.this.tickers,
        # NEW: company inference fields
        primary_companies=pw.this.primary_companies,
        affected_companies=pw.this.affected_companies,
        is_quality_post=pw.this.is_quality_post,
        ingestion_timestamp=pw.this.ingestion_timestamp,
        processing_timestamp=pw.this.processing_timestamp,
        layer=pw.this.layer,
    )

    # Filter low–quality posts
    silver_posts = silver_posts.filter(pw.this.is_quality_post)

    pw.io.kafka.write(
        silver_posts,
        rdkafka_settings,
        topic_name=SILVER_POST_TOPIC,
        format="json",
    )

    print(f"[Silver] Posts pipeline ready → {SILVER_POST_TOPIC}")


if __name__ == "__main__":
    print("[Silver Layer] Running Silver pipeline with company inference...")
    process_posts()
    pw.run()
