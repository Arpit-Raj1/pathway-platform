import os
import pathway as pw
from datetime import datetime
import re
from html import unescape
import requests
import time
from prometheus_client import start_http_server, Counter, Gauge, Histogram, Summary

# -----------------------------------------
# PROMETHEUS METRICS
# -----------------------------------------
# Counters (always increasing)
POSTS_PROCESSED_TOTAL = Counter(
    'silver_posts_processed_total',
    'Total number of posts processed by silver layer',
    ['status']  # success, filtered, error
)

POSTS_CLEANED_TOTAL = Counter(
    'silver_posts_cleaned_total',
    'Total number of posts that went through text cleaning'
)

TICKERS_EXTRACTED_TOTAL = Counter(
    'silver_tickers_extracted_total',
    'Total number of ticker symbols extracted'
)

COMPANY_INFERENCE_TOTAL = Counter(
    'silver_company_inference_total',
    'Total number of company inference API calls',
    ['status']  # success, timeout, connection_error, error
)

KAFKA_MESSAGES_READ_TOTAL = Counter(
    'silver_kafka_messages_read_total',
    'Total number of messages read from Kafka',
    ['topic']
)

KAFKA_MESSAGES_WRITTEN_TOTAL = Counter(
    'silver_kafka_messages_written_total',
    'Total number of messages written to Kafka',
    ['topic', 'status']
)

QUALITY_FILTER_TOTAL = Counter(
    'silver_quality_filter_total',
    'Total number of posts evaluated by quality filter',
    ['result']  # passed, filtered
)

# Gauges (current values)
POSTS_IN_PIPELINE = Gauge(
    'silver_posts_in_pipeline',
    'Current number of posts being processed'
)

UNIQUE_SUBREDDITS = Gauge(
    'silver_unique_subreddits',
    'Number of unique subreddits seen'
)

PRIMARY_COMPANIES_DISCOVERED = Gauge(
    'silver_primary_companies_discovered',
    'Number of primary companies discovered in current batch'
)

AFFECTED_COMPANIES_DISCOVERED = Gauge(
    'silver_affected_companies_discovered',
    'Number of affected companies discovered in current batch'
)

LAST_PROCESSING_TIMESTAMP = Gauge(
    'silver_last_processing_timestamp',
    'Timestamp of last post processing'
)

MODEL_SERVICE_AVAILABLE = Gauge(
    'silver_model_service_available',
    'Whether the company model service is available (1=yes, 0=no)'
)

# Histograms (distributions)
PROCESSING_DURATION = Histogram(
    'silver_processing_duration_seconds',
    'Time spent processing each post',
    buckets=[0.01, 0.05, 0.1, 0.25, 0.5, 1, 2, 5]
)

MODEL_INFERENCE_DURATION = Histogram(
    'silver_model_inference_duration_seconds',
    'Time spent on company model inference',
    buckets=[0.01, 0.05, 0.1, 0.25, 0.5, 1, 2]
)

TEXT_LENGTH_HISTOGRAM = Histogram(
    'silver_text_length_chars',
    'Distribution of post text lengths (title + selftext)',
    buckets=[50, 100, 250, 500, 1000, 2500, 5000, 10000]
)

TICKERS_PER_POST = Histogram(
    'silver_tickers_per_post',
    'Number of tickers extracted per post',
    buckets=[0, 1, 2, 3, 5, 10, 20]
)

# Summary (quantiles)
POST_SCORE_SUMMARY = Summary(
    'silver_post_score',
    'Summary of post scores in silver layer'
)

POST_COMMENTS_SUMMARY = Summary(
    'silver_post_comments',
    'Summary of comment counts in silver layer'
)

UPVOTE_RATIO_SUMMARY = Summary(
    'silver_upvote_ratio',
    'Summary of upvote ratios in silver layer'
)

# Metrics server configuration
METRICS_PORT = int(os.environ.get("SILVER_PROMETHEUS_METRICS_PORT", "8001"))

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
    POSTS_CLEANED_TOTAL.inc()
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
    
    # Track metrics
    ticker_count = len(tickers)
    if ticker_count > 0:
        TICKERS_EXTRACTED_TOTAL.inc(ticker_count)
        TICKERS_PER_POST.observe(ticker_count)
    else:
        TICKERS_PER_POST.observe(0)
    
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

    start_time = time.time()
    
    try:
        payload = {"text": text}
        resp = requests.post(MODEL_ENDPOINT, json=payload, timeout=MODEL_TIMEOUT)
        resp.raise_for_status()
        data = resp.json()

        # Track inference duration
        duration = time.time() - start_time
        MODEL_INFERENCE_DURATION.observe(duration)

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

        # Track metrics
        COMPANY_INFERENCE_TOTAL.labels(status="success").inc()
        MODEL_SERVICE_AVAILABLE.set(1)
        
        if primary:
            PRIMARY_COMPANIES_DISCOVERED.set(len(primary) if isinstance(primary, list) else 1)
        if affected:
            AFFECTED_COMPANIES_DISCOVERED.set(len(affected) if isinstance(affected, list) else 1)

        return {"primary": primary_str, "affected": affected_str}

    except requests.exceptions.Timeout:
        # Fail-soft: don't break the pipeline if model is slow
        duration = time.time() - start_time
        MODEL_INFERENCE_DURATION.observe(duration)
        COMPANY_INFERENCE_TOTAL.labels(status="timeout").inc()
        MODEL_SERVICE_AVAILABLE.set(0)
        return {"primary": "", "affected": ""}
    except requests.exceptions.ConnectionError:
        # Model service not available
        duration = time.time() - start_time
        MODEL_INFERENCE_DURATION.observe(duration)
        COMPANY_INFERENCE_TOTAL.labels(status="connection_error").inc()
        MODEL_SERVICE_AVAILABLE.set(0)
        return {"primary": "", "affected": ""}
    except Exception as e:
        # Fail-soft: don't break the pipeline if model/API is down
        duration = time.time() - start_time
        MODEL_INFERENCE_DURATION.observe(duration)
        COMPANY_INFERENCE_TOTAL.labels(status="error").inc()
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
    is_quality = score >= 5 or num_comments >= 3
    if is_quality:
        QUALITY_FILTER_TOTAL.labels(result="passed").inc()
    else:
        QUALITY_FILTER_TOTAL.labels(result="filtered").inc()
    return is_quality


def now():
    LAST_PROCESSING_TIMESTAMP.set(time.time())
    return datetime.utcnow().isoformat()


# -----------------------------------------
# POST PROCESSING WITH METRICS
# -----------------------------------------
def process_post_with_metrics(title, selftext, score, num_comments, upvote_ratio):
    """Track post-level metrics during processing."""
    start_time = time.time()
    
    # Track text length
    text_length = len(title or "") + len(selftext or "")
    TEXT_LENGTH_HISTOGRAM.observe(text_length)
    
    # Track engagement metrics
    POST_SCORE_SUMMARY.observe(score)
    POST_COMMENTS_SUMMARY.observe(num_comments)
    UPVOTE_RATIO_SUMMARY.observe(upvote_ratio)
    
    # Track processing
    POSTS_PROCESSED_TOTAL.labels(status="success").inc()
    POSTS_IN_PIPELINE.inc()
    
    duration = time.time() - start_time
    PROCESSING_DURATION.observe(duration)
    
    return True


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


# -----------------------------------------
# METRICS SERVER
# -----------------------------------------
def start_metrics_server():
    """Start the Prometheus metrics HTTP server"""
    try:
        start_http_server(METRICS_PORT)
        print(f"[Silver Metrics] Prometheus metrics server started on port {METRICS_PORT}")
        print(f"[Silver Metrics] Metrics available at http://localhost:{METRICS_PORT}/metrics")
    except Exception as e:
        print(f"[Silver Metrics] Warning: Could not start metrics server: {e}")


if __name__ == "__main__":
    print("=" * 70)
    print("Silver Layer Pipeline - Reddit Post Processor")
    print("=" * 70)
    print(f"Kafka Broker: {rdkafka_settings['bootstrap.servers']}")
    print(f"Input Topic: {BRONZE_POST_TOPIC}")
    print(f"Output Topic: {SILVER_POST_TOPIC}")
    print(f"Company Model Endpoint: {MODEL_ENDPOINT}")
    print(f"Prometheus Metrics Port: {METRICS_PORT}")
    print("=" * 70)
    
    # Start Prometheus metrics server
    start_metrics_server()
    
    print("\n[Silver] Starting Pathway pipeline...")
    process_posts()
    pw.run()
