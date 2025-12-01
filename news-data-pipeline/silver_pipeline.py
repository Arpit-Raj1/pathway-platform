"""
Silver Tier Pipeline - GDELT Event Enrichment

Enriches processed GDELT events with:
- Event categorization (CAMEO codes)
- Sentiment analysis
- Geographic region classification
- Article content scraping (optional, parallel)

When SKIP_SCRAPING=true, uses mock data to test pipeline flow.
When SKIP_SCRAPING=false, actually scrapes articles using Firecrawl with parallel workers.
"""

import os
import pathway as pw
import logging
import yaml
from schemas.gdelt_event_schema import ProcessedEventSchema
import json
import requests
import hashlib
from pathlib import Path
from clean import clean_text

# ============ LOGGING ============
logging.basicConfig(
    level=logging.INFO, format="%(asctime)s - %(name)s - %(levelname)s - %(message)s"
)
logger = logging.getLogger(__name__)

# ============ CONFIGURATION ============
with open("config.yaml", "r") as file:
    config = yaml.safe_load(file)

FIRECRAWL_URL = os.environ.get("FIRECRAWL_URL", "http://firecrawl-api:3002")
SKIP_SCRAPING = os.environ.get("SKIP_SCRAPING", "true").lower() == "true"
SCRAPE_TIMEOUT = int(os.environ.get("SCRAPE_TIMEOUT", "30"))
CACHE_DIR = os.environ.get("SCRAPE_CACHE_DIR", "data/cache")
SCRAPE_WORKERS = int(
    os.environ.get("SCRAPE_WORKERS", "10")
)  # Parallel scrape workers (async_executor capacity)

Path(CACHE_DIR).mkdir(parents=True, exist_ok=True)

rdkafka_settings = {
    "bootstrap.servers": os.environ.get("KAFKA_BROKER", config["kafka"]["broker"]),
    "security.protocol": "plaintext",
    "group.id": os.environ.get(
        "KAFKA_GROUP_ID", config["kafka"]["group_id"] + "-silver"
    ),
    "session.timeout.ms": str(config["pipeline"]["session_timeout_ms"]),
    "auto.offset.reset": "earliest",
}

PROCESSED_TOPIC = os.environ.get(
    "PROCESSED_GDELT_TOPIC", config["kafka"]["processed_topic"]
)
ENRICHED_TOPIC = os.environ.get(
    "ENRICHED_GDELT_TOPIC", config["kafka"]["enriched_topic"]
)
FROM_BRONZE_FILE = os.getenv("FROM_BRONZE_FILE", "FROM_BRONZE.jsonl")
TO_GOLD_FILE = os.getenv("TO_GOLD_FILE", "TO_GOLD.jsonl")

logger.info("=" * 60)
logger.info("SILVER PIPELINE STARTING")
logger.info("=" * 60)
logger.info(f"  Kafka: {rdkafka_settings['bootstrap.servers']}")
logger.info(f"  Input topic: {PROCESSED_TOPIC}")
logger.info(f"  Output topic: {ENRICHED_TOPIC}")
logger.info(f"  Firecrawl: {FIRECRAWL_URL}")
logger.info(f"  SKIP_SCRAPING: {SKIP_SCRAPING}")
logger.info(f"  SCRAPE_WORKERS: {SCRAPE_WORKERS}")
logger.info(f"  Debug: {FROM_BRONZE_FILE} -> {TO_GOLD_FILE}")
logger.info("=" * 60)

# ============ SIMPLE CACHE ============
_cache = {}


def cache_path(url):
    h = hashlib.md5(url.encode()).hexdigest()[:16]
    return os.path.join(CACHE_DIR, f"{h}.json")


def get_cached(url):
    if url in _cache:
        return _cache[url]
    try:
        p = cache_path(url)
        if os.path.exists(p):
            with open(p, "r") as f:
                data = json.load(f)
                _cache[url] = data
                return data
    except:
        pass
    return None


def set_cached(url, data):
    _cache[url] = data
    try:
        with open(cache_path(url), "w") as f:
            json.dump(data, f)
    except:
        pass


# ============ PARALLEL SCRAPING ============
def _do_scrape_request(url):
    """Actually perform the scrape request (runs in thread pool)"""
    try:
        logger.info(f"[SCRAPE] {url[:60]}...")
        resp = requests.post(
            f"{FIRECRAWL_URL}/v1/scrape",
            json={
                "url": url,
                "formats": ["markdown"],
                "timeout": SCRAPE_TIMEOUT * 1000,
            },
            timeout=SCRAPE_TIMEOUT,
        )
        resp.raise_for_status()
        result = resp.json()

        if not result.get("success", True):
            logger.warning(f"[FAIL] {url[:50]}")
            return {"title": "", "content": "", "tags": "[]"}

        api_data = result.get("data", {}) or {}
        meta = api_data.get("metadata", {}) or {}

        title = meta.get("ogTitle", "") or meta.get("title", "") or ""
        content = (api_data.get("markdown", "") or "")[:5000]
        tags = meta.get("article:tag", []) or meta.get("keywords", []) or []
        if isinstance(tags, str):
            tags = [tags]

        data = {"title": title, "content": content, "tags": json.dumps(tags)}
        logger.info(f"[OK] {url[:50]} t={len(title)} c={len(content)}")
        return data

    except Exception as e:
        logger.error(f"[ERR] {url[:50]}: {e}")
        return {"title": "", "content": "", "tags": "[]"}


# ============ UDFs ============
@pw.udf(executor=pw.udfs.async_executor(capacity=SCRAPE_WORKERS))
def scrape_and_get_all(url: str) -> str:
    """Scrape URL and return JSON with title, content, tags. Runs in parallel via async_executor."""
    if not url:
        return json.dumps({"title": "", "content": "", "tags": "[]"})

    # Check cache first (fast path)
    cached = get_cached(url)
    if cached:
        logger.debug(f"[CACHE_HIT] {url[:40]}")
        return json.dumps(cached)

    if SKIP_SCRAPING:
        data = {"title": f"[Mock] {url[:30]}", "content": "Mock content", "tags": "[]"}
        set_cached(url, data)
        logger.info(f"[MOCK] {url[:50]}")
        return json.dumps(data)

    # Actually scrape (this runs in ThreadPoolExecutor thanks to async_executor)
    data = _do_scrape_request(url)
    set_cached(url, data)
    return json.dumps(data)


@pw.udf
def extract_title(scraped_json: str) -> str:
    """Extract title from scraped JSON"""
    try:
        data = json.loads(scraped_json)
        return data.get("title", "")
    except:
        return ""


@pw.udf
def extract_content(scraped_json: str) -> str:
    """Extract content from scraped JSON and clean it"""
    try:
        data = json.loads(scraped_json)
        content = data.get("content", "")
        return clean_text(content)
    except:
        return ""


@pw.udf
def extract_tags(scraped_json: str) -> str:
    """Extract tags from scraped JSON"""
    try:
        data = json.loads(scraped_json)
        return data.get("tags", "[]")
    except:
        return "[]"


@pw.udf
def categorize_event(code: str) -> str:
    if not code:
        return "Unknown"
    root = code[:2] if len(code) >= 2 else "00"
    if root in ["01", "02", "03", "04", "05"]:
        return "Verbal Cooperation"
    if root in ["06", "07", "08"]:
        return "Material Cooperation"
    if root in ["09", "10", "11", "12", "13"]:
        return "Verbal Conflict"
    if root in ["14", "15", "16", "17", "18", "19", "20"]:
        return "Material Conflict"
    return "Other"


@pw.udf
def categorize_sentiment(tone: float) -> str:
    if tone is None:
        return "Neutral"
    if tone > 5.0:
        return "Positive"
    if tone < -5.0:
        return "Negative"
    return "Neutral"


@pw.udf
def get_region(cc: str) -> str:
    if not cc:
        return "Unknown"
    regions = {
        "US": "North America",
        "CA": "North America",
        "MX": "North America",
        "GB": "Europe",
        "FR": "Europe",
        "DE": "Europe",
        "IT": "Europe",
        "ES": "Europe",
        "RU": "Europe",
        "PL": "Europe",
        "UA": "Europe",
        "CN": "Asia",
        "IN": "Asia",
        "JP": "Asia",
        "KR": "Asia",
        "ID": "Asia",
        "SA": "Middle East",
        "IR": "Middle East",
        "IQ": "Middle East",
        "IL": "Middle East",
        "EG": "Africa",
        "NG": "Africa",
        "ZA": "Africa",
        "BR": "South America",
        "AR": "South America",
        "AU": "Oceania",
        "NZ": "Oceania",
    }
    return regions.get(cc, "Other")


# ============ PIPELINE ============
logger.info("Connecting to Kafka...")

events = pw.io.kafka.read(
    rdkafka_settings,
    topic=PROCESSED_TOPIC,
    format="json",
    schema=ProcessedEventSchema,
    autocommit_duration_ms=config["pipeline"]["autocommit_duration_ms"],
)

# Debug: write raw input
pw.io.jsonlines.write(events, FROM_BRONZE_FILE)

# Step 1: Scrape articles (one scrape per URL, with parallelism via thread pool)
with_scraped = events.select(
    **{
        col: getattr(pw.this, col)
        for col in [
            "event_id",
            "event_date",
            "event_code",
            "actor1_country",
            "actor2_country",
            "goldstein_scale",
            "avg_tone",
            "num_mentions",
            "num_articles",
            "latitude",
            "longitude",
            "country_code",
            "source_url",
            "timestamp_added",
        ]
    },
    _scraped_data=scrape_and_get_all(pw.this.source_url),
)

# Step 2: Extract fields from scraped data
enriched = with_scraped.select(
    event_id=pw.this.event_id,
    event_date=pw.this.event_date,
    event_code=pw.this.event_code,
    event_category=categorize_event(pw.this.event_code),
    actor1_country=pw.this.actor1_country,
    actor2_country=pw.this.actor2_country,
    goldstein_scale=pw.this.goldstein_scale,
    avg_tone=pw.this.avg_tone,
    sentiment_category=categorize_sentiment(pw.this.avg_tone),
    num_mentions=pw.this.num_mentions,
    num_articles=pw.this.num_articles,
    latitude=pw.this.latitude,
    longitude=pw.this.longitude,
    country_code=pw.this.country_code,
    region=get_region(pw.this.country_code),
    source_url=pw.this.source_url,
    timestamp_added=pw.this.timestamp_added,
    article_title=extract_title(pw.this._scraped_data),
    article_context=extract_content(pw.this._scraped_data),
    article_tags=extract_tags(pw.this._scraped_data),
)

# Aggregates
aggregates = enriched.groupby(pw.this.country_code, pw.this.event_category).reduce(
    country_code=pw.this.country_code,
    event_category=pw.this.event_category,
    event_count=pw.reducers.count(),
    avg_tone=pw.reducers.avg(pw.this.avg_tone),
    avg_goldstein=pw.reducers.avg(pw.this.goldstein_scale),
    total_mentions=pw.reducers.sum(pw.this.num_mentions),
)

# Output to Kafka
pw.io.kafka.write(enriched, rdkafka_settings, topic_name=ENRICHED_TOPIC, format="json")

# Output to files
pw.io.jsonlines.write(enriched, TO_GOLD_FILE)
pw.io.jsonlines.write(enriched, "enriched_events.jsonl")
pw.io.jsonlines.write(aggregates, "country_aggregates.jsonl")

logger.info("Pipeline ready. Starting pw.run()...")
pw.run()
