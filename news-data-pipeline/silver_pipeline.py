"""
Silver Tier Pipeline - GDELT Event Enrichment with Article Scraping

Enriches processed GDELT events with:
- Event categorization
- Sentiment analysis
- Geographic region classification
- Article content scraping and cleaning
- Storage in Pathway tables
"""

import os
import pathway as pw
import logging
import yaml
from schemas.gdelt_event_schema import ProcessedEventSchema, EnrichedEventSchema
from clean import scrape_with_metadata
import json

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s - %(name)s - %(levelname)s - %(message)s"
)
logger = logging.getLogger(__name__)

# Load configuration
with open('config.yaml', 'r') as file:
    config = yaml.safe_load(file)

# Get Firecrawl URL from environment or config
FIRECRAWL_URL = os.environ.get('FIRECRAWL_URL', 'http://firecrawl-api:3002')

# Kafka settings
rdkafka_settings = {
    "bootstrap.servers": os.environ.get('KAFKA_BROKER', config['kafka']['broker']),
    "security.protocol": "plaintext",
    "group.id": os.environ.get('KAFKA_GROUP_ID', config['kafka']['group_id'] + '-silver'),
    "session.timeout.ms": str(config['pipeline']['session_timeout_ms']),
}

PROCESSED_TOPIC = os.environ.get('PROCESSED_GDELT_TOPIC', config['kafka']['processed_topic'])
ENRICHED_TOPIC = os.environ.get('ENRICHED_GDELT_TOPIC', config['kafka']['enriched_topic'])

logger.info(f"Silver Pipeline starting...")
logger.info(f"Reading from topic: {PROCESSED_TOPIC}")
logger.info(f"Writing to topic: {ENRICHED_TOPIC}")
logger.info(f"Firecrawl URL: {FIRECRAWL_URL}")

# Read processed events from Kafka
processed_events = pw.io.kafka.read(
    rdkafka_settings,
    topic=PROCESSED_TOPIC,
    format="json",
    schema=ProcessedEventSchema,
    autocommit_duration_ms=config['pipeline']['autocommit_duration_ms'],
)

logger.info("Successfully connected to Kafka for reading processed events")


@pw.udf
def scrape_and_clean_article(source_url: str) -> str:
    """
    Scrape article from source URL, clean it, and return first 5000 characters.
    Uses Firecrawl API and clean.py utilities.
    """
    if not source_url or source_url == "":
        return ""
    
    try:
        # Scrape and clean the article
        cleaned_text, _, _ = scrape_with_metadata(source_url, FIRECRAWL_URL)
        
        # Limit to first 5000 characters
        if len(cleaned_text) > 5000:
            cleaned_text = cleaned_text[:5000]
        
        logger.info(f"Successfully scraped and cleaned article from {source_url[:50]}...")
        return cleaned_text
    except Exception as e:
        logger.error(f"Error scraping {source_url}: {e}")
        return ""


@pw.udf
def scrape_article_tags(source_url: str) -> str:
    """
    Scrape article tags/keywords from source URL (from article:tag field).
    Returns tags as JSON string.
    """
    if not source_url or source_url == "":
        return "[]"
    
    try:
        # Scrape and get tags
        _, tags, _ = scrape_with_metadata(source_url, FIRECRAWL_URL)
        
        logger.info(f"Successfully scraped {len(tags)} tags from {source_url[:50]}...")
        return json.dumps(tags) if tags else "[]"
    except Exception as e:
        logger.error(f"Error scraping tags from {source_url}: {e}")
        return "[]"


@pw.udf
def scrape_article_title(source_url: str) -> str:
    """
    Scrape article title from source URL (from ogTitle field).
    Returns title as string.
    """
    if not source_url or source_url == "":
        return ""
    
    try:
        # Scrape and get title
        _, _, title = scrape_with_metadata(source_url, FIRECRAWL_URL)
        
        logger.info(f"Successfully scraped title from {source_url[:50]}...")
        return title if title else ""
    except Exception as e:
        logger.error(f"Error scraping title from {source_url}: {e}")
        return ""


@pw.udf
def categorize_event(event_code: str) -> str:
    """
    Categorize events using CAMEO quad classes:
    1 = Verbal Cooperation
    2 = Material Cooperation
    3 = Verbal Conflict
    4 = Material Conflict
    """
    if not event_code:
        return "Unknown"
    
    root = event_code[:2] if len(event_code) >= 2 else "00"
    
    # CAMEO root codes to categories
    if root in ['01', '02', '03', '04', '05']:
        return "Verbal Cooperation"
    elif root in ['06', '07', '08']:
        return "Material Cooperation"
    elif root in ['09', '10', '11', '12', '13']:
        return "Verbal Conflict"
    elif root in ['14', '15', '16', '17', '18', '19', '20']:
        return "Material Conflict"
    else:
        return "Other"


@pw.udf
def categorize_sentiment(avg_tone: float) -> str:
    """
    Categorize sentiment based on average tone
    GDELT tone ranges from -100 (very negative) to +100 (very positive)
    """
    if avg_tone is None:
        return "Neutral"
    
    if avg_tone > 5.0:
        return "Positive"
    elif avg_tone < -5.0:
        return "Negative"
    else:
        return "Neutral"


@pw.udf
def get_region(country_code: str) -> str:
    """Map country codes to regions"""
    if not country_code:
        return "Unknown"
    
    # Simplified regional mapping
    regions = {
        # North America
        'US': 'North America', 'CA': 'North America', 'MX': 'North America',
        
        # Europe
        'GB': 'Europe', 'FR': 'Europe', 'DE': 'Europe', 'IT': 'Europe',
        'ES': 'Europe', 'RU': 'Europe', 'PL': 'Europe', 'UA': 'Europe',
        
        # Asia
        'CN': 'Asia', 'IN': 'Asia', 'JP': 'Asia', 'KR': 'Asia',
        'ID': 'Asia', 'TH': 'Asia', 'VN': 'Asia', 'PK': 'Asia',
        
        # Middle East
        'SA': 'Middle East', 'IR': 'Middle East', 'IQ': 'Middle East',
        'SY': 'Middle East', 'IL': 'Middle East', 'AE': 'Middle East',
        
        # Africa
        'EG': 'Africa', 'NG': 'Africa', 'ZA': 'Africa', 'KE': 'Africa',
        'ET': 'Africa', 'GH': 'Africa',
        
        # South America
        'BR': 'South America', 'AR': 'South America', 'CL': 'South America',
        'CO': 'South America', 'PE': 'South America',
        
        # Oceania
        'AU': 'Oceania', 'NZ': 'Oceania',
    }
    
    return regions.get(country_code, "Other")


# Enrich events with additional analysis including scraped article content
enriched_events = processed_events.select(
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
    article_title=scrape_article_title(pw.this.source_url),  # Article title from ogTitle
    article_context=scrape_and_clean_article(pw.this.source_url),  # Scraped & cleaned content
    article_tags=scrape_article_tags(pw.this.source_url),  # Tags/keywords from article:tag
)

# Create a Pathway table to store enriched events with article context
enriched_events_table = enriched_events.select(
    pw.this.event_id,
    pw.this.event_date,
    pw.this.event_code,
    pw.this.event_category,
    pw.this.actor1_country,
    pw.this.actor2_country,
    pw.this.goldstein_scale,
    pw.this.avg_tone,
    pw.this.sentiment_category,
    pw.this.num_mentions,
    pw.this.num_articles,
    pw.this.latitude,
    pw.this.longitude,
    pw.this.country_code,
    pw.this.region,
    pw.this.source_url,
    pw.this.timestamp_added,
    pw.this.article_title,
    pw.this.article_context,
    pw.this.article_tags,
)

# Debug: Print enriched events statistics
pw.debug.compute_and_print(
    enriched_events_table.select(
        pw.this.event_id,
        pw.this.event_category,
        pw.this.sentiment_category,
        pw.this.region,
        pw.this.avg_tone,
    ),
    include_id=False
)

# Aggregate events by country and category
country_aggregates = enriched_events_table.groupby(
    pw.this.country_code,
    pw.this.event_category
).reduce(
    country_code=pw.this.country_code,
    event_category=pw.this.event_category,
    event_count=pw.reducers.count(),
    avg_tone=pw.reducers.avg(pw.this.avg_tone),
    avg_goldstein=pw.reducers.avg(pw.this.goldstein_scale),
    total_mentions=pw.reducers.sum(pw.this.num_mentions),
)

# Debug: Print country aggregates
pw.debug.compute_and_print(
    country_aggregates,
    include_id=False
)

# Write enriched events with article context to Kafka
pw.io.kafka.write(
    enriched_events_table,
    rdkafka_settings,
    topic_name=ENRICHED_TOPIC,
    format="json",
)

logger.info(f"Writing enriched events to topic: {ENRICHED_TOPIC}")

# Also write enriched events and aggregates to files
ENRICHED_FILE = os.getenv("ENRICHED_FILE", "enriched_events.jsonl")
AGGREGATES_FILE = os.getenv("AGGREGATES_FILE", "country_aggregates.jsonl")

pw.io.jsonlines.write(enriched_events_table, ENRICHED_FILE)
pw.io.jsonlines.write(country_aggregates, AGGREGATES_FILE)

logger.info(f"Also writing to files: {ENRICHED_FILE}, {AGGREGATES_FILE}")
logger.info(f"Enriched events table includes article title, context (max 5000 chars), and tags")

# Run the pipeline
logger.info("Starting Silver pipeline execution...")
pw.run()
