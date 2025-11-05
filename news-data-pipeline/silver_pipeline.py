"""
Silver Tier Pipeline - GDELT Event Enrichment

Enriches processed GDELT events with:
- Event categorization
- Sentiment analysis
- Geographic region classification
- Time-based aggregations
"""

import os
import pathway as pw
import logging
import yaml
from schemas.gdelt_event_schema import ProcessedEventSchema, EnrichedEventSchema

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s - %(name)s - %(levelname)s - %(message)s"
)
logger = logging.getLogger(__name__)

# Load configuration
with open('config.yaml', 'r') as file:
    config = yaml.safe_load(file)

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


# Enrich events with additional analysis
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
)

# Debug: Print enriched events statistics
pw.debug.compute_and_print(
    enriched_events.select(
        pw.this.event_id,
        pw.this.event_category,
        pw.this.sentiment_category,
        pw.this.region,
        pw.this.avg_tone,
    ),
    include_id=False
)

# Aggregate events by country and category
country_aggregates = enriched_events.groupby(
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

# Write enriched events to Kafka
pw.io.kafka.write(
    enriched_events,
    rdkafka_settings,
    topic_name=ENRICHED_TOPIC,
    format="json",
)

logger.info(f"Writing enriched events to topic: {ENRICHED_TOPIC}")

# Also write enriched events and aggregates to files
ENRICHED_FILE = os.getenv("ENRICHED_FILE", "enriched_events.jsonl")
AGGREGATES_FILE = os.getenv("AGGREGATES_FILE", "country_aggregates.jsonl")

pw.io.jsonlines.write(enriched_events, ENRICHED_FILE)
pw.io.jsonlines.write(country_aggregates, AGGREGATES_FILE)

logger.info(f"Also writing to files: {ENRICHED_FILE}, {AGGREGATES_FILE}")

# Run the pipeline
logger.info("Starting Silver pipeline execution...")
pw.run()
