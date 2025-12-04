"""
Bronze Tier Pipeline - GDELT Event Processing and Enrichment

Ingests raw GDELT events from Kafka, processes, enriches with categorization,
sentiment analysis, and geographic classification, then publishes enriched events
and aggregates.
"""

import os
import pathway as pw
import logging
import yaml
from datetime import datetime
from schemas.gdelt_event_schema import (
    GDELTEventSchema,
    ProcessedEventSchema,
    EnrichedEventSchema,
)
from utils.event_helpers import get_event_description, convert_date_to_iso
from metrics import (
    start_bronze_metrics_server,
    BRONZE_EVENTS_PROCESSED_TOTAL,
    BRONZE_KAFKA_MESSAGES_SENT_TOTAL,
    BRONZE_EVENTS_LAST_BATCH,
    BRONZE_PROCESSING_ERRORS_TOTAL,
    BRONZE_EVENT_CATEGORIES,
)

logging.basicConfig(
    level=logging.INFO, format="%(asctime)s - %(name)s - %(levelname)s - %(message)s"
)
logger = logging.getLogger(__name__)

# Load configuration
with open("config.yaml", "r") as file:
    config = yaml.safe_load(file)

# Kafka settings
rdkafka_settings = {
    "bootstrap.servers": os.environ.get("KAFKA_BROKER", config["kafka"]["broker"]),
    "security.protocol": "plaintext",
    "group.id": os.environ.get("KAFKA_GROUP_ID", config["kafka"]["group_id"]),
    "session.timeout.ms": str(config["pipeline"]["session_timeout_ms"]),
    "auto.offset.reset": "earliest",
}

RAW_TOPIC = os.environ.get("RAW_GDELT_TOPIC", config["kafka"]["raw_topic"])
PROCESSED_TOPIC = os.environ.get(
    "PROCESSED_GDELT_TOPIC", config["kafka"]["processed_topic"]
)

# Limit number of events for testing (set to 0 or negative for unlimited)
MAX_EVENTS = int(os.environ.get("MAX_EVENTS", "10"))

logger.info(f"Bronze Pipeline starting...")
logger.info(f"Reading from topic: {RAW_TOPIC}")
logger.info(f"Writing processed events to: {PROCESSED_TOPIC}")
logger.info(f"MAX_EVENTS limit: {MAX_EVENTS if MAX_EVENTS > 0 else 'UNLIMITED'}")

# Read raw GDELT events from Kafka
raw_events = pw.io.kafka.read(
    rdkafka_settings,
    topic=RAW_TOPIC,
    format="json",
    schema=GDELTEventSchema,
    autocommit_duration_ms=config["pipeline"]["autocommit_duration_ms"],
)

logger.info("Successfully connected to Kafka for reading raw events")


@pw.udf
def format_date(sqldate: int) -> str:
    """Convert GDELT SQLDATE (YYYYMMDD) to ISO format"""
    try:
        date_str = str(sqldate)
        if len(date_str) == 8:
            year = date_str[:4]
            month = date_str[4:6]
            day = date_str[6:8]
            return f"{year}-{month}-{day}"
        return date_str
    except:
        return str(sqldate)


@pw.udf
def format_timestamp(dateadded: int) -> str:
    """Convert GDELT DATEADDED (YYYYMMDDHHmmss) to ISO format"""
    try:
        date_str = str(dateadded)
        if len(date_str) == 14:
            year = date_str[:4]
            month = date_str[4:6]
            day = date_str[6:8]
            hour = date_str[8:10]
            minute = date_str[10:12]
            second = date_str[12:14]
            return f"{year}-{month}-{day}T{hour}:{minute}:{second}Z"
        return date_str
    except:
        return str(dateadded)


@pw.udf
def get_event_desc(event_code: str) -> str:
    """Get human-readable event description from CAMEO code"""
    # Simplified mapping - full CAMEO taxonomy has 300+ codes
    event_categories = {
        "01": "Make public statement",
        "02": "Appeal",
        "03": "Express intent to cooperate",
        "04": "Consult",
        "05": "Engage in diplomatic cooperation",
        "06": "Engage in material cooperation",
        "07": "Provide aid",
        "08": "Yield",
        "09": "Investigate",
        "10": "Demand",
        "11": "Disapprove",
        "12": "Reject",
        "13": "Threaten",
        "14": "Protest",
        "15": "Exhibit force posture",
        "16": "Reduce relations",
        "17": "Coerce",
        "18": "Assault",
        "19": "Fight",
        "20": "Use unconventional mass violence",
    }

    root_code = event_code[:2] if event_code and len(event_code) >= 2 else "00"
    return event_categories.get(root_code, f"Event code {event_code}")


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
    if root in ["01", "02", "03", "04", "05"]:
        return "Verbal Cooperation"
    elif root in ["06", "07", "08"]:
        return "Material Cooperation"
    elif root in ["09", "10", "11", "12", "13"]:
        return "Verbal Conflict"
    elif root in ["14", "15", "16", "17", "18", "19", "20"]:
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
        "US": "North America",
        "CA": "North America",
        "MX": "North America",
        # Europe
        "GB": "Europe",
        "FR": "Europe",
        "DE": "Europe",
        "IT": "Europe",
        "ES": "Europe",
        "RU": "Europe",
        "PL": "Europe",
        "UA": "Europe",
        # Asia
        "CN": "Asia",
        "IN": "Asia",
        "JP": "Asia",
        "KR": "Asia",
        "ID": "Asia",
        "TH": "Asia",
        "VN": "Asia",
        "PK": "Asia",
        # Middle East
        "SA": "Middle East",
        "IR": "Middle East",
        "IQ": "Middle East",
        "SY": "Middle East",
        "IL": "Middle East",
        "AE": "Middle East",
        # Africa
        "EG": "Africa",
        "NG": "Africa",
        "ZA": "Africa",
        "KE": "Africa",
        "ET": "Africa",
        "GH": "Africa",
        # South America
        "BR": "South America",
        "AR": "South America",
        "CL": "South America",
        "CO": "South America",
        "PE": "South America",
        # Oceania
        "AU": "Oceania",
        "NZ": "Oceania",
    }

    return regions.get(country_code, "Other")


# Transform raw events into processed format
processed_events = raw_events.select(
    event_id=pw.this.GLOBALEVENTID,
    event_date=format_date(pw.this.SQLDATE),
    event_code=pw.this.EventCode,
    event_description=get_event_desc(pw.this.EventCode),
    actor1_country=pw.this.Actor1CountryCode,
    actor2_country=pw.this.Actor2CountryCode,
    goldstein_scale=pw.this.GoldsteinScale,
    avg_tone=pw.this.AvgTone,
    num_mentions=pw.this.NumMentions,
    num_articles=pw.this.NumArticles,
    latitude=pw.this.ActionGeo_Lat,
    longitude=pw.this.ActionGeo_Long,
    country_code=pw.this.ActionGeo_CountryCode,
    source_url=pw.this.SOURCEURL,
    timestamp_added=format_timestamp(pw.this.DATEADDED),
)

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

# Aggregate events by country and category
country_aggregates = enriched_events.groupby(
    pw.this.country_code, pw.this.event_category
).reduce(
    country_code=pw.this.country_code,
    event_category=pw.this.event_category,
    event_count=pw.reducers.count(),
    avg_tone=pw.reducers.avg(pw.this.avg_tone),
    avg_goldstein=pw.reducers.avg(pw.this.goldstein_scale),
    total_mentions=pw.reducers.sum(pw.this.num_mentions),
)

# Write processed events to Kafka for Silver pipeline
pw.io.kafka.write(
    processed_events,
    rdkafka_settings,
    topic_name=PROCESSED_TOPIC,
    format="json",
)

logger.info(f"Writing processed events to topic: {PROCESSED_TOPIC}")

# Also write enriched events and aggregates to files
ENRICHED_FILE = os.getenv("ENRICHED_FILE", "enriched_events.jsonl")
AGGREGATES_FILE = os.getenv("AGGREGATES_FILE", "country_aggregates.jsonl")

pw.io.jsonlines.write(enriched_events, ENRICHED_FILE)
pw.io.jsonlines.write(country_aggregates, AGGREGATES_FILE)

logger.info(f"Also writing to files: {ENRICHED_FILE}, {AGGREGATES_FILE}")

# Start Prometheus metrics server
start_bronze_metrics_server()

# Run the pipeline
logger.info("Starting Bronze pipeline execution...")
pw.run()
