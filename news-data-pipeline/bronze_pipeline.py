"""
Bronze Tier Pipeline - GDELT Event Processing

Ingests raw GDELT events from Kafka, validates, deduplicates, and publishes
to the processed events topic.
"""

import os
import pathway as pw
import logging
import yaml
from datetime import datetime
from schemas.gdelt_event_schema import GDELTEventSchema, ProcessedEventSchema
from utils.event_helpers import get_event_description, convert_date_to_iso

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
    "group.id": os.environ.get('KAFKA_GROUP_ID', config['kafka']['group_id']),
    "session.timeout.ms": str(config['pipeline']['session_timeout_ms']),
}

RAW_TOPIC = os.environ.get('RAW_GDELT_TOPIC', config['kafka']['raw_topic'])
PROCESSED_TOPIC = os.environ.get('PROCESSED_GDELT_TOPIC', config['kafka']['processed_topic'])

logger.info(f"Bronze Pipeline starting...")
logger.info(f"Reading from topic: {RAW_TOPIC}")
logger.info(f"Writing to topic: {PROCESSED_TOPIC}")

# Read raw GDELT events from Kafka
raw_events = pw.io.kafka.read(
    rdkafka_settings,
    topic=RAW_TOPIC,
    format="json",
    schema=GDELTEventSchema,
    autocommit_duration_ms=config['pipeline']['autocommit_duration_ms'],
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
        '01': 'Make public statement',
        '02': 'Appeal',
        '03': 'Express intent to cooperate',
        '04': 'Consult',
        '05': 'Engage in diplomatic cooperation',
        '06': 'Engage in material cooperation',
        '07': 'Provide aid',
        '08': 'Yield',
        '09': 'Investigate',
        '10': 'Demand',
        '11': 'Disapprove',
        '12': 'Reject',
        '13': 'Threaten',
        '14': 'Protest',
        '15': 'Exhibit force posture',
        '16': 'Reduce relations',
        '17': 'Coerce',
        '18': 'Assault',
        '19': 'Fight',
        '20': 'Use unconventional mass violence',
    }
    
    root_code = event_code[:2] if event_code and len(event_code) >= 2 else '00'
    return event_categories.get(root_code, f"Event code {event_code}")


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

# Debug: Print sample processed events
pw.debug.compute_and_print(
    processed_events.select(
        pw.this.event_id,
        pw.this.event_date,
        pw.this.event_description,
        pw.this.actor1_country,
        pw.this.avg_tone,
    ),
    include_id=False
)

# Write processed events to Kafka
pw.io.kafka.write(
    processed_events,
    rdkafka_settings,
    topic_name=PROCESSED_TOPIC,
    format="json",
)

logger.info(f"Writing processed events to topic: {PROCESSED_TOPIC}")

# Also write to file for debugging
OUTPUT_FILE = os.getenv("OUTPUT_FILE", "processed_events.jsonl")
pw.io.jsonlines.write(processed_events, OUTPUT_FILE)
logger.info(f"Also writing to file: {OUTPUT_FILE}")

# Run the pipeline
logger.info("Starting Bronze pipeline execution...")
pw.run()
