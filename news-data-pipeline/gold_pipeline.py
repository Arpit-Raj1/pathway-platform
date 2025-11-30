"""
Gold Tier Pipeline - GDELT Event Vector Storage for RAG

Reads enriched GDELT events with article content, generates embeddings,
and stores them in Qdrant vector database for retrieval-augmented generation (RAG).
Includes metadata: tags, datetime, event details, article content, and company tags.
"""

import os
import pathway as pw
import logging
import yaml
import json
from datetime import datetime
from schemas.gdelt_event_schema import EnrichedEventSchema
from qdrant_client import QdrantClient
from qdrant_client.models import Distance, VectorParams, PointStruct
from sentence_transformers import SentenceTransformer
from company_tagger import CompanyTagger, create_qdrant_filter_payload
import hashlib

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
    "group.id": os.environ.get('KAFKA_GROUP_ID', config['kafka']['group_id'] + '-gold'),
    "session.timeout.ms": str(config['pipeline']['session_timeout_ms']),
    "auto.offset.reset": "earliest",
}

ENRICHED_TOPIC = os.environ.get('ENRICHED_GDELT_TOPIC', config['kafka']['enriched_topic'])

# Qdrant settings
QDRANT_HOST = os.environ.get('QDRANT_HOST', config['qdrant']['host'])
QDRANT_PORT = int(os.environ.get('QDRANT_PORT', config['qdrant']['port']))
COLLECTION_NAME = os.environ.get('QDRANT_COLLECTION', config['qdrant']['collection_name'])
VECTOR_SIZE = config['qdrant']['vector_size']
EMBEDDING_MODEL = config['qdrant']['embedding_model']

# Company tagger settings
COMPANIES_FILE = os.environ.get('COMPANIES_FILE', 'companies_data.json')

logger.info(f"Gold Pipeline starting...")
logger.info(f"Reading from topic: {ENRICHED_TOPIC}")
logger.info(f"Qdrant host: {QDRANT_HOST}:{QDRANT_PORT}")
logger.info(f"Collection: {COLLECTION_NAME}")
logger.info(f"Embedding model: {EMBEDDING_MODEL}")
logger.info(f"Companies file: {COMPANIES_FILE}")

# Initialize Qdrant client
qdrant_client = QdrantClient(host=QDRANT_HOST, port=QDRANT_PORT)

# Initialize embedding model
logger.info(f"Loading embedding model: {EMBEDDING_MODEL}")
embedding_model = SentenceTransformer(EMBEDDING_MODEL)
logger.info(f"Embedding model loaded successfully")

# Initialize company tagger
logger.info(f"Loading company tagger from: {COMPANIES_FILE}")
company_tagger = CompanyTagger(COMPANIES_FILE)
logger.info(f"Company tagger loaded successfully")

# Create collection if it doesn't exist
try:
    collections = qdrant_client.get_collections().collections
    collection_exists = any(c.name == COLLECTION_NAME for c in collections)
    
    if not collection_exists:
        logger.info(f"Creating collection: {COLLECTION_NAME}")
        qdrant_client.create_collection(
            collection_name=COLLECTION_NAME,
            vectors_config=VectorParams(
                size=VECTOR_SIZE,
                distance=Distance.COSINE
            )
        )
        logger.info(f"Collection {COLLECTION_NAME} created successfully")
    else:
        logger.info(f"Collection {COLLECTION_NAME} already exists")
except Exception as e:
    logger.error(f"Error setting up Qdrant collection: {e}")
    raise

# Read enriched events from Kafka
enriched_events = pw.io.kafka.read(
    rdkafka_settings,
    topic=ENRICHED_TOPIC,
    format="json",
    schema=EnrichedEventSchema,
    autocommit_duration_ms=config['pipeline']['autocommit_duration_ms'],
)

logger.info("Successfully connected to Kafka for reading enriched events")


def generate_point_id(event_id: str) -> str:
    """Generate a consistent unique ID for Qdrant point from event_id"""
    return hashlib.md5(str(event_id).encode()).hexdigest()


def store_in_qdrant(
    event_id: str,
    event_date: str,
    event_category: str,
    sentiment_category: str,
    region: str,
    country_code: str,
    actor1_country: str,
    actor2_country: str,
    avg_tone: float,
    goldstein_scale: float,
    article_title: str,
    article_context: str,
    article_tags: str,
    source_url: str,
    timestamp_added: str,
    num_mentions: int,
    num_articles: int,
    latitude: float,
    longitude: float,
) -> bool:
    """
    Store enriched event in Qdrant vector database.
    
    Creates embeddings from article content (or event metadata if no content)
    and stores with rich metadata for RAG applications including tags, 
    datetime, location, sentiment, and company categorization.
    """
    try:
        # Parse tags from JSON string
        try:
            tags_list = json.loads(article_tags) if article_tags else []
        except:
            tags_list = []
        
        # Determine what text to use for embedding
        has_article_content = article_context and article_context.strip() != ""
        
        if has_article_content:
            # Tag article with company mentions
            company_tags = company_tagger.tag_article(
                title=article_title or "",
                content=article_context,
                include_sector_related=True,
                include_fuzzy=True
            )
            company_payload = create_qdrant_filter_payload(company_tags)
            
            if company_tags['has_company_mention']:
                logger.info(
                    f"Event {event_id} tagged with companies: "
                    f"{company_tags['primary_tickers']}"
                )
            
            # Create text for embedding: combine title and content
            embedding_text = f"{article_title}\n\n{article_context}"
        else:
            # No article content - use event metadata for embedding
            company_payload = {
                "has_company_mention": False,
                "primary_tickers": [],
                "all_tickers": [],
                "sectors": [],
                "mention_count": 0
            }
            # Create embedding from event metadata
            embedding_text = f"News event: {event_category}. Region: {region}. Country: {country_code or 'Unknown'}. Sentiment: {sentiment_category}. Source: {source_url or 'Unknown'}"
            logger.info(f"Event {event_id} has no article content, using metadata for embedding")
        
        # Generate embedding
        embedding = embedding_model.encode(embedding_text).tolist()
        
        # Create metadata payload (merge with company tags)
        payload = {
            "event_id": str(event_id),
            "event_date": str(event_date),
            "timestamp_added": str(timestamp_added),
            "event_category": str(event_category),
            "sentiment_category": str(sentiment_category),
            "region": str(region),
            "country_code": str(country_code),
            "actor1_country": str(actor1_country) if actor1_country else "",
            "actor2_country": str(actor2_country) if actor2_country else "",
            "avg_tone": float(avg_tone) if avg_tone is not None else 0.0,
            "goldstein_scale": float(goldstein_scale) if goldstein_scale is not None else 0.0,
            "article_title": str(article_title),
            "article_content": str(article_context),
            "article_tags": tags_list,
            "source_url": str(source_url),
            "num_mentions": int(num_mentions) if num_mentions is not None else 0,
            "num_articles": int(num_articles) if num_articles is not None else 0,
            "latitude": float(latitude) if latitude is not None else 0.0,
            "longitude": float(longitude) if longitude is not None else 0.0,
            # Company categorization fields
            **company_payload
        }
        
        # Generate consistent point ID
        point_id = generate_point_id(event_id)
        
        # Create point
        point = PointStruct(
            id=point_id,
            vector=embedding,
            payload=payload
        )
        
        # Upsert to Qdrant
        qdrant_client.upsert(
            collection_name=COLLECTION_NAME,
            points=[point]
        )
        
        logger.info(f"Stored event {event_id} in Qdrant (title: {article_title[:50]}...)")
        return True
        
    except Exception as e:
        logger.error(f"Error storing event {event_id} in Qdrant: {e}")
        return False


@pw.udf
def upsert_to_qdrant(
    event_id: str,
    event_date: str,
    event_category: str,
    sentiment_category: str,
    region: str,
    country_code: str,
    actor1_country: str,
    actor2_country: str,
    avg_tone: float,
    goldstein_scale: float,
    article_title: str,
    article_context: str,
    article_tags: str,
    source_url: str,
    timestamp_added: str,
    num_mentions: int,
    num_articles: int,
    latitude: float,
    longitude: float,
) -> bool:
    """UDF wrapper for storing in Qdrant"""
    return store_in_qdrant(
        event_id=event_id,
        event_date=event_date,
        event_category=event_category,
        sentiment_category=sentiment_category,
        region=region,
        country_code=country_code,
        actor1_country=actor1_country,
        actor2_country=actor2_country,
        avg_tone=avg_tone,
        goldstein_scale=goldstein_scale,
        article_title=article_title,
        article_context=article_context,
        article_tags=article_tags,
        source_url=source_url,
        timestamp_added=timestamp_added,
        num_mentions=num_mentions,
        num_articles=num_articles,
        latitude=latitude,
        longitude=longitude,
    )


# Process events and store in Qdrant
events_with_storage = enriched_events.select(
    event_id=pw.this.event_id,
    event_date=pw.this.event_date,
    event_category=pw.this.event_category,
    sentiment_category=pw.this.sentiment_category,
    region=pw.this.region,
    article_title=pw.this.article_title,
    stored=upsert_to_qdrant(
        pw.this.event_id,
        pw.this.event_date,
        pw.this.event_category,
        pw.this.sentiment_category,
        pw.this.region,
        pw.this.country_code,
        pw.this.actor1_country,
        pw.this.actor2_country,
        pw.this.avg_tone,
        pw.this.goldstein_scale,
        pw.this.article_title,
        pw.this.article_context,
        pw.this.article_tags,
        pw.this.source_url,
        pw.this.timestamp_added,
        pw.this.num_mentions,
        pw.this.num_articles,
        pw.this.latitude,
        pw.this.longitude,
    )
)

# Write events_with_storage to file - this triggers the Qdrant UDF execution
GOLD_FILE = os.getenv("GOLD_FILE", "gold_events.jsonl")
pw.io.jsonlines.write(events_with_storage, GOLD_FILE)

logger.info(f"Writing events to backup file (triggers Qdrant storage): {GOLD_FILE}")
logger.info(f"Events are being embedded and stored in Qdrant collection: {COLLECTION_NAME}")

# Run the pipeline
logger.info("Starting Gold pipeline execution...")
pw.run()
