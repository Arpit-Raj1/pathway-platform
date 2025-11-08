"""
Silver Layer: Data cleaning and validation
Reads from bronze topics, cleans data, validates schemas, and writes to silver topics
"""
import os
import pathway as pw
from datetime import datetime
from schemas.reddit_post_schema import RedditPostSchema
from schemas.reddit_comment_schema import RedditCommentSchema
from clean_text import clean_text

# Kafka configuration
rdkafka_settings = {
    "bootstrap.servers": os.environ.get("KAFKA_BROKER", "localhost:9092"),
    "security.protocol": os.environ.get("KAFKA_SECURITY_PROTOCOL", "PLAINTEXT"),
    "group.id": os.environ.get("KAFKA_GROUP_ID", "silver-layer-processor"),
    "session.timeout.ms": os.environ.get("KAFKA_SESSION_TIMEOUT", "6000"),
}

# Topics
BRONZE_POST_TOPIC = os.environ.get("BRONZE_POST_TOPIC", "bronze_reddit_posts")
BRONZE_COMMENT_TOPIC = os.environ.get("BRONZE_COMMENT_TOPIC", "bronze_reddit_comments")
SILVER_POST_TOPIC = os.environ.get("SILVER_POST_TOPIC", "silver_reddit_posts")
SILVER_COMMENT_TOPIC = os.environ.get("SILVER_COMMENT_TOPIC", "silver_reddit_comments")


def get_current_timestamp():
    """Generate a timestamp for each processed message."""
    return datetime.utcnow().isoformat()


def process_posts():
    """Silver Layer: Clean and validate post data"""
    print("[Silver] Processing posts...")

    bronze_posts = pw.io.kafka.read(
        rdkafka_settings,
        topic=BRONZE_POST_TOPIC,
        format="json",
        schema=RedditPostSchema,
        autocommit_duration_ms=1000,
    )

    silver_posts = bronze_posts.with_columns(
        # Clean text
        title=pw.apply(clean_text, pw.this.title),
        selftext=pw.apply(clean_text, pw.this.selftext),

        # ✅ Generate timestamp using UDF WITH input arg
        processing_timestamp=pw.apply(
            lambda x: get_current_timestamp(), pw.this.post_id
        ),

        # ✅ Constant layer assignment (no UDF needed)
        layer="silver",
    ).select(
        company=pw.this.company,
        main_company=pw.this.main_company,
        post_id=pw.this.post_id,
        title=pw.this.title,
        selftext=pw.this.selftext,
        score=pw.this.score,
        upvote_ratio=pw.this.upvote_ratio,
        num_comments=pw.this.num_comments,
        created_utc=pw.this.created_utc,

        processing_timestamp=pw.this.processing_timestamp,
        layer=pw.this.layer,
    )

    pw.io.kafka.write(
        silver_posts,
        rdkafka_settings,
        topic_name=SILVER_POST_TOPIC,
        format="json",
    )

    print(f"[Silver] Posts pipeline configured: {BRONZE_POST_TOPIC} -> {SILVER_POST_TOPIC}")


def process_comments():
    """Silver Layer: Clean and validate comment data"""
    print("[Silver] Processing comments...")

    bronze_comments = pw.io.kafka.read(
        rdkafka_settings,
        topic=BRONZE_COMMENT_TOPIC,
        format="json",
        schema=RedditCommentSchema,
        autocommit_duration_ms=1000,
    )

    silver_comments = bronze_comments.with_columns(
        # Clean text
        body=pw.apply(clean_text, pw.this.body),

        # ✅ Generate timestamp using UDF with input arg
        processing_timestamp=pw.apply(
            lambda x: get_current_timestamp(), pw.this.comment_id
        ),

        # ✅ No UDF required
        layer="silver",
    ).select(
        company=pw.this.company,
        main_company=pw.this.main_company,
        post_id=pw.this.post_id,
        comment_id=pw.this.comment_id,
        body=pw.this.body,
        score=pw.this.score,
        created_utc=pw.this.created_utc,

        processing_timestamp=pw.this.processing_timestamp,
        layer=pw.this.layer,
    )

    pw.io.kafka.write(
        silver_comments,
        rdkafka_settings,
        topic_name=SILVER_COMMENT_TOPIC,
        format="json",
    )

    print(f"[Silver] Comments pipeline configured: {BRONZE_COMMENT_TOPIC} -> {SILVER_COMMENT_TOPIC}")


if __name__ == "__main__":
    print("[Silver Layer] Starting data cleaning and validation...")
    process_posts()
    process_comments()
    print("[Silver Layer] Pipelines configured. Running...")
    pw.run()
