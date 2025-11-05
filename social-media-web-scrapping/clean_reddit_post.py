import pathway as pw
import os

from schemas.reddit_post_schema import RedditPostSchema
from clean_text import clean_text


rdkafka_settings = {
    "bootstrap.servers": os.environ.get("KAFKA_BROKER", "localhost:9092"),
    "security.protocol": os.environ.get("KAFKA_SECURITY_PROTOCOL", "PLAINTEXT"),
    "group.id": os.environ.get("KAFKA_GROUP_ID", "reddit-post-cleaner"),
    "session.timeout.ms": os.environ.get("KAFKA_SESSION_TIMEOUT", "6000"),
}

RAW_POST_TOPIC = os.environ.get("RAW_POST_TOPIC", "raw_reddit_posts")
CLEANED_POST_TOPIC = os.environ.get("CLEANED_POST_TOPIC", "cleaned_reddit_posts")

t = pw.io.kafka.read(
    rdkafka_settings,
    topic=RAW_POST_TOPIC,
    format="json",
    schema=RedditPostSchema,
    autocommit_duration_ms=1000,
)


cleaned = t.with_columns(
    clean_title=pw.apply(clean_text, t.title),
    clean_selftext=pw.apply(clean_text, t.selftext),
).select(
    company=pw.this.company,
    main_company=pw.this.main_company,
    post_id=pw.this.post_id,
    title=pw.this.clean_title,
    selftext=pw.this.clean_selftext,
    score=pw.this.score,
    upvote_ratio=pw.this.upvote_ratio,
    num_comments=pw.this.num_comments,
    created_utc=pw.this.created_utc,
)

pw.io.kafka.write(
    cleaned,
    rdkafka_settings,
    topic_name=CLEANED_POST_TOPIC,
    format="json",
)

pw.run()