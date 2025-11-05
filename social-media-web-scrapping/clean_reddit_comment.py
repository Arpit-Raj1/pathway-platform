import pathway as pw
import os

from schemas.reddit_comment_schema import RedditCommentSchema
from clean_text import clean_text


rdkafka_settings = {
    "bootstrap.servers": os.environ.get("KAFKA_BROKER", "localhost:9092"),
    "security.protocol": os.environ.get("KAFKA_SECURITY_PROTOCOL", "PLAINTEXT"),
    "group.id": os.environ.get("KAFKA_GROUP_ID", "reddit-comment-cleaner"),
    "session.timeout.ms": os.environ.get("KAFKA_SESSION_TIMEOUT", "6000"),
}

RAW_COMMENT_TOPIC = os.environ.get("RAW_COMMENT_TOPIC", "raw_reddit_comments")
CLEANED_COMMENT_TOPIC = os.environ.get("CLEANED_COMMENT_TOPIC", "cleaned_reddit_comments")

comments = pw.io.kafka.read(
    rdkafka_settings,
    topic=RAW_COMMENT_TOPIC,
    format="json",
    schema=RedditCommentSchema,
    autocommit_duration_ms=1000,
)


cleaned = comments.with_columns(
    clean_body=pw.apply(clean_text, pw.this.body),
).select(
    company=pw.this.company,
    main_company=pw.this.main_company,
    post_id=pw.this.post_id,
    comment_id=pw.this.comment_id,
    body=pw.this.clean_body,
    score=pw.this.score,
    created_utc=pw.this.created_utc,
)

pw.io.kafka.write(
    cleaned,
    rdkafka_settings,
    topic_name=CLEANED_COMMENT_TOPIC,
    format="json",
)

pw.run()