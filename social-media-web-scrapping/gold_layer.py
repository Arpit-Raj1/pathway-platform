"""
Gold Layer: Business-ready aggregated data
Reads from silver topics, aggregates data, and creates business-ready views
"""
import os
import pathway as pw
from schemas.starting_schema import StartingSchema
from schemas.reddit_post_schema import RedditPostSchema
from schemas.reddit_comment_schema import RedditCommentSchema

# Kafka configuration
rdkafka_settings = {
    "bootstrap.servers": os.environ.get("KAFKA_BROKER", "localhost:9092"),
    "security.protocol": os.environ.get("KAFKA_SECURITY_PROTOCOL", "PLAINTEXT"),
    "group.id": os.environ.get("KAFKA_GROUP_ID", "gold-layer-aggregator"),
    "session.timeout.ms": os.environ.get("KAFKA_SESSION_TIMEOUT", "6000"),
}

# Topics
BRONZE_METADATA_TOPIC = os.environ.get("BRONZE_METADATA_TOPIC", "bronze_metadata")
SILVER_POST_TOPIC = os.environ.get("SILVER_POST_TOPIC", "silver_reddit_posts")
SILVER_COMMENT_TOPIC = os.environ.get("SILVER_COMMENT_TOPIC", "silver_reddit_comments")
GOLD_COMPANY_ANALYTICS_TOPIC = os.environ.get("GOLD_COMPANY_ANALYTICS_TOPIC", "gold_company_analytics")

# Output file
OUT_FILE_PATH = os.getenv("OUT_FILE_PATH", "gold_company_analytics.jsonl")

print(f"[Gold Layer] Starting business aggregation...")
print(f"[Gold Layer] Output file: {os.path.abspath(OUT_FILE_PATH)}")

# Read metadata from bronze
metadata = pw.io.kafka.read(
    rdkafka_settings,
    topic=BRONZE_METADATA_TOPIC,
    format="json",
    schema=StartingSchema,
    autocommit_duration_ms=1000,
)

# Read cleaned data from silver
posts = pw.io.kafka.read(
    rdkafka_settings,
    topic=SILVER_POST_TOPIC,
    format="json",
    schema=RedditPostSchema,
    autocommit_duration_ms=1000,
)

comments = pw.io.kafka.read(
    rdkafka_settings,
    topic=SILVER_COMMENT_TOPIC,
    format="json",
    schema=RedditCommentSchema,
    autocommit_duration_ms=1000,
)

# Aggregate posts by company
posts_by_company = posts.groupby(pw.this.main_company, pw.this.company).reduce(
    main_company=pw.this.main_company,
    company=pw.this.company,
    post_ids=pw.reducers.tuple(pw.this.post_id),
    titles=pw.reducers.tuple(pw.this.title),
    scores=pw.reducers.tuple(pw.this.score),
    upvote_ratios=pw.reducers.tuple(pw.this.upvote_ratio),
    num_comments_list=pw.reducers.tuple(pw.this.num_comments),
    created_utcs=pw.reducers.tuple(pw.this.created_utc),
    selftexts=pw.reducers.tuple(pw.this.selftext),
    post_count=pw.reducers.count(),
    # Business metrics
    avg_score=pw.reducers.avg(pw.this.score),
    avg_upvote_ratio=pw.reducers.avg(pw.this.upvote_ratio),
    total_comments=pw.reducers.sum(pw.this.num_comments),
)

# Aggregate comments by company
comments_by_company = comments.groupby(pw.this.main_company, pw.this.company).reduce(
    main_company=pw.this.main_company,
    company=pw.this.company,
    comment_post_ids=pw.reducers.tuple(pw.this.post_id),
    comment_ids=pw.reducers.tuple(pw.this.comment_id),
    bodies=pw.reducers.tuple(pw.this.body),
    comment_scores=pw.reducers.tuple(pw.this.score),
    comment_created_utcs=pw.reducers.tuple(pw.this.created_utc),
    comment_count=pw.reducers.count(),
    # Business metrics
    avg_comment_score=pw.reducers.avg(pw.this.score),
)

# Join posts and comments
company_data = posts_by_company.join(
    comments_by_company,
    pw.left.main_company == pw.right.main_company,
    pw.left.company == pw.right.company,
).select(
    main_company=pw.left.main_company,
    company=pw.left.company,
    # Post data
    post_ids=pw.left.post_ids,
    titles=pw.left.titles,
    scores=pw.left.scores,
    upvote_ratios=pw.left.upvote_ratios,
    num_comments_list=pw.left.num_comments_list,
    created_utcs=pw.left.created_utcs,
    selftexts=pw.left.selftexts,
    post_count=pw.left.post_count,
    # Comment data
    comment_post_ids=pw.right.comment_post_ids,
    comment_ids=pw.right.comment_ids,
    bodies=pw.right.bodies,
    comment_scores=pw.right.comment_scores,
    comment_created_utcs=pw.right.comment_created_utcs,
    comment_count=pw.right.comment_count,
    # Business metrics
    avg_post_score=pw.left.avg_score,
    avg_upvote_ratio=pw.left.avg_upvote_ratio,
    total_comments=pw.left.total_comments,
    avg_comment_score=pw.right.avg_comment_score,
)

# Group all company data by main company
company_analytics = company_data.groupby(pw.this.main_company).reduce(
    main_company=pw.this.main_company,
    # Company list
    companies=pw.reducers.tuple(pw.this.company),
    # Aggregated data arrays
    all_post_ids=pw.reducers.tuple(pw.this.post_ids),
    all_titles=pw.reducers.tuple(pw.this.titles),
    all_scores=pw.reducers.tuple(pw.this.scores),
    all_upvote_ratios=pw.reducers.tuple(pw.this.upvote_ratios),
    all_num_comments=pw.reducers.tuple(pw.this.num_comments_list),
    all_created_utcs=pw.reducers.tuple(pw.this.created_utcs),
    all_selftexts=pw.reducers.tuple(pw.this.selftexts),
    all_post_counts=pw.reducers.tuple(pw.this.post_count),
    all_comment_post_ids=pw.reducers.tuple(pw.this.comment_post_ids),
    all_comment_ids=pw.reducers.tuple(pw.this.comment_ids),
    all_bodies=pw.reducers.tuple(pw.this.bodies),
    all_comment_scores=pw.reducers.tuple(pw.this.comment_scores),
    all_comment_created_utcs=pw.reducers.tuple(pw.this.comment_created_utcs),
    all_comment_counts=pw.reducers.tuple(pw.this.comment_count),
    # Business metrics aggregated
    company_avg_post_scores=pw.reducers.tuple(pw.this.avg_post_score),
    company_avg_upvote_ratios=pw.reducers.tuple(pw.this.avg_upvote_ratio),
    company_total_comments=pw.reducers.tuple(pw.this.total_comments),
    company_avg_comment_scores=pw.reducers.tuple(pw.this.avg_comment_score),
)

# Join with metadata
gold_output = metadata.join(
    company_analytics,
    pw.left.main_company == pw.right.main_company,
).select(
    # Metadata
    main_company=pw.left.main_company,
    timestamp=pw.left.timestamp,
    companies_analyzed=pw.left.companies_analyzed,
    total_posts=pw.left.total_posts,
    total_comments=pw.left.total_comments,
    # Company data
    companies=pw.right.companies,
    all_post_ids=pw.right.all_post_ids,
    all_titles=pw.right.all_titles,
    all_scores=pw.right.all_scores,
    all_upvote_ratios=pw.right.all_upvote_ratios,
    all_num_comments=pw.right.all_num_comments,
    all_created_utcs=pw.right.all_created_utcs,
    all_selftexts=pw.right.all_selftexts,
    all_post_counts=pw.right.all_post_counts,
    all_comment_post_ids=pw.right.all_comment_post_ids,
    all_comment_ids=pw.right.all_comment_ids,
    all_bodies=pw.right.all_bodies,
    all_comment_scores=pw.right.all_comment_scores,
    all_comment_created_utcs=pw.right.all_comment_created_utcs,
    all_comment_counts=pw.right.all_comment_counts,
    # Business metrics
    company_avg_post_scores=pw.right.company_avg_post_scores,
    company_avg_upvote_ratios=pw.right.company_avg_upvote_ratios,
    company_total_comments=pw.right.company_total_comments,
    company_avg_comment_scores=pw.right.company_avg_comment_scores,
)

# Write to gold topic
pw.io.kafka.write(
    gold_output,
    rdkafka_settings,
    topic_name=GOLD_COMPANY_ANALYTICS_TOPIC,
    format="json",
)

# Write to file for persistence
pw.io.jsonlines.write(gold_output, OUT_FILE_PATH)

print(f"[Gold Layer] Pipeline configured: {SILVER_POST_TOPIC} + {SILVER_COMMENT_TOPIC} -> {GOLD_COMPANY_ANALYTICS_TOPIC}")
print("[Gold Layer] Running aggregation pipeline...")

if __name__ == "__main__":
    pw.run()