import os
import pathway as pw
from schemas.starting_schema import StartingSchema
from schemas.reddit_post_schema import RedditPostSchema
from schemas.reddit_comment_schema import RedditCommentSchema

# Proper Kafka configuration
rdkafka_settings = {
    "bootstrap.servers": os.environ.get("KAFKA_BROKER", "localhost:9092"),
    "security.protocol": os.environ.get("KAFKA_SECURITY_PROTOCOL", "PLAINTEXT"),
    "group.id": os.environ.get("KAFKA_GROUP_ID", "reddit-aggregator"),
    "session.timeout.ms": os.environ.get("KAFKA_SESSION_TIMEOUT", "6000"),
}

STARTING_METADATA_TOPIC = os.environ.get("STARTING_METADATA_TOPIC", "starting_metadata")
CLEANED_POST_TOPIC = os.environ.get("CLEANED_POST_TOPIC", "cleaned_reddit_posts")
CLEANED_COMMENT_TOPIC = os.environ.get("CLEANED_COMMENT_TOPIC", "cleaned_reddit_comments")
AGGREGATED_COMPANY_DATA_TOPIC = os.environ.get("AGGREGATED_COMPANY_DATA_TOPIC", "aggregated_company_data")

# Read from SEPARATE topics - each with its own schema
starting = pw.io.kafka.read(
    rdkafka_settings,
    topic=STARTING_METADATA_TOPIC,  # Dedicated topic for metadata
    format="json",
    schema=StartingSchema,
    autocommit_duration_ms=1000,
)

reddit_posts = pw.io.kafka.read(
    rdkafka_settings,
    topic=CLEANED_POST_TOPIC,  # Dedicated topic for posts
    format="json",
    schema=RedditPostSchema,
    autocommit_duration_ms=1000,
)

reddit_comments = pw.io.kafka.read(
    rdkafka_settings,
    topic=CLEANED_COMMENT_TOPIC,  # Dedicated topic for comments
    format="json",
    schema=RedditCommentSchema,
    autocommit_duration_ms=1000,
)

# Group posts by company - use separate tuple() for each column
posts_by_company = reddit_posts.groupby(pw.this.main_company, pw.this.company).reduce(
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
)

# Group comments by company - use separate tuple() for each column
comments_by_company = reddit_comments.groupby(
    pw.this.main_company, pw.this.company
).reduce(
    main_company=pw.this.main_company,
    company=pw.this.company,
    comment_post_ids=pw.reducers.tuple(pw.this.post_id),
    comment_ids=pw.reducers.tuple(pw.this.comment_id),
    bodies=pw.reducers.tuple(pw.this.body),
    comment_scores=pw.reducers.tuple(pw.this.score),
    comment_created_utcs=pw.reducers.tuple(pw.this.created_utc),
    comment_count=pw.reducers.count(),
)

# Join posts and comments by company
company_data = posts_by_company.join(
    comments_by_company,
    pw.left.main_company == pw.right.main_company,
    pw.left.company == pw.right.company,
).select(
    main_company=pw.left.main_company,
    company=pw.left.company,
    post_ids=pw.left.post_ids,
    titles=pw.left.titles,
    scores=pw.left.scores,
    upvote_ratios=pw.left.upvote_ratios,
    num_comments_list=pw.left.num_comments_list,
    created_utcs=pw.left.created_utcs,
    selftexts=pw.left.selftexts,
    post_count=pw.left.post_count,
    comment_post_ids=pw.right.comment_post_ids,
    comment_ids=pw.right.comment_ids,
    bodies=pw.right.bodies,
    comment_scores=pw.right.comment_scores,
    comment_created_utcs=pw.right.comment_created_utcs,
    comment_count=pw.right.comment_count,
)

# Group all company data by main company
company_data_grouped = company_data.groupby(pw.this.main_company).reduce(
    main_company=pw.this.main_company,
    companies=pw.reducers.tuple(pw.this.company),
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
)

# Join with starting metadata
final_output = starting.join(
    company_data_grouped,
    pw.left.main_company == pw.right.main_company,
).select(
    main_company=pw.left.main_company,
    timestamp=pw.left.timestamp,
    companies_analyzed=pw.left.companies_analyzed,
    total_posts=pw.left.total_posts,
    total_comments=pw.left.total_comments,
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
)

# Write to output Kafka topic for downstream consumers (like LLM service)
pw.io.kafka.write(
    final_output,
    rdkafka_settings,
    topic_name=AGGREGATED_COMPANY_DATA_TOPIC,
    format="json",
)

# Also write to file for persistence and debugging
OUT_FILE_PATH = os.getenv("OUT_FILE_PATH", "out_file.jsonl")
print("Final output will be written to:", os.path.abspath(OUT_FILE_PATH))
pw.io.jsonlines.write(final_output, OUT_FILE_PATH)

pw.run()