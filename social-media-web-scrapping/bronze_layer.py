"""
Bronze Layer: Automated Reddit Financial Data Ingestion
Fetches financial subreddit posts and comments every 15 minutes and streams to Kafka
Now loads subreddits dynamically from JSON config
"""

import os
import json
from confluent_kafka import Producer
from datetime import datetime, timezone
import time
import schedule
from dotenv import load_dotenv
import praw

load_dotenv()

# Reddit API Configuration
reddit = praw.Reddit(
    client_id=os.getenv("REDDIT_CLIENT_ID", "stfQv-7DgTT_h6kveEkfFw"),
    client_secret=os.getenv("REDDIT_CLIENT_SECRET", "8BuhNJ0duAcR4QeqfULxGdBXtfsFWw"),
    user_agent=os.getenv("REDDIT_USER_AGENT", "Calamity/0.1 by SplendidSurvivor"),
)

# Configuration
KAFKA_BROKER = os.getenv("KAFKA_BROKER", "localhost:9092")
FETCH_INTERVAL_MINUTES = int(os.getenv("FETCH_INTERVAL_MINUTES", "15"))

# Bronze Layer Topics
BRONZE_POST_TOPIC = os.getenv("BRONZE_POST_TOPIC", "bronze_reddit_posts")
BRONZE_COMMENT_TOPIC = os.getenv("BRONZE_COMMENT_TOPIC", "bronze_reddit_comments")
BRONZE_METADATA_TOPIC = os.getenv("BRONZE_METADATA_TOPIC", "bronze_reddit_metadata")


# -----------------------------------------
# DYNAMIC SUBREDDIT LOADING
# -----------------------------------------
def load_subreddits():
    """
    Load subreddits from JSON config file or environment variable.
    This allows the list to be updated dynamically without code changes.
    """
    # Option 1: From JSON file (preferred for large lists)
    config_path = os.getenv("SUBREDDITS_CONFIG_PATH", "scripts/company_subreddits.json")
    if os.path.exists(config_path):
        try:
            with open(config_path, "r") as f:
                config = json.load(f)
                subreddits = config.get("subreddits", [])
                print(
                    f"[Bronze] Loaded {len(subreddits)} subreddits from {config_path}"
                )
                return subreddits
        except Exception as e:
            print(f"[Bronze] Error loading subreddits from JSON: {e}")

    # Option 2: From environment variable (comma-separated)
    env_subreddits = os.getenv("FINANCIAL_SUBREDDITS", "")
    if env_subreddits:
        subreddits = [s.strip() for s in env_subreddits.split(",") if s.strip()]
        if subreddits:
            print(f"[Bronze] Loaded {len(subreddits)} subreddits from environment")
            return subreddits

    # Option 3: Fallback to default list
    print("[Bronze] Using default subreddit list")
    return DEFAULT_SUBREDDITS


# Default fallback subreddits
DEFAULT_SUBREDDITS = [
    # --- Global Market & Finance ---
    "stocks",
    "investing",
    "StockMarket",
    "Finance",
    "business",
    "economics",
    "finance_news",
    "economicnews",
    "securityanalysis",
    "ValueInvesting",
    # --- Trading & Strategies ---
    "Daytrading",
    "options",
    "trading",
    "technicalanalysis",
    "optionstrading",
    "AlgoTrading",
    "forex",
    # --- Speculation & Community Based ---
    "wallstreetbets",
    "superstonk",
    "investing_discussion",
    # --- Indian Market Specific ---
    "StockMarketIndia",
    "IndianStockMarket",
    "IndiaInvestments",
    "IndianStreetBets",
    "NSEIndia",
    "BSEIndia",
    "IndianEconomy",
    # --- Industry Sector Specific ---
    "EVs",
    "ElectricVehicles",
    "renewableenergy",
    "oil",
    "energy",
    "fintech",
    "cryptocurrency",
    # --- Company-Specific: Indian ---
    "RelianceIndustries",
    "TataMotors",
    "HDFCBank",
    "Infosys",
    "Wipro",
    "IRCTC",
    "AdaniGroup",
    "Adani",
    "AdaniStock",
    "Paytm",
    "ZomatoIPO",
    "Nykaa",
    "KotakBank",
    "HDFC",
    "ICICIBank",
    "SBI",
    # --- Company-Specific: Global ---
    "TeslaMotors",
    "Apple",
    "Microsoft",
    "AmazonStock",
    "Meta",
    "NVDA",
    "AMD_Stock",
    "Google",
    "NIO_Stock",
    "Disney",
]


# Load subreddits at startup
FINANCIAL_SUBREDDITS = load_subreddits()


# Keywords to filter relevant posts
FINANCIAL_KEYWORDS = [
    "stock",
    "market",
    "trading",
    "investment",
    "portfolio",
    "earnings",
    "revenue",
    "profit",
    "loss",
    "shares",
    "ipo",
    "merger",
    "acquisition",
    "dividend",
    "nasdaq",
    "dow",
    "s&p",
    "bull",
    "bear",
    "calls",
    "puts",
    "fintech",
    "crypto",
    "bitcoin",
    "ethereum",
    "blockchain",
    "fed",
    "interest rate",
    "inflation",
    "recession",
    "growth",
    "forecast",
]

# Kafka Producer
producer = Producer(
    {
        "bootstrap.servers": KAFKA_BROKER,
        "message.max.bytes": 10485760,
        "compression.type": "gzip",
    }
)


def is_financial_relevant(title, selftext=""):
    """Check if post is financially relevant"""
    text = f"{title} {selftext}".lower()
    return any(keyword in text for keyword in FINANCIAL_KEYWORDS)


def fetch_subreddit_posts(subreddit_name, limit=10, time_filter="day"):
    """Fetch posts from a single subreddit"""
    posts_data = []
    comments_data = []

    try:
        subreddit = reddit.subreddit(subreddit_name)

        # Fetch hot posts
        for submission in subreddit.hot(limit=limit):
            # Check if financially relevant
            if not is_financial_relevant(submission.title, submission.selftext):
                continue

            # Bronze: Store RAW post data
            post_data = {
                "post_id": submission.id,
                "title": submission.title,
                "selftext": submission.selftext,
                "score": submission.score,
                "upvote_ratio": submission.upvote_ratio,
                "num_comments": submission.num_comments,
                "created_utc": datetime.fromtimestamp(
                    submission.created_utc, tz=timezone.utc
                ).isoformat(),
                "subreddit": subreddit_name,
                "url": submission.url,
                "author": str(submission.author) if submission.author else "[deleted]",
                "permalink": f"{submission.permalink}",
                "is_self": submission.is_self,
                "link_flair_text": submission.link_flair_text or "",
                # Bronze metadata
                "ingestion_timestamp": datetime.now(timezone.utc).isoformat(),
                "source": "reddit_api",
                "fetch_type": "hot",
                "layer": "bronze",
            }
            # print(post_data)
            # Send to Kafka
            producer.produce(
                BRONZE_POST_TOPIC,
                key=post_data["post_id"].encode("utf-8"),
                value=json.dumps(post_data).encode("utf-8"),
            )
            posts_data.append(post_data)

            # Fetch top comments
            try:
                submission.comments.replace_more(limit=0)
                for comment in submission.comments[:5]:  # Top 5 comments
                    if hasattr(comment, "body"):
                        comment_data = {
                            "comment_id": comment.id,
                            "post_id": submission.id,
                            "body": comment.body,
                            "score": comment.score,
                            "created_utc": datetime.fromtimestamp(
                                comment.created_utc, tz=timezone.utc
                            ).isoformat(),
                            "author": (
                                str(comment.author) if comment.author else "[deleted]"
                            ),
                            "parent_id": comment.parent_id,
                            "subreddit": subreddit_name,
                            # Bronze metadata
                            "ingestion_timestamp": datetime.now(
                                timezone.utc
                            ).isoformat(),
                            "source": "reddit_api",
                            "layer": "bronze",
                        }

                        producer.produce(
                            BRONZE_COMMENT_TOPIC,
                            key=comment_data["comment_id"].encode("utf-8"),
                            value=json.dumps(comment_data).encode("utf-8"),
                        )
                        comments_data.append(comment_data)
            except Exception as e:
                print(
                    f"  Warning: Error fetching comments for post {submission.id}: {e}"
                )

            time.sleep(0.5)  # Rate limiting

    except Exception as e:
        print(f"  Error fetching {subreddit_name}: {e}")

    return posts_data, comments_data


def fetch_all_reddit_data():
    """Fetch data from all financial subreddits - Bronze Layer"""
    global FINANCIAL_SUBREDDITS

    # Reload subreddits each fetch cycle (allows dynamic updates)
    FINANCIAL_SUBREDDITS = load_subreddits()

    print(f"\n[{datetime.now(timezone.utc).isoformat()}] Starting Reddit fetch...")

    all_posts = []
    all_comments = []
    metadata = {
        "fetch_timestamp": datetime.now(timezone.utc).isoformat(),
        "subreddits_fetched": [],
        "total_posts": 0,
        "total_comments": 0,
        "posts_by_subreddit": {},
        "comments_by_subreddit": {},
        "layer": "bronze",
    }

    # Fetch from all subreddits
    for subreddit_name in FINANCIAL_SUBREDDITS:
        print(f"  Fetching r/{subreddit_name}...")

        posts, comments = fetch_subreddit_posts(subreddit_name, limit=10)

        all_posts.extend(posts)
        all_comments.extend(comments)

        metadata["subreddits_fetched"].append(subreddit_name)
        metadata["posts_by_subreddit"][subreddit_name] = len(posts)
        metadata["comments_by_subreddit"][subreddit_name] = len(comments)

        time.sleep(1)  # Rate limiting between subreddits

    metadata["total_posts"] = len(all_posts)
    metadata["total_comments"] = len(all_comments)

    # Send metadata
    producer.produce(BRONZE_METADATA_TOPIC, value=json.dumps(metadata).encode("utf-8"))

    producer.flush()

    print(
        f"  ✓ Fetched {len(all_posts)} posts and {len(all_comments)} comments from {len(FINANCIAL_SUBREDDITS)} subreddits"
    )
    return all_posts, all_comments


def scheduled_fetch():
    """Wrapper for scheduled execution"""
    try:
        fetch_all_reddit_data()
    except Exception as e:
        print(f"Error during scheduled fetch: {e}")


def main():
    """Main execution loop"""
    print("=" * 70)
    print("Reddit Financial Data Fetcher - Bronze Layer")
    print("=" * 70)
    print(f"Kafka Broker: {KAFKA_BROKER}")
    print(f"Fetch Interval: {FETCH_INTERVAL_MINUTES} minutes")
    print(f"Subreddits: {len(FINANCIAL_SUBREDDITS)}")
    print(f"Output Topics: {BRONZE_POST_TOPIC}, {BRONZE_COMMENT_TOPIC}")
    print("=" * 70)

    # Initial fetch
    print("\n[Scheduler] Running initial fetch...")
    fetch_all_reddit_data()

    # Schedule recurring fetches
    schedule.every(FETCH_INTERVAL_MINUTES).minutes.do(scheduled_fetch)

    print(f"\n[Scheduler] ✓ Scheduled to run every {FETCH_INTERVAL_MINUTES} minutes")
    print("[Scheduler] Press Ctrl+C to stop\n")

    # Run scheduler
    try:
        while True:
            schedule.run_pending()
            time.sleep(30)  # Check every 30 seconds
    except KeyboardInterrupt:
        print("\n\n[Shutdown] Stopping fetcher...")
        producer.flush()
        print("[Shutdown] ✓ Gracefully shut down")


if __name__ == "__main__":
    main()
