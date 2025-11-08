"""
Bronze Layer: Raw data ingestion
Reads from application and writes raw data to bronze topics
"""
import os
import json
from confluent_kafka import Producer
from datetime import datetime, timezone
import praw
from gemini_request import get_competitors_from_gemini
from dotenv import load_dotenv
import time

load_dotenv()

# Reddit API Configuration
reddit = praw.Reddit(
    client_id="stfQv-7DgTT_h6kveEkfFw",
    client_secret="8BuhNJ0duAcR4QeqfULxGdBXtfsFWw",
    user_agent="Calamity/0.1 by SplendidSurvivor",
)

# Configuration
GEMINI_API_KEY = os.getenv("GEMINI_API_KEY", "GEMINI_API_KEY_PLACEHOLDER")
MODEL = os.getenv("GEMINI_MODEL", "gemini-2.5-flash")
KAFKA_BROKER = os.getenv("KAFKA_BROKER", "localhost:9092")

# Bronze Layer Topics
BRONZE_POST_TOPIC = os.getenv("BRONZE_POST_TOPIC", "bronze_reddit_posts")
BRONZE_COMMENT_TOPIC = os.getenv("BRONZE_COMMENT_TOPIC", "bronze_reddit_comments")
BRONZE_METADATA_TOPIC = os.getenv("BRONZE_METADATA_TOPIC", "bronze_metadata")

# Kafka Producer
producer = Producer({
    "bootstrap.servers": KAFKA_BROKER,
    "message.max.bytes": 10485760,
})


def fetch_reddit_data(company_name, main_company, subreddit_list=None, limit=2, time_filter="week"):
    """Fetch raw Reddit posts and comments - Bronze Layer"""
    results = {
        "company": company_name,
        "main_company": main_company,
        "timestamp": datetime.now(timezone.utc).isoformat(),
        "posts": [],
        "comments": [],
    }

    if subreddit_list is None:
        subreddit_list = [
            "StockMarket", "pennystocks", "ValueInvesting", "SecurityAnalysis",
            "Options", "Daytrading", "personalfinance", "financialindependence",
            "Bogleheads", "dividends", "business_ideas", "startups",
            "Economics", "stocks", "investing", "wallstreetbets",
            "technology", "business",
        ]

    for subreddit_name in subreddit_list:
        try:
            subreddit = reddit.subreddit(subreddit_name)
            
            for submission in subreddit.search(company_name, limit=limit, time_filter=time_filter):
                # Bronze: Store RAW data with metadata
                post_data = {
                    "main_company": main_company,
                    "company": company_name,
                    "post_id": submission.id,
                    "title": submission.title,
                    "score": submission.score,
                    "upvote_ratio": submission.upvote_ratio,
                    "num_comments": submission.num_comments,
                    "created_utc": datetime.fromtimestamp(submission.created_utc).isoformat(),
                    "selftext": submission.selftext,
                    "subreddit": subreddit_name,
                    "url": submission.url,
                    "author": str(submission.author) if submission.author else "[deleted]",
                    # Bronze metadata
                    "ingestion_timestamp": datetime.now(timezone.utc).isoformat(),
                    "source": "reddit_api",
                    "layer": "bronze",
                }

                producer.produce(BRONZE_POST_TOPIC, json.dumps(post_data).encode("utf-8"))
                results["posts"].append(post_data)

                # Fetch comments
                submission.comments.replace_more(limit=0)
                for comment in submission.comments[:5]:
                    comment_data = {
                        "main_company": main_company,
                        "company": company_name,
                        "post_id": submission.id,
                        "comment_id": comment.id,
                        "body": comment.body,
                        "score": comment.score,
                        "created_utc": datetime.fromtimestamp(comment.created_utc).isoformat(),
                        "author": str(comment.author) if comment.author else "[deleted]",
                        "parent_id": comment.parent_id,
                        # Bronze metadata
                        "ingestion_timestamp": datetime.now(timezone.utc).isoformat(),
                        "source": "reddit_api",
                        "layer": "bronze",
                    }

                    producer.produce(BRONZE_COMMENT_TOPIC, json.dumps(comment_data).encode("utf-8"))
                    results["comments"].append(comment_data)

        except Exception as e:
            print(f"Error in subreddit {subreddit_name}: {e}")
            continue

    producer.flush()
    return results


def fetch_with_competitors(company_name, subreddit_list=None, limit=2, 
                          time_filter="week", max_competitors=5, include_original=True):
    """Fetch data for company and competitors - Bronze Layer"""
    all_results = {
        "main_company": company_name,
        "timestamp": datetime.now(timezone.utc).isoformat(),
        "companies_analyzed": [],
        "total_posts": 0,
        "total_comments": 0,
        "company_data": [],
    }

    # Get competitors using Gemini
    competitors = get_competitors_from_gemini(
        company_name, max_competitors, MODEL=MODEL, API_KEY=GEMINI_API_KEY
    )

    companies_to_fetch = [company_name] if include_original else []
    companies_to_fetch.extend(competitors)
    all_results["companies_analyzed"] = companies_to_fetch

    # Fetch data for each company
    for idx, company in enumerate(companies_to_fetch, 1):
        print(f"[Bronze] Fetching [{idx}/{len(companies_to_fetch)}]: {company}")
        
        company_results = fetch_reddit_data(company, company_name, subreddit_list, limit, time_filter)
        all_results["company_data"].append(company_results)
        all_results["total_posts"] += len(company_results["posts"])
        all_results["total_comments"] += len(company_results["comments"])
        
        time.sleep(1)

    # Send metadata to bronze metadata topic
    metadata = {
        "main_company": company_name,
        "timestamp": all_results["timestamp"],
        "companies_analyzed": companies_to_fetch,
        "total_posts": all_results["total_posts"],
        "total_comments": all_results["total_comments"],
        "ingestion_timestamp": datetime.now(timezone.utc).isoformat(),
        "layer": "bronze",
    }

    producer.produce(BRONZE_METADATA_TOPIC, json.dumps(metadata).encode("utf-8"))
    producer.flush()

    return all_results