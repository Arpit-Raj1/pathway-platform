import os
import praw
import json
from flask import Flask, request, jsonify
from confluent_kafka import Producer, Consumer, KafkaError
import threading
from datetime import datetime, timezone
import time
from gemini_request import get_competitors_from_gemini
from dotenv import load_dotenv

load_dotenv()

# Flask App
app = Flask(__name__)

# Reddit API Configuration
reddit = praw.Reddit(
    client_id="stfQv-7DgTT_h6kveEkfFw",
    client_secret="8BuhNJ0duAcR4QeqfULxGdBXtfsFWw",
    user_agent="Calamity/0.1 by SplendidSurvivor",
)

# Gemini API Configuration
GEMINI_API_KEY = os.getenv("GEMINI_API_KEY", "GEMINI_API_KEY_PLACEHOLDER")
MODEL = os.getenv("GEMINI_MODEL", "gemini-2.5-flash")

# Kafka Settings
KAFKA_BROKER = os.getenv("KAFKA_BROKER", "localhost:9092")

# Pathway pipeline topics (IMPORTANT)
RAW_POST_TOPIC = os.getenv("RAW_POST_TOPIC", "raw_reddit_posts")
RAW_COMMENT_TOPIC = os.getenv("RAW_COMMENT_TOPIC", "raw_reddit_comments")
STARTING_METADATA_TOPIC = os.getenv("STARTING_METADATA_TOPIC", "starting_metadata")

# For small logs only (not used by Pathway)
APP_LOG_TOPIC = os.getenv("APP_LOG_TOPIC", "reddit_data")

# Kafka Producer
producer = Producer(
    {
        "bootstrap.servers": KAFKA_BROKER,
        "message.max.bytes": 10485760,
    }
)


def log_fetch_params(mode, data):
    """Save results to local file for debugging"""
    filename = "reddit_results.json"
    try:
        if os.path.exists(filename):
            with open(filename, "r") as f:
                try:
                    existing_data = json.load(f)
                    if not isinstance(existing_data, list):
                        existing_data = [existing_data]
                except json.JSONDecodeError:
                    existing_data = []
        else:
            existing_data = []

        data["fetch_mode"] = mode
        existing_data.append(data)

        with open(filename, "w") as f:
            json.dump(existing_data, f, indent=4)
    except Exception as e:
        print("Error logging:", e)



# FETCH REDDIT DATA (correct topics)
def fetch_reddit_data(company_name, main_company, subreddit_list=None, limit=2, time_filter="week"):
    results = {
        "company": company_name,
        "main_company": main_company,
        "timestamp": datetime.now(timezone.utc).isoformat(),
        "posts": [],
        "comments": [],
    }

    if subreddit_list is None:
        subreddit_list = [
            "StockMarket",
            "pennystocks",
            "ValueInvesting",
            "SecurityAnalysis",
            "Options",
            "Daytrading",
            "personalfinance",
            "financialindependence",
            "Bogleheads",
            "dividends",
            "business_ideas",
            "startups",
            "Economics",
            "stocks",
            "investing",
            "wallstreetbets",
            "technology",
            "business",
        ]

    for subreddit_name in subreddit_list:
        try:
            subreddit = reddit.subreddit(subreddit_name)

            for submission in subreddit.search(company_name, limit=limit, time_filter=time_filter):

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
                }

                # Send to Pathway raw post topic
                producer.produce(RAW_POST_TOPIC, json.dumps(post_data).encode("utf-8"))

                results["posts"].append(post_data)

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
                    }

                    # Send raw comment to correct topic
                    producer.produce(RAW_COMMENT_TOPIC, json.dumps(comment_data).encode("utf-8"))

                    results["comments"].append(comment_data)

        except Exception as e:
            print(f"Error in subreddit {subreddit_name}: {e}")
            continue

    producer.flush()
    return results



# FETCH WITH COMPETITORS (correct topics)

def fetch_with_competitors(
    company_name,
    subreddit_list=None,
    limit=2,
    time_filter="week",
    max_competitors=5,
    include_original=True,
):
    all_results = {
        "main_company": company_name,
        "timestamp": datetime.now(timezone.utc).isoformat(),
        "companies_analyzed": [],
        "total_posts": 0,
        "total_comments": 0,
        "company_data": [],
    }

    competitors = get_competitors_from_gemini(
        company_name, max_competitors, MODEL=MODEL, API_KEY=GEMINI_API_KEY
    )

    companies_to_fetch = [company_name] if include_original else []
    companies_to_fetch.extend(competitors)

    all_results["companies_analyzed"] = companies_to_fetch

    for idx, company in enumerate(companies_to_fetch, 1):
        print(f"Fetching [{idx}/{len(companies_to_fetch)}]: {company}")

        company_results = fetch_reddit_data(company, company_name, subreddit_list, limit, time_filter)

        all_results["company_data"].append(company_results)
        all_results["total_posts"] += len(company_results["posts"])
        all_results["total_comments"] += len(company_results["comments"])

        time.sleep(1)

    # Send starting metadata to correct topic
    starting_meta = {
        "main_company": company_name,
        "timestamp": all_results["timestamp"],
        "companies_analyzed": companies_to_fetch,
        "total_posts": all_results["total_posts"],
        "total_comments": all_results["total_comments"],
    }

    producer.produce(STARTING_METADATA_TOPIC, json.dumps(starting_meta).encode("utf-8"))
    producer.flush()

    return all_results



# OPTIONAL LOGGING TOPIC

def send_to_kafka(data):
    try:
        json_data = json.dumps(data).encode("utf-8")
        producer.produce(APP_LOG_TOPIC, value=json_data)
        producer.flush()
    except Exception as e:
        print("Kafka send error:", e)


# KAFKA CONSUMER FOR LOGS
def consume_from_kafka():
    consumer = Consumer(
        {
            "bootstrap.servers": KAFKA_BROKER,
            "group.id": "reddit-consumer",
            "auto.offset.reset": "earliest",
            "enable.auto.commit": True,
        }
    )
    consumer.subscribe([APP_LOG_TOPIC])

    print("Kafka Consumer listening...")

    while True:
        msg = consumer.poll(1)
        if msg is None:
            continue
        if msg.error():
            continue

        try:
            data = json.loads(msg.value().decode("utf-8"))
            print("Kafka Log:", data)
        except:
            pass


# FLASK ROUTES
@app.route("/fetch", methods=["POST"])
def fetch_company_data():
    data = request.get_json()
    if not data or "company" not in data:
        return jsonify({"error": "Company name required"}), 400

    company = data["company"]

    def bg():
        results = fetch_reddit_data(company, company)
        send_to_kafka(results)

    threading.Thread(target=bg).start()

    return jsonify({"status": "started"}), 202


@app.route("/fetch-with-competitors", methods=["POST"])
def fetch_with_competitors_endpoint():
    data = request.get_json()
    if not data or "company" not in data:
        return jsonify({"error": "Company name required"}), 400

    company = data["company"]

    def bg():
        results = fetch_with_competitors(company)
        send_to_kafka(results)

    threading.Thread(target=bg).start()

    return jsonify({"status": "started"}), 202


@app.route("/health", methods=["GET"])
def health():
    return jsonify({"status": "healthy"}), 200


# START SERVERS
if __name__ == "__main__":
    threading.Thread(target=consume_from_kafka, daemon=True).start()
    print("Starting Flask server on port 5000...")
    app.run(host="0.0.0.0", port=5000, debug=True, use_reloader=False)
