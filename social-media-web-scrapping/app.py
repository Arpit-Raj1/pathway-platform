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
MODEL = "gemini-2.5-flash"

# Kafka Configuration
KAFKA_BROKER = "localhost:9092"
KAFKA_TOPIC = "reddit_data"

# Initialize Kafka Producer
producer = Producer(
    {
        "bootstrap.servers": KAFKA_BROKER,
        "message.max.bytes": 10485760,
    }
)


def log_fetch_params(mode, data):
    """
    Log fetched data to a JSON file
    Appends to existing data or creates new file
    """
    filename = "reddit_results.json"

    try:
        # Try to read existing data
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

        # Append new data
        data["fetch_mode"] = mode
        existing_data.append(data)

        # Write back to file
        with open(filename, "w") as f:
            json.dump(existing_data, f, indent=4)

        print(f"Logged data for {data.get('company')} to {filename}")

    except Exception as e:
        print(f"Error logging data: {str(e)}")


def fetch_reddit_data(company_name, subreddit_list=None, limit=2, time_filter="week"):
    """
    Fetch Reddit data for a specific company

    Args:
        company_name: Name of the company to search for
        subreddit_list: List of subreddits to search in (None for all)
        limit: Number of posts to fetch
        time_filter: Time filter (hour, day, week, month, year, all)
    """
    results = {
        "company": company_name,
        "timestamp": datetime.now(timezone.utc).isoformat(),
        "posts": [],
        "comments": [],
    }

    try:
        # Default subreddits if none specified
        if subreddit_list is None:
            subreddit_list = [
                "stocks",
                "investing",
                "wallstreetbets",
                "technology",
                "business",
            ]

        for subreddit_name in subreddit_list:
            try:
                subreddit = reddit.subreddit(subreddit_name)

                # Search for posts mentioning the company
                for submission in subreddit.search(
                    company_name, limit=limit, time_filter=time_filter
                ):
                    post_data = {
                        "id": submission.id,
                        "title": submission.title,
                        "author": str(submission.author),
                        "score": submission.score,
                        "upvote_ratio": submission.upvote_ratio,
                        "num_comments": submission.num_comments,
                        "created_utc": datetime.fromtimestamp(
                            submission.created_utc
                        ).isoformat(),
                        "url": submission.url,
                        "selftext": submission.selftext,
                        "subreddit": subreddit_name,
                        "permalink": f"https://reddit.com{submission.permalink}",
                    }
                    results["posts"].append(post_data)

                    # Fetch top comments
                    submission.comments.replace_more(limit=0)
                    for comment in submission.comments[:5]:  # Top 5 comments
                        comment_data = {
                            "post_id": submission.id,
                            "comment_id": comment.id,
                            "author": str(comment.author),
                            "body": comment.body,
                            "score": comment.score,
                            "created_utc": datetime.fromtimestamp(
                                comment.created_utc
                            ).isoformat(),
                            "subreddit": subreddit_name,
                        }
                        results["comments"].append(comment_data)

            except Exception as e:
                print(f"Error fetching from r/{subreddit_name}: {str(e)}")
                continue

        return results

    except Exception as e:
        print(f"Error fetching Reddit data: {str(e)}")
        return {"error": str(e), "company": company_name, "posts": [], "comments": []}


def fetch_with_competitors(
    company_name,
    subreddit_list=None,
    limit=2,
    time_filter="week",
    max_competitors=5,
    include_original=True,
):
    """
    Fetch Reddit data for a company and its competitors

    Args:
        company_name: Main company to search for
        subreddit_list: List of subreddits to search in
        limit: Number of posts per company
        time_filter: Time filter for posts
        max_competitors: Maximum number of competitors to include
        include_original: Whether to include the original company in results

    Returns:
        Dictionary containing aggregated results
    """
    all_results = {
        "main_company": company_name,
        "timestamp": datetime.now(timezone.utc).isoformat(),
        "companies_analyzed": [],
        "total_posts": 0,
        "total_comments": 0,
        "company_data": [],
    }

    # Get competitors from Gemini
    print(f"\n=== Getting competitors for {company_name} ===")
    competitors = get_competitors_from_gemini(
        company_name, max_competitors, MODEL=MODEL, API_KEY=GEMINI_API_KEY
    )

    # Build list of companies to fetch
    companies_to_fetch = []
    if include_original:
        companies_to_fetch.append(company_name)
    companies_to_fetch.extend(competitors)

    all_results["companies_analyzed"] = companies_to_fetch

    # Fetch data for each company
    for idx, company in enumerate(companies_to_fetch, 1):
        print(f"\n[{idx}/{len(companies_to_fetch)}] Fetching data for: {company}")

        company_results = fetch_reddit_data(company, subreddit_list, limit, time_filter)

        # Add to aggregated results
        all_results["company_data"].append(company_results)
        all_results["total_posts"] += len(company_results.get("posts", []))
        all_results["total_comments"] += len(company_results.get("comments", []))

        print(
            f"  ✓ Found {len(company_results.get('posts', []))} posts and {len(company_results.get('comments', []))} comments"
        )

        # Small delay to avoid rate limiting
        if idx < len(companies_to_fetch):
            time.sleep(2)

    print(
        f"\n=== Completed! Total: {all_results['total_posts']} posts, {all_results['total_comments']} comments ==="
    )

    return all_results


def send_to_kafka(data):
    """Send data to Kafka topic"""
    try:
        log_fetch_params("ASYNC", data)

        # Serialize data to JSON
        json_data = json.dumps(data).encode("utf-8")

        # Send message
        producer.produce(KAFKA_TOPIC, value=json_data)
        producer.flush()  # Ensure message is sent

        print(f"Data sent to Kafka topic: {KAFKA_TOPIC}")

    except Exception as e:
        print(f"Failed to send data to Kafka: {str(e)}")


def consume_from_kafka():
    """Kafka consumer to read data from topic"""
    consumer = Consumer(
        {
            "bootstrap.servers": KAFKA_BROKER,
            "group.id": "reddit-consumer-group",
            "auto.offset.reset": "earliest",
            "enable.auto.commit": True,
        }
    )

    consumer.subscribe([KAFKA_TOPIC])
    print(f"Kafka Consumer started, listening to topic: {KAFKA_TOPIC}")

    try:
        while True:
            msg = consumer.poll(1.0)  # Timeout of 1 second

            if msg is None:
                continue
            if msg.error():
                if msg.error().code() == KafkaError._PARTITION_EOF:
                    continue
                else:
                    print(f"Consumer error: {msg.error()}")
                    break

            # Deserialize message
            try:
                data = json.loads(msg.value().decode("utf-8"))
                print(f"\n--- Received from Kafka ---")
                print(f"Company: {data.get('company') or data.get('main_company')}")

                if "company_data" in data:
                    # Multi-company data
                    print(
                        f"Companies analyzed: {len(data.get('companies_analyzed', []))}"
                    )
                    print(f"Total Posts: {data.get('total_posts', 0)}")
                    print(f"Total Comments: {data.get('total_comments', 0)}")
                else:
                    # Single company data
                    print(f"Posts: {len(data.get('posts', []))}")
                    print(f"Comments: {len(data.get('comments', []))}")

                print(f"Timestamp: {data.get('timestamp')}")

            except json.JSONDecodeError as e:
                print(f"Failed to decode message: {e}")

    except KeyboardInterrupt:
        pass
    finally:
        consumer.close()


# Flask Routes
@app.route("/fetch", methods=["POST"])
def fetch_company_data():
    """
    Endpoint to fetch Reddit data for a company

    Request body:
    {
        "company": "Tesla",
        "subreddits": ["stocks", "investing"],  // optional
        "limit": 50,  // optional, default 100
        "time_filter": "week"  // optional, default "week"
    }
    """
    try:
        data = request.get_json()

        if not data or "company" not in data:
            return jsonify({"error": "Company name is required"}), 400

        company = data["company"]
        subreddits = data.get("subreddits", None)
        limit = data.get("limit", 2)
        time_filter = data.get("time_filter", "week")

        # Fetch data in background thread
        def fetch_and_send():
            results = fetch_reddit_data(company, subreddits, limit, time_filter)
            send_to_kafka(results)

        thread = threading.Thread(target=fetch_and_send)
        thread.start()

        return (
            jsonify(
                {
                    "status": "success",
                    "message": f"Fetching Reddit data for {company}",
                    "kafka_topic": KAFKA_TOPIC,
                }
            ),
            202,
        )

    except Exception as e:
        return jsonify({"error": str(e)}), 500


@app.route("/fetch-with-competitors", methods=["POST"])
def fetch_with_competitors_endpoint():
    """
    Endpoint to fetch Reddit data for a company AND its competitors

    Request body:
    {
        "company": "Tesla",
        "subreddits": ["stocks", "investing"],  // optional
        "limit": 50,  // optional, default 100
        "time_filter": "week",  // optional, default "week"
        "max_competitors": 5,  // optional, default 5
        "include_original": true  // optional, default true
    }
    """
    try:
        data = request.get_json()

        if not data or "company" not in data:
            return jsonify({"error": "Company name is required"}), 400

        company = data["company"]
        subreddits = data.get("subreddits", None)
        limit = data.get("limit", 100)
        time_filter = data.get("time_filter", "week")
        max_competitors = data.get("max_competitors", 5)
        include_original = data.get("include_original", True)

        # Fetch data in background thread
        def fetch_and_send():
            results = fetch_with_competitors(
                company,
                subreddits,
                limit,
                time_filter,
                max_competitors,
                include_original,
            )
            send_to_kafka(results)

        thread = threading.Thread(target=fetch_and_send)
        thread.start()

        return (
            jsonify(
                {
                    "status": "success",
                    "message": f"Fetching Reddit data for {company} and competitors",
                    "kafka_topic": KAFKA_TOPIC,
                }
            ),
            202,
        )

    except Exception as e:
        return jsonify({"error": str(e)}), 500


@app.route("/fetch-sync", methods=["POST"])
def fetch_company_data_sync():
    """
    Synchronous endpoint to fetch Reddit data
    Returns the data directly instead of sending to Kafka
    """
    try:
        data = request.get_json()

        if not data or "company" not in data:
            return jsonify({"error": "Company name is required"}), 400

        company = data["company"]
        subreddits = data.get("subreddits", None)
        limit = data.get("limit", 100)
        time_filter = data.get("time_filter", "week")

        results = fetch_reddit_data(company, subreddits, limit, time_filter)
        log_fetch_params("SYNC", results)

        return jsonify({"status": "success", "data": results}), 200

    except Exception as e:
        return jsonify({"error": str(e)}), 500


@app.route("/fetch-with-competitors-sync", methods=["POST"])
def fetch_with_competitors_sync_endpoint():
    """
    Synchronous endpoint to fetch Reddit data for company and competitors
    Returns all data directly
    """
    try:
        data = request.get_json()

        if not data or "company" not in data:
            return jsonify({"error": "Company name is required"}), 400

        company = data["company"]
        subreddits = data.get("subreddits", None)
        limit = data.get("limit", 100)
        time_filter = data.get("time_filter", "week")
        max_competitors = data.get("max_competitors", 5)
        include_original = data.get("include_original", True)

        results = fetch_with_competitors(
            company, subreddits, limit, time_filter, max_competitors, include_original
        )
        log_fetch_params("SYNC_WITH_COMPETITORS", results)

        return jsonify({"status": "success", "data": results}), 200

    except Exception as e:
        return jsonify({"error": str(e)}), 500


@app.route("/health", methods=["GET"])
def health_check():
    """Health check endpoint"""
    return (
        jsonify(
            {
                "status": "healthy",
                "kafka_broker": KAFKA_BROKER,
                "kafka_topic": KAFKA_TOPIC,
            }
        ),
        200,
    )


if __name__ == "__main__":
    # Start Kafka consumer in separate thread
    consumer_thread = threading.Thread(target=consume_from_kafka, daemon=True)
    consumer_thread.start()

    # Start Flask app
    print("Starting Flask server...")
    app.run(debug=True, host="0.0.0.0", port=5000, use_reloader=False)
