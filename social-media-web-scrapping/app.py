"""
Flask API - Entry point for data ingestion
Triggers bronze layer data collection
"""

import os
import threading
from flask import Flask, request, jsonify
from confluent_kafka import Consumer
from dotenv import load_dotenv
import json

# Import bronze layer functions
# from bronze_layer import fetch_reddit_data, fetch_with_competitors

load_dotenv()

app = Flask(__name__)

# Configuration
KAFKA_BROKER = os.getenv("KAFKA_BROKER", "localhost:9092")
GOLD_COMPANY_ANALYTICS_TOPIC = os.getenv(
    "GOLD_COMPANY_ANALYTICS_TOPIC", "gold_company_analytics"
)


def consume_gold_data():
    """Monitor gold layer output for logging"""
    consumer = Consumer(
        {
            "bootstrap.servers": KAFKA_BROKER,
            "group.id": "api-gold-monitor",
            "auto.offset.reset": "latest",
            "enable.auto.commit": True,
        }
    )
    consumer.subscribe([GOLD_COMPANY_ANALYTICS_TOPIC])

    print(f"[API] Monitoring gold layer: {GOLD_COMPANY_ANALYTICS_TOPIC}")

    while True:
        msg = consumer.poll(1)
        if msg is None:
            continue
        if msg.error():
            continue

        try:
            data = json.loads(msg.value().decode("utf-8"))
            print(f"[API] Gold data received for: {data.get('main_company')}")
        except Exception as e:
            print(f"[API] Error processing gold data: {e}")


# @app.route("/fetch", methods=["POST"])
# def fetch_company_data():
#     """
#     Fetch Reddit data for a single company
#     Triggers bronze layer ingestion
#     """
#     data = request.get_json()
#     if not data or "company" not in data:
#         return jsonify({"error": "Company name required"}), 400

#     company = data["company"]
#     subreddit_list = data.get("subreddit_list")
#     limit = data.get("limit", 2)
#     time_filter = data.get("time_filter", "week")

#     def background_fetch():
#         print(f"[API] Starting bronze ingestion for: {company}")
#         results = fetch_reddit_data(
#             company_name=company,
#             main_company=company,
#             subreddit_list=subreddit_list,
#             limit=limit,
#             time_filter=time_filter,
#         )
#         print(
#             f"[API] Bronze ingestion complete: {len(results['posts'])} posts, {len(results['comments'])} comments"
#         )

#     threading.Thread(target=background_fetch, daemon=True).start()

#     return (
#         jsonify(
#             {
#                 "status": "started",
#                 "message": f"Data ingestion started for {company}",
#                 "layer": "bronze",
#             }
#         ),
#         202,
#     )


# @app.route("/fetch-with-competitors", methods=["POST"])
# def fetch_with_competitors_endpoint():
#     """
#     Fetch Reddit data for a company and its competitors
#     Triggers bronze layer ingestion with competitor discovery
#     """
#     data = request.get_json()
#     if not data or "company" not in data:
#         return jsonify({"error": "Company name required"}), 400

#     company = data["company"]
#     subreddit_list = data.get("subreddit_list")
#     limit = data.get("limit", 2)
#     time_filter = data.get("time_filter", "week")
#     max_competitors = data.get("max_competitors", 5)
#     include_original = data.get("include_original", True)

#     def background_fetch():
#         print(f"[API] Starting bronze ingestion with competitors for: {company}")
#         results = fetch_with_competitors(
#             company_name=company,
#             subreddit_list=subreddit_list,
#             limit=limit,
#             time_filter=time_filter,
#             max_competitors=max_competitors,
#             include_original=include_original,
#         )
#         print(
#             f"[API] Bronze ingestion complete: {results['total_posts']} posts, {results['total_comments']} comments"
#         )
#         print(f"[API] Companies analyzed: {', '.join(results['companies_analyzed'])}")

#     threading.Thread(target=background_fetch, daemon=True).start()

#     return (
#         jsonify(
#             {
#                 "status": "started",
#                 "message": f"Data ingestion started for {company} and competitors",
#                 "layer": "bronze",
#             }
#         ),
#         202,
#     )


@app.route("/health", methods=["GET"])
def health():
    """Health check endpoint"""
    return (
        jsonify(
            {
                "status": "healthy",
                "service": "reddit-medallion-api",
                "layers": {
                    "bronze": "raw data ingestion",
                    "silver": "cleaned and validated data",
                    "gold": "business analytics",
                },
            }
        ),
        200,
    )


@app.route("/architecture", methods=["GET"])
def architecture():
    """Display medallion architecture information"""
    return (
        jsonify(
            {
                "architecture": "medallion",
                "layers": {
                    "bronze": {
                        "description": "Raw data ingestion from Reddit API",
                        "topics": [
                            "bronze_reddit_posts",
                            "bronze_reddit_comments",
                            "bronze_metadata",
                        ],
                        "characteristics": "Immutable, raw data with full fidelity",
                    },
                    "silver": {
                        "description": "Cleaned, validated, and standardized data",
                        "topics": ["silver_reddit_posts", "silver_reddit_comments"],
                        "characteristics": "Cleaned text, validated schemas, enriched metadata",
                    },
                    "gold": {
                        "description": "Business-ready aggregated analytics",
                        "topics": ["gold_company_analytics"],
                        "characteristics": "Aggregated metrics, business KPIs, ready for consumption",
                    },
                },
                "data_flow": "Reddit API -> Bronze Layer -> Silver Layer -> Gold Layer -> Analytics/LLM",
            }
        ),
        200,
    )


if __name__ == "__main__":
    # Start gold data monitor
    threading.Thread(target=consume_gold_data, daemon=True).start()

    print("=" * 60)
    print("REDDIT SENTIMENT ANALYSIS - MEDALLION ARCHITECTURE")
    print("=" * 60)
    print("[API] Starting Flask server on port 5000...")
    print("[API] Endpoints:")
    print("  POST /fetch - Fetch single company data")
    print("  POST /fetch-with-competitors - Fetch company + competitors")
    print("  GET  /health - Health check")
    print("  GET  /architecture - View architecture details")
    print("=" * 60)

    app.run(host="0.0.0.0", port=5000, debug=True, use_reloader=False)
