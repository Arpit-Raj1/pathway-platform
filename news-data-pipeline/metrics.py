"""
Prometheus Metrics for News Data Pipeline (GDELT)

Exposes metrics for monitoring the bronze, silver, and gold pipelines.
"""

import os
import threading
from prometheus_client import start_http_server, Counter, Gauge, Histogram, Summary

# -----------------------------------------
# METRICS PORT CONFIGURATION
# -----------------------------------------
# Each pipeline gets its own metrics port
FETCHER_METRICS_PORT = int(os.environ.get('FETCHER_PROMETHEUS_METRICS_PORT', 8010))
BRONZE_METRICS_PORT = int(os.environ.get('BRONZE_PROMETHEUS_METRICS_PORT', 8011))
SILVER_METRICS_PORT = int(os.environ.get('SILVER_PROMETHEUS_METRICS_PORT', 8012))
GOLD_METRICS_PORT = int(os.environ.get('GOLD_PROMETHEUS_METRICS_PORT', 8013))

# -----------------------------------------
# GDELT FETCHER METRICS
# -----------------------------------------
FETCHER_EVENTS_FETCHED_TOTAL = Counter(
    'gdelt_fetcher_events_fetched_total',
    'Total number of GDELT events fetched',
    ['country', 'event_type']
)

FETCHER_EVENTS_FILTERED_TOTAL = Counter(
    'gdelt_fetcher_events_filtered_total',
    'Total number of events filtered (excluded)',
    ['reason']
)

FETCHER_KAFKA_MESSAGES_SENT_TOTAL = Counter(
    'gdelt_fetcher_kafka_messages_sent_total',
    'Total number of messages sent to Kafka by fetcher',
    ['topic', 'status']
)

FETCHER_POLL_CYCLES_TOTAL = Counter(
    'gdelt_fetcher_poll_cycles_total',
    'Total number of GDELT poll cycles completed',
    ['status']
)

FETCHER_EVENTS_LAST_POLL = Gauge(
    'gdelt_fetcher_events_last_poll',
    'Number of events fetched in last poll cycle'
)

FETCHER_POLL_DURATION_SECONDS = Histogram(
    'gdelt_fetcher_poll_duration_seconds',
    'Time spent polling GDELT',
    buckets=[1, 5, 10, 30, 60, 120, 300]
)

FETCHER_CRITICAL_EVENTS_TOTAL = Counter(
    'gdelt_fetcher_critical_events_total',
    'Total number of critical events detected (war, violence)',
    ['event_root_code']
)

# -----------------------------------------
# BRONZE PIPELINE METRICS
# -----------------------------------------
BRONZE_EVENTS_PROCESSED_TOTAL = Counter(
    'gdelt_bronze_events_processed_total',
    'Total number of events processed by bronze pipeline',
    ['event_category']
)

BRONZE_KAFKA_MESSAGES_SENT_TOTAL = Counter(
    'gdelt_bronze_kafka_messages_sent_total',
    'Total number of messages sent to Kafka by bronze pipeline',
    ['topic', 'status']
)

BRONZE_EVENTS_LAST_BATCH = Gauge(
    'gdelt_bronze_events_last_batch',
    'Number of events in last processed batch'
)

BRONZE_PROCESSING_ERRORS_TOTAL = Counter(
    'gdelt_bronze_processing_errors_total',
    'Total number of processing errors in bronze pipeline',
    ['error_type']
)

BRONZE_EVENT_CATEGORIES = Gauge(
    'gdelt_bronze_event_categories',
    'Count of events by category',
    ['category']
)

# -----------------------------------------
# SILVER PIPELINE METRICS
# -----------------------------------------
SILVER_EVENTS_ENRICHED_TOTAL = Counter(
    'gdelt_silver_events_enriched_total',
    'Total number of events enriched by silver pipeline',
    ['has_article_content']
)

SILVER_SCRAPES_TOTAL = Counter(
    'gdelt_silver_scrapes_total',
    'Total number of article scrapes attempted',
    ['status', 'cache_hit']
)

SILVER_SCRAPE_DURATION_SECONDS = Histogram(
    'gdelt_silver_scrape_duration_seconds',
    'Time spent scraping individual articles',
    buckets=[0.5, 1, 2, 5, 10, 30, 60]
)

SILVER_BATCH_FLUSH_TOTAL = Counter(
    'gdelt_silver_batch_flush_total',
    'Total number of batch flushes to gold pipeline'
)

SILVER_EVENTS_LAST_BATCH = Gauge(
    'gdelt_silver_events_last_batch',
    'Number of events in last enriched batch'
)

SILVER_CACHE_SIZE = Gauge(
    'gdelt_silver_cache_size',
    'Number of articles in scrape cache'
)

SILVER_KAFKA_MESSAGES_SENT_TOTAL = Counter(
    'gdelt_silver_kafka_messages_sent_total',
    'Total number of messages sent to Kafka by silver pipeline',
    ['topic', 'status']
)

SILVER_SENTIMENT_DISTRIBUTION = Gauge(
    'gdelt_silver_sentiment_distribution',
    'Distribution of sentiment scores',
    ['sentiment_category']
)

# -----------------------------------------
# GOLD PIPELINE METRICS
# -----------------------------------------
GOLD_EVENTS_INDEXED_TOTAL = Counter(
    'gdelt_gold_events_indexed_total',
    'Total number of events indexed in vector store',
    ['has_company_mention']
)

GOLD_EMBEDDINGS_GENERATED_TOTAL = Counter(
    'gdelt_gold_embeddings_generated_total',
    'Total number of embeddings generated'
)

GOLD_EMBEDDING_DURATION_SECONDS = Histogram(
    'gdelt_gold_embedding_duration_seconds',
    'Time spent generating embeddings',
    buckets=[0.1, 0.5, 1, 2, 5, 10]
)

GOLD_VECTOR_STORE_DOCUMENTS = Gauge(
    'gdelt_gold_vector_store_documents',
    'Number of documents in vector store'
)

GOLD_QUERIES_TOTAL = Counter(
    'gdelt_gold_queries_total',
    'Total number of vector store queries',
    ['status']
)

GOLD_QUERY_DURATION_SECONDS = Histogram(
    'gdelt_gold_query_duration_seconds',
    'Time spent on vector store queries',
    buckets=[0.01, 0.05, 0.1, 0.5, 1, 2]
)

GOLD_COMPANY_MENTIONS = Gauge(
    'gdelt_gold_company_mentions',
    'Count of events mentioning specific companies',
    ['sector']
)

GOLD_EVENTS_LAST_BATCH = Gauge(
    'gdelt_gold_events_last_batch',
    'Number of events in last indexed batch'
)

# -----------------------------------------
# METRICS SERVER FUNCTIONS
# -----------------------------------------
_metrics_server_started = {}
_metrics_lock = threading.Lock()


def start_fetcher_metrics_server():
    """Start Prometheus metrics HTTP server for GDELT fetcher."""
    _start_metrics_server('fetcher', FETCHER_METRICS_PORT)


def start_bronze_metrics_server():
    """Start Prometheus metrics HTTP server for bronze pipeline."""
    _start_metrics_server('bronze', BRONZE_METRICS_PORT)


def start_silver_metrics_server():
    """Start Prometheus metrics HTTP server for silver pipeline."""
    _start_metrics_server('silver', SILVER_METRICS_PORT)


def start_gold_metrics_server():
    """Start Prometheus metrics HTTP server for gold pipeline."""
    _start_metrics_server('gold', GOLD_METRICS_PORT)


def _start_metrics_server(name: str, port: int):
    """Start metrics server if not already running."""
    with _metrics_lock:
        if name not in _metrics_server_started:
            try:
                start_http_server(port)
                _metrics_server_started[name] = True
                print(f"[METRICS] {name.upper()} pipeline metrics server started on port {port}")
            except Exception as e:
                print(f"[METRICS] Failed to start {name} metrics server on port {port}: {e}")
