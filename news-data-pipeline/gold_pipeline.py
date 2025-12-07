"""
Gold Tier Pipeline - GDELT Event Vector Storage for RAG

Reads enriched GDELT events with article content from Kafka, generates embeddings
using Pathway's VectorStoreServer, and serves HTTP endpoints for retrieval.
Includes metadata: tags, datetime, event details, article content, and company tags.

This pipeline uses Pathway's native vector store instead of Qdrant.
"""

import os
import base64
import pathway as pw
import logging
import yaml
import json
from datetime import datetime, timedelta
import threading
from typing import Optional, List, Dict
from google.cloud import storage
from google.oauth2 import service_account
from schemas.gdelt_event_schema import EnrichedEventSchema
from pathway.xpacks.llm.vector_store import VectorStoreServer
from pathway.xpacks.llm import embedders
from company_tagger import CompanyTagger, create_qdrant_filter_payload
from content_extractor import extract_key_content, batch_extract_content
from historical_data_loader import HistoricalDataLoader, convert_to_pathway_document

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s - %(name)s - %(levelname)s - %(message)s"
)
logger = logging.getLogger(__name__)

# 

# Health check Flask app
# app = Flask(__name__)
# HEALTH_PORT = int(os.environ.get('HEALTH_PORT', 8000))

# @app.route('/health', methods=['GET'])
# def health_check():
#     """Simple health check endpoint"""
#     return jsonify({
#         "status": "healthy",
#         "service": "gold-pipeline",
#         "timestamp": datetime.utcnow().isoformat(),
#         "qdrant_collection": COLLECTION_NAME,
#         "kafka_topic": ENRICHED_TOPIC
#     }), 200

# @app.route('/', methods=['GET'])
# def root():
#     """Root endpoint"""
#     return jsonify({
#         "service": "gold-pipeline",
#         "status": "running",
#         "endpoints": ["/", "/health"]
#     }), 200

# def run_health_server():
#     """Run Flask health check server in background thread"""
#     app.run(host='0.0.0.0', port=HEALTH_PORT, threaded=True, use_reloader=False)
# 

# Load configuration
with open('config.yaml', 'r') as file:
    config = yaml.safe_load(file)

# Kafka settings
rdkafka_settings = {
    "bootstrap.servers": os.environ.get('KAFKA_BROKER', config['kafka']['broker']),
    "security.protocol": "plaintext",
    "group.id": os.environ.get('KAFKA_GROUP_ID', config['kafka']['group_id'] + '-gold'),
    "session.timeout.ms": str(config['pipeline']['session_timeout_ms']),
    "auto.offset.reset": "earliest",
}

ENRICHED_TOPIC = os.environ.get('ENRICHED_GDELT_TOPIC', config['kafka']['enriched_topic'])
GOLD_OUTPUT_TOPIC = os.environ.get('GOLD_OUTPUT_TOPIC', config['kafka']['gold_topic'])

# Pathway Vector Store settings
VECTOR_STORE_HOST = os.environ.get('VECTOR_STORE_HOST', config.get('pathway', {}).get('host', '0.0.0.0'))
VECTOR_STORE_PORT = int(os.environ.get('VECTOR_STORE_PORT', config.get('pathway', {}).get('port', 8765)))
EMBEDDING_MODEL = os.environ.get('EMBEDDING_MODEL', config.get('pathway', {}).get('embedding_model', 'sentence-transformers/all-MiniLM-L6-v2'))
# Use separate directory for vector store persistence (NOT the scrape cache!) 
VECTOR_STORE_CACHE_DIR = os.environ.get('VECTOR_STORE_CACHE_DIR', config.get('pathway', {}).get('vector_store_cache_dir', './vector_cache'))

# GCS persistence settings for long-term storage (3 months retention)
GCS_ENABLED = str(os.environ.get('GCS_ENABLED', config.get('gcs', {}).get('enabled', 'false'))).lower() == 'true'
GCS_BUCKET_NAME = os.environ.get('GCS_BUCKET_NAME', config.get('gcs', {}).get('bucket_name', ''))
GCS_VECTOR_PREFIX = os.environ.get('GCS_VECTOR_PREFIX', config.get('gcs', {}).get('vector_prefix', 'pathway-vectors/'))
GCS_SNAPSHOT_PREFIX = os.environ.get('GCS_SNAPSHOT_PREFIX', config.get('gcs', {}).get('snapshot_prefix', 'snapshots/'))
GCS_CREDENTIALS = os.environ.get('GCS_CREDENTIALS', '')  # Base64-encoded service account JSON
GCS_SNAPSHOT_INTERVAL_MS = int(os.environ.get('GCS_SNAPSHOT_INTERVAL_MS', config.get('gcs', {}).get('snapshot_interval_ms', '3600000')))  # 1 hour default
GCS_RETENTION_DAYS = int(os.environ.get('GCS_RETENTION_DAYS', config.get('gcs', {}).get('retention_days', '90')))  # 3 months default

# Environment setting: 'dev' for local file storage, 'prod' for GCS
ENVIRONMENT = os.environ.get('ENVIRONMENT', config.get('environment', 'dev')).lower()
LOCAL_SNAPSHOT_DIR = os.environ.get('LOCAL_SNAPSHOT_DIR', config.get('local_persistence', {}).get('snapshot_dir', './snapshots'))
LOCAL_VECTOR_DIR = os.environ.get('LOCAL_VECTOR_DIR', config.get('local_persistence', {}).get('vector_dir', './vectors'))

# Auto-enable GCS in prod mode if bucket is configured
if ENVIRONMENT == 'prod' and GCS_BUCKET_NAME and not GCS_ENABLED:
    GCS_ENABLED = True
    logger.info("Auto-enabled GCS persistence for production environment")

# Micro-batch settings - should match silver pipeline
BATCH_FLUSH_INTERVAL_MS = int(os.environ.get('BATCH_FLUSH_INTERVAL_MS', '5000'))  # 5 seconds default

# Company tagger settings
COMPANIES_FILE = os.environ.get('COMPANIES_FILE', 'companies_data.json')
COMPANY_TAGGER_MODEL = os.environ.get('COMPANY_TAGGER_MODEL', EMBEDDING_MODEL)
COMPANY_TAGGER_THRESHOLD = float(os.environ.get('COMPANY_TAGGER_THRESHOLD', '0.45'))
COMPANY_TAGGER_TOP_K = int(os.environ.get('COMPANY_TAGGER_TOP_K', '5'))

# Content extraction settings (transformer-based key content extraction)
CONTENT_EXTRACTOR_MODEL = os.environ.get('CONTENT_EXTRACTOR_MODEL', 'deepset/tinyroberta-squad2')
CONTENT_EXTRACTOR_MAX_LENGTH = int(os.environ.get('CONTENT_EXTRACTOR_MAX_LENGTH', '1500'))
# Reduced batch size to 3 for better HTTP responsiveness during processing
# Smaller batches mean shorter blocking periods (2-4s instead of 10-13s), allowing HTTP server to respond faster
# This significantly reduces GIL contention and allows concurrent HTTP request handling
CONTENT_EXTRACTOR_BATCH_SIZE = int(os.environ.get('CONTENT_EXTRACTOR_BATCH_SIZE', '8'))  # Process N extractions at once
# Use semantic similarity extraction (faster) vs QA extraction (more accurate)
USE_SEMANTIC_EXTRACTION = os.environ.get('USE_SEMANTIC_EXTRACTION', 'false').lower() == 'true'

# Historical data loading settings
HISTORICAL_DATA_ENABLED = str(os.environ.get('HISTORICAL_DATA_ENABLED', config.get('historical_data', {}).get('enabled', 'true'))).lower() == 'true'
HISTORICAL_DATA_GDRIVE_URL = os.environ.get('HISTORICAL_DATA_GDRIVE_URL', config.get('historical_data', {}).get('gdrive_url', ''))
HISTORICAL_DATA_DOWNLOAD_DIR = os.environ.get('HISTORICAL_DATA_DOWNLOAD_DIR', config.get('historical_data', {}).get('download_dir', './historical_data'))
HISTORICAL_DATA_FORCE_REDOWNLOAD = os.environ.get('HISTORICAL_DATA_FORCE_REDOWNLOAD', 'false').lower() == 'true'
HISTORICAL_DATA_MONTHS = os.environ.get('HISTORICAL_DATA_MONTHS', '').split(',') if os.environ.get('HISTORICAL_DATA_MONTHS') else config.get('historical_data', {}).get('months', [])
HISTORICAL_DATA_MAX_FILES = int(os.environ.get('HISTORICAL_DATA_MAX_FILES', config.get('historical_data', {}).get('max_files', 0)))
# Number of days of historical data to load (0 = load all data, 5 = last 5 days, etc.)
HISTORICAL_DATA_DAYS = int(os.environ.get('HISTORICAL_DATA_DAYS', config.get('historical_data', {}).get('days', 0)))
# Filter to only load documents with company mentions (reduces dataset size significantly)
# HISTORICAL_DATA_COMPANY_ONLY = str(os.environ.get('HISTORICAL_DATA_COMPANY_ONLY', config.get('historical_data', {}).get('company_only', 'true'))).lower() == 'true'
HISTORICAL_DATA_COMPANY_ONLY=False

logger.info("=" * 60)
logger.info("GOLD PIPELINE (PATHWAY VECTOR STORE) STARTING")
logger.info("=" * 60)
logger.info(f"  Kafka: {rdkafka_settings['bootstrap.servers']}")
logger.info(f"  Input topic: {ENRICHED_TOPIC}")
logger.info(f"  Gold output topic: {GOLD_OUTPUT_TOPIC}")
logger.info(f"  Vector Store: {VECTOR_STORE_HOST}:{VECTOR_STORE_PORT}")
logger.info(f"  Embedding model: {EMBEDDING_MODEL}")
logger.info(f"  Vector store cache: {VECTOR_STORE_CACHE_DIR}")
logger.info(f"  Companies file: {COMPANIES_FILE}")
logger.info(f"  Company tagger model: {COMPANY_TAGGER_MODEL}")
logger.info(f"  Content extractor model: {CONTENT_EXTRACTOR_MODEL}")
logger.info(f"  Content extractor batch size: {CONTENT_EXTRACTOR_BATCH_SIZE}")
logger.info(f"  Use semantic extraction: {USE_SEMANTIC_EXTRACTION}")
logger.info(f"  Batch interval: {BATCH_FLUSH_INTERVAL_MS}ms")
logger.info(f"  Max batch processing: {CONTENT_EXTRACTOR_BATCH_SIZE} items")
logger.info(f"  Environment: {ENVIRONMENT.upper()}")
logger.info(f"  GCS persistence enabled: {GCS_ENABLED}")
if ENVIRONMENT == 'dev':
    logger.info(f"  Local snapshot dir: {LOCAL_SNAPSHOT_DIR}")
    logger.info(f"  Local vector dir: {LOCAL_VECTOR_DIR}")
if GCS_ENABLED:
    logger.info(f"  GCS bucket: {GCS_BUCKET_NAME}")
    logger.info(f"  GCS vector prefix: {GCS_VECTOR_PREFIX}")
    logger.info(f"  GCS snapshot prefix: {GCS_SNAPSHOT_PREFIX}")
    logger.info(f"  GCS snapshot interval: {GCS_SNAPSHOT_INTERVAL_MS}ms")
    logger.info(f"  GCS retention: {GCS_RETENTION_DAYS} days")
logger.info(f"  Historical data enabled: {HISTORICAL_DATA_ENABLED}")
if HISTORICAL_DATA_ENABLED and HISTORICAL_DATA_GDRIVE_URL:
    logger.info(f"  Historical data URL: {HISTORICAL_DATA_GDRIVE_URL[:50]}...")
    logger.info(f"  Historical data dir: {HISTORICAL_DATA_DOWNLOAD_DIR}")
    if HISTORICAL_DATA_MONTHS:
        logger.info(f"  Historical data months: {HISTORICAL_DATA_MONTHS}")
    if HISTORICAL_DATA_DAYS > 0:
        logger.info(f"  Historical data days: {HISTORICAL_DATA_DAYS}")
    if HISTORICAL_DATA_COMPANY_ONLY:
        logger.info(f"  Historical data filter: COMPANY MENTIONS ONLY")
logger.info("=" * 60)


# ============================================
# GCS PERSISTENCE HELPER CLASS
# ============================================

class GCSPersistenceManager:
    """
    Manages GCS-based persistence for the Pathway vector store.
    Handles JSON snapshot exports and state recovery from GCS.
    """
    
    def __init__(
        self,
        bucket_name: str,
        vector_prefix: str = "pathway-vectors/",
        snapshot_prefix: str = "snapshots/",
        credentials_base64: str = "",
        retention_days: int = 90,
    ):
        self.bucket_name = bucket_name
        self.vector_prefix = vector_prefix
        self.snapshot_prefix = snapshot_prefix
        self.retention_days = retention_days
        self._client: Optional[storage.Client] = None
        self._bucket: Optional[storage.Bucket] = None
        self._credentials_base64 = credentials_base64
        
    def _get_client(self) -> storage.Client:
        """Initialize GCS client with credentials."""
        if self._client is None:
            if self._credentials_base64:
                # Decode base64 credentials
                credentials_json = base64.b64decode(self._credentials_base64).decode('utf-8')
                credentials_dict = json.loads(credentials_json)
                credentials = service_account.Credentials.from_service_account_info(credentials_dict)
                self._client = storage.Client(credentials=credentials)
                logger.info("GCS client initialized with service account credentials")
            else:
                # Use default credentials (ADC - Application Default Credentials)
                self._client = storage.Client()
                logger.info("GCS client initialized with default credentials")
        return self._client
    
    def _get_bucket(self) -> storage.Bucket:
        """Get GCS bucket reference."""
        if self._bucket is None:
            client = self._get_client()
            self._bucket = client.bucket(self.bucket_name)
        return self._bucket
    
    def save_snapshot(self, documents: List[Dict], snapshot_name: Optional[str] = None) -> str:
        """
        Save a JSON snapshot of documents to GCS.
        
        Args:
            documents: List of document dictionaries to save
            snapshot_name: Optional custom snapshot name, defaults to timestamp-based name
            
        Returns:
            GCS blob path of the saved snapshot
        """
        if not snapshot_name:
            timestamp = datetime.utcnow().strftime("%Y%m%d_%H%M%S")
            snapshot_name = f"snapshot_{timestamp}.jsonl"
        
        blob_path = f"{self.snapshot_prefix}{snapshot_name}"
        bucket = self._get_bucket()
        blob = bucket.blob(blob_path)
        
        # Write as JSON Lines format
        jsonl_content = "\n".join(json.dumps(doc) for doc in documents)
        
        blob.upload_from_string(
            jsonl_content,
            content_type="application/jsonl",
        )
        
        logger.info(f"Saved snapshot to GCS: gs://{self.bucket_name}/{blob_path} ({len(documents)} documents)")
        return blob_path
    
    def load_latest_snapshot(self) -> List[Dict]:
        """
        Load the most recent snapshot from GCS.
        
        Returns:
            List of document dictionaries from the latest snapshot
        """
        bucket = self._get_bucket()
        blobs = list(bucket.list_blobs(prefix=self.snapshot_prefix))
        
        if not blobs:
            logger.info("No snapshots found in GCS")
            return []
        
        # Sort by name (timestamp-based) and get latest
        snapshot_blobs = [b for b in blobs if b.name.endswith('.jsonl')]
        if not snapshot_blobs:
            logger.info("No JSONL snapshots found in GCS")
            return []
        
        latest_blob = sorted(snapshot_blobs, key=lambda b: b.name, reverse=True)[0]
        logger.info(f"Loading latest snapshot: gs://{self.bucket_name}/{latest_blob.name}")
        
        content = latest_blob.download_as_text()
        documents = []
        for line in content.strip().split("\n"):
            if line:
                documents.append(json.loads(line))
        
        logger.info(f"Loaded {len(documents)} documents from snapshot")
        return documents
    
    def list_snapshots(self, limit: int = 10) -> List[Dict]:
        """
        List available snapshots in GCS.
        
        Args:
            limit: Maximum number of snapshots to return
            
        Returns:
            List of snapshot metadata dicts with name, size, created time
        """
        bucket = self._get_bucket()
        blobs = list(bucket.list_blobs(prefix=self.snapshot_prefix))
        
        snapshot_blobs = [b for b in blobs if b.name.endswith('.jsonl')]
        snapshot_blobs = sorted(snapshot_blobs, key=lambda b: b.name, reverse=True)[:limit]
        
        return [
            {
                "name": b.name,
                "size_bytes": b.size,
                "created": b.time_created.isoformat() if b.time_created else None,
            }
            for b in snapshot_blobs
        ]
    
    def cleanup_old_snapshots(self) -> int:
        """
        Delete snapshots older than retention_days.
        
        Returns:
            Number of deleted snapshots
        """
        bucket = self._get_bucket()
        blobs = list(bucket.list_blobs(prefix=self.snapshot_prefix))
        
        cutoff_date = datetime.utcnow() - timedelta(days=self.retention_days)
        deleted_count = 0
        
        for blob in blobs:
            if blob.time_created and blob.time_created.replace(tzinfo=None) < cutoff_date:
                logger.info(f"Deleting old snapshot: {blob.name} (created: {blob.time_created})")
                blob.delete()
                deleted_count += 1
        
        if deleted_count > 0:
            logger.info(f"Cleaned up {deleted_count} old snapshots (older than {self.retention_days} days)")
        
        return deleted_count
    
    def save_document(self, event_id: str, document: Dict) -> str:
        """
        Save a single document to GCS (for incremental persistence).
        
        Args:
            event_id: Unique event identifier
            document: Document dictionary to save
            
        Returns:
            GCS blob path
        """
        date_prefix = datetime.utcnow().strftime("%Y/%m/%d")
        blob_path = f"{self.vector_prefix}{date_prefix}/{event_id}.json"
        
        bucket = self._get_bucket()
        blob = bucket.blob(blob_path)
        
        blob.upload_from_string(
            json.dumps(document),
            content_type="application/json",
        )
        
        return blob_path
    
    def load_documents_for_date_range(
        self,
        start_date: datetime,
        end_date: Optional[datetime] = None,
    ) -> List[Dict]:
        """
        Load all documents within a date range from GCS.
        
        Args:
            start_date: Start of date range
            end_date: End of date range (defaults to now)
            
        Returns:
            List of document dictionaries
        """
        if end_date is None:
            end_date = datetime.utcnow()
        
        bucket = self._get_bucket()
        documents = []
        
        current_date = start_date
        while current_date <= end_date:
            date_prefix = current_date.strftime("%Y/%m/%d")
            prefix = f"{self.vector_prefix}{date_prefix}/"
            
            blobs = list(bucket.list_blobs(prefix=prefix))
            for blob in blobs:
                if blob.name.endswith('.json'):
                    content = blob.download_as_text()
                    documents.append(json.loads(content))
            
            current_date += timedelta(days=1)
        
        logger.info(f"Loaded {len(documents)} documents from date range {start_date.date()} to {end_date.date()}")
        return documents


# ============================================
# LOCAL FILE PERSISTENCE HELPER CLASS (DEV MODE)
# ============================================

class LocalPersistenceManager:
    """
    Manages local file-based persistence for development environments.
    Stores JSON snapshots and individual documents on local filesystem.
    """
    
    def __init__(
        self,
        snapshot_dir: str = "./snapshots",
        vector_dir: str = "./vectors",
        retention_days: int = 90,
    ):
        self.snapshot_dir = snapshot_dir
        self.vector_dir = vector_dir
        self.retention_days = retention_days
        
        # Create directories if they don't exist
        os.makedirs(self.snapshot_dir, exist_ok=True)
        os.makedirs(self.vector_dir, exist_ok=True)
        logger.info(f"Local persistence initialized: snapshots={snapshot_dir}, vectors={vector_dir}")
    
    def save_snapshot(self, documents: List[Dict], snapshot_name: Optional[str] = None) -> str:
        """
        Save a JSON snapshot of documents to local filesystem.
        
        Args:
            documents: List of document dictionaries to save
            snapshot_name: Optional custom snapshot name, defaults to timestamp-based name
            
        Returns:
            File path of the saved snapshot
        """
        if not snapshot_name:
            timestamp = datetime.utcnow().strftime("%Y%m%d_%H%M%S")
            snapshot_name = f"snapshot_{timestamp}.jsonl"
        
        file_path = os.path.join(self.snapshot_dir, snapshot_name)
        
        # Write as JSON Lines format
        with open(file_path, 'w') as f:
            for doc in documents:
                f.write(json.dumps(doc) + "\n")
        
        logger.info(f"Saved snapshot to local: {file_path} ({len(documents)} documents)")
        return file_path
    
    def load_latest_snapshot(self) -> List[Dict]:
        """
        Load the most recent snapshot from local filesystem.
        
        Returns:
            List of document dictionaries from the latest snapshot
        """
        snapshot_files = [
            f for f in os.listdir(self.snapshot_dir)
            if f.endswith('.jsonl') and f.startswith('snapshot_')
        ]
        
        if not snapshot_files:
            logger.info("No local snapshots found")
            return []
        
        # Sort by name (timestamp-based) and get latest
        latest_file = sorted(snapshot_files, reverse=True)[0]
        file_path = os.path.join(self.snapshot_dir, latest_file)
        
        logger.info(f"Loading latest snapshot: {file_path}")
        
        documents = []
        with open(file_path, 'r') as f:
            for line in f:
                if line.strip():
                    documents.append(json.loads(line))
        
        logger.info(f"Loaded {len(documents)} documents from snapshot")
        return documents
    
    def list_snapshots(self, limit: int = 10) -> List[Dict]:
        """
        List available snapshots on local filesystem.
        
        Args:
            limit: Maximum number of snapshots to return
            
        Returns:
            List of snapshot metadata dicts with name, size, created time
        """
        snapshot_files = [
            f for f in os.listdir(self.snapshot_dir)
            if f.endswith('.jsonl') and f.startswith('snapshot_')
        ]
        
        snapshot_files = sorted(snapshot_files, reverse=True)[:limit]
        
        result = []
        for fname in snapshot_files:
            file_path = os.path.join(self.snapshot_dir, fname)
            stat = os.stat(file_path)
            result.append({
                "name": fname,
                "size_bytes": stat.st_size,
                "created": datetime.fromtimestamp(stat.st_mtime).isoformat(),
            })
        
        return result
    
    def cleanup_old_snapshots(self) -> int:
        """
        Delete snapshots older than retention_days.
        
        Returns:
            Number of deleted snapshots
        """
        cutoff_date = datetime.utcnow() - timedelta(days=self.retention_days)
        deleted_count = 0
        
        for fname in os.listdir(self.snapshot_dir):
            if not fname.endswith('.jsonl'):
                continue
            
            file_path = os.path.join(self.snapshot_dir, fname)
            file_time = datetime.fromtimestamp(os.stat(file_path).st_mtime)
            
            if file_time < cutoff_date:
                logger.info(f"Deleting old snapshot: {fname} (created: {file_time})")
                os.remove(file_path)
                deleted_count += 1
        
        if deleted_count > 0:
            logger.info(f"Cleaned up {deleted_count} old snapshots (older than {self.retention_days} days)")
        
        return deleted_count
    
    def save_document(self, event_id: str, document: Dict) -> str:
        """
        Save a single document to local filesystem (for incremental persistence).
        
        Args:
            event_id: Unique event identifier
            document: Document dictionary to save
            
        Returns:
            File path
        """
        date_prefix = datetime.utcnow().strftime("%Y/%m/%d")
        dir_path = os.path.join(self.vector_dir, date_prefix)
        os.makedirs(dir_path, exist_ok=True)
        
        file_path = os.path.join(dir_path, f"{event_id}.json")
        
        with open(file_path, 'w') as f:
            json.dump(document, f)
        
        return file_path
    
    def load_documents_for_date_range(
        self,
        start_date: datetime,
        end_date: Optional[datetime] = None,
    ) -> List[Dict]:
        """
        Load all documents within a date range from local filesystem.
        
        Args:
            start_date: Start of date range
            end_date: End of date range (defaults to now)
            
        Returns:
            List of document dictionaries
        """
        if end_date is None:
            end_date = datetime.utcnow()
        
        documents = []
        
        current_date = start_date
        while current_date <= end_date:
            date_prefix = current_date.strftime("%Y/%m/%d")
            dir_path = os.path.join(self.vector_dir, date_prefix)
            
            if os.path.isdir(dir_path):
                for fname in os.listdir(dir_path):
                    if fname.endswith('.json'):
                        file_path = os.path.join(dir_path, fname)
                        with open(file_path, 'r') as f:
                            documents.append(json.load(f))
            
            current_date += timedelta(days=1)
        
        logger.info(f"Loaded {len(documents)} documents from date range {start_date.date()} to {end_date.date()}")
        return documents


# ============================================
# PERSISTENCE MANAGER INITIALIZATION
# ============================================

# Initialize persistence manager based on environment
gcs_manager: Optional[GCSPersistenceManager] = None
local_manager: Optional[LocalPersistenceManager] = None
persistence_manager = None  # Unified reference to active manager

if ENVIRONMENT == 'prod' and GCS_ENABLED and GCS_BUCKET_NAME:
    gcs_manager = GCSPersistenceManager(
        bucket_name=GCS_BUCKET_NAME,
        vector_prefix=GCS_VECTOR_PREFIX,
        snapshot_prefix=GCS_SNAPSHOT_PREFIX,
        credentials_base64=GCS_CREDENTIALS,
        retention_days=GCS_RETENTION_DAYS,
    )
    persistence_manager = gcs_manager
    logger.info(f"PROD MODE: GCS persistence manager initialized for bucket: {GCS_BUCKET_NAME}")
    
    # Attempt to load latest snapshot on startup for recovery info
    try:
        snapshots = gcs_manager.list_snapshots(limit=5)
        if snapshots:
            logger.info(f"Found {len(snapshots)} existing snapshots in GCS:")
            for s in snapshots[:3]:
                logger.info(f"  - {s['name']} ({s['size_bytes']} bytes)")
    except Exception as e:
        logger.warning(f"Could not list GCS snapshots on startup: {e}")

elif ENVIRONMENT == 'dev':
    local_manager = LocalPersistenceManager(
        snapshot_dir=LOCAL_SNAPSHOT_DIR,
        vector_dir=LOCAL_VECTOR_DIR,
        retention_days=GCS_RETENTION_DAYS,
    )
    persistence_manager = local_manager
    logger.info(f"DEV MODE: Local persistence manager initialized")
    logger.info(f"  Snapshots: {LOCAL_SNAPSHOT_DIR}")
    logger.info(f"  Vectors: {LOCAL_VECTOR_DIR}")
    
    # List existing local snapshots
    try:
        snapshots = local_manager.list_snapshots(limit=5)
        if snapshots:
            logger.info(f"Found {len(snapshots)} existing local snapshots:")
            for s in snapshots[:3]:
                logger.info(f"  - {s['name']} ({s['size_bytes']} bytes)")
    except Exception as e:
        logger.warning(f"Could not list local snapshots on startup: {e}")
else:
    logger.warning(f"No persistence manager configured (ENVIRONMENT={ENVIRONMENT}, GCS_ENABLED={GCS_ENABLED})")


# ============================================
# SNAPSHOT BACKGROUND THREAD
# ============================================

_snapshot_documents: List[Dict] = []
_snapshot_lock = threading.Lock()


def _snapshot_worker():
    """Background thread that periodically saves snapshots (GCS or local)."""
    global _snapshot_documents
    
    if not persistence_manager:
        logger.warning("Snapshot worker not started - no persistence manager configured")
        return
    
    interval_seconds = GCS_SNAPSHOT_INTERVAL_MS / 1000.0
    storage_type = "GCS" if ENVIRONMENT == 'prod' else "local"
    logger.info(f"Snapshot worker started ({storage_type}, interval: {interval_seconds}s)")
    
    while True:
        try:
            threading.Event().wait(interval_seconds)
            
            with _snapshot_lock:
                if _snapshot_documents:
                    docs_to_save = _snapshot_documents.copy()
                    _snapshot_documents.clear()
                else:
                    docs_to_save = []
            
            if docs_to_save:
                persistence_manager.save_snapshot(docs_to_save)
                # Also cleanup old snapshots periodically
                persistence_manager.cleanup_old_snapshots()
            else:
                logger.debug("No new documents to snapshot")
                
        except Exception as e:
            logger.error(f"Snapshot worker error: {e}")


def queue_document_for_snapshot(document: Dict):
    """Add a document to the snapshot queue."""
    global _snapshot_documents
    with _snapshot_lock:
        _snapshot_documents.append(document)


# Start snapshot worker thread if persistence is enabled
if persistence_manager:
    snapshot_thread = threading.Thread(target=_snapshot_worker, daemon=True)
    snapshot_thread.start()
    logger.info("GCS snapshot background worker started")


# Pathway batch UDF for content extraction - processes all items in a micro-batch together
@pw.udf(max_batch_size=CONTENT_EXTRACTOR_BATCH_SIZE)
def batch_extract_key_content(titles: list[str], contents: list[str]) -> list[str]:
    """
    Pathway batch UDF: Receives lists of titles and contents,
    extracts key content using transformer-based QA model in batches.
    Uses the title as guidance to extract relevant content from noisy data.
    
    This calls the optimized batch_extract_content() function which processes
    all QA model queries in a single batch for maximum efficiency.
    """
    batch_size = len(titles)
    logger.info(f"Batch extracting key content from {batch_size} articles using optimized batching")
    
    try:
        # Use the optimized batch extraction from content_extractor
        results = batch_extract_content(titles, contents)
        logger.info(f"Batch content extraction completed: {len(results)} articles processed")
        return results
    except Exception as e:
        logger.error(f"Batch content extraction failed: {e}, falling back to individual processing")
        # Fallback to individual processing
        results = []
        for title, content in zip(titles, contents):
            try:
                extracted = extract_key_content(title or "", content or "")
                results.append(extracted)
            except Exception as e2:
                logger.error(f"Content extraction failed for article: {e2}")
                results.append((content or "")[:1000])
        return results

# Initialize company tagger
logger.info(f"Loading company tagger from: {COMPANIES_FILE}")
company_tagger = CompanyTagger(
    companies_file=COMPANIES_FILE,
    embedding_model=COMPANY_TAGGER_MODEL,
)
logger.info(f"Company tagger loaded successfully")

# Initialize Pathway embedder
logger.info(f"Initializing Pathway embedder with model: {EMBEDDING_MODEL}")
embedder = embedders.SentenceTransformerEmbedder(
    model=EMBEDDING_MODEL,
    call_kwargs={"show_progress_bar": False}
)
logger.info(f"Embedder initialized successfully")


# ============================================
# HISTORICAL DATA LOADING
# ============================================

historical_documents_data = []  # Will hold historical documents if enabled

if HISTORICAL_DATA_ENABLED and HISTORICAL_DATA_GDRIVE_URL:
    try:
        logger.info("")
        logger.info("=" * 60)
        logger.info("LOADING HISTORICAL DATA")
        logger.info("=" * 60)
        
        # Initialize loader
        historical_loader = HistoricalDataLoader(
            gdrive_url=HISTORICAL_DATA_GDRIVE_URL,
            download_dir=HISTORICAL_DATA_DOWNLOAD_DIR,
            force_redownload=HISTORICAL_DATA_FORCE_REDOWNLOAD,
        )
        
        # Download and extract if needed
        logger.info("Step 1: Preparing historical data (download + extract)...")
        if historical_loader.prepare_data():
            logger.info("✓ Historical data preparation completed")
            logger.info("")
            
            # Load documents
            logger.info("Step 2: Loading historical documents from disk...")
            months = HISTORICAL_DATA_MONTHS if HISTORICAL_DATA_MONTHS else None
            max_files = HISTORICAL_DATA_MAX_FILES if HISTORICAL_DATA_MAX_FILES > 0 else None
            days = HISTORICAL_DATA_DAYS if HISTORICAL_DATA_DAYS > 0 else None
            
            raw_documents = historical_loader.load_all_documents(
                months=months,
                max_files=max_files,
                days=days,
            )
            logger.info(f"✓ Loaded {len(raw_documents):,} raw documents from JSONL files")
            logger.info("")
            
            # Convert to Pathway format
            logger.info("Step 3: Converting to Pathway vector store format...")
            conversion_start = datetime.now()
            for idx, doc in enumerate(raw_documents, 1):
                converted = convert_to_pathway_document(doc)
                historical_documents_data.append(converted)
                
                # Progress logging for large datasets
                if idx % 10000 == 0:
                    logger.info(f"  Converted {idx:,}/{len(raw_documents):,} documents...")
            
            conversion_time = (datetime.now() - conversion_start).total_seconds()
            logger.info(f"✓ Conversion completed in {conversion_time:.2f}s ({len(historical_documents_data):,} documents)")
            logger.info("")
            
            # Filter to company-only documents if enabled
            if HISTORICAL_DATA_COMPANY_ONLY:
                logger.info("Step 4: Filtering to company-mention documents only...")
                original_count = len(historical_documents_data)
                historical_documents_data = [
                    doc for doc in historical_documents_data
                    if doc['metadata'].get('has_company_mention', False)
                ]
                filtered_count = len(historical_documents_data)
                logger.info(f"✓ Filtered from {original_count:,} to {filtered_count:,} documents ({100*filtered_count/original_count:.1f}% retained)")
                logger.info("")
            
            # Log statistics
            logger.info("Historical Data Statistics:")
            with_companies = sum(
                1 for doc in historical_documents_data
                if doc['metadata'].get('has_company_mention', False)
            )
            logger.info(f"  Total documents: {len(historical_documents_data):,}")
            logger.info(f"  With company mentions: {with_companies:,} ({100*with_companies/len(historical_documents_data):.1f}%)")
            logger.info(f"  Without companies: {(len(historical_documents_data) - with_companies):,}")
            if HISTORICAL_DATA_COMPANY_ONLY:
                logger.info(f"  Filter mode: COMPANY MENTIONS ONLY")
            logger.info("")
            logger.info("✓ Historical data ready for vector store integration")
            logger.info("=" * 60)
            
        else:
            logger.warning("Historical data preparation failed, continuing without historical data")
            
    except Exception as e:
        logger.error(f"Failed to load historical data: {e}")
        logger.warning("Continuing without historical data")
        historical_documents_data = []
else:
    if not HISTORICAL_DATA_ENABLED:
        logger.info("Historical data loading disabled")
    else:
        logger.warning("Historical data URL not configured, skipping historical data loading")


class DocumentSchema(pw.Schema):
    """Schema for documents to be indexed in the vector store."""
    data: bytes


def _build_empty_company_tags() -> dict:
    """Return empty company tags dict for articles without content."""
    return {
        "has_company_mention": False,
        "primary_tickers": [],
        "all_tickers": [],
        "sectors": [],
        "mention_count": 0,
        "company_ids": [],
        "company_tickers": [],
        "company_names": [],
        "markets": [],
        "primary_company_ids": [],
        "related_company_ids": [],
        "matches": [],
        "total_matches": 0,
        "primary_match_count": 0,
    }


def _prepare_tagging_input(
    article_title: str,
    article_context: str,
    extracted_content: str,
) -> tuple[str, str, bool]:
    """
    Prepare inputs for company tagging.
    Uses extracted key content (cleaned, relevant text) for better tagging accuracy.
    Returns (title_for_tagging, content_for_tagging, has_content).
    """
    # Prefer extracted content as it's cleaner and more relevant
    extracted_text = extracted_content or ""
    context_text = article_context or ""
    
    # Use extracted content if available, otherwise fall back to raw context
    if extracted_text:
        combined_body = extracted_text.strip()
    else:
        combined_body = context_text.strip()
    
    has_content = bool(combined_body)
    return article_title or "", combined_body, has_content


def _create_embedding_text(
    article_title: str,
    article_context: str,
    extracted_content: str,
    event_category: str,
    sentiment_category: str,
    region: str,
    country_code: str,
    source_url: str,
) -> str:
    """
    Create the text that will be embedded for vector search.
    Prioritizes extracted key content (clean, relevant) over raw context.
    """
    extracted_text = extracted_content or ""
    context_text = article_context or ""
    
    # Use extracted content if available (it's cleaner and more relevant)
    main_content = extracted_text if extracted_text else context_text
    
    if main_content:
        text_blocks = []
        if article_title:
            text_blocks.append(f"Title: {article_title.strip()}")
        if extracted_text and extracted_text.strip():
            text_blocks.append(f"Key Content:\n{extracted_text.strip()}")
        elif context_text and context_text.strip():
            # Fallback to raw context if no extracted content
            text_blocks.append(f"Content:\n{context_text.strip()[:2000]}")
        return "\n\n".join(text_blocks) if text_blocks else main_content
    else:
        # No article content - use event metadata
        return f"News event: {event_category}. Region: {region}. Country: {country_code or 'Unknown'}. Sentiment: {sentiment_category}. Source: {source_url or 'Unknown'}"


# Batch UDF for company tagging - processes all items together
@pw.udf(max_batch_size=CONTENT_EXTRACTOR_BATCH_SIZE)
def batch_tag_companies(
    titles: list[str],
    contents: list[str],
    extracted_contents: list[str],
    country_codes: list[str],
    event_categories: list[str],
) -> list[str]:
    """
    Pathway batch UDF: Tag companies for a batch of articles.
    Uses extracted key content for better tagging accuracy.
    Passes country codes and event categories for geo-consistency and CAMEO gating.
    Returns JSON-encoded company tags for each article.
    """
    batch_size = len(titles)
    logger.info(f"Batch tagging {batch_size} articles for company mentions")
    
    # Prepare all inputs - use extracted content for tagging
    prepared = [
        _prepare_tagging_input(t or "", c or "", e or "")
        for t, c, e in zip(titles, contents, extracted_contents)
    ]
    
    # Separate articles with and without content
    articles_with_content = []
    content_indices = []
    countries_with_content = []
    categories_with_content = []
    
    for idx, (title, content, has_content) in enumerate(prepared):
        if has_content:
            articles_with_content.append((title, content))
            content_indices.append(idx)
            countries_with_content.append(country_codes[idx] if idx < len(country_codes) else "")
            categories_with_content.append(event_categories[idx] if idx < len(event_categories) else "")
    
    # Initialize all results with empty tags
    results = [json.dumps(_build_empty_company_tags()) for _ in range(batch_size)]
    
    # Batch tag articles that have content
    if articles_with_content:
        logger.info(f"Batch tagging {len(articles_with_content)} articles with content")
        tag_results = company_tagger.tag_articles_batch(
            articles_with_content,
            include_sector_related=True,
            include_fuzzy=True,
            article_countries=countries_with_content,
            event_categories=categories_with_content,
        )
        for i, tag_result in enumerate(tag_results):
            results[content_indices[i]] = json.dumps(tag_result)
    
    return results


def tag_companies_and_create_text(
    article_title: str,
    article_context: str,
    extracted_content: str,
    event_category: str,
    sentiment_category: str,
    region: str,
    country_code: str,
    source_url: str,
) -> tuple[str, dict]:
    """
    Tag article with company mentions and create text for embedding.
    Uses extracted key content for better accuracy.
    Returns tuple of (embedding_text, company_tags).
    NOTE: This is now only used as a fallback. Batch processing uses batch_tag_companies.
    """
    extracted_text = extracted_content or ""
    context_text = article_context or ""
    main_content = extracted_text if extracted_text else context_text
    has_article_content = bool(main_content.strip())
    
    if has_article_content:
        company_tags = company_tagger.tag_article(
            title=article_title or "",
            content=main_content,
            include_sector_related=True,
            include_fuzzy=True,
            article_country=country_code or "",
            event_category=event_category or "",
        )
        text_blocks = []
        if article_title:
            text_blocks.append(f"Title: {article_title.strip()}")
        if extracted_text and extracted_text.strip():
            text_blocks.append(f"Key Content:\n{extracted_text.strip()}")
        elif context_text and context_text.strip():
            text_blocks.append(f"Content:\n{context_text.strip()[:2000]}")
        embedding_text = "\n\n".join(text_blocks) if text_blocks else main_content
    else:
        company_tags = _build_empty_company_tags()
        # Create embedding from event metadata
        embedding_text = f"News event: {event_category}. Region: {region}. Country: {country_code or 'Unknown'}. Sentiment: {sentiment_category}. Source: {source_url or 'Unknown'}"
    
    return embedding_text, company_tags


@pw.udf
def create_document_content(
    event_id: str,
    event_date: str,
    event_category: str,
    sentiment_category: str,
    region: str,
    country_code: str,
    actor1_country: str,
    actor2_country: str,
    avg_tone: float,
    goldstein_scale: float,
    article_title: str,
    article_context: str,
    article_tags: str,
    source_url: str,
    timestamp_added: str,
    num_mentions: int,
    num_articles: int,
    latitude: float,
    longitude: float,
    extracted_content: str,  # Pre-computed by batch UDF (key content extraction)
    company_tags_json: str,  # Pre-computed by batch UDF
) -> bytes:
    """
    Create document content with text and metadata for indexing.
    Extracted content and company tags are pre-computed by batch UDFs.
    Returns bytes that will be parsed by the document parser.
    """
    # Parse article tags from JSON string
    try:
        tags_list = json.loads(article_tags) if article_tags else []
    except:
        tags_list = []

    # Parse pre-computed company tags
    try:
        company_tags = json.loads(company_tags_json) if company_tags_json else _build_empty_company_tags()
    except:
        company_tags = _build_empty_company_tags()

    # Create embedding text using extracted key content
    embedding_text = _create_embedding_text(
        article_title=article_title or "",
        article_context=article_context or "",
        extracted_content=extracted_content or "",
        event_category=event_category or "",
        sentiment_category=sentiment_category or "",
        region=region or "",
        country_code=country_code or "",
        source_url=source_url or "",
    )
    
    company_payload = create_qdrant_filter_payload(company_tags)
    
    # Create document with metadata
    document = {
        "text": embedding_text,
        "metadata": {
            "event_id": str(event_id),
            "event_date": str(event_date),
            "timestamp_added": str(timestamp_added),
            "event_category": str(event_category),
            "sentiment_category": str(sentiment_category),
            "region": str(region),
            "country_code": str(country_code),
            "actor1_country": str(actor1_country) if actor1_country else "",
            "actor2_country": str(actor2_country) if actor2_country else "",
            "avg_tone": float(avg_tone) if avg_tone is not None else 0.0,
            "goldstein_scale": float(goldstein_scale) if goldstein_scale is not None else 0.0,
            "article_title": str(article_title) if article_title else "",
            "article_content": str(article_context) if article_context else "",
            "extracted_content": str(extracted_content) if extracted_content else "",
            "article_tags": tags_list,
            "source_url": str(source_url) if source_url else "",
            "num_mentions": int(num_mentions) if num_mentions is not None else 0,
            "num_articles": int(num_articles) if num_articles is not None else 0,
            "latitude": float(latitude) if latitude is not None else 0.0,
            "longitude": float(longitude) if longitude is not None else 0.0,
            # Company categorization fields
            **company_payload
        }
    }
    
    if company_tags.get('has_company_mention'):
        logger.debug(
            f"Event {event_id} tagged with companies: "
            f"{company_tags['primary_tickers']}"
        )
    
    logger.debug(f"Indexed event {event_id} - {article_title[:50] if article_title else 'No title'}...")
    
    # Queue document for snapshot if persistence is enabled (GCS in prod, local in dev)
    if persistence_manager:
        queue_document_for_snapshot(document)
    
    return json.dumps(document).encode('utf-8')


def document_parser(content: bytes) -> list[tuple[str, dict]]:
    """
    Parse document content into (text, metadata) tuples.
    This is used by VectorStoreServer to parse incoming documents.
    """
    try:
        doc = json.loads(content.decode('utf-8'))
        text = doc.get('text', '')
        metadata = doc.get('metadata', {})
        return [(text, metadata)]
    except Exception as e:
        logger.error(f"Error parsing document: {e}")
        return []


# Read enriched events from Kafka - process batches at the same interval as silver pipeline
# This ensures vector store receives regular updates as batches arrive from silver
enriched_events = pw.io.kafka.read(
    rdkafka_settings,
    topic=ENRICHED_TOPIC,
    format="json",
    schema=EnrichedEventSchema,
    autocommit_duration_ms=BATCH_FLUSH_INTERVAL_MS,  # Match silver pipeline batch interval
)

logger.info("Successfully connected to Kafka for reading enriched events")

# Step 1: Batch extract key content from all events using Pathway batch UDF
# Uses transformer-based QA model to extract relevant content guided by title
# This removes noise like ads, navigation, and keeps only relevant article content
events_with_extracted = enriched_events.select(
    pw.this.event_id,
    pw.this.event_date,
    pw.this.event_category,
    pw.this.sentiment_category,
    pw.this.region,
    pw.this.country_code,
    pw.this.actor1_country,
    pw.this.actor2_country,
    pw.this.avg_tone,
    pw.this.goldstein_scale,
    pw.this.article_title,
    pw.this.article_context,
    pw.this.article_tags,
    pw.this.source_url,
    pw.this.timestamp_added,
    pw.this.num_mentions,
    pw.this.num_articles,
    pw.this.latitude,
    pw.this.longitude,
    # Batch UDF extracts key content using title as guidance
    extracted_content=batch_extract_key_content(
        pw.this.article_title,
        pw.this.article_context,
    ),
)

logger.info("Batch content extraction pipeline configured")

# Step 2: Batch tag companies for all events using Pathway batch UDF
# Uses extracted content for better tagging accuracy
events_with_tags = events_with_extracted.select(
    pw.this.event_id,
    pw.this.event_date,
    pw.this.event_category,
    pw.this.sentiment_category,
    pw.this.region,
    pw.this.country_code,
    pw.this.actor1_country,
    pw.this.actor2_country,
    pw.this.avg_tone,
    pw.this.goldstein_scale,
    pw.this.article_title,
    pw.this.article_context,
    pw.this.article_tags,
    pw.this.source_url,
    pw.this.timestamp_added,
    pw.this.num_mentions,
    pw.this.num_articles,
    pw.this.latitude,
    pw.this.longitude,
    pw.this.extracted_content,
    # Batch UDF processes all articles together for company tagging
    company_tags_json=batch_tag_companies(
        pw.this.article_title,
        pw.this.article_context,
        pw.this.extracted_content,
        pw.this.country_code,
        pw.this.event_category,
    ),
)

logger.info("Batch company tagging pipeline configured")

# Step 3A: Create human-readable output for Kafka gold topic
# This contains all enriched event data in JSON format for downstream consumption
gold_tier_output = events_with_tags.select(
    event_id=pw.this.event_id,
    event_date=pw.this.event_date,
    timestamp_added=pw.this.timestamp_added,
    event_category=pw.this.event_category,
    sentiment_category=pw.this.sentiment_category,
    region=pw.this.region,
    country_code=pw.this.country_code,
    actor1_country=pw.this.actor1_country,
    actor2_country=pw.this.actor2_country,
    avg_tone=pw.this.avg_tone,
    goldstein_scale=pw.this.goldstein_scale,
    article_title=pw.this.article_title,
    article_content=pw.this.article_context,
    extracted_content=pw.this.extracted_content,
    article_tags=pw.this.article_tags,
    source_url=pw.this.source_url,
    num_mentions=pw.this.num_mentions,
    num_articles=pw.this.num_articles,
    latitude=pw.this.latitude,
    longitude=pw.this.longitude,
    company_tags=pw.this.company_tags_json,  # JSON string with company metadata
)

# Write streaming gold-tier events to Kafka (before merging with historical data)
# This ensures only fresh pipeline data goes to downstream consumers, not historical/backup data
logger.info("Configuring Kafka output for gold-tier events...")
pw.io.kafka.write(
    gold_tier_output,
    rdkafka_settings,
    topic_name=GOLD_OUTPUT_TOPIC,
    format="json",
)
logger.info(f"✓ Kafka output configured for topic: {GOLD_OUTPUT_TOPIC}")

# Step 3B: Transform events into documents for the vector store
# These documents contain embeddings and are used by VectorStoreServer
documents = events_with_tags.select(
    data=create_document_content(
        pw.this.event_id,
        pw.this.event_date,
        pw.this.event_category,
        pw.this.sentiment_category,
        pw.this.region,
        pw.this.country_code,
        pw.this.actor1_country,
        pw.this.actor2_country,
        pw.this.avg_tone,
        pw.this.goldstein_scale,
        pw.this.article_title,
        pw.this.article_context,
        pw.this.article_tags,
        pw.this.source_url,
        pw.this.timestamp_added,
        pw.this.num_mentions,
        pw.this.num_articles,
        pw.this.latitude,
        pw.this.longitude,
        pw.this.extracted_content,  # Pre-computed extracted content from batch UDF
        pw.this.company_tags_json,  # Pre-computed company tags from batch UDF
    )
)

# Merge historical documents with streaming documents if historical data is loaded
if historical_documents_data:
    logger.info("")
    logger.info("=" * 60)
    logger.info("MERGING HISTORICAL DATA WITH STREAMING PIPELINE")
    logger.info("=" * 60)
    logger.info(f"Historical documents to merge: {len(historical_documents_data):,}")
    
    # Convert historical documents to bytes format for DocumentSchema
    logger.info("Serializing historical documents to bytes format...")
    serialization_start = datetime.now()
    historical_documents_bytes = [
        (json.dumps(doc).encode('utf-8'),)
        for doc in historical_documents_data
    ]
    serialization_time = (datetime.now() - serialization_start).total_seconds()
    logger.info(f"✓ Serialization completed in {serialization_time:.2f}s")
    
    # Create static table from historical data
    logger.info("Creating Pathway static table from historical data...")
    table_start = datetime.now()
    historical_table = pw.debug.table_from_rows(
        schema=DocumentSchema,
        rows=historical_documents_bytes,
    )
    table_time = (datetime.now() - table_start).total_seconds()
    logger.info(f"✓ Static table created in {table_time:.2f}s")
    
    # Concatenate historical and streaming documents
    # Note: Kafka output already written above, so historical data won't be sent to Kafka
    logger.info("Concatenating historical table with streaming documents...")
    # Assert that historical (static) and streaming (dynamic) tables have disjoint universes
    # This is safe because historical data is from static files and streaming is from Kafka
    documents = documents.promise_universes_are_disjoint(historical_table)
    documents = pw.Table.concat(historical_table, documents)
    
    logger.info("")
    logger.info("✓ HISTORICAL DATA SUCCESSFULLY INTEGRATED INTO VECTOR STORE")
    logger.info(f"  Historical documents: {len(historical_documents_data):,}")
    logger.info(f"  Vector store will serve both historical + real-time data")
    logger.info("  Kafka topic (NEWS-GOLD-TIER) receives streaming data only")
    logger.info("=" * 60)
else:
    logger.info("No historical data to merge, using streaming documents only")

# Create Pathway VectorStoreServer
vector_server = VectorStoreServer(
    documents,
    embedder=embedder,
    parser=document_parser,
)

logger.info(f"Pathway VectorStoreServer initialized")
logger.info(f"Starting server on {VECTOR_STORE_HOST}:{VECTOR_STORE_PORT}")
logger.info("")
logger.info("Available endpoints:")
logger.info(f"  - POST http://{VECTOR_STORE_HOST}:{VECTOR_STORE_PORT}/v1/retrieve - Similarity search")
logger.info(f"  - GET  http://{VECTOR_STORE_HOST}:{VECTOR_STORE_PORT}/v1/statistics - Index stats")
logger.info(f"  - GET  http://{VECTOR_STORE_HOST}:{VECTOR_STORE_PORT}/v1/inputs - List documents")
logger.info("")

# Start the vector store server (threaded mode for concurrent request handling)
# threaded=True allows the server to handle HTTP requests while processing Kafka data
logger.info("Starting Pathway computation with threaded mode for concurrent HTTP serving")
vector_server.run_server(
    host=VECTOR_STORE_HOST,
    port=VECTOR_STORE_PORT,
    with_cache=True,
    cache_backend=pw.persistence.Backend.filesystem(VECTOR_STORE_CACHE_DIR),
    threaded=True,
)
