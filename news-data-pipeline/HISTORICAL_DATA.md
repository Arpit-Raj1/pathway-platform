# Historical Data Loading for Gold Pipeline

## Overview

The gold pipeline now supports loading pre-processed historical GDELT data on startup, providing instant access to historical news events without waiting for real-time data accumulation.

## Features

- **Automatic Download**: Downloads historical data from Google Drive on first run
- **Smart Caching**: Reuses downloaded data on subsequent runs (unless forced)
- **Seamless Merge**: Combines historical data with streaming Kafka data
- **Production Ready**: Works in both dev and prod environments
- **Configurable**: Control which months to load, file limits, etc.

## Historical Data Structure

The historical data is stored in Google Drive as `out.zip`, which extracts to:

```
out/
├── 11/                          # November 2025
│   ├── 01/                      # Day 01
│   │   ├── gdelt_20251101000000_50.jsonl
│   │   ├── gdelt_20251101001500_50.jsonl
│   │   └── ...
│   ├── 02/
│   │   └── ...
│   └── ...
└── 12/                          # December 2025
    └── ...
```

Each JSONL file contains documents that have been:
- ✅ Text cleaned (via `clean.py`)
- ✅ Key content extracted (via transformer model)
- ✅ Company tagged (with semantic matching)
- ✅ Metadata enriched (tickers, sectors, markets)

## Configuration

### Config File (`config.yaml`)

```yaml
historical_data:
  # Enable/disable historical data loading on startup
  enabled: true
  
  # Google Drive share URL for the historical data zip file
  gdrive_url: "https://drive.google.com/file/d/1IAf0Mb8iQ5k_WFaP29F12I7GqxqjN4A7/view?usp=sharing"
  
  # Local directory to download and extract historical data
  download_dir: "./historical_data"
  
  # Force re-download even if data exists (useful for updates)
  force_redownload: false
  
  # Specific months to load (empty = load all available)
  months: []  # Example: ["11", "12"]
  
  # Maximum files to load (for testing, 0 = no limit)
  max_files: 0
```

### Environment Variables

Override config with environment variables:

```bash
# Enable/disable loading
export HISTORICAL_DATA_ENABLED=true

# Google Drive URL
export HISTORICAL_DATA_GDRIVE_URL="https://drive.google.com/file/d/YOUR_FILE_ID/view"

# Download directory
export HISTORICAL_DATA_DOWNLOAD_DIR="./historical_data"

# Force re-download
export HISTORICAL_DATA_FORCE_REDOWNLOAD=false

# Specific months (comma-separated)
export HISTORICAL_DATA_MONTHS="11,12"

# Limit files (for testing)
export HISTORICAL_DATA_MAX_FILES=100
```

## Usage Examples

### Basic Usage (Load All Historical Data)

```bash
cd news-data-pipeline
python gold_pipeline.py
```

On first run:
1. Downloads `out.zip` from Google Drive (~size varies)
2. Extracts to `./historical_data/out/`
3. Loads all JSONL files
4. Converts to Pathway format
5. **Writes streaming data to Kafka `NEWS-GOLD-TIER` topic**
6. Merges historical data with streaming Kafka data (for vector store only)
7. Starts vector store server

On subsequent runs:
- Skips download/extraction (uses cached data)
- Loads documents from disk
- **Continues writing streaming data to Kafka**
- Continues as normal

### Load Specific Months

```bash
# Only load November 2025 data
export HISTORICAL_DATA_MONTHS="11"
python gold_pipeline.py

# Load November and December 2025
export HISTORICAL_DATA_MONTHS="11,12"
python gold_pipeline.py
```

### Testing with Limited Files

```bash
# Load only first 100 files (for testing)
export HISTORICAL_DATA_MAX_FILES=100
python gold_pipeline.py
```

### Force Re-download (Update Data)

```bash
# Force fresh download (useful when data is updated)
export HISTORICAL_DATA_FORCE_REDOWNLOAD=true
python gold_pipeline.py
```

### Disable Historical Data

```bash
# Start without historical data (streaming only)
export HISTORICAL_DATA_ENABLED=false
python gold_pipeline.py
```

## Production Deployment

### Environment Variables for Production

```bash
# Enable GCS backups in prod
export ENVIRONMENT=prod
export GCS_ENABLED=true
export GCS_BUCKET_NAME="your-gcs-bucket"
export GCS_CREDENTIALS="base64-encoded-service-account-json"

# Historical data (optional in prod)
export HISTORICAL_DATA_ENABLED=true
export HISTORICAL_DATA_GDRIVE_URL="https://drive.google.com/file/d/1IAf0Mb8iQ5k_WFaP29F12I7GqxqjN4A7/view"
```

### Kubernetes ConfigMap

```yaml
apiVersion: v1
kind: ConfigMap
metadata:
  name: gold-pipeline-config
data:
  ENVIRONMENT: "prod"
  GCS_ENABLED: "true"
  GCS_BUCKET_NAME: "pathway-vectors-prod"
  GCS_SNAPSHOT_INTERVAL_MS: "3600000"  # 1 hour
  HISTORICAL_DATA_ENABLED: "true"
  HISTORICAL_DATA_GDRIVE_URL: "https://drive.google.com/file/d/1IAf0Mb8iQ5k_WFaP29F12I7GqxqjN4A7/view"
  HISTORICAL_DATA_DOWNLOAD_DIR: "/data/historical"
```

## Backup & Recovery

### Development Mode (Local Snapshots)

```bash
export ENVIRONMENT=dev
export GCS_SNAPSHOT_INTERVAL_MS=3600000  # 1 hour
```

- Snapshots saved to: `./snapshots/snapshot_YYYYMMDD_HHMMSS.jsonl`
- Automatic cleanup after 90 days (configurable)
- Recovery: Load latest snapshot on restart

### Production Mode (GCS Snapshots)

```bash
export ENVIRONMENT=prod
export GCS_ENABLED=true
export GCS_BUCKET_NAME="your-bucket"
export GCS_SNAPSHOT_INTERVAL_MS=3600000  # 1 hour
export GCS_RETENTION_DAYS=90
```

- Snapshots saved to: `gs://your-bucket/snapshots/snapshot_YYYYMMDD_HHMMSS.jsonl`
- Automatic cleanup after 90 days
- Recovery: Load latest snapshot from GCS on restart

## Performance Considerations

### Download Time

- First run: ~5-15 minutes (depends on data size and network)
- Subsequent runs: Instant (uses cached data)

### Memory Usage

- Historical data: ~2-5GB RAM (depends on data size)
- Streaming data: ~1-2GB RAM
- Total: ~4-8GB RAM recommended

### Disk Space

- Downloaded zip: ~size varies
- Extracted data: ~size varies
- Vector cache: ~size varies
- Snapshots: ~size varies per snapshot

### Startup Time

```
Without historical data:  ~10-30 seconds
With historical data:     ~2-10 minutes (first run)
                          ~30-60 seconds (cached)
```

## Troubleshooting

### Download Fails

```bash
# Check URL
echo $HISTORICAL_DATA_GDRIVE_URL

# Force re-download
export HISTORICAL_DATA_FORCE_REDOWNLOAD=true
python gold_pipeline.py
```

### Out of Memory

```bash
# Load specific months only
export HISTORICAL_DATA_MONTHS="11"

# Limit files for testing
export HISTORICAL_DATA_MAX_FILES=1000
```

### Data Not Loading

```bash
# Check if data exists
ls -lh ./historical_data/out/

# Check logs
tail -f logs/gold_pipeline.log
```

### Wrong Data Format

```bash
# Remove cached data and re-download
rm -rf ./historical_data/
export HISTORICAL_DATA_FORCE_REDOWNLOAD=true
python gold_pipeline.py
```

## Data Updates

When historical data is updated in Google Drive:

```bash
# Force fresh download
rm -rf ./historical_data/
export HISTORICAL_DATA_FORCE_REDOWNLOAD=true
python gold_pipeline.py
```

Or programmatically:

```python
from historical_data_loader import HistoricalDataLoader

loader = HistoricalDataLoader(
    gdrive_url="your-url",
    force_redownload=True,  # Always download
)
loader.prepare_data()
```

## Monitoring

### Log Messages

```log
=============================================================
LOADING HISTORICAL DATA
=============================================================
Downloading from Google Drive...
✓ Download completed: ./historical_data/out.zip (XXX MB)
Extracting historical data...
✓ Extraction completed
Found 2 month directories: ['11', '12']
Total JSONL files: XXX
Loading documents...
✓ Loaded XXX historical documents
Documents with company mentions: XXX
Documents without companies: XXX

Configuring Kafka output for gold-tier events...
✓ Kafka output configured for topic: NEWS-GOLD-TIER

=============================================================
MERGING HISTORICAL DATA WITH STREAMING PIPELINE
=============================================================
Historical documents to merge: XXX
✓ Merged historical and streaming documents
=============================================================
```

**Note**: Only streaming data (Bronze→Silver→Gold pipeline) is written to the `NEWS-GOLD-TIER` Kafka topic. Historical data from Google Drive and backup snapshots are NOT written to Kafka - they only go to the vector store for querying.

## Architecture

```
┌─────────────────────────────────────────────────────────┐
│                    Gold Pipeline Startup                 │
└─────────────────────────────────────────────────────────┘
                           │
                           ▼
              ┌────────────────────────┐
              │ Historical Data Enabled?│
              └────────────────────────┘
                      │         │
                   Yes│         │No
                      ▼         ▼
          ┌──────────────┐   ┌──────────────┐
          │Download from │   │Skip historical│
          │Google Drive  │   │data loading   │
          └──────────────┘   └──────────────┘
                 │                    │
                 ▼                    │
          ┌──────────────┐           │
          │Extract ZIP   │           │
          └──────────────┘           │
                 │                    │
                 ▼                    │
          ┌──────────────┐           │
          │Load JSONL    │           │
          │Files         │           │
          └──────────────┘           │
                 │                    │
                 ▼                    │
          ┌──────────────┐           │
          │Convert to    │           │
          │Pathway Format│           │
          └──────────────┘           │
                 │                    │
       Historical│                    │Streaming
          Documents                Documents
                 │                    │
                 └────────┬───────────┘
                          │
          ┌───────────────▼───────────────┐
          │  Streaming Documents Only     │
          │  (Bronze → Silver → Gold)     │
          └───────────────┬───────────────┘
                          │
                          ▼
          ┌───────────────────────────────┐
          │   Write to Kafka Topic        │
          │   "NEWS-GOLD-TIER"            │
          │   (Streaming data only,       │
          │    no historical/backup)      │
          └───────────────┬───────────────┘
                          │
                          ▼
              ┌────────────────────────┐
              │  Merge with Historical │
              │  Documents             │
              └────────────┬───────────┘
                          │
                          ▼
              ┌────────────────────────┐
              │  VectorStoreServer     │
              │  (Historical + Stream) │
              └────────────────────────┘
                          │
                          ▼
              ┌────────────────────────┐
              │  HTTP Endpoints        │
              │  /v1/retrieve          │
              │  /v1/statistics        │
              │  /v1/inputs            │
              └────────────────────────┘
```
