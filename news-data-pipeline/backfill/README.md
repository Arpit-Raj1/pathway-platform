# GDELT Backfill Runner

Standalone script for backfilling historical GDELT news data through the bronze → silver → gold pipeline and storing to Google Cloud Storage (GCS).

Designed to run on **Google Cloud Run** as a job or HTTP-triggered service.

## Features

- Fetches GDELT data for a configurable date range (default: last 30 days)
- Processes through bronze tier (event categorization, sentiment classification)
- Processes through silver tier (optional article content scraping)
- Processes through gold tier (document preparation for vector storage)
- Stores JSON Lines snapshots to GCS
- Parallel processing with configurable workers
- HTTP API for Cloud Run integration

## Quick Start

### Local Development

```bash
# Set required environment variables
export GCS_BUCKET_NAME=submission_some
export GCS_CREDENTIALS=$(cat service-account.json | base64)

# Run backfill for last 30 days
python backfill_runner.py

# Run backfill for custom date range
python backfill_runner.py --start-date 2024-11-01 --end-date 2024-11-30

# Run as HTTP server
python backfill_runner.py --serve --port 8080
```

### Docker

```bash
# Build
docker build -t gdelt-backfill .

# Run locally
docker run -e GCS_BUCKET_NAME=submission_some \
           -e GCS_CREDENTIALS=$(cat sa.json | base64) \
           -p 8080:8080 gdelt-backfill
```

### Deploy to Cloud Run

```bash
# Build and push to Artifact Registry
gcloud builds submit --tag gcr.io/YOUR_PROJECT/gdelt-backfill

# Deploy as Cloud Run service
gcloud run deploy gdelt-backfill \
  --image gcr.io/YOUR_PROJECT/gdelt-backfill \
  --platform managed \
  --region us-central1 \
  --memory 2Gi \
  --timeout 3600 \
  --set-env-vars GCS_BUCKET_NAME=submission_some \
  --service-account backfill-sa@YOUR_PROJECT.iam.gserviceaccount.com
```

## Environment Variables

| Variable | Default | Description |
|----------|---------|-------------|
| `GCS_BUCKET_NAME` | (required) | GCS bucket for storing backfill data |
| `GCS_CREDENTIALS` | (optional) | Base64-encoded service account JSON. If not set, uses default credentials (ADC) |
| `GCS_BACKFILL_PREFIX` | `backfill/` | Prefix for backfill data in GCS |
| `BACKFILL_MAX_WORKERS` | `5` | Number of parallel workers for file processing |
| `BACKFILL_BATCH_SIZE` | `100` | Documents per batch upload to GCS |
| `FIRECRAWL_URL` | (optional) | Firecrawl API URL for article scraping |
| `SKIP_SCRAPING` | `true` | Skip article content scraping (faster backfill) |

## API Endpoints

### Health Check
```
GET /
```

### Trigger Backfill
```
POST /backfill
Content-Type: application/json

{
  "days_back": 30,           // OR
  "start_date": "2024-11-01",
  "end_date": "2024-11-30"
}
```

Response:
```json
{
  "status": "completed",
  "start_date": "2024-11-01T00:00:00",
  "end_date": "2024-11-30T00:00:00",
  "stats": {
    "files_processed": 2880,
    "events_fetched": 500000,
    "events_filtered": 15000,
    "events_processed": 15000,
    "batches_uploaded": 150,
    "errors": 0
  }
}
```

## GCS Data Structure

Backfilled data is stored in JSON Lines format:

```
gs://submission_some/
  backfill/
    2024/11/
      batch_20241201_120000_100.jsonl
      batch_20241201_120530_100.jsonl
      ...
    2024/12/
      ...
```

Each document in the JSONL file contains:
```json
{
  "text": "Title: ...\n\nContent:\n...",
  "metadata": {
    "event_id": "123456789",
    "event_date": "2024-11-15",
    "event_category": "MAKE PUBLIC STATEMENT",
    "sentiment_category": "positive",
    "region": "South Asia",
    "country_code": "IN",
    "backfill": true,
    "backfill_timestamp": "2024-12-05T10:30:00"
  }
}
```

## Cloud Scheduler Integration

To run backfill on a schedule:

```bash
# Create scheduler job to run monthly
gcloud scheduler jobs create http gdelt-monthly-backfill \
  --location us-central1 \
  --schedule "0 0 1 * *" \
  --uri "https://gdelt-backfill-xxxxx.run.app/backfill" \
  --http-method POST \
  --headers "Content-Type=application/json" \
  --body '{"days_back": 30}' \
  --oidc-service-account-email scheduler-sa@YOUR_PROJECT.iam.gserviceaccount.com
```

## Notes

- GDELT updates every 15 minutes, so ~2,880 files per month
- Each file contains ~1,000-10,000 events globally
- After filtering for target countries, expect ~5-15% of events
- Estimated storage: ~1-2 GB per month of backfilled data
- Processing time: ~30-60 minutes for 30 days with 5 workers
