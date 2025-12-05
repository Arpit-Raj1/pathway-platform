# Local Reprocessing Pipeline

This directory contains scripts for processing backfilled news data locally. This separation ensures that heavy ML workloads (like company tagging and content extraction) are run on local hardware rather than constrained Cloud Run environments.

## Setup

1. Install dependencies:
   ```bash
   pip install -r requirements.txt
   ```

2. Ensure you have Google Cloud credentials configured (ADC):
   ```bash
   gcloud auth application-default login
   ```

## Usage

The `reprocess_backfill.py` script reads "Silver" tier data (scraped but untagged) from GCS, applies the "Gold" tier processing (company tagging, embeddings), and saves it back to GCS in a `reprocessed/` folder.

```bash
# Run from the project root or this directory
python reprocess_backfill.py
```

### Arguments

- `--start-date`: Start date (YYYY-MM-DD)
- `--end-date`: End date (YYYY-MM-DD)
- `--days-back`: Number of days to look back (default: 30)
- `--dry-run`: Process data but do not upload to GCS
- `--batch-size`: Batch size for processing (default: 32)

## Workflow

1. **Cloud Run**: Runs `backfill/backfill_runner.py` to scrape GDELT data and save it to GCS with `needs_reprocessing: True`.
2. **Local Machine**: Run `local_processing/reprocess_backfill.py` to download those files, apply company tagging, and upload the finished "Gold" data.
