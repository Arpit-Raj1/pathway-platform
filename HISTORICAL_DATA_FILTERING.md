# Historical Data Filtering Options

## Overview
Two powerful environment variables allow you to control the amount of historical data loaded into the vector store, dramatically reducing startup time:

1. **`HISTORICAL_DATA_DAYS`** - Filter by recency (last N days)
2. **`HISTORICAL_DATA_COMPANY_ONLY`** - Filter to company-mentioned documents only

These can be combined for maximum efficiency!

## HISTORICAL_DATA_DAYS

### Usage

#### Environment Variable
Set `HISTORICAL_DATA_DAYS` to the number of recent days you want to load:

```bash
# Load only the last 5 days of historical data
export HISTORICAL_DATA_DAYS=5

# Load only the last 10 days
export HISTORICAL_DATA_DAYS=10

# Load all historical data (default)
export HISTORICAL_DATA_DAYS=0
```

#### Docker Compose
In your `.env` file:
```env
HISTORICAL_DATA_DAYS=5
```

Or directly in docker-compose command:
```bash
HISTORICAL_DATA_DAYS=5 docker compose up -d news-gold-pipeline
```

#### Configuration File
In `news-data-pipeline/config.yaml`:
```yaml
historical_data:
  days: 5  # Load last 5 days
```

### How It Works

1. The system extracts dates from JSONL filenames (format: `gdelt_YYYYMMDDHHMMSS_*.jsonl`)
2. It finds the most recent date in the dataset
3. It calculates a cutoff date: `most_recent_date - (days - 1)`
4. Only files within this date range are loaded

#### Example
If you have data from Dec 1-7, 2025 and set `HISTORICAL_DATA_DAYS=5`:
- Most recent date: Dec 7, 2025
- Cutoff date: Dec 3, 2025 (7 - 5 + 1)
- Files loaded: Dec 3, 4, 5, 6, 7 (5 days)

## HISTORICAL_DATA_COMPANY_ONLY

### Usage

#### Environment Variable
```bash
# Load only documents with company mentions
export HISTORICAL_DATA_COMPANY_ONLY=true

# Load all documents (default)
export HISTORICAL_DATA_COMPANY_ONLY=false
```

#### Docker Compose
In your `.env` file:
```env
HISTORICAL_DATA_COMPANY_ONLY=true
```

Or directly:
```bash
HISTORICAL_DATA_COMPANY_ONLY=true docker compose up -d news-gold-pipeline
```

#### Configuration File
In `news-data-pipeline/config.yaml`:
```yaml
historical_data:
  company_only: true
```

### Impact
For a dataset of 335,383 documents:
- **With company mentions**: ~290 documents (~0.1%)
- **Reduction**: 99.9% fewer documents to process!

This filter is applied **after** date filtering and conversion, so it works with all other filters.

## Combining Filters

### Maximum Efficiency
Combine both filters for the fastest startup:

```bash
# Last 5 days + company mentions only
export HISTORICAL_DATA_DAYS=5
export HISTORICAL_DATA_COMPANY_ONLY=true
docker compose up -d news-gold-pipeline
```

### Example Scenarios

**Scenario 1: Development (Ultra-fast)**
```env
HISTORICAL_DATA_DAYS=1
HISTORICAL_DATA_COMPANY_ONLY=true
```
Result: ~5-10 documents, ~5 seconds startup

**Scenario 2: Company Analysis**
```env
HISTORICAL_DATA_DAYS=30
HISTORICAL_DATA_COMPANY_ONLY=true
```
Result: ~100-200 documents, ~30 seconds startup

**Scenario 3: Recent General News**
```env
HISTORICAL_DATA_DAYS=7
HISTORICAL_DATA_COMPANY_ONLY=false
```
Result: ~10,000-15,000 documents, ~1-2 minutes startup

**Scenario 4: Full Dataset**
```env
HISTORICAL_DATA_DAYS=0
HISTORICAL_DATA_COMPANY_ONLY=false
```
Result: 335,383 documents, ~30 minutes startup

## Performance Impact

### Startup Times (approximate)

| Days | Company Only | Documents    | Startup Time |
|------|--------------|--------------|--------------|
| 1    | true         | ~5-10        | ~5 seconds   |
| 1    | false        | ~1,500       | ~30 seconds  |
| 5    | true         | ~20-50       | ~10 seconds  |
| 5    | false        | ~7,500       | ~2-3 minutes |
| 30   | true         | ~100-200     | ~30 seconds  |
| 30   | false        | ~45,000      | ~10 minutes  |
| 0    | true         | ~290         | ~45 seconds  |
| 0    | false        | 335,383      | ~30 minutes  |

## Filter Priority Order

Filters are applied in this sequence:
1. **File selection**: `HISTORICAL_DATA_DAYS` or `HISTORICAL_DATA_MONTHS`
2. **File limit**: `HISTORICAL_DATA_MAX_FILES` (testing only)
3. **Document loading**: Load JSONL files
4. **Conversion**: Convert to Pathway format
5. **Company filter**: `HISTORICAL_DATA_COMPANY_ONLY` (applied last)

## Logs

### Days Filter
```
Loading last 5 days of historical data
Filtered to last 5 days: 2025-12-03 to 2025-12-07
Reduced from 3,480 to 520 files
```

### Company-Only Filter
```
Step 4: Filtering to company-mention documents only...
✓ Filtered from 7,500 to 23 documents (0.3% retained)
```

### Combined Stats
```
Historical Data Statistics:
  Total documents: 23
  With company mentions: 23 (100.0%)
  Without companies: 0
  Filter mode: COMPANY MENTIONS ONLY
```

## Recommendations

### By Use Case

**Financial Analysis / Stock Trading**
- Use `HISTORICAL_DATA_COMPANY_ONLY=true`
- Set days based on analysis period (7-30 days typical)

**General News RAG**
- Use `HISTORICAL_DATA_COMPANY_ONLY=false`
- Set days to 5-7 for recent context

**Development / Testing**
- Use both filters: `DAYS=1` + `COMPANY_ONLY=true`
- Ultra-fast iterations

**Production (Comprehensive)**
- Use `DAYS=0` or 30-90
- Set `COMPANY_ONLY` based on your use case

## Environment Variables Summary

```bash
# Date filtering
HISTORICAL_DATA_DAYS=5              # Last 5 days (0=all)

# Content filtering  
HISTORICAL_DATA_COMPANY_ONLY=true   # Company mentions only (true/false)

# Legacy filters (still supported)
HISTORICAL_DATA_MONTHS=11,12        # Specific months
HISTORICAL_DATA_MAX_FILES=100       # File limit (testing)
```

## Quick Examples

```bash
# Ultra-fast dev mode (5 seconds)
HISTORICAL_DATA_DAYS=1 HISTORICAL_DATA_COMPANY_ONLY=true docker compose up -d news-gold-pipeline

# Company focus, 1 week (10 seconds)
HISTORICAL_DATA_DAYS=7 HISTORICAL_DATA_COMPANY_ONLY=true docker compose up -d news-gold-pipeline

# General news, 5 days (2-3 minutes)
HISTORICAL_DATA_DAYS=5 docker compose up -d news-gold-pipeline

# All company mentions ever (~45 seconds)
HISTORICAL_DATA_COMPANY_ONLY=true docker compose up -d news-gold-pipeline

# Full dataset (30 minutes)
docker compose up -d news-gold-pipeline
```
