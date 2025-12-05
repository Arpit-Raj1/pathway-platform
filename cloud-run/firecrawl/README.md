# Firecrawl on Google Cloud Run

Deploy Firecrawl with **10 API instances** and **10 Playwright instances** on Cloud Run.

## Architecture

```
                     Internet
                         │
                ┌────────▼────────┐
                │  Cloud Run LB   │
                └────────┬────────┘
                         │
         ┌───────────────┼───────────────┐
         │               │               │
┌────────▼────────┐     │      ┌────────▼────────┐
│  Firecrawl API  │     │      │  Firecrawl API  │
│  (instance 1)   │    ...     │  (instance 10)  │
└────────┬────────┘            └────────┬────────┘
         │                              │
         └──────────────┬───────────────┘
                        │ (VPC Connector)
         ┌──────────────┼──────────────┐
         │              │              │
┌────────▼────┐  ┌──────▼──────┐  ┌────▼────┐
│ Playwright  │  │ Playwright  │  │  Redis  │
│ (10 inst.)  │  │    ...      │  │ Memory  │
└─────────────┘  └─────────────┘  └─────────┘
```

## Quick Deploy

```bash
# Set your project
export GCP_PROJECT_ID=your-project-id

# Run deployment
cd cloud-run/firecrawl
chmod +x deploy.sh
./deploy.sh
```

## Manual Deployment

### 1. Enable APIs

```bash
gcloud services enable \
    run.googleapis.com \
    cloudbuild.googleapis.com \
    redis.googleapis.com \
    vpcaccess.googleapis.com
```

### 2. Create VPC Connector (for internal services)

```bash
gcloud compute networks vpc-access connectors create firecrawl-connector \
    --region us-central1 \
    --range "10.8.0.0/28"
```

### 3. Create Redis (Memorystore)

```bash
gcloud redis instances create firecrawl-redis \
    --size=1 \
    --region=us-central1 \
    --redis-version=redis_7_0

# Get Redis IP
REDIS_HOST=$(gcloud redis instances describe firecrawl-redis --region us-central1 --format='value(host)')
```

### 4. Deploy Playwright Service

```bash
cd firecrawl-webscraper/apps/playwright-service-ts

gcloud run deploy playwright-service \
    --source . \
    --region us-central1 \
    --memory 2Gi \
    --cpu 1 \
    --timeout 300 \
    --concurrency 10 \
    --min-instances 10 \
    --max-instances 20 \
    --set-env-vars "PORT=8080,BLOCK_MEDIA=true" \
    --vpc-connector firecrawl-connector \
    --no-allow-unauthenticated \
    --ingress internal
```

### 5. Deploy Firecrawl API

```bash
cd firecrawl-webscraper/apps/api

# Get Playwright URL
PLAYWRIGHT_URL=$(gcloud run services describe playwright-service --region us-central1 --format='value(status.url)')

gcloud run deploy firecrawl-api \
    --source . \
    --region us-central1 \
    --memory 2Gi \
    --cpu 1 \
    --timeout 3600 \
    --concurrency 10 \
    --min-instances 10 \
    --max-instances 20 \
    --set-env-vars "HOST=0.0.0.0,PORT=8080,REDIS_URL=redis://${REDIS_HOST}:6379,PLAYWRIGHT_MICROSERVICE_URL=${PLAYWRIGHT_URL}/scrape,ENV=production" \
    --vpc-connector firecrawl-connector \
    --allow-unauthenticated
```

## Configuration

### Key Parameters

| Parameter | Value | Description |
|-----------|-------|-------------|
| `--min-instances 10` | 10 | Always keep 10 instances warm |
| `--max-instances 20` | 20 | Scale up to 20 under load |
| `--concurrency 10` | 10 | Requests per instance |
| `--memory 2Gi` | 2GB | RAM per instance |
| `--cpu 1` | 1 vCPU | CPU per instance |

### Scaling

```bash
# Scale API to 20 min instances
gcloud run services update firecrawl-api \
    --min-instances 20 \
    --max-instances 40 \
    --region us-central1

# Scale Playwright to 20 min instances
gcloud run services update playwright-service \
    --min-instances 20 \
    --max-instances 40 \
    --region us-central1
```

### Add Secrets

```bash
# Create secret
echo -n "your-api-key" | gcloud secrets create openai-api-key --data-file=-

# Add to service
gcloud run services update firecrawl-api \
    --set-secrets "OPENAI_API_KEY=openai-api-key:latest" \
    --region us-central1
```

## Cost Comparison: Cloud Run vs GKE

| Aspect | Cloud Run | GKE |
|--------|-----------|-----|
| **Min instances** | 10 API + 10 Playwright | 3 nodes minimum |
| **Cost (idle)** | ~$150/month | ~$200/month |
| **Cost (active)** | Pay per request | Fixed node cost |
| **Scaling** | 0 to 1000 in seconds | Minutes |
| **Complexity** | Low | High |
| **Best for** | Variable traffic | Steady traffic |

## Testing

```bash
# Get API URL
API_URL=$(gcloud run services describe firecrawl-api --region us-central1 --format='value(status.url)')

# Test scrape
curl -X POST "$API_URL/v1/scrape" \
    -H "Content-Type: application/json" \
    -d '{"url": "https://example.com"}'

# Test health
curl "$API_URL/health"
```

## Monitoring

```bash
# View logs
gcloud run services logs read firecrawl-api --region us-central1

# View metrics in Cloud Console
open "https://console.cloud.google.com/run/detail/us-central1/firecrawl-api/metrics"
```

## Cleanup

```bash
# Delete services
gcloud run services delete firecrawl-api --region us-central1
gcloud run services delete playwright-service --region us-central1

# Delete Redis
gcloud redis instances delete firecrawl-redis --region us-central1

# Delete VPC connector
gcloud compute networks vpc-access connectors delete firecrawl-connector --region us-central1
```

## Troubleshooting

### Cold start issues
Increase `--min-instances` to keep more instances warm.

### Timeout errors
Increase `--timeout` (max 3600s for Cloud Run).

### Memory issues
Increase `--memory` to 4Gi or 8Gi.

### Playwright can't connect
Ensure both services use the same VPC connector.
