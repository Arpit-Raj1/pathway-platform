#!/bin/bash
set -e

# =============================================================================
# Firecrawl Cloud Run Deployment Script
# Deploys: 10 API instances + 10 Playwright instances
# =============================================================================

# Configuration - UPDATE THESE VALUES
PROJECT_ID="${GCP_PROJECT_ID:-your-project-id}"
REGION="${GCP_REGION:-us-central1}"

# Colors
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
NC='\033[0m'

log_info() { echo -e "${GREEN}[INFO]${NC} $1"; }
log_warn() { echo -e "${YELLOW}[WARN]${NC} $1"; }

# =============================================================================
# Step 1: Set project and enable APIs
# =============================================================================
log_info "Setting GCP project: $PROJECT_ID"
gcloud config set project $PROJECT_ID

log_info "Enabling required APIs..."
gcloud services enable \
    run.googleapis.com \
    cloudbuild.googleapis.com \
    artifactregistry.googleapis.com \
    redis.googleapis.com \
    sqladmin.googleapis.com \
    vpcaccess.googleapis.com

# =============================================================================
# Step 2: Create VPC Connector (for internal communication)
# =============================================================================
VPC_CONNECTOR="firecrawl-connector"
if ! gcloud compute networks vpc-access connectors describe $VPC_CONNECTOR --region $REGION &>/dev/null; then
    log_info "Creating VPC connector..."
    gcloud compute networks vpc-access connectors create $VPC_CONNECTOR \
        --region $REGION \
        --range "10.8.0.0/28"
else
    log_info "VPC connector already exists"
fi

# =============================================================================
# Step 3: Create Redis instance (Memorystore)
# =============================================================================
REDIS_INSTANCE="firecrawl-redis"
if ! gcloud redis instances describe $REDIS_INSTANCE --region $REGION &>/dev/null; then
    log_info "Creating Redis instance (this takes ~5 minutes)..."
    gcloud redis instances create $REDIS_INSTANCE \
        --size=1 \
        --region=$REGION \
        --redis-version=redis_7_0 \
        --tier=basic
else
    log_info "Redis instance already exists"
fi

REDIS_HOST=$(gcloud redis instances describe $REDIS_INSTANCE --region $REGION --format='value(host)')
REDIS_PORT=$(gcloud redis instances describe $REDIS_INSTANCE --region $REGION --format='value(port)')
REDIS_URL="redis://${REDIS_HOST}:${REDIS_PORT}"
log_info "Redis URL: $REDIS_URL"

# =============================================================================
# Step 4: Create Cloud SQL PostgreSQL (optional - can skip if not needed)
# =============================================================================
# Uncomment if you need PostgreSQL
# SQL_INSTANCE="firecrawl-postgres"
# gcloud sql instances create $SQL_INSTANCE \
#     --database-version=POSTGRES_15 \
#     --tier=db-f1-micro \
#     --region=$REGION

# =============================================================================
# Step 5: Build and deploy Playwright service
# =============================================================================
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
FIRECRAWL_DIR="$SCRIPT_DIR/../../firecrawl-webscraper"

log_info "Building and deploying Playwright service..."
cd "$FIRECRAWL_DIR/apps/playwright-service-ts"

gcloud run deploy playwright-service \
    --source . \
    --region $REGION \
    --memory 2Gi \
    --cpu 1 \
    --timeout 300 \
    --concurrency 10 \
    --min-instances 10 \
    --max-instances 20 \
    --set-env-vars "PORT=8080,BLOCK_MEDIA=true" \
    --vpc-connector $VPC_CONNECTOR \
    --no-allow-unauthenticated \
    --ingress internal

# Get Playwright service URL (internal)
PLAYWRIGHT_URL=$(gcloud run services describe playwright-service --region $REGION --format='value(status.url)')
log_info "Playwright service deployed: $PLAYWRIGHT_URL"

# =============================================================================
# Step 6: Build and deploy Firecrawl API
# =============================================================================
log_info "Building and deploying Firecrawl API..."
cd "$FIRECRAWL_DIR/apps/api"

gcloud run deploy firecrawl-api \
    --source . \
    --region $REGION \
    --memory 2Gi \
    --cpu 1 \
    --timeout 3600 \
    --concurrency 10 \
    --min-instances 10 \
    --max-instances 20 \
    --set-env-vars "HOST=0.0.0.0,PORT=8080,REDIS_URL=${REDIS_URL},REDIS_RATE_LIMIT_URL=${REDIS_URL},PLAYWRIGHT_MICROSERVICE_URL=${PLAYWRIGHT_URL}/scrape,NUQ_WORKER_COUNT=10,ENV=production,LOGGING_LEVEL=info" \
    --vpc-connector $VPC_CONNECTOR \
    --allow-unauthenticated

# Get API URL
API_URL=$(gcloud run services describe firecrawl-api --region $REGION --format='value(status.url)')

# =============================================================================
# Done!
# =============================================================================
echo ""
echo "=============================================="
echo "  Firecrawl Cloud Run Deployment Complete!"
echo "=============================================="
echo ""
echo "API URL: $API_URL"
echo "Playwright URL: $PLAYWRIGHT_URL (internal only)"
echo "Redis URL: $REDIS_URL (internal only)"
echo ""
echo "Test the API:"
echo "  curl $API_URL/v1/scrape -X POST -H 'Content-Type: application/json' -d '{\"url\": \"https://example.com\"}'"
echo ""
echo "Scale instances:"
echo "  gcloud run services update firecrawl-api --min-instances 20 --max-instances 40 --region $REGION"
echo "  gcloud run services update playwright-service --min-instances 20 --max-instances 40 --region $REGION"
