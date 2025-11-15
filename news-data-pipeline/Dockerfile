# FROM python:3.11-slim AS base
FROM pathwaycom/pathway:slim-latest

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1

# Set working directory
WORKDIR /app

# System dependencies for building wheels used by pathway/confluent-kafka
# RUN apt-get update && apt-get install -y --no-install-recommends \
#     gcc g++ \
#     ca-certificates \
#     && rm -rf /var/lib/apt/lists/*

# Install Python dependencies first to leverage layer caching
COPY requirements.txt /app/requirements.txt
RUN pip install --no-cache-dir -r /app/requirements.txt

COPY . .

# Default to running bronze pipeline, can be overridden in docker-compose
CMD ["python", "bronze_pipeline.py"]
