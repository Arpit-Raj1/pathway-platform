# Multi-stage build for smaller final image and reproducible builds
FROM python:3.11-slim AS base

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1

# Set working directory
WORKDIR /app

# System dependencies for building wheels used by pathway/confluent-kafka
RUN apt-get update && apt-get install -y --no-install-recommends \
    gcc g++ \
    ca-certificates \
    && rm -rf /var/lib/apt/lists/*

# Install Python dependencies first to leverage layer caching
COPY requirements.txt /app/requirements.txt
RUN pip install --no-cache-dir -r /app/requirements.txt

# Copy application code
COPY . /app

# Ensure entry scripts are executable
RUN chmod +x /app/start.sh || true

# Expose Flask default port
EXPOSE 5000

# Default command (overridden by docker-compose for specific services)
CMD ["python", "app.py"]
