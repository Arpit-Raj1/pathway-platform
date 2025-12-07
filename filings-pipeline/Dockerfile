# Use Python 3.11 (Pathway works best with 3.10 or 3.11)
FROM python:3.11-slim

# Set working directory
WORKDIR /app

# Install system dependencies required for Docling, PDF processing, and Kafka
RUN apt-get update && apt-get install -y \
    build-essential \
    libmagic1 \
    libgl1 \
    libglib2.0-0 \
    curl \
    && rm -rf /var/lib/apt/lists/*

# Copy requirements first to leverage Docker cache
COPY requirements.txt .

RUN pip install --no-cache-dir -U pip && \
    pip install --no-cache-dir -r requirements.txt

# Copy the rest of the application code
COPY . .

# Create necessary directories for data persistence
RUN mkdir -p data/filing_stream pathway_cache pathway_state logs

# Set environment variables
ENV PYTHONUNBUFFERED=1