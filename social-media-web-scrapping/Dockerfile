FROM python:3.12.2-slim

# Install system dependencies required by some Python packages (librdkafka for confluent-kafka)
RUN apt-get update \
    && DEBIAN_FRONTEND=noninteractive apt-get install -y --no-install-recommends \
        build-essential \
        gcc \
        librdkafka-dev \
        ca-certificates \
        curl \
    && rm -rf /var/lib/apt/lists/*

# Create working directory
WORKDIR /app

# Copy requirements first for better caching
COPY requirements.txt /app/requirements.txt

# Install Python deps
RUN pip install --no-cache-dir -r /app/requirements.txt

# Copy application code
COPY . /app

# Make start.sh executable
RUN chmod +x /app/start.sh

# Expose Flask default port
EXPOSE 5000

# Default environment variables (can be overridden in docker-compose or at runtime)
ENV FLASK_ENV=production \
    GEMINI_API_KEY=GEMINI_API_KEY_PLACEHOLDER \
    KAFKA_BROKER=kafka:9092

# Use start.sh to run all services
CMD ["bash", "/app/start.sh"]