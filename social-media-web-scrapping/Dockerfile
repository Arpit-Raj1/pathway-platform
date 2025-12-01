# Multi-stage build for smaller final image and reproducible builds
FROM pathwaycom/pathway:latest AS base

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1

# Set working directory
WORKDIR /app

# System dependencies for building wheels used by pathway/confluent-kafka
# libgl1 and libglib2.0-0 required for OpenCV/transformers
RUN apt-get update && apt-get install -y --no-install-recommends \
    gcc g++ \
    ca-certificates \
    libgl1 \
    libglib2.0-0 \
    && rm -rf /var/lib/apt/lists/*

# Install Python dependencies first to leverage layer caching
COPY requirements.txt /app/requirements.txt
RUN pip install -r /app/requirements.txt

# Copy application code
COPY . /app

# Ensure entry scripts are executable
RUN chmod +x /app/start.sh || true

# Expose Flask default port
EXPOSE 5000

# Default command (overridden by docker-compose for specific services)
CMD ["python", "app.py"]
