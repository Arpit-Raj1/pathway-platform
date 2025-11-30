FROM python:3.12-slim

# Create working directory
WORKDIR /app

# Copy dependencies and install
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

# Copy full source
COPY . .

# Run both services
CMD ["bash", "-c", "\
    python -m agentic_pipeline.content_updater.content_updater & \
    python -m agentic_pipeline.research_endpoint.research_endpoint \
"]
