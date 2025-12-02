FROM python:3.12-slim

# Create working directory
WORKDIR /app

# Copy dependencies
COPY agentic-pipeline/requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

# Copy full source
COPY . .

# Run both services with logging enabled
CMD ["bash", "-c", "\
    echo 'Starting content_updater...' && \
    python -u -m agentic-pipeline.content_updater.content_updater & \
    echo 'Starting chatbot with uvicorn...' && \
    uvicorn agentic-pipeline.chatbot.chatbot:app --host 0.0.0.0 --port 8000 --reload & \
    wait"]

