FROM pathwaycom/pathway:slim-latest

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1

# Set working directory
WORKDIR /app

# Install Python dependencies first to leverage layer caching
COPY requirements.txt /app/requirements.txt
RUN pip install --no-cache-dir -r /app/requirements.txt

COPY . .

# Default to running bronze pipeline, can be overridden in docker-compose
CMD ["python", "bronze_pipeline.py"]
