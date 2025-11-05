FROM pathwaycom/pathway:latest

WORKDIR /app

COPY requirements.txt ./

RUN pip install --no-cache-dir -r requirements.txt

COPY . .

# Default to running bronze pipeline, can be overridden in docker-compose
CMD ["python", "bronze_pipeline.py"]
