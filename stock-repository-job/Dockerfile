FROM python:3.11-slim

# Install cron
RUN apt-get update && apt-get install -y cron

# Set working directory
WORKDIR /app

# Copy Python dependencies and install
COPY requirements.txt .
RUN pip install -r requirements.txt

# Copy your script
COPY . .

# Add a crontab file
COPY crontab /etc/cron.d/my-cron-job

# Give execution rights on the cron job file
RUN chmod 0644 /etc/cron.d/my-cron-job

# Apply cron job
RUN crontab /etc/cron.d/my-cron-job

# Create the log file to be able to run tail
RUN touch /var/log/cron.log

# Run the command on container startup
CMD python main.py && cron && tail -f /var/log/cron.log

