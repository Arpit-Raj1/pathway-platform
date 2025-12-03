"""
GDELT Data Fetcher Service

Polls GDELT 2.0 API every 15 minutes for new events and publishes to Kafka.
GDELT 2.0 updates every 15 minutes with new events from global news sources.
"""

import os
import time
import logging
import requests
import yaml
import zipfile
import io
from datetime import datetime
from typing import Optional, List, Dict
from confluent_kafka import Producer
import json

logging.basicConfig(
    level=logging.INFO, format="%(asctime)s - %(name)s - %(levelname)s - %(message)s"
)
logger = logging.getLogger(__name__)


class GDELTFetcher:
    """Fetches GDELT 2.0 data and publishes to Kafka"""

    def __init__(self, config_path: str = "config.yaml"):
        with open(config_path, "r") as file:
            self.config = yaml.safe_load(file)

        self.kafka_broker = os.environ.get(
            "KAFKA_BROKER", self.config["kafka"]["broker"]
        )
        self.raw_topic = os.environ.get(
            "RAW_GDELT_TOPIC", self.config["kafka"]["raw_topic"]
        )
        self.poll_interval = self.config["gdelt"]["poll_interval"]
        self.update_url = self.config["gdelt"]["update_url"]

        # Kafka producer
        self.producer = Producer(
            {
                "bootstrap.servers": self.kafka_broker,
                "compression.type": "gzip",
                "max.in.flight.requests.per.connection": 1,
            }
        )

        self.last_processed_file = None
        logger.info(f"GDELT Fetcher initialized. Kafka broker: {self.kafka_broker}")

    def get_latest_update_info(self) -> Optional[Dict[str, str]]:
        """
        Fetch the latest update information from GDELT.
        Returns dict with file URLs or None if unavailable.
        """
        try:
            response = requests.get(self.update_url, timeout=30)
            response.raise_for_status()

            # Parse the lastupdate.txt file
            # Format: size hash url
            lines = response.text.strip().split("\n")

            update_info = {}
            for line in lines:
                parts = line.split()
                if len(parts) >= 3:
                    url = parts[2]
                    if "export.CSV.zip" in url:
                        update_info["events"] = url
                    elif "mentions.CSV.zip" in url:
                        update_info["mentions"] = url
                    elif "gkg.csv.zip" in url:
                        update_info["gkg"] = url

            return update_info if update_info else None

        except Exception as e:
            logger.error(f"Error fetching GDELT update info: {e}")
            return None

    def download_and_parse_events(self, url: str) -> List[Dict]:
        """
        Download GDELT events CSV file and parse it.
        Returns list of event dictionaries.
        """
        try:
            logger.info(f"Downloading GDELT data from: {url}")
            response = requests.get(url, timeout=120)
            response.raise_for_status()

            # Extract ZIP file
            with zipfile.ZipFile(io.BytesIO(response.content)) as z:
                # GDELT files have .export.CSV extension
                csv_filename = [name for name in z.namelist() if name.endswith(".CSV")][
                    0
                ]
                csv_content = z.read(csv_filename).decode("utf-8")

            # Parse CSV (tab-delimited)
            events = []
            lines = csv_content.strip().split("\n")

            # GDELT 2.0 has 61 fields
            field_names = [
                "GLOBALEVENTID",
                "SQLDATE",
                "MonthYear",
                "Year",
                "FractionDate",
                "Actor1Code",
                "Actor1Name",
                "Actor1CountryCode",
                "Actor1KnownGroupCode",
                "Actor1EthnicCode",
                "Actor1Religion1Code",
                "Actor1Religion2Code",
                "Actor1Type1Code",
                "Actor1Type2Code",
                "Actor1Type3Code",
                "Actor2Code",
                "Actor2Name",
                "Actor2CountryCode",
                "Actor2KnownGroupCode",
                "Actor2EthnicCode",
                "Actor2Religion1Code",
                "Actor2Religion2Code",
                "Actor2Type1Code",
                "Actor2Type2Code",
                "Actor2Type3Code",
                "IsRootEvent",
                "EventCode",
                "EventBaseCode",
                "EventRootCode",
                "QuadClass",
                "GoldsteinScale",
                "NumMentions",
                "NumSources",
                "NumArticles",
                "AvgTone",
                "Actor1Geo_Type",
                "Actor1Geo_FullName",
                "Actor1Geo_CountryCode",
                "Actor1Geo_ADM1Code",
                "Actor1Geo_ADM2Code",
                "Actor1Geo_Lat",
                "Actor1Geo_Long",
                "Actor1Geo_FeatureID",
                "Actor2Geo_Type",
                "Actor2Geo_FullName",
                "Actor2Geo_CountryCode",
                "Actor2Geo_ADM1Code",
                "Actor2Geo_ADM2Code",
                "Actor2Geo_Lat",
                "Actor2Geo_Long",
                "Actor2Geo_FeatureID",
                "ActionGeo_Type",
                "ActionGeo_FullName",
                "ActionGeo_CountryCode",
                "ActionGeo_ADM1Code",
                "ActionGeo_ADM2Code",
                "ActionGeo_Lat",
                "ActionGeo_Long",
                "ActionGeo_FeatureID",
                "DATEADDED",
                "SOURCEURL",
            ]

            # Define field types for proper conversion
            int_fields = {
                "GLOBALEVENTID",
                "SQLDATE",
                "MonthYear",
                "Year",
                "IsRootEvent",
                "QuadClass",
                "NumMentions",
                "NumSources",
                "NumArticles",
                "Actor1Geo_Type",
                "Actor2Geo_Type",
                "ActionGeo_Type",
                "DATEADDED",
            }
            float_fields = {
                "FractionDate",
                "GoldsteinScale",
                "AvgTone",
                "Actor1Geo_Lat",
                "Actor1Geo_Long",
                "Actor2Geo_Lat",
                "Actor2Geo_Long",
                "ActionGeo_Lat",
                "ActionGeo_Long",
            }

            for line in lines:
                if not line.strip():
                    continue

                fields = line.split("\t")
                if len(fields) != len(field_names):
                    logger.warning(f"Skipping malformed line with {len(fields)} fields")
                    continue

                # Create event dictionary with proper type conversion
                event = {}
                for i, field_name in enumerate(field_names):
                    value = fields[i].strip() if fields[i] else None

                    # Convert empty strings to None
                    if not value:
                        event[field_name] = None
                    # Convert to appropriate type
                    elif field_name in int_fields:
                        try:
                            event[field_name] = int(value)
                        except (ValueError, TypeError):
                            event[field_name] = None
                    elif field_name in float_fields:
                        try:
                            event[field_name] = float(value)
                        except (ValueError, TypeError):
                            event[field_name] = None
                    else:
                        event[field_name] = value

                events.append(event)

            logger.info(f"Parsed {len(events)} events from GDELT")
            return events

        except Exception as e:
            logger.error(f"Error downloading/parsing GDELT data: {e}")
            return []

    def publish_to_kafka(self, events: List[Dict]) -> int:
        """
        Publish events to Kafka topic.
        Returns number of successfully published events.
        """
        published = 0
        for event in events:
            try:
                self.producer.produce(
                    self.raw_topic,
                    key=str(event.get("GLOBALEVENTID", "")).encode("utf-8"),
                    value=json.dumps(event).encode("utf-8"),
                )
                published += 1

                # Periodically flush
                if published % 1000 == 0:
                    self.producer.flush()
                    logger.info(f"Published {published} events so far...")
                    # return published

            except Exception as e:
                logger.error(
                    f"Error publishing event {event.get('GLOBALEVENTID')}: {e}"
                )

        # Final flush
        self.producer.flush()
        logger.info(f"Successfully published {published}/{len(events)} events to Kafka")
        return published

    def run(self):
        """Main loop - poll GDELT every 15 minutes and publish new data"""
        logger.info("Starting GDELT fetcher service...")
        logger.info(f"Polling interval: {self.poll_interval} seconds")

        while True:
            try:
                # Get latest update info
                update_info = self.get_latest_update_info()

                if not update_info or "events" not in update_info:
                    logger.warning("No event data available in latest update")
                    time.sleep(self.poll_interval)
                    continue

                events_url = update_info["events"]

                # Check if this is a new file
                if events_url == self.last_processed_file:
                    logger.info("No new data available, waiting for next update...")
                    time.sleep(self.poll_interval)
                    continue

                logger.info(f"New GDELT data available: {events_url}")

                # Download and parse events
                events = self.download_and_parse_events(events_url)

                if events:
                    # Publish to Kafka
                    published = self.publish_to_kafka(events)

                    if published > 0:
                        self.last_processed_file = events_url
                        logger.info(f"Successfully processed update: {events_url}")

                # Wait for next update
                logger.info(f"Waiting {self.poll_interval} seconds for next update...")
                time.sleep(self.poll_interval)

            except KeyboardInterrupt:
                logger.info("Shutting down GDELT fetcher...")
                break
            except Exception as e:
                logger.error(f"Error in main loop: {e}")
                time.sleep(60)  # Wait a minute before retrying


if __name__ == "__main__":
    fetcher = GDELTFetcher()
    fetcher.run()
