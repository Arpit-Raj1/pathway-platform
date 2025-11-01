import asyncio
import logging
import json
import yaml
import os
from client.finnhub_client import FinnhubRealtimeClient
from kafka import KafkaProducer

with open('config.yaml', 'r') as file:
    config = yaml.safe_load(file)

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s - %(levelname)s - %(message)s"
)
logger = logging.getLogger(__name__)

producer = KafkaProducer(bootstrap_servers=os.environ.get('KAFKA_BROKER'),value_serializer=lambda v: json.dumps(v).encode('utf-8'))

logger.info(f"Kafka broker: {os.environ.get('KAFKA_BROKER')}")

async def stream_updates():
    client = FinnhubRealtimeClient(producer, config)

    try:
        await client.connect()

        stocks_to_monitor = config["stocks_to_monitor"]
        for stock in stocks_to_monitor:
            await client.subscribe(stock)
            await asyncio.sleep(0.5)  

        logger.info("Listening for real-time data (press Ctrl+C to stop)...")
        await client.listen()

    except KeyboardInterrupt:
        logger.info("\nShutting down...")
    except Exception as e:
        logger.error(f"Error: {e}")
    finally:
        await client.disconnect()


if __name__ == "__main__":
    asyncio.run(stream_updates())

