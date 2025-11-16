import pathway as pw
import logging
import os
import json
from datetime import datetime
from pymongo import MongoClient
from dotenv import load_dotenv

load_dotenv()

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s - %(levelname)s - %(message)s"
)
logger = logging.getLogger(__name__)

MONGODB_URI = os.getenv("MONGODB_URI")
client = MongoClient(MONGODB_URI)
db = client['tick_database']
tick_collection = db['tick_data']

@pw.udf
def write_tick(symbol, price, volume, timestamp):
    try:
        if isinstance(timestamp, str):
            tick_time = datetime.fromisoformat(timestamp)
        elif isinstance(timestamp, (int, float)):
            tick_time = datetime.fromtimestamp(timestamp)
        else:
            tick_time = timestamp  
        
        document = {
            "symbol": symbol,
            "price": price,
            "volume": volume,
            "timestamp": tick_time
        }
        
        tick_collection.insert_one(document)
        logger.info(f"Inserted tick data for {symbol}: price={price}, volume={volume}, timestamp={timestamp}")
    except Exception as e:
        logger.error(f"Failed to insert tick data: {e}")

