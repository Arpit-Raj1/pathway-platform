import os
from kiteconnect import KiteConnect
from pymongo import MongoClient, UpdateOne
from datetime import datetime, timedelta
from dotenv import load_dotenv
import yaml

with open('config.yaml', 'r') as file:
    config = yaml.safe_load(file)


load_dotenv()

MONGODB_URI = os.getenv("MONGODB_URI")  
API_KEY = os.getenv("KITE_API_KEY")
ACCESS_TOKEN = os.getenv("KITE_ACCESS_TOKEN")

client = MongoClient(MONGODB_URI)
db = client.get_database()  
collection = db['stock_data']  

def fetch_and_store_daily(kite, stocks, date):
    for stock in stocks:
        print(f"Fetching {stock['symbol']} for {date}...")
        data = kite.historical_data(
            stock['token'], date.strftime("%Y-%m-%d"), date.strftime("%Y-%m-%d"), interval="day"
        )

        # Prepare bulk upsert operations
        operations = []
        for day_data in data:
            filter_doc = {'stock_symbol': stock['symbol'], 'date': day_data['date']}
            update_doc = {
                '$set': {
                    'open': day_data['open'],
                    'high': day_data['high'],
                    'low': day_data['low'],
                    'close': day_data['close'],
                    'volume': day_data['volume']
                }
            }
            operations.append(UpdateOne(filter_doc, update_doc, upsert=True))

        if operations:
            result = collection.bulk_write(operations)
            print(f"Upserted {result.upserted_count} and modified {result.modified_count} docs.")

    print(f"Data for {date} committed.")

def main():
    kite = KiteConnect(api_key=API_KEY)
    kite.set_access_token(ACCESS_TOKEN)

    stocks = config["stocks"]

    yesterday = datetime.now().date() - timedelta(days=1)
    fetch_and_store_daily(kite, stocks, yesterday)

if __name__ == "__main__":
    main()

