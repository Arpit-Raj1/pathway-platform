import os
import time
import yaml
from kiteconnect import KiteConnect
from datetime import datetime, timedelta
from pymongo import MongoClient, UpdateOne
from dotenv import load_dotenv

with open('config.yaml', 'r') as file:
    config = yaml.safe_load(file)


load_dotenv()

MONGODB_URI = os.getenv("HIST_MONGODB_URI") 
API_KEY = os.getenv("KITE_API_KEY")
ACCESS_TOKEN = os.getenv("KITE_ACCESS_TOKEN")

client = MongoClient(MONGODB_URI)
db = client['stock_database']  
collection = db['stock_data'] 

def fetch_and_store_historical(kite, stocks, start_date, end_date):
    for stock in stocks:
        print(f"Checking collection for {stock['symbol']}...")

        existing_count = collection.count_documents({'stock_symbol': stock['symbol']})

        if existing_count > 0:
            print(f"Collection already populated with {existing_count} documents for {stock['symbol']}. Clearing collection...")
            collection.delete_many({'stock_symbol': stock['symbol']})
        else:
            print(f"Collection is empty for {stock['symbol']}. Writing new data...")

        print(f"Fetching {stock['symbol']} from {start_date} to {end_date}...")
        try:
            data = kite.historical_data(
                stock['token'], start_date.strftime("%Y-%m-%d"), end_date.strftime("%Y-%m-%d"), interval="day"
            )
        except Exception as e:
            print(f"Error fetching {stock['symbol']}: {e}")
            time.sleep(2)
            continue
        print(f"Fetched {len(data)} records for {stock['symbol']}")

        if data:
            bulk_ops = []
            for day_data in data:
                doc = {
                    'stock_symbol': stock['symbol'],
                    'date': day_data['date'],
                    'open': day_data['open'],
                    'high': day_data['high'],
                    'low': day_data['low'],
                    'close': day_data['close'],
                    'volume': day_data['volume']
                }
                bulk_ops.append(UpdateOne({'stock_symbol': stock['symbol'], 'date': day_data['date']}, {'$set': doc}, upsert=True))

            if bulk_ops:
                result = collection.bulk_write(bulk_ops)
                print(f"Upserted {result.upserted_count} documents, Modified {result.modified_count} documents")
        time.sleep(2)

    print("Historical data fetching and storing complete.")

def main():
    kite = KiteConnect(api_key=API_KEY)
    kite.set_access_token(ACCESS_TOKEN)
    stocks = config["stocks"]
    end_date = datetime.now().date()
    start_date = end_date - timedelta(days=5*365)

    fetch_and_store_historical(kite, stocks, start_date, end_date)

if __name__ == "__main__":
    main()
