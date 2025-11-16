import os
from kiteconnect import KiteConnect
from datetime import datetime, timedelta
from pymongo import MongoClient, UpdateOne
from dotenv import load_dotenv

load_dotenv()

MONGODB_URI = os.getenv("HIST_MONGODB_URI") 
API_KEY = os.getenv("KITE_API_KEY")
ACCESS_TOKEN = os.getenv("KITE_ACCESS_TOKEN")

client = MongoClient(MONGODB_URI)
db = client['stock_database']  
collection = db['stock_data'] 

def fetch_and_store_historical(kite, stocks, start_date, end_date):
    for stock in stocks:
        print(f"Fetching {stock['symbol']} from {start_date} to {end_date}...")
        data = kite.historical_data(
            stock['token'], start_date.strftime("%Y-%m-%d"), end_date.strftime("%Y-%m-%d"), interval="day"
        )
        print(data)
        print(f"Fetched {len(data)} records for {stock['symbol']}")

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
            print(f"Upserted {result.upserted_count} documents, Modified {result.modified_count} documents")

    print("Historical data fetching and storing complete.")

def main():
    kite = KiteConnect(api_key=API_KEY)
    kite.set_access_token(ACCESS_TOKEN)

    stocks = [
        {"token": 2953217, "symbol": "INFY"},
    ]

    end_date = datetime.now().date()
    start_date = end_date - timedelta(days=5*365)

    fetch_and_store_historical(kite, stocks, start_date, end_date)

if __name__ == "__main__":
    main()
