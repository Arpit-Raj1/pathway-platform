import os
import json
import logging
import joblib
import torch
import time
import numpy as np
from collections import deque, defaultdict
from confluent_kafka import Consumer, Producer

from models.definitions.gru import OptimizedStockGRU

KAFKA_BROKER = os.environ.get('KAFKA_BROKER', 'localhost:9092')
INPUT_TOPIC = "signals_stock_data"
OUTPUT_TOPIC = "gold_stock_data"
MODEL_PATH = "models/weights/best_stock_gru.pth"
SCALER_PATH = "models/scalers/data_scaler.pkl"

FEATURE_COLS = ['close', 'volume', 'macd', 'macd_signal', 'rsi_14',
                'bb_width', 'z_score_ret20', 'sma_20', 'sma_60']

SEQ_LENGTH = 60
THRESHOLD = 0.55
BATCH_SIZE = 32       
MAX_WAIT_TIME = 0.1
DEVICE = torch.device("cuda" if not torch.cuda.is_available() else "cpu")

logging.basicConfig(level=logging.INFO, format="%(asctime)s - %(levelname)s - %(message)s")
logger = logging.getLogger(__name__)

def wait_for_topic(consumer, topic_name):
    logger.info(f"Waiting for topic '{topic_name}'...")
    while True:
        try:
            cluster_metadata = consumer.list_topics(timeout=10)
            if topic_name in cluster_metadata.topics:
                logger.info(f"Topic '{topic_name}' found!")
                break
            else:
                logger.warning(f"Topic '{topic_name}' not found. Retrying...")
                time.sleep(5)
        except Exception as e:
            logger.error(f"Broker Error: {e}")
            time.sleep(5)

class InferenceService:
    def __init__(self):
        logger.info(f"Setting up Inference Service on {DEVICE}...")
        self.scaler = joblib.load(SCALER_PATH)
        self.model = OptimizedStockGRU(num_features=len(FEATURE_COLS)).to(DEVICE)
        self.model.load_state_dict(torch.load(MODEL_PATH, map_location=DEVICE, weights_only=True))
        self.model.eval()
        logger.info("Model loaded.")

    def scale_single_row(self, row_values):
        row_reshaped = np.array(row_values).reshape(1, -1)
        scaled_row = self.scaler.transform(row_reshaped)
        return scaled_row.flatten()

    def predict_batch(self, batch_tensor):
        with torch.no_grad():
            st = time.time()
            batch_tensor = batch_tensor.to(DEVICE)
            
            output = self.model(batch_tensor)
            
            probs = torch.sigmoid(output).cpu().numpy().flatten()
            return probs, (time.time() - st)*1000

class StreamProcessor:
    def __init__(self, inference_service):
        self.inference_service = inference_service
        self.buffers = defaultdict(lambda: deque(maxlen=SEQ_LENGTH))
        self.last_timestamps = {}

    def process_tick(self, data):
        ticker = data.get('ticker')
        if not ticker: return None

        current_ts = data.get('timestamp_ms', 0)
            
        self.last_timestamps[ticker] = current_ts

        try:
            row_values = [data.get(col, 0.0) for col in FEATURE_COLS]
        except ValueError:
            return None

        try:
            scaled_row = self.inference_service.scale_single_row(row_values)
        except Exception:
            return None

        self.buffers[ticker].append(scaled_row)

        if len(self.buffers[ticker]) == SEQ_LENGTH:
            return np.array(self.buffers[ticker])
        
        return None
def main():
    consumer = Consumer({
        'bootstrap.servers': KAFKA_BROKER,
        'group.id': 'gold-stock-batch-pipeline',
        'auto.offset.reset': 'latest',
        'enable.auto.commit': False 
    })

    wait_for_topic(consumer, INPUT_TOPIC)
    consumer.subscribe([INPUT_TOPIC])
    producer = Producer({'bootstrap.servers': KAFKA_BROKER})

    try:
        inference_service = InferenceService()
        processor = StreamProcessor(inference_service)
    except Exception as e:
        logger.fatal(f"Failed to initialize: {e}")
        return

    logger.info(f"Running Batch Inference (Size={BATCH_SIZE})")

    batch_data = []
    batch_metadata = []

    try:
        while True:
            msgs = consumer.consume(num_messages=100, timeout=0.1)

            for msg in msgs:
                if msg.error():
                    continue

                try:
                    data = json.loads(msg.value().decode('utf-8'))
                    
                    window_array = processor.process_tick(data)

                    if window_array is not None:
                        batch_data.append(window_array)
                        batch_metadata.append({
                            "ticker": data.get('ticker') or data.get('symbol'),
                            "price": data.get('close'),
                            "timestamp": data.get('timestamp_ms')
                        })

                except Exception as e:
                    logger.error(f"Parse error: {e}")

            current_batch_size = len(batch_data)

            if current_batch_size >= BATCH_SIZE or current_batch_size > 0:
                batch_tensor = torch.tensor(np.stack(batch_data), dtype=torch.float32)
                probs, time = inference_service.predict_batch(batch_tensor)

                logger.info(f"Done processing of {len(batch_data)} in {time}ms")
                
                for i, prob in enumerate(probs):
                    meta = batch_metadata[i]
                    ticker = meta['ticker']
                    action = "BUY" if prob > THRESHOLD else "HOLD"

                    # if action == "BUY":
                    #     logger.info(f"BUY: {ticker} | Conf: {prob:.4f}")

                    output_payload = {
                        "ticker": ticker,
                        "action": action,
                        "confidence": float(prob),
                        "price": meta['price'],
                        "timestamp": meta['timestamp']
                    }

                    producer.produce(OUTPUT_TOPIC, key=ticker, value=json.dumps(output_payload))

                producer.poll(0)
                batch_data = []
                batch_metadata = []
                consumer.commit()

    except KeyboardInterrupt:
        pass
    finally:
        consumer.close()

if __name__ == "__main__":
    main()