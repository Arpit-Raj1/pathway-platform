import os
import json
import logging
import math
import joblib
import torch
import time
import numpy as np
from collections import deque, defaultdict
from confluent_kafka import Consumer, Producer

from models.definitions.gru import OptimizedStockGRU

# --- Configuration ---
KAFKA_BROKER = os.environ.get('KAFKA_BROKER', 'localhost:9092')
INPUT_TOPIC = "indicators_stock_data"
OUTPUT_TOPIC = "gold_stock_data"
MODEL_PATH = "models/weights/best_stock_gru.pth"
TRAINED_MODEL_PATH = "models/weights/best_stock_gru_increment.pth"
SCALER_PATH = "models/scalers/data_scaler.pkl"

FEATURE_COLS = ['close', 'volume', 'macd', 'macd_signal', 'rsi_14',
                'bb_width', 'z_score_ret_20', 'sma_20', 'sma_60']

SEQ_LENGTH = 60
LABEL_LOOKAHEAD = 20
THRESHOLD = 0.55
BATCH_SIZE = 32
DEVICE = torch.device("cuda" if torch.cuda.is_available() else "cpu")

logging.basicConfig(level=logging.INFO, format="%(asctime)s - %(levelname)s - %(message)s")
logger = logging.getLogger(__name__)

def clamp(value, min, max):
    if value < min:
        return min
    elif value > max:
        return max
    return value

def calculate_ta_sentiment(data):
    score = 0
    max_possible_score = 4.0
    
    macd = data.get('macd', 0)
    signal = data.get('macd_signal', 0)
    if macd > signal: score += 1
    elif macd < signal: score -= 1

    rsi = data.get('rsi_14', 50)
    if rsi > 60: score += 1  
    elif rsi < 40: score -= 1

    sma_20 = data.get('sma_20', 0)
    sma_60 = data.get('sma_60', 0)
    if sma_20 > sma_60: score += 1
    elif sma_20 < sma_60: score -= 1

    close = data.get('close', 0)
    if close > sma_20: score += 1
    elif close < sma_20: score -= 1

    normalized_score = (score + max_possible_score) / (max_possible_score * 2)
    
    return clamp(normalized_score, 0.0, 1.0)

class TrainingService:
    def __init__(self):
        self.model = OptimizedStockGRU(num_features=len(FEATURE_COLS)).to(DEVICE)
        if os.path.exists(TRAINED_MODEL_PATH):
            self.model.load_state_dict(torch.load(TRAINED_MODEL_PATH, map_location=DEVICE, weights_only=True))
        else:
            self.model.load_state_dict(torch.load(MODEL_PATH, map_location=DEVICE, weights_only=True))
        self.model.train()
        self.optimizer = torch.optim.AdamW(self.model.parameters(), lr=1e-5)
        self.criterion = torch.nn.BCEWithLogitsLoss()
        self.counter = 0

    def train_batch(self, batch_X, batch_y):
        self.model.train()
        batch_X, batch_y = batch_X.to(DEVICE), batch_y.to(DEVICE).unsqueeze(1)
        self.optimizer.zero_grad()
        loss = self.criterion(self.model(batch_X), batch_y)
        loss.backward()
        torch.nn.utils.clip_grad_norm_(self.model.parameters(), 1.0)
        self.optimizer.step()
        
        self.counter += 1
        if self.counter % 10 == 0:
            torch.save(self.model.state_dict(), TRAINED_MODEL_PATH)
        return loss.item()

class InferenceService:
    def __init__(self):
        self.scaler = joblib.load(SCALER_PATH)
        self.model = OptimizedStockGRU(num_features=len(FEATURE_COLS)).to(DEVICE)
        self.model.load_state_dict(torch.load(MODEL_PATH, map_location=DEVICE, weights_only=True))
        self.model.eval()

    def scale_row(self, row):
        return self.scaler.transform(np.array(row).reshape(1, -1)).flatten()

    def predict(self, batch_tensor):
        with torch.no_grad():
            return torch.sigmoid(self.model(batch_tensor.to(DEVICE))).cpu().numpy().flatten()

class StreamProcessor:
    def __init__(self, inference_service):
        self.inf_service = inference_service
        self.seq_buffers = defaultdict(lambda: deque(maxlen=SEQ_LENGTH))
        self.pending_training = defaultdict(deque)        
        self.price_history = defaultdict(lambda: deque(maxlen=LABEL_LOOKAHEAD))

    def process_tick(self, data):
        ticker = data.get('ticker')
        current_close = data.get('close')
        
        if not ticker or current_close is None: return None, None
        try:
            row = [data.get(c, 0.0) for c in FEATURE_COLS]
            scaled_row = self.inf_service.scale_row(row)
        except: return None, None
        self.seq_buffers[ticker].append(scaled_row)
        self.price_history[ticker].append(current_close)
        inference_input = None
        training_sample = None
        if len(self.seq_buffers[ticker]) == SEQ_LENGTH:
            inference_input = np.array(self.seq_buffers[ticker])            
            self.pending_training[ticker].append({
                'features': inference_input,
                'entry_price': current_close
            })

        if len(self.price_history[ticker]) == LABEL_LOOKAHEAD and len(self.pending_training[ticker]) >= LABEL_LOOKAHEAD:
            oldest_record = self.pending_training[ticker].popleft()            
            future_sma = sum(self.price_history[ticker]) / LABEL_LOOKAHEAD            
            label = 1.0 if future_sma > oldest_record['entry_price'] else 0.0
            training_sample = (oldest_record['features'], label)

        return inference_input, training_sample


def main():
    consumer = Consumer({
        'bootstrap.servers': KAFKA_BROKER, 'group.id': 'stock-live-learner',
        'auto.offset.reset': 'latest', 'enable.auto.commit': False
    })
    consumer.subscribe([INPUT_TOPIC])
    producer = Producer({'bootstrap.servers': KAFKA_BROKER})

    inf_service = InferenceService()
    train_service = TrainingService()
    processor = StreamProcessor(inf_service)

    inf_batch_X = []
    inf_batch_meta = []
    
    train_batch_X = []
    train_batch_y = []

    logger.info("Starting Delayed Labeling Pipeline...")

    try:
        while True:
            msgs = consumer.consume(num_messages=50, timeout=0.1)
            for msg in msgs:
                if msg.error(): continue
                
                data = json.loads(msg.value().decode('utf-8'))
                
                inf_input, train_sample = processor.process_tick(data)

                if inf_input is not None:
                    inf_batch_X.append(inf_input)
                    inf_batch_meta.append(data)

                if train_sample is not None:
                    train_batch_X.append(train_sample[0])
                    train_batch_y.append(train_sample[1])

            if len(inf_batch_X) >= BATCH_SIZE:
                probs = inf_service.predict(torch.tensor(np.stack(inf_batch_X), dtype=torch.float32))
                
                for i, prob in enumerate(probs):
                    meta = inf_batch_meta[i]
                    action = "BUY" if prob > THRESHOLD else "HOLD"
                    ta_score = calculate_ta_sentiment(meta)
                    res = {
                        "ticker": meta.get('ticker'),
                        "action": action, 
                        "buy_confidence": clamp((0.7 - float(prob)) / 0.7, 0, 1),
                        "price": meta.get('close'),
                        "ta_score": ta_score,
                        "timestamp": meta.get('timestamp_ms')
                    }
                    producer.produce(OUTPUT_TOPIC, key=meta.get('ticker'), value=json.dumps(res))
                
                producer.poll(0)
                inf_batch_X = []
                inf_batch_meta = []
                consumer.commit()

            # if len(train_batch_X) >= BATCH_SIZE:
            #     loss = train_service.train_batch(
            #         torch.tensor(np.stack(train_batch_X), dtype=torch.float32),
            #         torch.tensor(train_batch_y, dtype=torch.float32)
            #     )
            #     logger.info(f"Updated Model Weights | Loss: {loss:.4f} | Samples: {len(train_batch_X)}")
                
            #     train_batch_X = []
            #     train_batch_y = []

    except KeyboardInterrupt:
        pass
    finally:
        consumer.close()

if __name__ == "__main__":
    main()