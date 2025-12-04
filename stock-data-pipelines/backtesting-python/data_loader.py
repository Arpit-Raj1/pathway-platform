import os
import glob
import pandas as pd
import numpy as np
import torch
from torch.utils.data import TensorDataset, DataLoader
from sklearn.preprocessing import StandardScaler

def analyze_class_distribution(y_train, y_test):
    def print_stats(y_data, name):
        y_int = y_data.astype(int)
        unique, counts = np.unique(y_int, return_counts=True)
        total = len(y_data)
        
        print(f"\n--- {name} Set Analysis ---")
        print(f"Total Samples: {total}")
        
        stats = dict(zip(unique, counts))
        count_0 = stats.get(0, 0)
        count_1 = stats.get(1, 0)
        
        print(f"Label 0 (Down/Neutral): {count_0} ({count_0/total:.2%})")
        print(f"Label 1 (Up Trend):     {count_1} ({count_1/total:.2%})")
        
        if count_0 > 0 and count_1 > 0:
            ratio = max(count_0, count_1) / min(count_0, count_1)
            if ratio > 2.0:
                print(f"⚠️ WARNING: Imbalanced classes! Ratio 1:{ratio:.1f}")
            else:
                print(f"✅ Class balance looks healthy.")
        else:
            print("⚠️ CRITICAL: One class is missing!")

    print_stats(y_train, "TRAIN")
    print_stats(y_test, "TEST")
    print("-" * 30)

def calculate_features(df):
    df = df.copy()
    
    df['sma_20'] = df['close'].rolling(window=20).mean()
    df['sma_60'] = df['close'].rolling(window=60).mean()
    
    # --- 2. MACD (12, 26, 9) ---
    ema_12 = df['close'].ewm(span=12, adjust=False).mean()
    ema_26 = df['close'].ewm(span=26, adjust=False).mean()
    df['macd'] = ema_12 - ema_26
    df['macd_signal'] = df['macd'].ewm(span=9, adjust=False).mean()
    
    # --- 3. RSI (14) ---
    delta = df['close'].diff()
    gain = (delta.where(delta > 0, 0)).rolling(window=14).mean()
    loss = (-delta.where(delta < 0, 0)).rolling(window=14).mean()
    rs = gain / loss
    df['rsi'] = 100 - (100 / (1 + rs))
    
    # --- 4. Bollinger Band Width (20, 2) ---
    bb_mean = df['close'].rolling(window=20).mean()
    bb_std = df['close'].rolling(window=20).std()
    bb_upper = bb_mean + (2 * bb_std)
    bb_lower = bb_mean - (2 * bb_std)
    # Handle division by zero edge case
    df['bb_width'] = (bb_upper - bb_lower) / (bb_mean + 1e-6)
    
    # --- 5. Z-Score of Returns (20) ---
    df['returns'] = df['close'].pct_change()
    ret_mean = df['returns'].rolling(window=20).mean()
    ret_std = df['returns'].rolling(window=20).std()
    df['z_score_ret20'] = (df['returns'] - ret_mean) / (ret_std + 1e-6)

    return df.dropna()

def calculate_features_dual(df):
    df = df.copy()
    if 'high' not in df.columns: df['high'] = df['close']
    if 'low' not in df.columns: df['low'] = df['close']

    # Shared
    df['sma_20'] = df['close'].rolling(window=20).mean()
    df['sma_60'] = df['close'].rolling(window=60).mean()
    ema_12 = df['close'].ewm(span=12, adjust=False).mean()
    ema_26 = df['close'].ewm(span=26, adjust=False).mean()
    df['macd'] = ema_12 - ema_26
    df['macd_signal'] = df['macd'].ewm(span=9, adjust=False).mean()
    delta = df['close'].diff()
    gain = (delta.where(delta > 0, 0)).rolling(window=14).mean()
    loss = (-delta.where(delta < 0, 0)).rolling(window=14).mean()
    rs = gain / loss
    df['rsi'] = 100 - (100 / (1 + rs))
    bb_mean = df['close'].rolling(window=20).mean()
    bb_std = df['close'].rolling(window=20).std()
    df['bb_width'] = ((bb_mean + 2*bb_std) - (bb_mean - 2*bb_std)) / (bb_mean + 1e-6)

    # Buy Specific
    df['returns'] = df['close'].pct_change()
    ret_mean = df['returns'].rolling(window=20).mean()
    ret_std = df['returns'].rolling(window=20).std()
    df['z_score_ret20'] = (df['returns'] - ret_mean) / (ret_std + 1e-6)

    # Sell Specific
    high_low = df['high'] - df['low']
    high_close = (df['high'] - df['close'].shift()).abs()
    low_close = (df['low'] - df['close'].shift()).abs()
    tr = pd.concat([high_low, high_close, low_close], axis=1).max(axis=1)
    atr = tr.rolling(window=14).mean()
    df['atr_ratio'] = atr / (tr.rolling(window=60).mean() + 1e-6)
    df['obv'] = (np.sign(df['close'].diff()) * df['volume']).fillna(0).cumsum()
    df['obv_slope'] = df['obv'].diff(5)
    df['skew_20'] = df['close'].rolling(window=20).skew()
    df['dist_sma20'] = (df['close'] - df['sma_20']) / (df['sma_20'] + 1e-6)

    return df.dropna().reset_index(drop=True)
