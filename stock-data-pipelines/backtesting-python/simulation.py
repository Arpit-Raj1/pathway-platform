import torch
import torch.nn as nn
import pandas as pd
import numpy as np
import plotly.graph_objects as go
from plotly.subplots import make_subplots
import os
import joblib 
from tqdm import tqdm
import glob
from numpy.lib.stride_tricks import sliding_window_view

from models.definitions.gru import OptimizedStockGRU
from data_loader import calculate_features, calculate_features_dual


def run_strategy_simulation(
    ticker, 
    model_class, # Pass the class object (e.g., OptimizedStockGRU)
    model_path, 
    scaler_path, 
    seq_length=60,
    threshold=0.55,
    initial_capital=100000,
    trailing_stop_pct=0.015,
    hard_stop_loss=0.01,
    max_hold_time=20
):
    # 1. SETUP
    FEATURE_COLS = ['close', 'volume', 'macd', 'macd_signal', 'rsi', 
                    'bb_width', 'z_score_ret20', 'sma_20', 'sma_60']
    
    device = torch.device("cuda" if torch.cuda.is_available() else "cpu")
    
    # 2. LOAD DATA & SCALER
    if not os.path.exists(scaler_path):
        print(f"CRITICAL ERROR: Scaler not found at {scaler_path}")
        return None
    scaler = joblib.load(scaler_path)

    print(f"Loading data for {ticker}...")
    meso_path = f"historical_data/{ticker}_meso.csv"
    
    if not os.path.exists(meso_path):
        print(f"Error: {ticker} file not found at {meso_path}")
        return None

    df = pd.read_csv(meso_path, parse_dates=['date'])
    df = calculate_features(df)
    df = df.dropna().reset_index(drop=True)
    
    try:
        data_values = df[FEATURE_COLS].values
    except KeyError as e:
        print(f"Error: Missing columns. {e}")
        return None

    scaled_data = scaler.transform(data_values)

    # 3. LOAD MODEL
    model = model_class(
        num_features=len(FEATURE_COLS),
    ).to(device)
    
    try:
        model.load_state_dict(torch.load(model_path, map_location=device, weights_only=True))
    except Exception as e:
        print(f"Error loading model weights: {e}")
        return None

    model.eval()
    
    # 4. INFERENCE LOOP
    valid_dates = []
    valid_closes = []
    probabilities = [] 
    
    print(f"Running inference on {len(scaled_data)} rows...")
    
    with torch.no_grad():
        for i in tqdm(range(len(scaled_data) - seq_length)):
            seq = scaled_data[i : i+seq_length]
            seq_tensor = torch.tensor(seq, dtype=torch.float32).unsqueeze(0).to(device)
            output = model(seq_tensor)
            prob = torch.sigmoid(output).item()
            probabilities.append(prob)
            
            current_idx = i + seq_length
            valid_dates.append(df['date'].iloc[current_idx])
            valid_closes.append(df['close'].iloc[current_idx])

    print("\nStarting Wallet Simulation...")
    
    balance = initial_capital
    shares = 0
    in_position = False
    entry_price = 0.0
    highest_price = 0.0        
    entry_idx = 0
    
    buy_x, buy_y = [], []
    sell_win_x, sell_win_y = [], []
    sell_loss_x, sell_loss_y = [], []
    balance_history = []
    
    # Lists to track trade details for metrics
    trades_pnl = []
    
    for i in range(len(valid_closes)):
        price = valid_closes[i]
        date = valid_dates[i]
        prob = probabilities[i]
        
        if in_position:
            if price > highest_price:
                highest_price = price
            
            pct_change_from_entry = (price - entry_price) / entry_price
            drop_from_peak = (highest_price - price) / highest_price
            steps_held = i - entry_idx
            
            sell_signal = False
            
            # Sell Logic
            if drop_from_peak >= trailing_stop_pct:
                sell_signal = True
            elif pct_change_from_entry <= -hard_stop_loss:
                sell_signal = True
            elif steps_held >= max_hold_time:
                sell_signal = True
                
            if sell_signal:
                revenue = shares * price
                balance = revenue 
                profit = revenue - (shares * entry_price)
                trades_pnl.append(profit)
                
                if profit > 0:
                    sell_win_x.append(date)
                    sell_win_y.append(price)
                else:
                    sell_loss_x.append(date)
                    sell_loss_y.append(price)
                
                in_position = False
                shares = 0
        
        else: 
            if prob > threshold:
                in_position = True
                entry_price = price
                highest_price = price
                entry_idx = i
                shares = balance / price
                
                buy_x.append(date)
                buy_y.append(price)
        
        current_val = (shares * price) if in_position else balance
        balance_history.append(current_val)

    equity_df = pd.DataFrame({'date': valid_dates, 'balance': balance_history})
    equity_df.set_index('date', inplace=True)
    
    initial_bal = initial_capital
    final_bal = balance_history[-1]
    total_return_pct = ((final_bal - initial_bal) / initial_bal) * 100
    
    equity_df['peak'] = equity_df['balance'].cummax()
    equity_df['drawdown'] = (equity_df['balance'] - equity_df['peak']) / equity_df['peak']
    max_drawdown = equity_df['drawdown'].min() # This will be negative (e.g., -0.05 for 5% drop)
    
    days_duration = (valid_dates[-1] - valid_dates[0]).days
    if days_duration > 0:
        cagr = ((final_bal / initial_bal) ** (365 / days_duration)) - 1
    else:
        cagr = 0.0

    equity_df['pct_change'] = equity_df['balance'].pct_change()
    
    daily_returns = equity_df['balance'].resample('D').last().pct_change().dropna()
    mean_daily_ret = daily_returns.mean()
    std_daily_ret = daily_returns.std()
    
    if std_daily_ret != 0:
        sharpe_ratio = (mean_daily_ret / std_daily_ret) * np.sqrt(252)
    else:
        sharpe_ratio = 0.0
        
    calmar_ratio = 0.0
    if max_drawdown != 0:
        calmar_ratio = cagr / abs(max_drawdown)
    total_trades = len(sell_win_x) + len(sell_loss_x)
    win_rate = (len(sell_win_x) / total_trades * 100) if total_trades > 0 else 0

    return {
        "final_balance": final_bal,
        "roi": total_return_pct,
        "sharpe": sharpe_ratio,
        "mdd": max_drawdown,
        "win_rate": win_rate,
        "buy_x": buy_x,
        "buy_y": buy_y,
        "sell_win_x": sell_win_x,
        "sell_win_y": sell_win_y,
        "sell_loss_x": sell_loss_x,
        "sell_loss_y": sell_loss_y,
        "confidence": probabilities,
        "dates": valid_dates,
        "valid_closes": valid_closes,
        "wallet": balance_history
    }
def run_dual_strategy_simulation(
    ticker, 
    buy_model_class, 
    sell_model_class,
    buy_model_path, 
    sell_model_path,
    buy_scaler_path, 
    sell_scaler_path,
    buy_features,
    sell_features,
    seq_length=60,
    buy_threshold=0.5,
    sell_threshold=0.525, 
    initial_capital=100000,
    trailing_stop_pct=0.05,
    hard_stop_loss=0.05,
    batch_size=1024
):
    device = torch.device("cuda" if torch.cuda.is_available() else "cpu")
    print(f"Running Dual Strategy on {ticker} ({device})...")

    # --- 1. Validation & Loading ---
    if not os.path.exists(buy_scaler_path) or not os.path.exists(sell_scaler_path):
        print("CRITICAL: Scalers not found.")
        return None

    buy_scaler = joblib.load(buy_scaler_path)
    sell_scaler = joblib.load(sell_scaler_path)

    meso_path = f"historical_data/{ticker}_meso.csv"
    if not os.path.exists(meso_path):
        print(f"Error: {ticker} file not found.")
        return None

    df = pd.read_csv(meso_path, parse_dates=['date'])
    
    # Ensure features are calculated
    try:
        df = calculate_features_dual(df)
    except NameError:
        print("Error: calculate_features_dual function is missing.")
        return None
    
    if len(df) < seq_length + 20:
        print("Not enough data.")
        return None

    try:
        buy_X = buy_scaler.transform(df[buy_features].values)
        sell_X = sell_scaler.transform(df[sell_features].values)
    except KeyError as e:
        print(f"Missing columns in dataframe: {e}")
        return None

    # --- 2. Model Setup ---
    buy_model = buy_model_class(num_features=len(buy_features)).to(device)
    sell_model = sell_model_class(num_features=len(sell_features), hidden_size=128, dense_size=64, num_heads=4).to(device)

    try:
        buy_model.load_state_dict(torch.load(buy_model_path, map_location=device, weights_only=True))
        sell_model.load_state_dict(torch.load(sell_model_path, map_location=device, weights_only=True))
    except Exception as e:
        print(f"Error loading models: {e}")
        return None

    buy_model.eval()
    sell_model.eval()

    # --- 3. Inference (Optimized) ---
    print("Generating Signals...")
    
    # Create windows (Features need to be transposed for LSTM/GRU input: [Batch, Seq, Feat])
    buy_sequences = sliding_window_view(buy_X, window_shape=seq_length, axis=0).transpose(0, 2, 1)
    sell_sequences = sliding_window_view(sell_X, window_shape=seq_length, axis=0).transpose(0, 2, 1)

    buy_probs = []
    sell_probs = []

    with torch.no_grad():
        num_sequences = len(buy_sequences)
        for i in tqdm(range(0, num_sequences, batch_size)):
            b_batch = torch.tensor(buy_sequences[i:i+batch_size], dtype=torch.float32).to(device)
            s_batch = torch.tensor(sell_sequences[i:i+batch_size], dtype=torch.float32).to(device)
            
            # API FIX 1: Convert to list immediately to avoid float32 issues later
            b_out = torch.sigmoid(buy_model(b_batch)).cpu().numpy().flatten().tolist()
            s_out = torch.sigmoid(sell_model(s_batch)).cpu().numpy().flatten().tolist()
            
            buy_probs.extend(b_out)
            sell_probs.extend(s_out)

    # --- 4. Align Data ---
    valid_idx_start = seq_length
    limit = min(len(df) - valid_idx_start, len(buy_probs))

    # Slice Lists
    buy_probs = buy_probs[:limit]
    sell_probs = sell_probs[:limit]

    # API FIX 2: Convert Dates to Strings and Closes to standard Floats (Vectorized)
    # This is much faster than appending in a loop
    valid_dates = df['date'].iloc[valid_idx_start : valid_idx_start+limit].dt.strftime('%Y-%m-%d %H:%M:%S').tolist()
    valid_closes = df['close'].iloc[valid_idx_start : valid_idx_start+limit].values.tolist()

    # --- 5. Wallet Simulation ---
    print("Running Wallet Sim...")
    
    balance = initial_capital
    shares = 0
    in_position = False
    entry_price = 0.0
    highest_price = 0.0
    
    buy_x, buy_y = [], []
    sell_win_x, sell_win_y = [], []
    sell_loss_x, sell_loss_y = [], []
    panic_x, panic_y = [], []
    balance_history = []
    
    # We iterate through standard python lists now (dates and closes are already converted)
    for i in range(len(valid_closes)):
        price = float(valid_closes[i]) # Ensure pure float
        date = valid_dates[i]          # Already string
        b_conf = float(buy_probs[i])   # Ensure pure float
        s_conf = float(sell_probs[i])  # Ensure pure float
        
        crash_detected = s_conf > sell_threshold

        if in_position:
            if price > highest_price: highest_price = price
            
            drop_from_peak = (highest_price - price) / highest_price
            pnl_pct = (price - entry_price) / entry_price
            
            should_sell = False
            reason = ""

            if crash_detected:
                should_sell = True
                reason = "panic"
            elif b_conf < buy_threshold:
                should_sell = True
                reason = "trend_lost"
            elif drop_from_peak > trailing_stop_pct:
                should_sell = True
                reason = "trailing"
            elif pnl_pct < -hard_stop_loss:
                should_sell = True
                reason = "stop_loss"

            if should_sell:
                revenue = shares * price
                balance = revenue
                profit = revenue - (shares * entry_price)
                
                if reason == "panic":
                    panic_x.append(date)
                    panic_y.append(price)
                elif profit > 0:
                    sell_win_x.append(date)
                    sell_win_y.append(price)
                else:
                    sell_loss_x.append(date)
                    sell_loss_y.append(price)
                
                in_position = False
                shares = 0

        else:
            if b_conf > buy_threshold and not crash_detected:
                in_position = True
                entry_price = price
                highest_price = price
                shares = balance / price
                
                buy_x.append(date)
                buy_y.append(price)

        curr_val = (shares * price) if in_position else balance
        balance_history.append(float(curr_val))

    # --- 6. Metrics Calculation ---
    equity_df = pd.DataFrame({'balance': balance_history})
    
    initial_bal = initial_capital
    final_bal = balance_history[-1]
    total_return_pct = ((final_bal - initial_bal) / initial_bal) * 100
    
    equity_df['peak'] = equity_df['balance'].cummax()
    equity_df['drawdown'] = (equity_df['balance'] - equity_df['peak']) / equity_df['peak']
    
    # API FIX 3: Explicit float casting for metrics
    max_drawdown = float(equity_df['drawdown'].min()) 

    daily_returns = equity_df['balance'].pct_change().dropna()
    mean_daily_ret = daily_returns.mean()
    std_daily_ret = daily_returns.std()
    
    sharpe_ratio = 0.0
    if std_daily_ret != 0:
        sharpe_ratio = float((mean_daily_ret / std_daily_ret) * np.sqrt(252))
    
    total_trades = len(sell_win_x) + len(sell_loss_x) + len(panic_x)
    wins = len(sell_win_x)
    win_rate = float((wins / total_trades * 100) if total_trades > 0 else 0)

    return {
        "final_balance": float(final_bal),
        "roi": float(total_return_pct),
        "sharpe": sharpe_ratio if not np.isnan(sharpe_ratio) else 0.0,
        "mdd": max_drawdown if not np.isnan(max_drawdown) else 0.0,
        "win_rate": win_rate,
        "buy_x": buy_x,
        "buy_y": buy_y,
        "sell_win_x": sell_win_x,
        "sell_win_y": sell_win_y,
        "sell_loss_x": sell_loss_x,
        "sell_loss_y": sell_loss_y,
        "panic_x": panic_x,
        "panic_y": panic_y,
        "confidence": buy_probs,
        "crash_confidence": sell_probs,
        "dates": valid_dates,
        "valid_closes": valid_closes,
        "wallet": balance_history
    }