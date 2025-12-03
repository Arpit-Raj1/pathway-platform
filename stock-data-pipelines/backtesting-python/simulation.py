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

from models.definitions.gru import OptimizedStockGRU
from data_loader import calculate_features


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

    # # Buys
    # fig.add_trace(go.Scatter(
    #     x=buy_x, y=buy_y, mode='markers', name='Buy',
    #     marker=dict(color='#00FF00', symbol='triangle-up', size=12, line=dict(width=1, color='black'))
    # ), row=1, col=1)
    
    # # Winning Sells
    # fig.add_trace(go.Scatter(
    #     x=sell_win_x, y=sell_win_y, mode='markers', name='Sell (Profit)',
    #     marker=dict(color='#DDA0DD', symbol='triangle-down', size=12, line=dict(width=1, color='black'))
    # ), row=1, col=1)
    
    # # Losing Sells
    # fig.add_trace(go.Scatter(
    #     x=sell_loss_x, y=sell_loss_y, mode='markers', name='Sell (Loss)',
    #     marker=dict(color='red', symbol='x', size=8)
    # ), row=1, col=1)

    # # Confidence
    # fig.add_trace(go.Scatter(x=valid_dates, y=probabilities, mode='lines', name='Confidence', line=dict(color='cyan', width=1)), row=2, col=1)
    # fig.add_hline(y=threshold, line_dash="dash", line_color="yellow", row=2, col=1)

    # # Balance
    # color_scale = ['red' if b < initial_capital else 'lightgreen' for b in balance_history]
    # fig.add_trace(go.Scatter(
    #     x=valid_dates, y=balance_history, mode='lines', name='Balance',
    #     fill='tozeroy', line=dict(color='lightgreen', width=1)
    # ), row=3, col=1)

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