import os
from flask import Flask, request, jsonify
from werkzeug.exceptions import BadRequest, InternalServerError

from models.definitions.gru import OptimizedStockGRU
from models.definitions.gruattn import OptimizedStockGRUAttention
from simulation import run_strategy_simulation, run_dual_strategy_simulation

from flask_cors import CORS

app = Flask(__name__)
CORS(app)  # This enables CORS for all origins, methods, and headers by default

DEFAULT_CONFIG = {
    'MODEL_PATH': 'models/weights/best_stock_gru.pth',
    'SELL_MODEL_PATH': 'models/weights/best_sell_signal_model.pth',
    'SCALER_PATH': 'models/scalers/data_scaler.pkl',
    'SELL_SCALER_PATH': 'models/scalers/sell_signal_scaler.pkl',
    'INITIAL_CAPITAL': 100000,
    'SEQ_LENGTH': 60
}

BUY_FEATURE_COLS = ['close', 'volume', 'macd', 'macd_signal', 'rsi', 
                    'bb_width', 'z_score_ret20', 'sma_20', 'sma_60']
SELL_FEATURES = ['close', 'volume', 'macd', 'macd_signal', 'rsi', 
                 'bb_width', 'atr_ratio', 'obv_slope', 'skew_20', 'dist_sma20']


@app.route('/health', methods=['GET'])
def health_check():
    return jsonify({"status": "running", "service": "Stock AI Strategy API"}), 200

@app.route('/backtest', methods=['POST'])
def analyze_ticker():
    if run_strategy_simulation is None:
        return jsonify({"error": "Backend simulation modules not found."}), 500

    data = request.get_json()
    
    if not data or 'ticker' not in data:
        raise BadRequest("Missing required parameter: 'ticker'")
    
    ticker = data['ticker'].upper()
    threshold = data.get('threshold', 0.55)
    trailing_stop = data.get('trailing_stop', 0.015)
    strategy = data.get('strategy', 'default')

    if not os.path.exists(DEFAULT_CONFIG['SCALER_PATH']):
        return jsonify({"error": f"Scaler not found at {DEFAULT_CONFIG['SCALER_PATH']}"}), 500
    
    if not os.path.exists(DEFAULT_CONFIG['MODEL_PATH']):
        return jsonify({"error": f"Model not found at {DEFAULT_CONFIG['MODEL_PATH']}"}), 500

    try:
        if strategy == 'default':
            results = run_strategy_simulation(
                ticker=ticker,
                model_class=OptimizedStockGRU,
                model_path=DEFAULT_CONFIG['MODEL_PATH'],
                scaler_path=DEFAULT_CONFIG['SCALER_PATH'],
                threshold=threshold,
                trailing_stop_pct=trailing_stop,
                initial_capital=DEFAULT_CONFIG['INITIAL_CAPITAL'],
                seq_length=DEFAULT_CONFIG['SEQ_LENGTH']
            )
        elif strategy == 'conservative':
            results = run_dual_strategy_simulation(
                ticker=ticker,
                buy_model_class=OptimizedStockGRU,
                sell_model_class=OptimizedStockGRUAttention,
                buy_model_path=DEFAULT_CONFIG['MODEL_PATH'],
                sell_model_path=DEFAULT_CONFIG['SELL_MODEL_PATH'],
                buy_scaler_path=DEFAULT_CONFIG['SCALER_PATH'],
                sell_scaler_path=DEFAULT_CONFIG['SELL_SCALER_PATH'],
                buy_features=BUY_FEATURE_COLS,
                sell_features=SELL_FEATURES,
                seq_length=60,
                buy_threshold=0.55,
                sell_threshold=0.525,
                initial_capital=100000,
                trailing_stop_pct=0.03,
                hard_stop_loss=0.02,
                batch_size=512
            )
        elif strategy == 'aggressive':
            results = run_dual_strategy_simulation(
                ticker=ticker,
                buy_model_class=OptimizedStockGRU,
                sell_model_class=OptimizedStockGRUAttention,
                buy_model_path=DEFAULT_CONFIG['MODEL_PATH'],
                sell_model_path=DEFAULT_CONFIG['SELL_MODEL_PATH'],
                buy_scaler_path=DEFAULT_CONFIG['SCALER_PATH'],
                sell_scaler_path=DEFAULT_CONFIG['SELL_SCALER_PATH'],
                buy_features=BUY_FEATURE_COLS,
                sell_features=SELL_FEATURES,
                seq_length=60,
                buy_threshold=0.5,
                sell_threshold=0.55,
                initial_capital=100000,
                trailing_stop_pct=0.03,
                hard_stop_loss=0.02,
                batch_size=512
            )

        return jsonify(results), 200
        
    except Exception as e:
        print(f"Server Error: {str(e)}")
        raise InternalServerError(f"An error occurred during simulation: {str(e)}")

if __name__ == '__main__':

    app.run(debug=True, host='0.0.0.0', port=5001)
