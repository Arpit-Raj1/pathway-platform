import os
from flask import Flask, request, jsonify
from werkzeug.exceptions import BadRequest, InternalServerError

from models.definitions.gru import OptimizedStockGRU
from simulation import run_strategy_simulation

from flask_cors import CORS

app = Flask(__name__)
CORS(app)  # This enables CORS for all origins, methods, and headers by default

DEFAULT_CONFIG = {
    'MODEL_PATH': 'models/weights/best_stock_gru.pth',
    'SCALER_PATH': 'models/scalers/data_scaler.pkl',
    'INITIAL_CAPITAL': 100000,
    'SEQ_LENGTH': 60
}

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

    if not os.path.exists(DEFAULT_CONFIG['SCALER_PATH']):
        return jsonify({"error": f"Scaler not found at {DEFAULT_CONFIG['SCALER_PATH']}"}), 500
    
    if not os.path.exists(DEFAULT_CONFIG['MODEL_PATH']):
        return jsonify({"error": f"Model not found at {DEFAULT_CONFIG['MODEL_PATH']}"}), 500

    try:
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
        return jsonify(results), 200

    except Exception as e:
        print(f"Server Error: {str(e)}")
        raise InternalServerError(f"An error occurred during simulation: {str(e)}")

if __name__ == '__main__':
    app.run(debug=True, host='0.0.0.0', port=5000)