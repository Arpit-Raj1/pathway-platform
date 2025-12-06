from flask import Flask, request, jsonify
from flask_cors import CORS
# from werkzeug.utils import secure_filename # Not needed since we aren't saving to disk
from controller import run_strategy

app = Flask(__name__)
CORS(app)

ALLOWED_EXTENSIONS = {'py'}

def allowed_file(filename):
    """Check if the file has a valid extension."""
    return '.' in filename and \
           filename.rsplit('.', 1)[1].lower() in ALLOWED_EXTENSIONS

@app.route('/run', methods=['POST'])
def upload_file():
    print("Request")
    # 1. Check if the post request has the file part
    if 'file' not in request.files:
        return jsonify({"error": "No file part in the request"}), 400
    
    file = request.files['file']

    # 2. Check if the user actually selected a file
    if file.filename == '':
        return jsonify({"error": "No file selected"}), 400

    # 3. Validate extension and Process
    if file:
        try:
            # READ the file content into memory as bytes, then decode to string
            strategy_code = file.read().decode('utf-8')
            
            # Pass the string content directly to your controller
            results = run_strategy(strategy_code)
            
            # Return the JSON output from run_strategy
            return jsonify(results), 200
            
        except Exception as e:
            # Catch errors in the strategy execution (syntax errors, runtime errors)
            return jsonify({"error": f"Strategy execution failed: {str(e)}"}), 500

    return jsonify({"error": "File type not allowed (must be .py)"}), 400

if __name__ == '__main__':
    app.run(debug=True, host='0.0.0.0', port=6767)