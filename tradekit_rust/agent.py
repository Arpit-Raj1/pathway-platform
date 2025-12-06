import socket
import sys
import os
import json
import subprocess

# --- CONFIG ---
VMADDR_CID_ANY = -1
PORT = 5000
DELIMITER = b"__END__"

RUNNER_SCRIPT = r"""
import sys
import json
import os
import traceback
import importlib.util

def load_strategy(path):
    spec = importlib.util.spec_from_file_location("user_module", path)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod.Strategy

def main():
    try:
        try:
            from tradekit_rust import BacktestEngine
        except ImportError:
            # For debugging: print where we looked for the module
            print(json.dumps({
                "status": "error", 
                "error": f"Rust Engine not found. PYTHONPATH is: {sys.path}"
            }))
            return

        StrategyClass = load_strategy("/tmp/strategy.py")
        strategy_instance = StrategyClass()
        data_path = os.getenv("DATA_PATH", "/code/historical_data")
        
        # Run Engine
        engine = BacktestEngine(strategy_instance, 30, data_path, 0.0)
        report = engine.run()

        print(json.dumps({"status": "success", "report": report}))

    except Exception:
        print(json.dumps({"status": "error", "error": traceback.format_exc()}))

if __name__ == "__main__":
    main()
"""

def main():
    print(f"--- TradeKit Agent listening on VSOCK Port {PORT} ---")
    
    try:
        s = socket.socket(socket.AF_VSOCK, socket.SOCK_STREAM)
    except AttributeError:
        print("Error: AF_VSOCK not supported.")
        return

    s.bind((VMADDR_CID_ANY, PORT))
    s.listen()
    
    while True:
        try:
            conn, addr = s.accept()
            print(f"Connection from Host CID: {addr[0]}")
            
            with conn:
                full_data = b""
                while True:
                    chunk = conn.recv(4096)
                    if not chunk: break
                    full_data += chunk
                    if DELIMITER in full_data:
                        full_data = full_data.replace(DELIMITER, b"")
                        break
                
                if not full_data: continue

                print("Received Strategy. Writing to /tmp/...")

                with open("/tmp/strategy.py", "w") as f:
                    f.write(full_data.decode('utf-8'))

                with open("/tmp/runner.py", "w") as f:
                    f.write(RUNNER_SCRIPT)

                # --- FIX IS HERE ---
                # 1. Try sys.executable
                python_bin = sys.executable
                
                # 2. If empty, force the standard path
                if not python_bin:
                    python_bin = "/usr/local/bin/python"
                
                # 3. Last resort check
                if not os.path.exists(python_bin):
                    # Try looking in /usr/bin just in case
                    if os.path.exists("/usr/bin/python3"):
                        python_bin = "/usr/bin/python3"
                
                print(f"DEBUG: Using Python interpreter: '{python_bin}'")
                
                try:
                    proc = subprocess.run(
                        [python_bin, "/tmp/runner.py"],
                        capture_output=True,
                        text=True,
                        timeout=5*60,
                        env={**os.environ, "PYTHONPATH": "/code"}
                    )
                    
                    if proc.stdout.strip():
                        response = proc.stdout
                    else:
                        response = json.dumps({
                            "status": "error", 
                            "error": f"Runner Crashed:\nSTDERR: {proc.stderr}\nSTDOUT: {proc.stdout}"
                        })

                except subprocess.TimeoutExpired:
                    response = json.dumps({"status": "error", "error": "Backtest Timed Out"})
                except Exception as e:
                    response = json.dumps({"status": "error", "error": f"Subprocess Launch Failed: {str(e)}"})

                print("Sending response...")
                conn.sendall(response.encode('utf-8'))
                
        except Exception as e:
            print(f"Agent Loop Error: {e}")

if __name__ == "__main__":
    main()