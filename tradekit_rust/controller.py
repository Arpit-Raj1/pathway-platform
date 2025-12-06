import socket
import subprocess
import os
import time
import requests_unixsocket
import json

# --- CONFIG ---
API_SOCKET = "/tmp/firecracker.socket"
VSOCK_PATH = "/tmp/v.sock"
KERNEL_PATH = "./vmlinux.bin"
ROOTFS_PATH = "./rootfs.ext4"
LOG_FILE = "vm.log"

def run_strategy(user_strategy):
    # Cleanup
    for path in [API_SOCKET, VSOCK_PATH]:
        if os.path.exists(path): os.remove(path)

    print(f"[Host] Starting Firecracker...")
    log_fp = open(LOG_FILE, "w")
    
    fc_proc = subprocess.Popen(
        ["./firecracker", "--api-sock", API_SOCKET],
        stdout=log_fp,
        stderr=log_fp
    )

    client_sock = None

    try:
        # --- WAIT FOR API SOCKET ---
        while not os.path.exists(API_SOCKET):
            time.sleep(0.1)
            if fc_proc.poll() is not None:
                return {"status": "error", "type": "BootError", "message": "Firecracker process died immediately."}

        session = requests_unixsocket.Session()
        base_url = f"http+unix://{API_SOCKET.replace('/', '%2F')}"

        # --- CONFIGURE VM ---
        try:
            session.put(f"{base_url}/machine-config", json={"vcpu_count": 2, "mem_size_mib": 1024, "smt": False}).raise_for_status()
            session.put(f"{base_url}/boot-source", json={"kernel_image_path": KERNEL_PATH, "boot_args": "console=ttyS0 reboot=k panic=1 pci=off init=/sbin/myinit"}).raise_for_status()
            session.put(f"{base_url}/drives/rootfs", json={"drive_id": "rootfs", "path_on_host": ROOTFS_PATH, "is_root_device": True, "is_read_only": False}).raise_for_status()
            session.put(f"{base_url}/vsock", json={"guest_cid": 3, "uds_path": VSOCK_PATH}).raise_for_status()
            session.put(f"{base_url}/actions", json={"action_type": "InstanceStart"}).raise_for_status()
        except Exception as e:
            return {"status": "error", "type": "ConfigError", "message": str(e)}

        # --- CONNECT TO AGENT ---
        print("[Host] Connecting to Agent...")
        connected = False
        for i in range(50):
            try:
                client_sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
                client_sock.connect(VSOCK_PATH)
                client_sock.sendall(b"CONNECT 5000\n")
                if b"OK" in client_sock.recv(1024):
                    connected = True
                    break
                client_sock.close()
                time.sleep(0.2)
            except:
                if client_sock: client_sock.close()
                time.sleep(0.2)
        
        if not connected:
            return {"status": "error", "type": "ConnectionError", "message": "Could not connect to VM Agent."}

        # --- SEND STRATEGY ---
        print("[Host] Sending Strategy...")
        # Add delimiter so Agent knows when to stop reading
        payload = user_strategy.encode() + b"__END__"
        client_sock.sendall(payload)

        # --- RECEIVE RESPONSE ---
        print("[Host] Waiting for Response...")
        chunks = []
        client_sock.settimeout(5) # Timeout if Agent crashes silently
        
        while True:
            try:
                chunk = client_sock.recv(4096)
                if not chunk: break
                chunks.append(chunk)
            except socket.timeout:
                return {"status": "error", "type": "Timeout", "message": "VM did not respond in time (possible crash)."}
        
        response_raw = b"".join(chunks).decode('utf-8', errors='ignore')

        # --- PARSE JSON ---
        json_start = response_raw.find('{')
        if json_start == -1:
            # If we got raw text back but no JSON, return that as the error
            return {"status": "error", "type": "ProtocolError", "message": "No JSON received", "raw_output": response_raw}
            
        clean_json_str = response_raw[json_start:]
        try:
            res_json = json.loads(clean_json_str)
        except json.JSONDecodeError:
            return {"status": "error", "type": "JSONError", "message": "Invalid JSON received"}

        # --- RETURN RESULT ---
        # If the VM said "error", we pass that through.
        # If the VM said "success", we return the report.
        if res_json.get('status') == 'success':
            return {"status": "success", "report": res_json.get('report')}
        else:
            return {
                "status": "error", 
                "type": "StrategyError", 
                "message": res_json.get('error'), 
                "traceback": res_json.get('traceback')
            }

    except Exception as e:
        return {"status": "error", "type": "HostError", "message": str(e)}

    finally:
        # Cleanup logic remains the same
        if client_sock: 
            try: client_sock.close() 
            except: pass
        if fc_proc.poll() is None:
            fc_proc.kill()
            fc_proc.wait()
        if not log_fp.closed: log_fp.close()
        if os.path.exists(API_SOCKET): os.remove(API_SOCKET)
        if os.path.exists(VSOCK_PATH): os.remove(VSOCK_PATH)

if __name__ == "__main__":
    # Your broken code example
    user_strategy = """
import random

# int x = 4;  # <--- THIS IS C++, NOT PYTHON. IT WILL FAIL.
int x = 4;
class Strategy:
    def __init__(self, fast=21, slow=8):
        pass
        
    def step(self, h, _):
        return 0
"""
    result = run_strategy(user_strategy)
    
    # Print the structured result
    print("\n--- FINAL OUTPUT ---")
    print(json.dumps(result, indent=4))
