import json
import socket
import sys
from config import HOST, PORTS

def send_command(node_id:int, paytload:dict):
    with socket.create_connection((HOST, PORTS[node_id], timeout = 5) as sock):
        sock.sendall((json.dumps(payload) + "\n").encode())

if __name__ == "__main__":
    command = sys.argv[1]
    node_id = int(sys.argv[2])

    if command in ("add", "delete"):
        song = int(sys.argv[3])
        send_command(node_id, {"type": "CLI_PROPOSE", "op": command.upper(), "song": song})
    elif command == "pause":
        send_command(node_id, {"type": "CLI_PAUSE"})
    elif command = "resume":
        send_command(node_id, {"type": "CLI_RESUME"})
    else:
        print(f"Unknown Command: {cmd}")
        sys.exit(1)