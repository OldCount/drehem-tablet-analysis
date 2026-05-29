#!/usr/bin/env python3
"""Serve the Drehem mobile PWA on your local network.

Run this, then open the printed URL on your phone (same WiFi).
On Android Chrome, tap the menu and "Add to Home Screen" for
offline access.

Usage:
    python3 serve.py              # port 8686
    python3 serve.py 9000         # custom port
"""

import gzip
import socket
import sys
from http.server import HTTPServer, SimpleHTTPRequestHandler
from pathlib import Path

PORT = int(sys.argv[1]) if len(sys.argv) > 1 else 8686


class GzipHandler(SimpleHTTPRequestHandler):
    def __init__(self, *args, **kwargs):
        super().__init__(*args, directory=str(Path(__file__).parent), **kwargs)

    def end_headers(self):
        if self.path.startswith("/data/"):
            self.send_header("Cache-Control", "public, max-age=86400")
        else:
            self.send_header("Cache-Control", "no-cache")
        super().end_headers()

    def do_GET(self):
        if self.path.endswith(".json"):
            path = Path(__file__).parent / self.path.lstrip("/")
            if path.exists():
                data = path.read_bytes()
                compressed = gzip.compress(data, compresslevel=6)
                self.send_response(200)
                self.send_header("Content-Type", "application/json")
                ae = self.headers.get("Accept-Encoding", "")
                if "gzip" in ae:
                    self.send_header("Content-Encoding", "gzip")
                    self.send_header("Content-Length", len(compressed))
                    self.end_headers()
                    self.wfile.write(compressed)
                else:
                    self.send_header("Content-Length", len(data))
                    self.end_headers()
                    self.wfile.write(data)
                return
        super().do_GET()

    def log_message(self, format, *args):
        first = str(args[0]) if args else ""
        if "/data/tablets/" not in first:
            super().log_message(format, *args)


def get_local_ip():
    try:
        s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        s.connect(("8.8.8.8", 80))
        ip = s.getsockname()[0]
        s.close()
        return ip
    except Exception:
        return "localhost"


if __name__ == "__main__":
    ip = get_local_ip()
    server = HTTPServer(("0.0.0.0", PORT), GzipHandler)
    print(f"\n  Drehem Visualizer (mobile)")
    print(f"  Local:   http://localhost:{PORT}")
    print(f"  Network: http://{ip}:{PORT}")
    print(f"\n  Open the network URL on your phone (same WiFi).")
    print(f"  On Android Chrome: Menu → 'Add to Home Screen'")
    print(f"  Press Ctrl+C to stop.\n")
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        print("\nStopped.")
        server.server_close()
