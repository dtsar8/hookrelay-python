#!/usr/bin/env python3
"""hookrelay (Python implementation) — skeleton.

Later stages: domain (retry/HMAC/SSRF) -> store+api -> worker -> tests/deploy.
See README.md and ../docs/COMPARISON.md.
"""
import json
import os
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer


class Handler(BaseHTTPRequestHandler):
    def do_GET(self):
        if self.path == "/health":
            self._json(200, {"status": "ok"})
        else:
            self._json(404, {"error": {"code": "not_found", "message": "not found"}})

    def _json(self, status, obj):
        body = json.dumps(obj).encode()
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def log_message(self, *args):
        pass


def main():
    addr = os.environ.get("BIND_ADDR", "127.0.0.1:8080")
    host, _, port = addr.rpartition(":")
    server = ThreadingHTTPServer((host or "127.0.0.1", int(port)), Handler)
    print(f"hookrelay-python skeleton listening on {addr}", flush=True)
    server.serve_forever()


if __name__ == "__main__":
    main()
