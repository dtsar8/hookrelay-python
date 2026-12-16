#!/usr/bin/env python3
"""hookrelay (Python implementation): config, migrations, HTTP server.
Delivery worker threads run in background (worker.py)."""
import os
import sys
import time
from dataclasses import dataclass, field
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

import psycopg

from api import App
from domain import DEFAULT_RETRY_DELAYS
from metrics import Metrics
from store import Store
from worker import RateLimiter, start_workers

HERE = os.path.dirname(os.path.abspath(__file__))


def env_bool(key):
    return os.environ.get(key, "").strip().lower() in ("1", "true", "yes", "on")


@dataclass
class Config:
    database_url: str = "postgres://rusthook:rusthook@localhost:5432/rusthook"
    bind_addr: str = "0.0.0.0:8080"
    workers: int = 10
    poll_interval: float = 0.5
    request_timeout: float = 10.0
    allow_private: bool = False
    api_key: str = ""
    max_payload_bytes: int = 262144
    retry_delays: list = field(default_factory=lambda: list(DEFAULT_RETRY_DELAYS))

    @property
    def max_attempts(self):
        return len(self.retry_delays) + 1

    @classmethod
    def from_env(cls):
        return cls(
            database_url=os.environ.get(
                "DATABASE_URL", "postgres://rusthook:rusthook@localhost:5432/rusthook"),
            bind_addr=os.environ.get("BIND_ADDR", "0.0.0.0:8080"),
            workers=int(os.environ.get("WORKERS", "10")),
            poll_interval=int(os.environ.get("POLL_INTERVAL_MS", "500")) / 1000,
            request_timeout=float(os.environ.get("REQUEST_TIMEOUT_SECS", "10")),
            allow_private=env_bool("ALLOW_PRIVATE_ENDPOINTS"),
            api_key=os.environ.get("API_KEY", ""),
            max_payload_bytes=int(os.environ.get("MAX_PAYLOAD_BYTES", "262144")),
        )


def make_handler(app):
    class Handler(BaseHTTPRequestHandler):
        def do_GET(self):
            app.handle(self)

        def do_POST(self):
            app.handle(self)

        def do_PATCH(self):
            app.handle(self)

        def do_DELETE(self):
            app.handle(self)

        def log_message(self, *args):
            pass

    return Handler


def wait_and_migrate(store, cfg):
    last_err = None
    for attempt in range(1, 31):
        try:
            store.apply_migrations(os.path.join(HERE, "migrations"))
            return
        except psycopg.OperationalError as e:
            last_err = e
            print(f"database not ready (attempt {attempt}): {e}", file=sys.stderr, flush=True)
            time.sleep(2)
    raise RuntimeError(f"cannot connect to database after retries: {last_err}")


def main():
    cfg = Config.from_env()
    if not cfg.api_key:
        print("WARNING: API_KEY not set: API is open", file=sys.stderr, flush=True)
    if cfg.allow_private:
        print("WARNING: ALLOW_PRIVATE_ENDPOINTS=1: SSRF protection disabled (local dev only)",
              file=sys.stderr, flush=True)
    store = Store(cfg.database_url)
    wait_and_migrate(store, cfg)
    print("database migrated", flush=True)
    metrics = Metrics()
    app = App(store, cfg, metrics)
    start_workers(store, cfg, metrics, RateLimiter())
    host, _, port = cfg.bind_addr.rpartition(":")
    server = ThreadingHTTPServer((host or "0.0.0.0", int(port)), make_handler(app))
    print(f"hookrelay-python listening on {cfg.bind_addr} (workers={cfg.workers})", flush=True)
    server.serve_forever()


if __name__ == "__main__":
    main()
