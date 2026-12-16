"""End-to-end integration test against a real Postgres (DATABASE_URL).
Skipped when DATABASE_URL is unset. Flow mirrors Rust/Go references:
signed delivery -> idempotent replay is a no-op -> 500s exhaust retries ->
DLQ -> replay -> delivered; double replay conflicts; metrics present."""
import json
import os
import sys
import threading
import time
import urllib.error
import urllib.request
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

import psycopg  # noqa: E402
import pytest  # noqa: E402

pytestmark = pytest.mark.skipif(
    not os.environ.get("DATABASE_URL"),
    reason="DATABASE_URL not set (integration test needs a real Postgres)")


class _Receiver(BaseHTTPRequestHandler):
    def do_POST(self):
        length = int(self.headers.get("Content-Length") or 0)
        body = self.rfile.read(length)
        self.server.requests.append((body, dict(self.headers)))
        self.send_response(self.server.status_code)
        self.send_header("Content-Length", "0")
        self.end_headers()

    def log_message(self, *args):
        pass


def _request(method, url, payload=None, headers=None):
    data = json.dumps(payload).encode() if payload is not None else None
    req = urllib.request.Request(url, data=data, method=method,
                                 headers={"Content-Type": "application/json",
                                          **(headers or {})})
    try:
        with urllib.request.urlopen(req, timeout=5) as resp:
            raw = resp.read()
            return resp.status, (json.loads(raw) if raw else None), resp.headers
    except urllib.error.HTTPError as e:
        raw = e.read()
        try:
            return e.code, (json.loads(raw) if raw else None), e.headers
        except Exception:
            return e.code, None, e.headers


def _wait_status(base, event_id, want, timeout=15):
    deadline = time.time() + timeout
    last = None
    while time.time() < deadline:
        status, body, _ = _request("GET", f"{base}/events/{event_id}")
        assert status == 200, body
        last = body["deliveries"][0]["status"]
        if last == want:
            return body
        time.sleep(0.05)
    raise AssertionError(f"timed out waiting {want!r}, last={last!r}")


def test_full_delivery_flow():
    from api import App
    from domain import sign
    from metrics import Metrics
    from server import Config, make_handler
    from store import Store
    from worker import RateLimiter, start_workers

    dsn = os.environ["DATABASE_URL"]
    store = Store(dsn)
    store.apply_migrations(os.path.join(os.path.dirname(__file__), "..", "migrations"))
    with psycopg.connect(dsn) as conn:
        conn.execute("TRUNCATE attempts,dlq,deliveries,events,endpoints "
                     "RESTART IDENTITY CASCADE")
        conn.commit()

    cfg = Config(database_url=dsn, bind_addr="127.0.0.1:0", workers=1,
                 poll_interval=0.02, request_timeout=2.0, allow_private=True,
                 max_payload_bytes=1_000_000, retry_delays=[0.02, 0.05])
    metrics = Metrics()
    app = App(store, cfg, metrics)
    start_workers(store, cfg, metrics, RateLimiter())
        # ^ daemon threads polling this DB for the rest of the test process
    api_srv = ThreadingHTTPServer(("127.0.0.1", 0), make_handler(app))
    threading.Thread(target=api_srv.serve_forever, daemon=True).start()
    base = f"http://127.0.0.1:{api_srv.server_address[1]}"

    recv = ThreadingHTTPServer(("127.0.0.1", 0), _Receiver)
    recv.requests = []
    recv.status_code = 200
    threading.Thread(target=recv.serve_forever, daemon=True).start()
    hook_url = f"http://127.0.0.1:{recv.server_address[1]}/hook"

    def count_for(event_id):
        return sum(1 for _, h in recv.requests
                   if h.get("X-Event-Id") == event_id)

    # 1) endpoint (secret shown once, never in list)
    status, ep, _ = _request("POST", f"{base}/endpoints",
                             {"url": hook_url, "secret": "test-secret-123"})
    assert status == 201 and ep["secret"] == "test-secret-123", ep
    ep_id = ep["id"]
    status, listed, _ = _request("GET", f"{base}/endpoints")
    assert status == 200 and "secret" not in listed[0]

    # 2) event -> delivered with valid signature
    status, ev, _ = _request("POST", f"{base}/events", {
        "type": "user.created", "payload": {"hello": "world"},
        "idempotency_key": "evt-1", "endpoint_ids": [ep_id]})
    assert status == 201, ev
    ev_id = ev["id"]
    _wait_status(base, ev_id, "delivered")
    body, headers = recv.requests[0]
    assert json.loads(body) == {"hello": "world"}
    ts = headers["X-Timestamp"]
    assert headers["X-Signature"] == "v1=" + sign("test-secret-123", ts, body)
    assert headers["X-Event-Type"] == "user.created"

    # 3) idempotent replay: same event, no second delivery
    status, dup, hdrs = _request("POST", f"{base}/events", {
        "type": "user.created", "payload": {"hello": "world"},
        "idempotency_key": "evt-1", "endpoint_ids": [ep_id]})
    assert status == 200 and dup["id"] == ev_id
    assert hdrs.get("Idempotency-Replayed") == "true"
    time.sleep(0.3)
    assert count_for(ev_id) == 1

    # 4) receiver 500 -> 3 tries -> DLQ -> replay -> delivered
    recv.status_code = 500
    status, ep2, _ = _request("POST", f"{base}/endpoints",
                              {"url": hook_url, "secret": "test-secret-456"})
    assert status == 201
    status, ev2, _ = _request("POST", f"{base}/events", {
        "type": "user.deleted", "payload": {"id": 7},
        "endpoint_ids": [ep2["id"]]})
    assert status == 201
    ev2_id = ev2["id"]
    detail = _wait_status(base, ev2_id, "dlq")
    assert detail["deliveries"][0]["attempt_count"] == 3
    assert count_for(ev2_id) == 3

    status, dlq, _ = _request("GET", f"{base}/dlq")
    assert status == 200 and len(dlq) == 1 and dlq[0]["event_id"] == ev2_id
    dlq_id = dlq[0]["id"]

    recv.status_code = 200
    status, replayed, _ = _request("POST", f"{base}/dlq/{dlq_id}/replay", {})
    assert status == 200 and replayed["status"] == "pending", replayed
    _wait_status(base, ev2_id, "delivered")
    assert count_for(ev2_id) == 4

    status, _, _ = _request("POST", f"{base}/dlq/{dlq_id}/replay", {})
    assert status == 409

    # 5) metrics
    with urllib.request.urlopen(f"{base}/metrics", timeout=5) as resp:
        text = resp.read().decode()
    assert "webhook_delivery_total" in text and ep2["id"] in text

    api_srv.shutdown()
    recv.shutdown()
