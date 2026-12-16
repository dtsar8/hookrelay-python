"""Delivery worker threads: claim -> SSRF re-check -> rate limit ->
HMAC-signed POST (urllib) -> classify -> delivered/retry/DLQ.
Delivery is at-least-once: receivers dedupe on X-Event-Id."""
import json
import threading
import time
import urllib.error
import urllib.request
from collections import deque
from datetime import datetime, timedelta, timezone
from urllib.parse import urlparse

import domain
from domain import (STATUS_DLQ, is_retryable_status, is_success,
                    jittered, random_jitter_factor, retry_delay, sign,
                    validate_url)


class RateLimiter:
    """Per-endpoint fixed window (in-memory; single-process assumption)."""

    def __init__(self):
        self._lock = threading.Lock()
        self._hits = {}

    def try_acquire(self, endpoint_id, per_min):
        if not per_min or per_min <= 0:
            return True
        now = time.monotonic()
        cutoff = now - 60
        with self._lock:
            q = self._hits.setdefault(endpoint_id, deque())
            while q and q[0] < cutoff:
                q.popleft()
            if len(q) < per_min:
                q.append(now)
                return True
            return False


class _RedirectGuard(urllib.request.HTTPRedirectHandler):
    """Follow at most 3 redirects, never to a blocked host. Returning None
    from redirect_request surfaces the 3xx response as HTTPError, which the
    caller classifies as permanent (mirrors the Rust/Go policy)."""

    def __init__(self, allow_private):
        super().__init__()
        self.allow_private = allow_private
        self.count = 0

    def redirect_request(self, req, fp, code, msg, headers, newurl):
        self.count += 1
        if self.count > 3:
            return None
        if not self.allow_private:
            host = urlparse(newurl).hostname or ""
            if domain.host_blocked(host):
                return None
        return super().redirect_request(req, fp, code, msg, headers, newurl)


def _elapsed_ms(started):
    return min(int((time.monotonic() - started) * 1000), 2**31 - 1)


def _fail_outcome(store, cfg, metrics, d, outcome, retryable):
    metrics.inc(str(d["endpoint_id"]), "failed")
    delay = retry_delay(cfg.retry_delays, outcome["attempt_number"]) \
        if retryable else None
    if delay is not None:
        when = datetime.now(timezone.utc) + timedelta(
            seconds=jittered(delay, random_jitter_factor()))
        store.record_failure(outcome, retry_at=when)
        return
    if retryable:
        reason = (f"max attempts exhausted ({outcome['attempt_number']}/"
                  f"{cfg.max_attempts})")
    else:
        reason = f"permanent failure: {outcome.get('error') or 'unknown'}"
    metrics.inc(str(d["endpoint_id"]), "dlq")
    print(f"delivery moved to DLQ delivery={d['id']} attempt={outcome['attempt_number']} "
          f"reason={reason}", flush=True)
    store.record_failure(outcome, dlq_reason=reason)


def process_delivery(store, cfg, metrics, limiter, d):
    attempt_number = d["attempt_count"] + 1
    started = time.monotonic()

    def fail_fast(error_text, retryable, code=None, excerpt=None):
        outcome = {
            "delivery_id": d["id"], "event_id": d["event_id"],
            "endpoint_id": d["endpoint_id"], "attempt_number": attempt_number,
            "response_code": code, "response_excerpt": excerpt,
            "error": error_text, "latency_ms": _elapsed_ms(started),
        }
        _fail_outcome(store, cfg, metrics, d, outcome, retryable)

    if not d["endpoint_active"]:
        store.cancel_delivery(d["id"], "endpoint disabled")
        return
    try:
        validate_url(d["endpoint_url"], cfg.allow_private)
    except ValueError as e:
        fail_fast(str(e), retryable=False)
        return
    rate = d.get("rate_limit_per_min")
    if rate is not None and not limiter.try_acquire(str(d["endpoint_id"]), rate):
        store.reschedule(d["id"], datetime.now(timezone.utc) + timedelta(seconds=1))
        return

    body = json.dumps(d["payload"]).encode()
    timestamp = str(int(time.time()))
    headers = {
        "Content-Type": "application/json",
        "X-Signature": "v1=" + sign(d["endpoint_secret"], timestamp, body),
        "X-Timestamp": timestamp,
        "X-Event-Id": str(d["event_id"]),
        "X-Event-Type": d["event_type"],
        "X-Delivery-Id": str(d["id"]),
        "X-Attempt": str(attempt_number),
    }
    if d.get("idempotency_key"):
        headers["X-Idempotency-Key"] = d["idempotency_key"]
    req = urllib.request.Request(d["endpoint_url"], data=body, headers=headers,
                                 method="POST")
    opener = urllib.request.build_opener(_RedirectGuard(cfg.allow_private))
    try:
        resp = opener.open(req, timeout=cfg.request_timeout)
        code = resp.status
        raw = resp.read(8192)
    except urllib.error.HTTPError as e:
        code = e.code
        try:
            raw = e.read(8192)
        except Exception:
            raw = b""
    except Exception as e:  # URLError, timeouts, redirect-guard errors
        fail_fast(f"transport error: {e}", retryable=True)
        return

    excerpt = raw.decode("utf-8", errors="replace")[:1024] or None
    metrics.observe(time.monotonic() - started)
    if is_success(code):
        metrics.inc(str(d["endpoint_id"]), "delivered")
        outcome = {
            "delivery_id": d["id"], "event_id": d["event_id"],
            "endpoint_id": d["endpoint_id"], "attempt_number": attempt_number,
            "response_code": code, "response_excerpt": excerpt,
            "error": None, "latency_ms": _elapsed_ms(started),
        }
        try:
            store.record_success(outcome)
            print(f"delivered delivery={d['id']} attempt={attempt_number} code={code}",
                  flush=True)
        except Exception as e:  # will redeliver (at-least-once)
            print(f"record_success delivery={d['id']} failed: {e}", flush=True)
        return
    fail_fast(f"HTTP {code}", retryable=is_retryable_status(code),
              code=code, excerpt=excerpt)


def run_worker(store, cfg, metrics, limiter, worker_id):
    while True:
        try:
            batch = store.claim_deliveries(1)
        except Exception as e:
            print(f"worker {worker_id} claim failed: {e}", flush=True)
            time.sleep(1)
            continue
        if not batch:
            time.sleep(cfg.poll_interval)
            continue
        for d in batch:
            try:
                process_delivery(store, cfg, metrics, limiter, d)
            except Exception as e:  # never let one delivery kill the worker
                print(f"worker {worker_id} delivery {d.get('id')} crashed: {e}",
                      flush=True)


def start_workers(store, cfg, metrics, limiter):
    threads = []
    for wid in range(cfg.workers):
        t = threading.Thread(target=run_worker,
                             args=(store, cfg, metrics, limiter, wid),
                             name=f"hookrelay-worker-{wid}", daemon=True)
        t.start()
        threads.append(t)
    return threads
