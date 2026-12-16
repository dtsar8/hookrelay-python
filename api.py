"""HTTP API: routing, handlers, auth, SSE stream. Transport is
http.server; all responses go through App.handle(handler)."""
import hmac
import json
import time
import traceback
import uuid as uuidlib
from datetime import datetime
from urllib.parse import parse_qs, urlparse

import domain
from domain import (STATUS_DLQ, STATUS_PENDING, generate_secret, is_terminal,
                    validate_url)


def _jsonable(obj):
    if isinstance(obj, dict):
        return {k: _jsonable(v) for k, v in obj.items()}
    if isinstance(obj, (list, tuple)):
        return [_jsonable(v) for v in obj]
    if isinstance(obj, datetime):
        return obj.isoformat().replace("+00:00", "Z")
    if isinstance(obj, uuidlib.UUID):
        return str(obj)
    return obj


def endpoint_view(row, secret=None):
    view = {
        "id": str(row["id"]),
        "url": row["url"],
        "active": row["active"],
        "rate_limit_per_min": row["rate_limit_per_min"],
        "created_at": _jsonable(row["created_at"]),
    }
    if row.get("description") is not None:
        view["description"] = row["description"]
    if secret is not None:
        view["secret"] = secret
    return view


def delivery_view(row, attempts=None):
    view = {
        "id": str(row["id"]),
        "endpoint_id": str(row["endpoint_id"]),
        "status": row["status"],
        "attempt_count": row["attempt_count"],
        "next_attempt_at": _jsonable(row["next_attempt_at"]),
        "last_error": row["last_error"],
    }
    if attempts:
        view["attempts"] = [_jsonable({**a, "id": str(a["id"]),
                                       "delivery_id": str(a["delivery_id"])})
                            for a in attempts]
    return view


def event_view(row, deliveries=None):
    view = {
        "id": str(row["id"]),
        "type": row["event_type"],
        "payload": row["payload"],
        "idempotency_key": row["idempotency_key"],
        "created_at": _jsonable(row["created_at"]),
    }
    if deliveries:
        view["deliveries"] = deliveries
    return view


class App:
    def __init__(self, store, cfg, metrics):
        self.store = store
        self.cfg = cfg
        self.metrics = metrics

    # -- response helpers -------------------------------------------------
    def _send_json(self, h, status, obj, extra_headers=None):
        body = json.dumps(_jsonable(obj)).encode()
        h.send_response(status)
        h.send_header("Content-Type", "application/json")
        h.send_header("Content-Length", str(len(body)))
        for k, v in (extra_headers or {}).items():
            h.send_header(k, v)
        h.end_headers()
        h.wfile.write(body)

    def _error(self, h, status, code, message):
        self._send_json(h, status, {"error": {"code": code, "message": message}})

    def _internal(self, h):
        traceback.print_exc()
        self._error(h, 500, "internal", "internal error")

    def _read_body(self, h, limit):
        length = int(h.headers.get("Content-Length") or 0)
        if length > limit:
            self._error(h, 413, "payload_too_large", "request body too large")
            return None
        return h.rfile.read(length) if length else b""

    def _decode(self, h, raw):
        try:
            return json.loads(raw or b"{}")
        except Exception as e:
            self._error(h, 400, "bad_request", f"invalid JSON: {e}")
            return None

    def _authorized(self, h):
        key = self.cfg.api_key
        if not key:
            return True
        auth = h.headers.get("Authorization", "")
        provided = ""
        if auth.startswith("Bearer "):
            provided = auth[7:]
        elif auth.startswith("bearer "):
            provided = auth[7:]
        elif h.headers.get("X-Api-Key"):
            provided = h.headers["X-Api-Key"]
        return hmac.compare_digest(provided, key)

    # -- dispatch ---------------------------------------------------------
    def handle(self, h):
        try:
            self._dispatch(h)
        except (BrokenPipeError, ConnectionResetError):
            pass
        except Exception:
            self._internal(h)

    def _dispatch(self, h):
        parsed = urlparse(h.path)
        path = parsed.path
        query = {k: v[0] for k, v in parse_qs(parsed.query).items()}
        method = h.command
        seg = [s for s in path.split("/") if s]

        # public
        if method == "GET" and path == "/health":
            return self._send_json(h, 200, {"status": "ok"})
        if method == "GET" and path == "/metrics":
            body = self.metrics.render().encode()
            h.send_response(200)
            h.send_header("Content-Type", "text/plain; version=0.0.4")
            h.send_header("Content-Length", str(len(body)))
            h.end_headers()
            return h.wfile.write(body)
        if method == "GET" and path == "/":
            return self._send_json(h, 200, {
                "name": "hookrelay", "implementation": "python",
                "endpoints": ["/events", "/endpoints", "/dlq", "/health", "/metrics"]})
        if not self._authorized(h):
            return self._error(h, 401, "unauthorized", "missing or invalid API key")

        # endpoints
        if seg == ["endpoints"] and method == "POST":
            return self._create_endpoint(h)
        if seg == ["endpoints"] and method == "GET":
            rows = self.store.list_endpoints()
            return self._send_json(h, 200, [endpoint_view(r) for r in rows])
        if len(seg) == 2 and seg[0] == "endpoints":
            if method == "GET":
                return self._get_endpoint(h, seg[1])
            if method == "DELETE":
                return self._delete_endpoint(h, seg[1])
            if method == "PATCH":
                return self._patch_endpoint(h, seg[1])
        # events
        if seg == ["events"] and method == "POST":
            return self._create_event(h)
        if seg == ["events"] and method == "GET":
            return self._list_events(h, query)
        if len(seg) == 2 and seg[0] == "events" and method == "GET":
            return self._get_event(h, seg[1])
        if len(seg) == 3 and seg[0] == "events" and seg[2] == "attempts" and method == "GET":
            return self._event_sse(h, seg[1])
        # dlq
        if seg == ["dlq"] and method == "GET":
            return self._list_dlq(h, query)
        if len(seg) == 3 and seg[0] == "dlq" and seg[2] == "replay" and method == "POST":
            return self._replay_dlq(h, seg[1])
        if len(seg) == 2 and seg[0] == "dlq" and method == "DELETE":
            return self._purge_dlq(h, seg[1])
        return self._error(h, 404, "not_found", "not found")

    # -- endpoints --------------------------------------------------------
    def _create_endpoint(self, h):
        raw = self._read_body(h, 1 << 20)
        if raw is None:
            return
        req = self._decode(h, raw)
        if req is None:
            return
        try:
            validate_url(req.get("url", ""), self.cfg.allow_private)
        except ValueError as e:
            return self._error(h, 400, "bad_request", str(e))
        secret = req.get("secret")
        if secret is not None and len(secret) < 8:
            return self._error(h, 400, "bad_request", "secret must be at least 8 characters")
        rate = req.get("rate_limit_per_min")
        if rate is not None and rate <= 0:
            return self._error(h, 400, "bad_request", "rate_limit_per_min must be positive")
        if secret is None:
            secret = generate_secret()
        row = self.store.create_endpoint(req["url"], secret, req.get("description"), rate)
        return self._send_json(h, 201, endpoint_view(row, secret=secret))

    def _get_endpoint(self, h, eid):
        row = self.store.get_endpoint(eid)
        if row is None:
            return self._error(h, 404, "not_found", "endpoint not found")
        return self._send_json(h, 200, endpoint_view(row))

    def _delete_endpoint(self, h, eid):
        row = self.store.update_endpoint(eid, active=False)
        if row is None:
            return self._error(h, 404, "not_found", "endpoint not found")
        return self._send_json(h, 200, endpoint_view(row))

    def _patch_endpoint(self, h, eid):
        raw = self._read_body(h, 1 << 20)
        if raw is None:
            return
        req = self._decode(h, raw)
        if req is None:
            return
        if "active" not in req and "url" not in req:
            return self._error(h, 400, "bad_request", "nothing to update: send active and/or url")
        if req.get("url") is not None:
            try:
                validate_url(req["url"], self.cfg.allow_private)
            except ValueError as e:
                return self._error(h, 400, "bad_request", str(e))
        row = self.store.update_endpoint(eid, active=req.get("active"), url=req.get("url"))
        if row is None:
            return self._error(h, 404, "not_found", "endpoint not found")
        return self._send_json(h, 200, endpoint_view(row))

    # -- events -----------------------------------------------------------
    def _page(self, query):
        try:
            limit = int(query.get("limit", 50))
        except ValueError:
            limit = 50
        try:
            offset = int(query.get("offset", 0))
        except ValueError:
            offset = 0
        return max(1, min(200, limit)), max(0, offset)

    def _create_event(self, h):
        raw = self._read_body(h, self.cfg.max_payload_bytes)
        if raw is None:
            return
        req = self._decode(h, raw)
        if req is None:
            return
        event_type = str(req.get("type", "")).strip()
        if not event_type or len(event_type) > 128:
            return self._error(h, 400, "bad_request", "type must be 1..128 characters")
        if "payload" not in req:
            return self._error(h, 400, "bad_request", "payload is required")
        idem = (h.headers.get("Idempotency-Key") or "").strip() or \
            str(req.get("idempotency_key") or "").strip() or None

        endpoint_ids = req.get("endpoint_ids") or []
        if endpoint_ids:
            seen, resolved = set(), []
            for eid in endpoint_ids:
                if eid in seen:
                    continue
                seen.add(eid)
                ep = self.store.get_endpoint(eid)
                if ep is None:
                    return self._error(h, 400, "bad_request", f"unknown endpoint {eid}")
                if not ep["active"]:
                    return self._error(h, 400, "bad_request", f"endpoint {eid} is inactive")
                resolved.append(eid)
            endpoint_ids = resolved
        else:
            endpoint_ids = [str(r["id"]) for r in self.store.list_endpoints() if r["active"]]
        if not endpoint_ids:
            return self._error(h, 400, "bad_request",
                               "no target endpoints: register an endpoint first (POST /endpoints)")

        ev, deliveries, replay = self.store.create_event_with_deliveries(
            event_type, req["payload"], idem, endpoint_ids)
        view = event_view(ev, [delivery_view(d) for d in deliveries])
        if replay:
            return self._send_json(h, 200, view, {"Idempotency-Replayed": "true"})
        return self._send_json(h, 201, view)

    def _list_events(self, h, query):
        limit, offset = self._page(query)
        rows = self.store.list_events(limit, offset)
        return self._send_json(h, 200, [event_view(r) for r in rows])

    def _get_event(self, h, event_id):
        ev = self.store.get_event(event_id)
        if ev is None:
            return self._error(h, 404, "not_found", "event not found")
        deliveries = self.store.deliveries_for_event(event_id)
        attempts = self.store.attempts_for_event(event_id)
        by_delivery = {}
        for a in attempts:
            by_delivery.setdefault(str(a["delivery_id"]), []).append(a)
        views = [delivery_view(d, by_delivery.get(str(d["id"]))) for d in deliveries]
        return self._send_json(h, 200, event_view(ev, views))

    def _event_sse(self, h, event_id):
        if self.store.get_event(event_id) is None:
            return self._error(h, 404, "not_found", "event not found")
        h.send_response(200)
        h.send_header("Content-Type", "text/event-stream")
        h.send_header("Cache-Control", "no-cache")
        h.end_headers()
        interval = max(0.05, self.cfg.poll_interval)
        sent = set()
        while True:
            for a in self.store.attempts_for_event(event_id):
                if str(a["id"]) not in sent:
                    sent.add(str(a["id"]))
                    data = json.dumps(_jsonable(
                        {**a, "id": str(a["id"]), "delivery_id": str(a["delivery_id"])}))
                    h.wfile.write(f"event: attempt\ndata: {data}\n\n".encode())
                    h.wfile.flush()
            deliveries = self.store.deliveries_for_event(event_id)
            if deliveries and all(is_terminal(d["status"]) for d in deliveries):
                summary = [{"delivery_id": str(d["id"]), "endpoint_id": str(d["endpoint_id"]),
                            "status": d["status"], "attempt_count": d["attempt_count"]}
                           for d in deliveries]
                h.wfile.write(f"event: done\ndata: {json.dumps(summary)}\n\n".encode())
                h.wfile.flush()
                return
            time.sleep(interval)

    # -- dlq --------------------------------------------------------------
    def _list_dlq(self, h, query):
        include = query.get("include_replayed", "").lower() in ("1", "true", "yes")
        try:
            limit = max(1, min(200, int(query.get("limit", 50))))
        except ValueError:
            limit = 50
        rows = self.store.list_dlq(include, limit)
        out = []
        for r in rows:
            out.append({
                "id": str(r["id"]), "delivery_id": str(r["delivery_id"]),
                "event_id": str(r["event_id"]), "endpoint_id": str(r["endpoint_id"]),
                "event_type": r["event_type"], "endpoint_url": r["endpoint_url"],
                "reason": r["reason"], "created_at": _jsonable(r["created_at"]),
                "replayed_at": _jsonable(r["replayed_at"]),
            })
        return self._send_json(h, 200, out)

    def _replay_dlq(self, h, dlq_id):
        outcome, delivery_id = self.store.replay_dlq(dlq_id)
        if outcome == "ok":
            return self._send_json(h, 200, {"dlq_id": dlq_id,
                                            "delivery_id": str(delivery_id),
                                            "status": STATUS_PENDING})
        if outcome == "already_replayed":
            return self._error(h, 409, "conflict", "DLQ entry already replayed")
        return self._error(h, 404, "not_found", "DLQ entry not found")

    def _purge_dlq(self, h, dlq_id):
        outcome = self.store.purge_dlq(dlq_id)
        if outcome == "ok":
            h.send_response(204)
            h.send_header("Content-Length", "0")
            h.end_headers()
            return
        if outcome == "already_replayed":
            return self._error(h, 409, "conflict", "DLQ entry already replayed")
        return self._error(h, 404, "not_found", "DLQ entry not found")
