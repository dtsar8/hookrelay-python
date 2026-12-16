"""All SQL lives here (psycopg3, runtime queries). Mirrors the Rust/Go
store: idempotent fan-out, SKIP LOCKED claim, attempt journal, DLQ tx.

Connections are opened per operation (simple and thread-safe for the MVP;
a pool is the obvious next step for production).
"""
import os

import psycopg
from psycopg.rows import dict_row
from psycopg.types.json import Jsonb

ENDPOINT_COLS = "id,url,secret,description,active,rate_limit_per_min,created_at,updated_at"
EVENT_COLS = "id,event_type,payload,idempotency_key,created_at"
DELIVERY_COLS = ("id,event_id,endpoint_id,status,attempt_count,next_attempt_at,"
                 "last_error,created_at,updated_at")
ATTEMPT_COLS = ("id,delivery_id,attempt_number,status,response_code,"
                "response_excerpt,error,latency_ms,attempted_at")

NOT_FOUND = "not_found"
ALREADY_REPLAYED = "already_replayed"
OK = "ok"


class Store:
    def __init__(self, dsn):
        self.dsn = dsn

    def _connect(self):
        return psycopg.connect(self.dsn, row_factory=dict_row)

    # -- migrations ------------------------------------------------------
    def apply_migrations(self, migrations_dir):
        with self._connect() as conn:
            conn.execute(
                "CREATE TABLE IF NOT EXISTS hookrelay_migrations "
                "(name TEXT PRIMARY KEY, applied_at TIMESTAMPTZ NOT NULL DEFAULT now())")
            applied = {r["name"] for r in conn.execute(
                "SELECT name FROM hookrelay_migrations").fetchall()}
            for name in sorted(os.listdir(migrations_dir)):
                if not name.endswith(".sql") or name in applied:
                    continue
                with open(os.path.join(migrations_dir, name)) as f:
                    conn.execute(f.read())
                conn.execute("INSERT INTO hookrelay_migrations (name) VALUES (%s)", (name,))
            conn.commit()

    # -- endpoints -------------------------------------------------------
    def create_endpoint(self, url, secret, description, rate_limit_per_min):
        with self._connect() as conn:
            return conn.execute(
                f"INSERT INTO endpoints (url,secret,description,rate_limit_per_min) "
                f"VALUES (%s,%s,%s,%s) RETURNING {ENDPOINT_COLS}",
                (url, secret, description, rate_limit_per_min)).fetchone()

    def list_endpoints(self):
        with self._connect() as conn:
            return conn.execute(
                f"SELECT {ENDPOINT_COLS} FROM endpoints ORDER BY created_at").fetchall()

    def get_endpoint(self, endpoint_id):
        with self._connect() as conn:
            return conn.execute(
                f"SELECT {ENDPOINT_COLS} FROM endpoints WHERE id=%s", (endpoint_id,)).fetchone()

    def update_endpoint(self, endpoint_id, active=None, url=None):
        with self._connect() as conn:
            return conn.execute(
                "UPDATE endpoints SET active=COALESCE(%s,active), url=COALESCE(%s,url), "
                f"updated_at=now() WHERE id=%s RETURNING {ENDPOINT_COLS}",
                (active, url, endpoint_id)).fetchone()

    # -- events ----------------------------------------------------------
    def create_event_with_deliveries(self, event_type, payload, idem_key, endpoint_ids):
        """Insert event+fan-out in one transaction; idempotency conflict
        returns the existing event with replay=True."""
        with self._connect() as conn:
            with conn.transaction():
                ev = conn.execute(
                    "INSERT INTO events (event_type,payload,idempotency_key) VALUES (%s,%s,%s) "
                    f"ON CONFLICT (idempotency_key) DO NOTHING RETURNING {EVENT_COLS}",
                    (event_type, Jsonb(payload), idem_key)).fetchone()
                replay = ev is None
                if replay:
                    ev = conn.execute(
                        f"SELECT {EVENT_COLS} FROM events WHERE idempotency_key=%s",
                        (idem_key,)).fetchone()
                else:
                    for eid in endpoint_ids:
                        conn.execute(
                            "INSERT INTO deliveries (event_id,endpoint_id) VALUES (%s,%s)",
                            (ev["id"], eid))
                deliveries = conn.execute(
                    f"SELECT {DELIVERY_COLS} FROM deliveries WHERE event_id=%s ORDER BY created_at",
                    (ev["id"],)).fetchall()
            return ev, deliveries, replay

    def get_event(self, event_id):
        with self._connect() as conn:
            return conn.execute(
                f"SELECT {EVENT_COLS} FROM events WHERE id=%s", (event_id,)).fetchone()

    def list_events(self, limit, offset):
        with self._connect() as conn:
            return conn.execute(
                f"SELECT {EVENT_COLS} FROM events ORDER BY created_at DESC LIMIT %s OFFSET %s",
                (limit, offset)).fetchall()

    def deliveries_for_event(self, event_id):
        with self._connect() as conn:
            return conn.execute(
                f"SELECT {DELIVERY_COLS} FROM deliveries WHERE event_id=%s ORDER BY created_at",
                (event_id,)).fetchall()

    def attempts_for_event(self, event_id):
        with self._connect() as conn:
            return conn.execute(
                f"SELECT {ATTEMPT_COLS} FROM attempts WHERE event_id=%s "
                "ORDER BY attempted_at, attempt_number", (event_id,)).fetchall()

    # -- worker ----------------------------------------------------------
    def claim_deliveries(self, limit):
        """Atomically claim due deliveries; stuck in_flight >5min reclaimed."""
        with self._connect() as conn:
            return conn.execute("""
                WITH claimed AS (
                    SELECT id,event_id,endpoint_id FROM deliveries
                    WHERE (status IN ('pending','retry_scheduled') AND next_attempt_at <= now())
                       OR (status='in_flight' AND updated_at < now() - interval '5 minutes')
                    ORDER BY next_attempt_at, created_at LIMIT %s FOR UPDATE SKIP LOCKED
                )
                UPDATE deliveries d SET status='in_flight', updated_at=now()
                FROM claimed c, events e, endpoints ep
                WHERE d.id=c.id AND e.id=c.event_id AND ep.id=c.endpoint_id
                RETURNING d.id,d.event_id,d.endpoint_id,d.status,d.attempt_count,
                          d.next_attempt_at,d.last_error,d.created_at,d.updated_at,
                          e.event_type,e.payload,e.idempotency_key,
                          ep.url AS endpoint_url,ep.secret AS endpoint_secret,
                          ep.active AS endpoint_active,ep.rate_limit_per_min
                """, (limit,)).fetchall()

    def _record_attempt(self, cur, o, status):
        cur.execute(
            "INSERT INTO attempts (delivery_id,event_id,endpoint_id,attempt_number,status,"
            "response_code,response_excerpt,error,latency_ms) VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s)",
            (o["delivery_id"], o["event_id"], o["endpoint_id"], o["attempt_number"], status,
             o.get("response_code"), o.get("response_excerpt"), o.get("error"), o["latency_ms"]))

    def record_success(self, o):
        with self._connect() as conn:
            with conn.transaction():
                self._record_attempt(conn, o, "success")
                conn.execute(
                    "UPDATE deliveries SET status='delivered', attempt_count=%s, "
                    "last_error=NULL, updated_at=now() WHERE id=%s",
                    (o["attempt_number"], o["delivery_id"]))

    def record_failure(self, o, retry_at=None, dlq_reason=None):
        """Exactly one of retry_at / dlq_reason must be set."""
        assert (retry_at is None) != (dlq_reason is None)
        with self._connect() as conn:
            with conn.transaction():
                self._record_attempt(conn, o, "failed")
                if retry_at is not None:
                    conn.execute(
                        "UPDATE deliveries SET status='retry_scheduled', attempt_count=%s, "
                        "next_attempt_at=%s, last_error=%s, updated_at=now() WHERE id=%s",
                        (o["attempt_number"], retry_at, o.get("error"), o["delivery_id"]))
                else:
                    conn.execute(
                        "INSERT INTO dlq (delivery_id,event_id,endpoint_id,reason) VALUES (%s,%s,%s,%s) "
                        "ON CONFLICT (delivery_id) WHERE replayed_at IS NULL DO NOTHING",
                        (o["delivery_id"], o["event_id"], o["endpoint_id"], dlq_reason))
                    conn.execute(
                        "UPDATE deliveries SET status='dlq', attempt_count=%s, "
                        "last_error=%s, updated_at=now() WHERE id=%s",
                        (o["attempt_number"], o.get("error"), o["delivery_id"]))

    def reschedule(self, delivery_id, when):
        with self._connect() as conn:
            conn.execute(
                "UPDATE deliveries SET status='retry_scheduled', next_attempt_at=%s, "
                "updated_at=now() WHERE id=%s", (when, delivery_id))

    def cancel_delivery(self, delivery_id, reason):
        with self._connect() as conn:
            conn.execute(
                "UPDATE deliveries SET status='cancelled', last_error=%s, updated_at=now() WHERE id=%s",
                (reason, delivery_id))

    # -- DLQ -------------------------------------------------------------
    def list_dlq(self, include_replayed, limit):
        with self._connect() as conn:
            return conn.execute("""
                SELECT d.id,d.delivery_id,d.event_id,d.endpoint_id,d.reason,d.created_at,
                       d.replayed_at,e.event_type,ep.url AS endpoint_url
                FROM dlq d JOIN events e ON e.id=d.event_id JOIN endpoints ep ON ep.id=d.endpoint_id
                WHERE (%s OR d.replayed_at IS NULL) ORDER BY d.created_at DESC LIMIT %s
                """, (include_replayed, limit)).fetchall()

    def replay_dlq(self, dlq_id):
        with self._connect() as conn:
            with conn.transaction():
                row = conn.execute(
                    "SELECT delivery_id,replayed_at FROM dlq WHERE id=%s FOR UPDATE",
                    (dlq_id,)).fetchone()
                if row is None:
                    return NOT_FOUND, None
                if row["replayed_at"] is not None:
                    return ALREADY_REPLAYED, row["delivery_id"]
                conn.execute("UPDATE dlq SET replayed_at=now() WHERE id=%s", (dlq_id,))
                conn.execute(
                    "UPDATE deliveries SET status='pending', attempt_count=0, "
                    "next_attempt_at=now(), last_error=NULL, updated_at=now() WHERE id=%s",
                    (row["delivery_id"],))
                return OK, row["delivery_id"]

    def purge_dlq(self, dlq_id):
        with self._connect() as conn:
            with conn.transaction():
                row = conn.execute(
                    "SELECT delivery_id,replayed_at FROM dlq WHERE id=%s FOR UPDATE",
                    (dlq_id,)).fetchone()
                if row is None:
                    return NOT_FOUND
                if row["replayed_at"] is not None:
                    return ALREADY_REPLAYED
                conn.execute("DELETE FROM dlq WHERE id=%s", (dlq_id,))
                conn.execute(
                    "UPDATE deliveries SET status='cancelled', last_error='purged from DLQ', "
                    "updated_at=now() WHERE id=%s", (row["delivery_id"],))
                return OK
