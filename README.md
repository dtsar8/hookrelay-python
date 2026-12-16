# hookrelay — Python implementation

Self-hosted webhook delivery service: Python + Postgres. Retries with
exponential backoff, DLQ with replay, HMAC-SHA256 signatures, SSE status
stream, Prometheus metrics. Same contract and schema as the
[Rust reference implementation](../rust/README.md); see
[`../README.md`](../README.md) for the multilingual overview and the
theoretical comparison of implementations.

Transport is stdlib `http.server` (threaded) + `urllib` for deliveries;
Postgres via `psycopg` 3. Worker threads poll with `FOR UPDATE SKIP LOCKED`.

## Run

```bash
pip install -r requirements.txt
docker compose up --build          # app on :8082, Postgres on 127.0.0.1:5436
# or locally (Python >= 3.11):
DATABASE_URL=postgres://rusthook:rusthook@localhost:5436/rusthook python3 server.py
```

## Test

```bash
pip install pytest
pytest -q tests/test_domain.py                                   # unit
DATABASE_URL=postgres://rusthook:rusthook@127.0.0.1:55432/hookrelay_py_test \
  pytest -q tests/test_integration.py                            # integration (real Postgres)
```

## Layout (SDLC stages = git history)

| File | Stage | Role |
|---|---|---|
| `domain.py` | Design | state machine, retry policy, HMAC, SSRF (pure, unit-tested) |
| `store.py` | Implementation | all SQL (psycopg): fan-out TX, claim, attempt journal, DLQ TX |
| `api.py` | Implementation | routing/handlers, auth, SSE polling stream |
| `worker.py` | Implementation | delivery threads, redirect guard, rate limiter |
| `metrics.py` | Implementation | hand-rolled Prometheus exposition |
| `server.py` | Wiring | config, migrations, HTTP server + worker threads |
| `tests/` | Verification | unit + end-to-end (signature, idempotency, DLQ cycle) |
