# hookrelay — Python implementation

[![CI](https://github.com/dtsar8/hookrelay-python/actions/workflows/ci.yml/badge.svg)](https://github.com/dtsar8/hookrelay-python/actions/workflows/ci.yml)


Self-hosted webhook delivery service: Python + Postgres. Retries with
exponential backoff, DLQ with replay, HMAC-SHA256 signatures, SSE status
stream, Prometheus metrics. Same contract and schema as the
[Rust reference implementation](https://github.com/dtsar8/hookrelay-rust); see
[`../README.md`](https://github.com/dtsar8/hookrelay) for the multilingual overview and the
theoretical comparison of implementations.

Transport is stdlib `http.server` (threaded) + `urllib` for deliveries;
Postgres via `psycopg` 3. Worker threads poll with `FOR UPDATE SKIP LOCKED`.

## Run

```bash
pip install -r requirements.txt
docker compose up --build          # app on :8082, Postgres on 127.0.0.1:5436
# or locally (tested on Python 3.13):
DATABASE_URL=postgres://rusthook:rusthook@localhost:5436/rusthook python3 server.py
```

> **Docker quirks:**
> - Listen port is set via **`BIND_ADDR=0.0.0.0:<port>`**, not `PORT=<port>`.
> - SSRF bypass: `ALLOW_PRIVATE_ENDPOINTS=1`.
> - To reach a receiver on the host from a container add `--add-host=host.docker.internal:host-gateway`
>   and register the endpoint as `http://host.docker.internal:<port>`.
> - Idempotency key is read from the **`Idempotency-Key` header** (and also accepted as body field `idempotency_key`).
> - See [impl-quirks.md](https://github.com/dtsar8/hookrelay/blob/main/docs/impl-quirks.md) for the full cross-impl reference.

## Test

```bash
pip install pytest
pytest -q tests/test_domain.py                                   # unit
DATABASE_URL=postgres://rusthook:rusthook@127.0.0.1:5436/hookrelay_py_test \
  pytest -q tests/test_integration.py                            # integration (real Postgres)
```


## Known limitations

- Docker image built and smoke-tested via `docker compose up --build` (delivery verified). See the [hub README](https://github.com/dtsar8/hookrelay).
- Rate limiter and metrics counters are in-memory (exactly one process per database).
- Endpoint secrets are stored in plaintext (required for signing); protect the database accordingly.
- SSRF checks have a residual DNS-rebinding TOCTOU risk; without `API_KEY` the API is open.
- Multi-tenancy and gRPC are planned v2.
- Integration test is skipped when `DATABASE_URL` is unset; create the test database first (e.g. run Postgres via the Rust repo's `scripts/test.sh` pattern or `createdb` against a local Postgres on 5436).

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
