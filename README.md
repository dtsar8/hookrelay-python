# hookrelay — Python implementation

Self-hosted webhook delivery service (see `../README.md` for the multilingual overview).

**Status: skeleton.** This repository grows by SDLC stages:

1. Skeleton (this commit) — HTTP stub with `/health`.
2. Domain — retry policy, HMAC, SSRF validation (pytest unit tests).
3. Store + API — Postgres queries, REST endpoints (no worker yet).
4. Worker — delivery threads; the service becomes end-to-end runnable.
5. Tests + deploy — integration test against real Postgres, Dockerfile/compose.
