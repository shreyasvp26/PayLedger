# PayLedger — Fault-Tolerant Distributed Payment Ledger & Webhook Engine

A production-grade payment ledger and asynchronous webhook delivery service built with **Python 3.13, FastAPI, PostgreSQL 16, Redis 7, and Docker**. Engineered for strict financial correctness, concurrency safety, idempotent retries, distributed rate limiting, and reliable at-least-once merchant notifications.

---

## System Architecture

```mermaid
flowchart LR
    Client([Client / Merchant API]) -->|POST /transfers + Idempotency-Key| API[FastAPI Service]
    API -->|1. Sliding Window Check EVALSHA| Redis[(Redis 7)]
    Redis -->|429 if >100 req/min| Client
    API -->|2. Single ACID Transaction| PG[(PostgreSQL 16)]

    subgraph PG_TX [Atomic Transaction Boundary]
        direction TB
        T1[INSERT idempotency_keys ON CONFLICT]
        T2[SELECT accounts ORDER BY id ASC FOR UPDATE]
        T3[INSERT transactions & 2x ledger_entries]
        T4[UPDATE accounts balances]
        T5[INSERT outbox_events PENDING]
        T1 --> T2 --> T3 --> T4 --> T5
    end

    Worker[Async Webhook Worker] -->|3. Poll FOR UPDATE SKIP LOCKED| PG
    Worker -->|4. HTTP POST + HMAC-SHA256| Merchant([Merchant Webhook Endpoint])
    Worker -->|5. Exponential Backoff + Jitter / DLQ| PG
```

---

## Core Engineering Guarantees

1. **Double-Entry Bookkeeping & Zero-Float Precision:**
   * All monetary values are stored as `BIGINT` in the smallest currency unit (paise/cents) to eliminate IEEE-754 floating-point rounding errors.
   * Every transfer appends two immutable rows (`-amount` debit, `+amount` credit) to `ledger_entries`, preserving the global invariant $\sum \text{amount} = 0$.
2. **Deadlock-Free Pessimistic Locking:**
   * Concurrent transfers acquire row-level locks via `SELECT ... WHERE id IN ($1, $2) ORDER BY id ASC FOR UPDATE`, enforcing deterministic lock ordering to eliminate circular wait deadlocks.
3. **Atomic Idempotency (`Idempotency-Key`):**
   * Uses `INSERT ... ON CONFLICT (key) DO NOTHING` inside the transfer transaction alongside a canonical SHA-256 request payload hash—returning cached responses (`201`) on duplicate retries and rejecting payload mismatches with `409 Conflict`.
4. **Distributed Sliding-Window Rate Limiting:**
   * Implemented via Redis Sorted Sets (`ZSET`) and an atomic Lua script (`EVALSHA`) to enforce per-account transfer limits across horizontally scaled API instances without fixed-window boundary bursts.
5. **Transactional Outbox & Reliable Webhook Worker:**
   * Webhook events are persisted inside the same database transaction as the transfer so events are never lost on process crashes.
   * An async worker claims due events using `FOR UPDATE OF e SKIP LOCKED` with a 30-second visibility lease, signs payloads with `HMAC-SHA256` (`t=<ts>,v1=<sig>`), retries failures with exponential backoff + jitter, and routes exhausted events to a Dead Letter Queue (`DLQ`).

---

## Load Test Benchmarks (Locust)

Tested against the containerized 4-service stack (`api`, `worker`, `postgres:16-alpine`, `redis:7-alpine`) with **50 concurrent virtual users** over 30 seconds:

| Endpoint | Total Requests | Throughput | Median (`p50`) | `p95` Latency | Server Errors (`5xx`) |
| :--- | :---: | :---: | :---: | :---: | :---: |
| `POST /transfers` | 75,263 | 2,824 req/s | 9 ms | 14 ms | 0 |
| `GET /accounts/{id}` | 18,859 | 708 req/s | 9 ms | 15 ms | 0 |
| **Aggregated** | **94,122** | **3,532 req/s** | **9 ms** | **14 ms** | **0** |

* **Edge Backpressure Verification:** Across 50 seeded accounts (capped at 100 transfers/min each), exactly **5,000** transfers committed (`201 Created`) and **70,263** burst requests were shed via Redis (`429 Too Many Requests`) before touching PostgreSQL.
* **Ledger Reconciliation:** `SELECT COUNT(*), SUM(amount) FROM ledger_entries` returned `11,554` rows with `SUM(amount) = 0`.

---

## Architecture Decision Records (ADRs)

* **ADR-001 — PostgreSQL over Redis for Idempotency State:** Storing `idempotency_keys` in PostgreSQL inside the same `conn.transaction()` as the ledger entries guarantees atomic commit/rollback on crashes and avoids cache-invalidation races between concurrent retries.
* **ADR-002 — Transactional Outbox over Direct HTTP / In-Memory Background Tasks:** Writing to `outbox_events` in the same ACID transaction ensures at-least-once delivery even if the API process crashes immediately after committing the transfer, without blocking HTTP response latency on slow merchant endpoints.
* **ADR-003 — `FOR UPDATE SKIP LOCKED` with Visibility Leases:** Decouples row locking from external HTTP I/O—workers claim a batch with a 30-second lease, release the DB connection before making network requests, and allow multiple worker replicas to scale horizontally without duplicate deliveries.

---

## Quickstart

### 1. Start the Full Stack (Docker Compose)
```bash
docker compose up --build -d
curl [http://127.0.0.1:8000/health](http://127.0.0.1:8000/health)
```
Interactive API docs are available at `http://127.0.0.1:8000/docs`.

### 2. Run Integration & Concurrency Tests
```bash
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
pytest -v
```

### 3. Run Locust Load Benchmark
```bash
locust -f loadtest.py --headless --host [http://127.0.0.1:8000](http://127.0.0.1:8000) -u 50 -r 10 --run-time 30s
```
