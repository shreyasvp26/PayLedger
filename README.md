# PayLedger — Fault-Tolerant Distributed Payment Ledger & Webhook Engine

A production-grade payment ledger, asynchronous webhook delivery engine, and real-time observability stack built with **Python 3.13, FastAPI, PostgreSQL 16, Redis 7, Prometheus, Grafana, and Docker**. Engineered for strict financial correctness, deadlock-free concurrency, atomic idempotency, distributed rate limiting, SSRF-hardened webhooks, and crash-resilient async delivery.

![PayLedger Live Grafana Observability Dashboard](docs/grafana-dashboard.png)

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

    Worker[Async Webhook Worker] -->|3. Claim Batch FOR UPDATE SKIP LOCKED| PG
    Worker -->|4. Concurrent asyncio.gather + HMAC-SHA256| Merchant([Merchant Webhook Endpoint])
    Worker -->|5. Exponential Backoff + Jitter / DLQ| PG

    API -->|/metrics| Prom[(Prometheus)]
    Worker -->|/metrics| Prom
    Prom --> Graf[Grafana Dashboard]
