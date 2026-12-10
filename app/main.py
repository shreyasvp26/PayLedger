import time
from contextlib import asynccontextmanager
from uuid import UUID
from fastapi import FastAPI, Header, HTTPException, Request, Response
from prometheus_client import CONTENT_TYPE_LATEST, generate_latest

from app.db import init_db_pool, close_db_pool, get_pool
from app.metrics import (
    DB_POOL_CONNECTIONS,
    HTTP_REQUEST_DURATION_SECONDS,
    HTTP_REQUESTS_TOTAL,
    OUTBOX_EVENTS_GAUGE,
    TRANSFERS_TOTAL,
)
from app.schemas import CreateAccountRequest, CreateWebhookRequest, TransferRequest
from app.services.ledger import (
    create_account,
    get_account,
    transfer_funds,
    TransferError,
)
from app.services.rate_limiter import init_redis, close_redis, is_rate_limited
from app.services.webhooks import (
    register_webhook,
    list_dlq_events,
    replay_dlq_event,
    WebhookError,
)


@asynccontextmanager
async def lifespan(app: FastAPI):
    await init_db_pool()
    await init_redis()
    yield
    await close_redis()
    await close_db_pool()


app = FastAPI(title="PayLedger API", lifespan=lifespan)


@app.middleware("http")
async def prometheus_middleware(request: Request, call_next):
    if request.url.path == "/metrics":
        return await call_next(request)

    start = time.perf_counter()
    status_code = 500
    try:
        response = await call_next(request)
        status_code = response.status_code
        return response
    finally:
        duration = time.perf_counter() - start
        route = request.scope.get("route")
        path = route.path if route else request.url.path
        HTTP_REQUESTS_TOTAL.labels(
            method=request.method, path=path, status=str(status_code)
        ).inc()
        HTTP_REQUEST_DURATION_SECONDS.labels(
            method=request.method, path=path
        ).observe(duration)


@app.get("/health")
async def health_check():
    async with get_pool().acquire() as conn:
        await conn.fetchval("SELECT 1")
    return {"status": "ok"}


@app.get("/metrics")
async def metrics():
    pool = get_pool()
    total_conns = pool.get_size()
    idle_conns = pool.get_idle_size()
    DB_POOL_CONNECTIONS.labels(state="active").set(total_conns - idle_conns)
    DB_POOL_CONNECTIONS.labels(state="idle").set(idle_conns)

    async with pool.acquire() as conn:
        rows = await conn.fetch(
            "SELECT status, COUNT(*) AS cnt FROM outbox_events GROUP BY status"
        )
    counts = {row["status"]: row["cnt"] for row in rows}
    for status in ("PENDING", "DELIVERED", "DLQ"):
        OUTBOX_EVENTS_GAUGE.labels(status=status).set(counts.get(status, 0))

    return Response(content=generate_latest(), media_type=CONTENT_TYPE_LATEST)


@app.post("/accounts", status_code=201)
async def api_create_account(req: CreateAccountRequest):
    return await create_account(get_pool(), req.owner_name, req.initial_balance)


@app.get("/accounts/{account_id}")
async def api_get_account(account_id: UUID):
    account = await get_account(get_pool(), account_id)
    if not account:
        raise HTTPException(status_code=404, detail="Account not found")
    return account


@app.post("/webhooks", status_code=201)
async def api_register_webhook(req: CreateWebhookRequest):
    try:
        return await register_webhook(get_pool(), req.account_id, str(req.url))
    except WebhookError as e:
        raise HTTPException(status_code=e.status_code, detail=e.message)


@app.get("/webhooks/dlq")
async def api_list_dlq(limit: int = 50):
    return await list_dlq_events(get_pool(), limit=limit)


@app.post("/webhooks/dlq/{event_id}/replay")
async def api_replay_dlq(event_id: UUID):
    try:
        return await replay_dlq_event(get_pool(), event_id)
    except WebhookError as e:
        raise HTTPException(status_code=e.status_code, detail=e.message)


@app.post("/transfers", status_code=201)
async def api_transfer(
    req: TransferRequest,
    idempotency_key: str | None = Header(default=None, alias="Idempotency-Key"),
):
    if await is_rate_limited(str(req.from_account_id)):
        TRANSFERS_TOTAL.labels(outcome="rate_limited").inc()
        raise HTTPException(
            status_code=429,
            detail="Rate limit exceeded. Max 100 transfers per minute per account.",
        )

    try:
        result = await transfer_funds(
            get_pool(),
            req.from_account_id,
            req.to_account_id,
            req.amount,
            req.description,
            idempotency_key=idempotency_key,
        )
        TRANSFERS_TOTAL.labels(outcome="completed").inc()
        return result
    except TransferError as e:
        TRANSFERS_TOTAL.labels(outcome="failed").inc()
        raise HTTPException(status_code=e.status_code, detail=e.message)
