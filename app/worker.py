import asyncio
import json
import os
import random
import time
import asyncpg
import httpx
from dotenv import load_dotenv

from prometheus_client import start_http_server
from app.metrics import WEBHOOK_DELIVERIES_TOTAL, WEBHOOK_DELIVERY_DURATION_SECONDS


from app.services.webhooks import compute_hmac_signature

load_dotenv()

DATABASE_URL = os.getenv("DATABASE_URL")
LEASE_SECONDS = int(os.getenv("OUTBOX_LEASE_SECONDS", "30"))
POLL_INTERVAL = float(os.getenv("WORKER_POLL_INTERVAL", "1.0"))


async def _deliver_single_event(
    pool: asyncpg.Pool,
    client: httpx.AsyncClient,
    event: asyncpg.Record,
) -> None:
    payload_data = (
        json.loads(event["payload"])
        if isinstance(event["payload"], str)
        else event["payload"]
    )
    envelope = {
        "id": str(event["id"]),
        "type": event["event_type"],
        "data": payload_data,
    }
    body_str = json.dumps(envelope, separators=(",", ":"), sort_keys=True)
    timestamp = int(time.time())
    signature = compute_hmac_signature(event["secret"], timestamp, body_str)

    headers = {
        "Content-Type": "application/json",
        "X-PayLedger-Signature": f"t={timestamp},v1={signature}",
    }

    success = False
    error_msg: str | None = None

    try:
        response = await client.post(
            event["url"],
            content=body_str,
            headers=headers,
            timeout=5.0,
        )
        if 200 <= response.status_code < 300:
            success = True
        else:
            error_msg = f"HTTP {response.status_code}: {response.text[:200]}"
    except Exception as exc:
        error_msg = f"{type(exc).__name__}: {str(exc)[:200]}"

    # Step 3: Record outcome with defensive `AND status = 'PENDING'` guard
    async with pool.acquire() as conn:
        if success:
            await conn.execute(
                """
                UPDATE outbox_events
                SET status = 'DELIVERED',
                    attempts = attempts + 1,
                    delivered_at = NOW(),
                    last_error = NULL
                WHERE id = $1 AND status = 'PENDING'
                """,
                event["id"],
            )
        else:
            new_attempts = event["attempts"] + 1
            if new_attempts >= event["max_attempts"]:
                await conn.execute(
                    """
                    UPDATE outbox_events
                    SET status = 'DLQ',
                        attempts = $2,
                        last_error = $3
                    WHERE id = $1 AND status = 'PENDING'
                    """,
                    event["id"],
                    new_attempts,
                    error_msg,
                )
            else:
                # Exponential backoff (2^attempts) + jitter (0..1s)
                delay_seconds = (2**new_attempts) + random.uniform(0.0, 1.0)
                await conn.execute(
                    """
                    UPDATE outbox_events
                    SET attempts = $2,
                        next_retry_at = NOW() + ($3 * INTERVAL '1 second'),
                        last_error = $4
                    WHERE id = $1 AND status = 'PENDING'
                    """,
                    event["id"],
                    new_attempts,
                    delay_seconds,
                    error_msg,
                )


async def process_outbox_batch(
    pool: asyncpg.Pool,
    client: httpx.AsyncClient,
    batch_size: int = 10,
    lease_seconds: int = LEASE_SECONDS,
) -> int:
    # Step 1: Claim a batch with a visibility lease, then immediately release DB locks
    async with pool.acquire() as conn:
        async with conn.transaction():
            claimed_events = await conn.fetch(
                """
                SELECT e.id, e.event_type, e.payload, e.attempts, e.max_attempts,
                       w.url, w.secret
                FROM outbox_events e
                JOIN webhook_endpoints w ON e.endpoint_id = w.id
                WHERE e.status = 'PENDING'
                  AND e.next_retry_at <= NOW()
                  AND w.is_active = TRUE
                ORDER BY e.next_retry_at ASC
                LIMIT $1
                FOR UPDATE OF e SKIP LOCKED
                """,
                batch_size,
            )

            if not claimed_events:
                return 0

            claimed_ids = [row["id"] for row in claimed_events]
            await conn.execute(
                """
                UPDATE outbox_events
                SET next_retry_at = NOW() + ($2 * INTERVAL '1 second')
                WHERE id = ANY($1::uuid[])
                """,
                claimed_ids,
                float(lease_seconds),
            )

    # Step 2: Dispatch all claimed webhooks concurrently (outside any DB transaction)
    await asyncio.gather(
        *(_deliver_single_event(pool, client, event) for event in claimed_events)
    )
    return len(claimed_events)


async def run_worker() -> None:
    pool = await asyncpg.create_pool(dsn=DATABASE_URL, min_size=2, max_size=10)
    print(f"PayLedger Webhook Worker started (lease={LEASE_SECONDS}s)...")
    try:
        async with httpx.AsyncClient() as client:
            while True:
                processed = await process_outbox_batch(pool, client)
                if processed == 0:
                    await asyncio.sleep(POLL_INTERVAL)
    finally:
        await pool.close()


if __name__ == "__main__":
    asyncio.run(run_worker())
