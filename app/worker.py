import asyncio
import json
import os
import random
import time
import asyncpg
import httpx
from dotenv import load_dotenv

from app.services.webhooks import compute_hmac_signature

load_dotenv()

DATABASE_URL = os.getenv("DATABASE_URL")
POLL_INTERVAL_SECONDS = 1.0
BATCH_SIZE = 10


def _compute_backoff_seconds(attempt: int) -> float:
    # Exponential backoff: 2^attempt (2s, 4s, 8s, 16s...) + random jitter (0 to 1s)
    base_delay = 2**attempt
    jitter = random.uniform(0, 1.0)
    return base_delay + jitter


async def process_outbox_batch(
    pool: asyncpg.Pool, client: httpx.AsyncClient
) -> int:
    """
    Claims up to BATCH_SIZE due PENDING events using FOR UPDATE SKIP LOCKED,
    delivers them via HTTP POST with HMAC signatures, and updates status/retries.
    Returns the number of events processed in this batch.
    """
    claimed_events = []

    # Step 1: Atomically claim a batch of due events
    async with pool.acquire() as conn:
        async with conn.transaction():
            rows = await conn.fetch(
                """
                SELECT
                    e.id,
                    e.endpoint_id,
                    e.transaction_id,
                    e.event_type,
                    e.payload,
                    e.attempts,
                    e.max_attempts,
                    w.url,
                    w.secret
                FROM outbox_events e
                JOIN webhook_endpoints w ON w.id = e.endpoint_id
                WHERE e.status = 'PENDING'
                  AND e.next_retry_at <= NOW()
                  AND w.is_active = TRUE
                ORDER BY e.created_at ASC
                LIMIT $1
                FOR UPDATE OF e SKIP LOCKED
                """,
                BATCH_SIZE,
            )

            if not rows:
                return 0

            claimed_ids = [r["id"] for r in rows]
            # Bump next_retry_at temporarily as a visibility lease in case this worker crashes mid-HTTP call
            await conn.execute(
                """
                UPDATE outbox_events
                SET next_retry_at = NOW() + INTERVAL '30 seconds'
                WHERE id = ANY($1::uuid[])
                """,
                claimed_ids,
            )
            claimed_events = [dict(r) for r in rows]

    # Step 2: Deliver each claimed event outside the DB transaction (never hold DB locks during network I/O!)
    for event in claimed_events:
        payload_dict = (
            json.loads(event["payload"])
            if isinstance(event["payload"], str)
            else event["payload"]
        )
        envelope = {
            "id": str(event["id"]),
            "type": event["event_type"],
            "data": payload_dict,
        }
        body_str = json.dumps(envelope, separators=(",", ":"), sort_keys=True)
        timestamp = int(time.time())
        signature = compute_hmac_signature(event["secret"], timestamp, body_str)

        headers = {
            "Content-Type": "application/json",
            "X-PayLedger-Event-Id": str(event["id"]),
            "X-PayLedger-Signature": f"t={timestamp},v1={signature}",
        }

        success = False
        error_msg = None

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

        # Step 3: Record outcome in PostgreSQL
        async with pool.acquire() as conn:
            if success:
                await conn.execute(
                    """
                    UPDATE outbox_events
                    SET status = 'DELIVERED',
                        attempts = attempts + 1,
                        delivered_at = NOW(),
                        last_error = NULL
                    WHERE id = $1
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
                            attempts = $1,
                            last_error = $2
                        WHERE id = $3
                        """,
                        new_attempts,
                        error_msg,
                        event["id"],
                    )
                else:
                    delay_seconds = _compute_backoff_seconds(new_attempts)
                    await conn.execute(
                        """
                        UPDATE outbox_events
                        SET attempts = $1,
                            next_retry_at = NOW() + ($2 * INTERVAL '1 second'),
                            last_error = $3
                        WHERE id = $4
                        """,
                        new_attempts,
                        delay_seconds,
                        error_msg,
                        event["id"],
                    )

    return len(claimed_events)


async def run_worker() -> None:
    pool = await asyncpg.create_pool(dsn=DATABASE_URL, min_size=2, max_size=10)
    print("PayLedger Webhook Worker started. Polling outbox_events...")
    try:
        async with httpx.AsyncClient() as client:
            while True:
                processed = await process_outbox_batch(pool, client)
                if processed == 0:
                    await asyncio.sleep(POLL_INTERVAL_SECONDS)
    finally:
        await pool.close()


if __name__ == "__main__":
    asyncio.run(run_worker())
