import hashlib
import hmac
import secrets
from uuid import UUID
import asyncpg


class WebhookError(Exception):
    def __init__(self, message: str, status_code: int = 400):
        self.message = message
        self.status_code = status_code
        super().__init__(message)


async def register_webhook(
    pool: asyncpg.Pool, account_id: UUID, url: str
) -> dict:
    secret = f"whsec_{secrets.token_hex(24)}"

    async with pool.acquire() as conn:
        account_exists = await conn.fetchval(
            "SELECT 1 FROM accounts WHERE id = $1",
            account_id,
        )
        if not account_exists:
            raise WebhookError("Account not found", status_code=404)

        row = await conn.fetchrow(
            """
            INSERT INTO webhook_endpoints (account_id, url, secret)
            VALUES ($1, $2, $3)
            RETURNING id, account_id, url, secret, is_active, created_at
            """,
            account_id,
            url,
            secret,
        )
        return dict(row)


def compute_hmac_signature(secret: str, timestamp: int, payload_json: str) -> str:
    signed_content = f"{timestamp}.{payload_json}".encode("utf-8")
    return hmac.new(
        secret.encode("utf-8"),
        signed_content,
        hashlib.sha256,
    ).hexdigest()


async def list_dlq_events(pool: asyncpg.Pool, limit: int = 50) -> list[dict]:
    async with pool.acquire() as conn:
        rows = await conn.fetch(
            """
            SELECT e.id, e.endpoint_id, w.url, e.transaction_id, e.event_type,
                   e.status, e.attempts, e.max_attempts, e.last_error, e.created_at
            FROM outbox_events e
            JOIN webhook_endpoints w ON e.endpoint_id = w.id
            WHERE e.status = 'DLQ'
            ORDER BY e.created_at DESC
            LIMIT $1
            """,
            limit,
        )
        return [dict(row) for row in rows]


async def replay_dlq_event(pool: asyncpg.Pool, event_id: UUID) -> dict:
    async with pool.acquire() as conn:
        row = await conn.fetchrow(
            """
            UPDATE outbox_events
            SET status = 'PENDING',
                attempts = 0,
                next_retry_at = NOW(),
                last_error = NULL
            WHERE id = $1 AND status = 'DLQ'
            RETURNING id, endpoint_id, transaction_id, event_type,
                      status, attempts, max_attempts, next_retry_at
            """,
            event_id,
        )
        if not row:
            raise WebhookError(
                "DLQ event not found or already replayed", status_code=404
            )
        return dict(row)
