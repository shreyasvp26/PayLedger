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
