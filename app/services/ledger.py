import hashlib
import json
from uuid import UUID
import asyncpg


class TransferError(Exception):
    def __init__(self, message: str, status_code: int = 400):
        self.message = message
        self.status_code = status_code
        super().__init__(message)


def _compute_request_hash(
    from_account_id: UUID,
    to_account_id: UUID,
    amount: int,
    description: str | None,
) -> str:
    payload = {
        "from_account_id": str(from_account_id),
        "to_account_id": str(to_account_id),
        "amount": amount,
        "description": description,
    }
    canonical = json.dumps(payload, sort_keys=True)
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()


async def create_account(
    pool: asyncpg.Pool, owner_name: str, initial_balance: int
) -> dict:
    async with pool.acquire() as conn:
        row = await conn.fetchrow(
            """
            INSERT INTO accounts (owner_name, balance)
            VALUES ($1, $2)
            RETURNING id, owner_name, currency, balance, created_at
            """,
            owner_name,
            initial_balance,
        )
        return dict(row)


async def get_account(pool: asyncpg.Pool, account_id: UUID) -> dict | None:
    async with pool.acquire() as conn:
        row = await conn.fetchrow(
            "SELECT id, owner_name, currency, balance, created_at FROM accounts WHERE id = $1",
            account_id,
        )
        return dict(row) if row else None


async def transfer_funds(
    pool: asyncpg.Pool,
    from_account_id: UUID,
    to_account_id: UUID,
    amount: int,
    description: str | None = None,
    idempotency_key: str | None = None,
) -> dict:
    if from_account_id == to_account_id:
        raise TransferError("Cannot transfer to the same account", status_code=400)

    request_hash = _compute_request_hash(
        from_account_id, to_account_id, amount, description
    )

    async with pool.acquire() as conn:
        async with conn.transaction():
            # 0. Idempotency check (atomic with the transfer)
            if idempotency_key:
                inserted = await conn.fetchrow(
                    """
                    INSERT INTO idempotency_keys (key, request_hash)
                    VALUES ($1, $2)
                    ON CONFLICT (key) DO NOTHING
                    RETURNING key
                    """,
                    idempotency_key,
                    request_hash,
                )

                if inserted is None:
                    existing = await conn.fetchrow(
                        """
                        SELECT request_hash, response_body
                        FROM idempotency_keys
                        WHERE key = $1
                        """,
                        idempotency_key,
                    )
                    if existing["request_hash"] != request_hash:
                        raise TransferError(
                            "Idempotency-Key already used with a different request payload",
                            status_code=409,
                        )
                    return json.loads(existing["response_body"])

            # 1. Deterministic lock ordering (ORDER BY id ASC) prevents deadlocks
            rows = await conn.fetch(
                """
                SELECT id, balance
                FROM accounts
                WHERE id IN ($1, $2)
                ORDER BY id ASC
                FOR UPDATE
                """,
                from_account_id,
                to_account_id,
            )

            accounts_by_id = {row["id"]: row for row in rows}

            if from_account_id not in accounts_by_id:
                raise TransferError("Sender account not found", status_code=404)
            if to_account_id not in accounts_by_id:
                raise TransferError("Receiver account not found", status_code=404)

            # 2. Check sufficient funds AFTER acquiring the lock
            sender_balance = accounts_by_id[from_account_id]["balance"]
            if sender_balance < amount:
                raise TransferError("Insufficient funds", status_code=400)

            # 3. Create the high-level transaction record
            tx = await conn.fetchrow(
                """
                INSERT INTO transactions (description, status)
                VALUES ($1, 'COMPLETED')
                RETURNING id, description, status, created_at
                """,
                description,
            )

            # 4. Append double-entry ledger rows (debit sender, credit receiver)
            await conn.executemany(
                """
                INSERT INTO ledger_entries (transaction_id, account_id, amount)
                VALUES ($1, $2, $3)
                """,
                [
                    (tx["id"], from_account_id, -amount),
                    (tx["id"], to_account_id, amount),
                ],
            )

            # 5. Update cached balances on accounts table
            await conn.execute(
                "UPDATE accounts SET balance = balance - $1 WHERE id = $2",
                amount,
                from_account_id,
            )
            await conn.execute(
                "UPDATE accounts SET balance = balance + $1 WHERE id = $2",
                amount,
                to_account_id,
            )

            result = {
                "transaction_id": str(tx["id"]),
                "from_account_id": str(from_account_id),
                "to_account_id": str(to_account_id),
                "amount": amount,
                "status": tx["status"],
                "created_at": tx["created_at"].isoformat(),
            }

            # 5b. Transactional Outbox: schedule webhooks for receiver's active endpoints
            endpoints = await conn.fetch(
                """
                SELECT id
                FROM webhook_endpoints
                WHERE account_id = $1 AND is_active = TRUE
                """,
                to_account_id,
            )
            for ep in endpoints:
                await conn.execute(
                    """
                    INSERT INTO outbox_events (endpoint_id, transaction_id, event_type, payload)
                    VALUES ($1, $2, 'transfer.completed', $3::jsonb)
                    """,
                    ep["id"],
                    tx["id"],
                    json.dumps(result),
                )

            # 6. Save response for future retries using the same idempotency key
            if idempotency_key:
                await conn.execute(
                    """
                    UPDATE idempotency_keys
                    SET response_status = 201, response_body = $1::jsonb
                    WHERE key = $2
                    """,
                    json.dumps(result),
                    idempotency_key,
                )

            return result
