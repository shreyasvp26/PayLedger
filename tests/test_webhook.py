import asyncio
import hashlib
import hmac
import os
import asyncpg
import httpx
from aiohttp import web
from dotenv import load_dotenv

from app.worker import process_outbox_batch

load_dotenv()

BASE_URL = "http://127.0.0.1:8000"
DATABASE_URL = os.getenv("DATABASE_URL")


def verify_signature(secret: str, sig_header: str, raw_body: str) -> bool:
    parts = dict(item.split("=", 1) for item in sig_header.split(","))
    timestamp = parts["t"]
    received_sig = parts["v1"]
    expected_sig = hmac.new(
        secret.encode("utf-8"),
        f"{timestamp}.{raw_body}".encode("utf-8"),
        hashlib.sha256,
    ).hexdigest()
    return hmac.compare_digest(expected_sig, received_sig)


async def create_account(client: httpx.AsyncClient, name: str, balance: int) -> str:
    res = await client.post(
        f"{BASE_URL}/accounts",
        json={"owner_name": name, "initial_balance": balance},
    )
    assert res.status_code == 201
    return res.json()["id"]


def test_webhook_hmac_delivery_retries_and_dlq():
    async def run():
        received_requests = []
        flaky_attempts = 0

        # Local mock merchant HTTP server with 3 routes
        async def handle_ok(request: web.Request):
            raw = await request.text()
            received_requests.append(
                {
                    "body": raw,
                    "sig": request.headers.get("X-PayLedger-Signature", ""),
                }
            )
            return web.Response(status=200, text="ok")

        async def handle_flaky(request: web.Request):
            nonlocal flaky_attempts
            flaky_attempts += 1
            if flaky_attempts < 3:
                return web.Response(status=500, text="temporary error")
            return web.Response(status=200, text="recovered")

        async def handle_dead(request: web.Request):
            return web.Response(status=503, text="permanently down")

        mock_app = web.Application()
        mock_app.router.add_post("/ok", handle_ok)
        mock_app.router.add_post("/flaky", handle_flaky)
        mock_app.router.add_post("/dead", handle_dead)

        runner = web.AppRunner(mock_app)
        await runner.setup()
        site = web.TCPSite(runner, "127.0.0.1", 0)
        await site.start()
        port = runner.addresses[0][1]
        merchant_base = f"http://127.0.0.1:{port}"

        pool = await asyncpg.create_pool(dsn=DATABASE_URL, min_size=1, max_size=5)

        try:
            async with httpx.AsyncClient(timeout=15.0) as client:
                alice_id = await create_account(client, "Alice_Webhook", 500_000)
                merchant_ok = await create_account(client, "Merchant_OK", 0)
                merchant_flaky = await create_account(client, "Merchant_Flaky", 0)
                merchant_dead = await create_account(client, "Merchant_Dead", 0)

                # Register 3 webhook endpoints
                wh_ok = (
                    await client.post(
                        f"{BASE_URL}/webhooks",
                        json={"account_id": merchant_ok, "url": f"{merchant_base}/ok"},
                    )
                ).json()
                wh_flaky = (
                    await client.post(
                        f"{BASE_URL}/webhooks",
                        json={"account_id": merchant_flaky, "url": f"{merchant_base}/flaky"},
                    )
                ).json()
                wh_dead = (
                    await client.post(
                        f"{BASE_URL}/webhooks",
                        json={"account_id": merchant_dead, "url": f"{merchant_base}/dead"},
                    )
                ).json()

                # Trigger 1 transfer to each merchant
                tx_ok = (
                    await client.post(
                        f"{BASE_URL}/transfers",
                        json={
                            "from_account_id": alice_id,
                            "to_account_id": merchant_ok,
                            "amount": 10_000,
                        },
                    )
                ).json()["transaction_id"]

                tx_flaky = (
                    await client.post(
                        f"{BASE_URL}/transfers",
                        json={
                            "from_account_id": alice_id,
                            "to_account_id": merchant_flaky,
                            "amount": 10_000,
                        },
                    )
                ).json()["transaction_id"]

                tx_dead = (
                    await client.post(
                        f"{BASE_URL}/transfers",
                        json={
                            "from_account_id": alice_id,
                            "to_account_id": merchant_dead,
                            "amount": 10_000,
                        },
                    )
                ).json()["transaction_id"]

                # Speed up retry window & cap dead endpoint to 2 attempts for fast test execution
                async with pool.acquire() as conn:
                    await conn.execute(
                        "UPDATE outbox_events SET max_attempts = 2 WHERE endpoint_id = $1",
                        wh_dead["id"],
                    )

                # Run worker batches (resetting next_retry_at so we don't wait real backoff seconds)
                for _ in range(3):
                    async with pool.acquire() as conn:
                        await conn.execute(
                            "UPDATE outbox_events SET next_retry_at = NOW() WHERE status = 'PENDING'"
                        )
                    await process_outbox_batch(pool, client)

                # Assertions
                assert len(received_requests) == 1
                assert verify_signature(
                    wh_ok["secret"],
                    received_requests[0]["sig"],
                    received_requests[0]["body"],
                ), "HMAC signature verification failed!"

                async with pool.acquire() as conn:
                    row_ok = await conn.fetchrow(
                        "SELECT status, attempts FROM outbox_events WHERE transaction_id = $1",
                        tx_ok,
                    )
                    row_flaky = await conn.fetchrow(
                        "SELECT status, attempts FROM outbox_events WHERE transaction_id = $1",
                        tx_flaky,
                    )
                    row_dead = await conn.fetchrow(
                        "SELECT status, attempts, last_error FROM outbox_events WHERE transaction_id = $1",
                        tx_dead,
                    )

                assert row_ok["status"] == "DELIVERED" and row_ok["attempts"] == 1
                assert row_flaky["status"] == "DELIVERED" and row_flaky["attempts"] == 3
                assert row_dead["status"] == "DLQ" and row_dead["attempts"] == 2
                assert "HTTP 503" in row_dead["last_error"]
        finally:
            await pool.close()
            await runner.cleanup()

    asyncio.run(run())
