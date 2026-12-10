import asyncio
import os
import subprocess
import sys
import asyncpg
import httpx
from aiohttp import web
from dotenv import load_dotenv

from app.worker import process_outbox_batch

load_dotenv()

BASE_URL = "http://127.0.0.1:8000"
DATABASE_URL = os.getenv("DATABASE_URL")


async def _create_account(client: httpx.AsyncClient, name: str, balance: int) -> str:
    res = await client.post(
        f"{BASE_URL}/accounts",
        json={"owner_name": name, "initial_balance": balance},
    )
    assert res.status_code == 201
    return res.json()["id"]


def test_dlq_list_and_replay():
    async def run():
        merchant_healthy = False

        async def handle_webhook(request: web.Request):
            if not merchant_healthy:
                return web.Response(status=503, text="merchant down")
            return web.Response(status=200, text="recovered")

        mock_app = web.Application()
        mock_app.router.add_post("/hook", handle_webhook)
        runner = web.AppRunner(mock_app)
        await runner.setup()
        site = web.TCPSite(runner, "127.0.0.1", 0)
        await site.start()
        port = runner.addresses[0][1]

        pool = await asyncpg.create_pool(dsn=DATABASE_URL, min_size=1, max_size=5)

        try:
            async with httpx.AsyncClient(timeout=15.0) as client:
                alice_id = await _create_account(client, "Alice_DLQ", 100_000)
                merchant_id = await _create_account(client, "Merchant_DLQ", 0)

                wh = (
                    await client.post(
                        f"{BASE_URL}/webhooks",
                        json={
                            "account_id": merchant_id,
                            "url": f"http://127.0.0.1:{port}/hook",
                        },
                    )
                ).json()

                tx_id = (
                    await client.post(
                        f"{BASE_URL}/transfers",
                        json={
                            "from_account_id": alice_id,
                            "to_account_id": merchant_id,
                            "amount": 5_000,
                        },
                    )
                ).json()["transaction_id"]

                # Exhaust retries so the event lands in DLQ
                async with pool.acquire() as conn:
                    event_id = await conn.fetchval(
                        "UPDATE outbox_events SET max_attempts = 2 WHERE transaction_id = $1 RETURNING id",
                        tx_id,
                    )

                for _ in range(2):
                    async with pool.acquire() as conn:
                        await conn.execute(
                            "UPDATE outbox_events SET next_retry_at = NOW() WHERE id = $1",
                            event_id,
                        )
                    await process_outbox_batch(pool, client)

                # 1. Verify event appears in GET /webhooks/dlq
                dlq_res = await client.get(f"{BASE_URL}/webhooks/dlq")
                assert dlq_res.status_code == 200
                dlq_ids = [item["id"] for item in dlq_res.json()]
                assert str(event_id) in dlq_ids

                # 2. Bring merchant back online and replay via POST /webhooks/dlq/{id}/replay
                merchant_healthy = True
                replay_res = await client.post(
                    f"{BASE_URL}/webhooks/dlq/{event_id}/replay"
                )
                assert replay_res.status_code == 200
                assert replay_res.json()["status"] == "PENDING"
                assert replay_res.json()["attempts"] == 0

                # 3. Worker delivers replayed event cleanly
                await process_outbox_batch(pool, client)

                async with pool.acquire() as conn:
                    row = await conn.fetchrow(
                        "SELECT status, attempts FROM outbox_events WHERE id = $1",
                        event_id,
                    )
                assert row["status"] == "DELIVERED"
                assert row["attempts"] == 1
        finally:
            await pool.close()
            await runner.cleanup()

    asyncio.run(run())


def test_worker_sigkill_mid_delivery_recovers_via_lease():
    async def run():
        first_attempt_arrived = asyncio.Event()
        delivered_count = 0
        call_num = 0

        async def handle_slow_then_ok(request: web.Request):
            nonlocal call_num, delivered_count
            call_num += 1
            if call_num == 1:
                first_attempt_arrived.set()
                # Hold connection open so the test can SIGKILL worker 1 mid-flight
                await asyncio.sleep(10)
                return web.Response(status=200, text="too late")
            delivered_count += 1
            return web.Response(status=200, text="delivered by worker 2")

        mock_app = web.Application()
        mock_app.router.add_post("/chaos", handle_slow_then_ok)
        runner = web.AppRunner(mock_app)
        await runner.setup()
        site = web.TCPSite(runner, "127.0.0.1", 0)
        await site.start()
        port = runner.addresses[0][1]

        pool = await asyncpg.create_pool(dsn=DATABASE_URL, min_size=1, max_size=5)
        worker1 = None

        try:
            async with httpx.AsyncClient(timeout=15.0) as client:
                alice_id = await _create_account(client, "Alice_Chaos", 100_000)
                merchant_id = await _create_account(client, "Merchant_Chaos", 0)

                await client.post(
                    f"{BASE_URL}/webhooks",
                    json={
                        "account_id": merchant_id,
                        "url": f"http://127.0.0.1:{port}/chaos",
                    },
                )

                tx_id = (
                    await client.post(
                        f"{BASE_URL}/transfers",
                        json={
                            "from_account_id": alice_id,
                            "to_account_id": merchant_id,
                            "amount": 2_500,
                        },
                    )
                ).json()["transaction_id"]

                # Start Worker 1 as a real OS subprocess with a 2-second visibility lease
                worker_env = {
                    **os.environ,
                    "DATABASE_URL": DATABASE_URL or "",
                    "OUTBOX_LEASE_SECONDS": "2",
                    "WORKER_POLL_INTERVAL": "0.1",
                }
                worker1 = subprocess.Popen(
                    [sys.executable, "-m", "app.worker"],
                    env=worker_env,
                )

                # Wait until Worker 1 is actively mid-HTTP request, then SIGKILL it
                await asyncio.wait_for(first_attempt_arrived.wait(), timeout=10.0)
                worker1.kill()
                worker1.wait(timeout=5)
                worker1 = None

                # Event must still be PENDING right after Worker 1 crashes
                async with pool.acquire() as conn:
                    status_after_crash = await conn.fetchval(
                        "SELECT status FROM outbox_events WHERE transaction_id = $1",
                        tx_id,
                    )
                assert status_after_crash == "PENDING"

                # Wait for the 2-second visibility lease to expire, then Worker 2 reclaims it
                await asyncio.sleep(2.5)
                await process_outbox_batch(pool, client)

                async with pool.acquire() as conn:
                    row = await conn.fetchrow(
                        "SELECT status, attempts FROM outbox_events WHERE transaction_id = $1",
                        tx_id,
                    )
                assert row["status"] == "DELIVERED"
                assert row["attempts"] == 1
                assert delivered_count == 1
        finally:
            if worker1 and worker1.poll() is None:
                worker1.kill()
                worker1.wait()
            await pool.close()
            await runner.cleanup()

    asyncio.run(run())
