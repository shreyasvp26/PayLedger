import asyncio
import uuid
import httpx

BASE_URL = "http://127.0.0.1:8000"


async def create_account(client: httpx.AsyncClient, name: str, balance: int) -> str:
    res = await client.post(
        f"{BASE_URL}/accounts",
        json={"owner_name": name, "initial_balance": balance},
    )
    assert res.status_code == 201
    return res.json()["id"]


async def get_balance(client: httpx.AsyncClient, account_id: str) -> int:
    res = await client.get(f"{BASE_URL}/accounts/{account_id}")
    assert res.status_code == 200
    return res.json()["balance"]


def test_idempotent_retries_charge_only_once():
    async def run():
        async with httpx.AsyncClient(timeout=30.0) as client:
            alice_id = await create_account(client, "Alice_Idem", 100_000)  # ₹1,000
            bob_id = await create_account(client, "Bob_Idem", 0)

            idem_key = f"pay-{uuid.uuid4()}"
            payload = {
                "from_account_id": alice_id,
                "to_account_id": bob_id,
                "amount": 25_000,  # ₹250
                "description": "Order #42",
            }

            # Fire 10 simultaneous retries with the EXACT same Idempotency-Key
            tasks = [
                client.post(
                    f"{BASE_URL}/transfers",
                    json=payload,
                    headers={"Idempotency-Key": idem_key},
                )
                for _ in range(10)
            ]
            responses = await asyncio.gather(*tasks)

            assert all(r.status_code == 201 for r in responses)

            # Every single response must return the exact same transaction_id
            tx_ids = {r.json()["transaction_id"] for r in responses}
            assert len(tx_ids) == 1, f"Expected 1 unique tx, got {tx_ids}"

            # Alice should only be charged ONCE (100000 - 25000 = 75000)
            assert await get_balance(client, alice_id) == 75_000
            assert await get_balance(client, bob_id) == 25_000

    asyncio.run(run())


def test_idempotency_key_payload_mismatch_returns_409():
    async def run():
        async with httpx.AsyncClient(timeout=30.0) as client:
            alice_id = await create_account(client, "Alice_Mismatch", 100_000)
            bob_id = await create_account(client, "Bob_Mismatch", 0)

            idem_key = f"pay-{uuid.uuid4()}"

            # First transfer: ₹250
            res1 = await client.post(
                f"{BASE_URL}/transfers",
                json={
                    "from_account_id": alice_id,
                    "to_account_id": bob_id,
                    "amount": 25_000,
                },
                headers={"Idempotency-Key": idem_key},
            )
            assert res1.status_code == 201

            # Second transfer: SAME key, DIFFERENT amount (₹500) -> must be rejected with 409
            res2 = await client.post(
                f"{BASE_URL}/transfers",
                json={
                    "from_account_id": alice_id,
                    "to_account_id": bob_id,
                    "amount": 50_000,
                },
                headers={"Idempotency-Key": idem_key},
            )
            assert res2.status_code == 409

            # Balance should still reflect only the first ₹250 transfer
            assert await get_balance(client, alice_id) == 75_000

    asyncio.run(run())
