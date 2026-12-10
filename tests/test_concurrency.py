import asyncio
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


async def send_transfer(
    client: httpx.AsyncClient, from_id: str, to_id: str, amount: int
) -> int:
    res = await client.post(
        f"{BASE_URL}/transfers",
        json={
            "from_account_id": from_id,
            "to_account_id": to_id,
            "amount": amount,
            "description": "concurrency test",
        },
    )
    return res.status_code


def test_no_double_spend_under_concurrency():
    async def run():
        # Timeout increased slightly because 50 requests queue behind Postgres row locks
        async with httpx.AsyncClient(timeout=30.0) as client:
            alice_id = await create_account(client, "Alice_DoubleSpend", 100_000)  # ₹1,000
            bob_id = await create_account(client, "Bob_DoubleSpend", 0)

            # Fire 50 simultaneous ₹100 transfers (total attempted: ₹5,000)
            tasks = [
                send_transfer(client, alice_id, bob_id, 10_000)
                for _ in range(50)
            ]
            status_codes = await asyncio.gather(*tasks)

            succeeded = status_codes.count(201)
            rejected = status_codes.count(400)
            server_errors = sum(1 for code in status_codes if code >= 500)

            alice_final = await get_balance(client, alice_id)
            bob_final = await get_balance(client, bob_id)

            assert server_errors == 0, f"Unexpected 5xx errors: {status_codes}"
            assert succeeded == 10, f"Expected 10 successes, got {succeeded}"
            assert rejected == 40, f"Expected 40 rejections, got {rejected}"
            assert alice_final == 0, f"Alice should have 0, got {alice_final}"
            assert bob_final == 100_000, f"Bob should have 100000, got {bob_final}"

    asyncio.run(run())


def test_no_deadlock_on_bidirectional_transfers():
    async def run():
        async with httpx.AsyncClient(timeout=30.0) as client:
            alice_id = await create_account(client, "Alice_Deadlock", 1_000_000)  # ₹10,000
            bob_id = await create_account(client, "Bob_Deadlock", 1_000_000)      # ₹10,000

            # 25 Alice -> Bob and 25 Bob -> Alice fired at the exact same time
            tasks = []
            for _ in range(25):
                tasks.append(send_transfer(client, alice_id, bob_id, 10_000))
                tasks.append(send_transfer(client, bob_id, alice_id, 10_000))

            status_codes = await asyncio.gather(*tasks)

            alice_final = await get_balance(client, alice_id)
            bob_final = await get_balance(client, bob_id)

            assert status_codes.count(201) == 50, f"Some transfers failed: {status_codes}"
            assert alice_final == 1_000_000, f"Alice balance mismatch: {alice_final}"
            assert bob_final == 1_000_000, f"Bob balance mismatch: {bob_final}"

    asyncio.run(run())
