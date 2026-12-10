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


def test_rate_limiter_blocks_excess_transfers():
    async def run():
        async with httpx.AsyncClient(timeout=30.0) as client:
            alice_id = await create_account(client, "Alice_RateLimit", 1_000_000)
            bob_id = await create_account(client, "Bob_RateLimit", 0)

            # Fire 105 transfers from Alice (limit is 100 per 60s)
            tasks = [
                client.post(
                    f"{BASE_URL}/transfers",
                    json={
                        "from_account_id": alice_id,
                        "to_account_id": bob_id,
                        "amount": 100,
                    },
                )
                for _ in range(105)
            ]
            responses = await asyncio.gather(*tasks)
            status_codes = [r.status_code for r in responses]

            assert status_codes.count(201) == 100, f"Expected 100 allowed, got {status_codes.count(201)}"
            assert status_codes.count(429) == 5, f"Expected 5 rate-limited, got {status_codes.count(429)}"

    asyncio.run(run())
