import random
import uuid
import httpx
from locust import HttpUser, task, events

ACCOUNT_IDS: list[str] = []


@events.test_start.add_listener
def setup_accounts(environment, **kwargs):
    """Create 50 funded accounts once before the load test begins."""
    base_url = environment.host or "http://127.0.0.1:8000"
    ACCOUNT_IDS.clear()
    with httpx.Client(timeout=15.0) as client:
        for i in range(50):
            res = client.post(
                f"{base_url}/accounts",
                json={"owner_name": f"LoadUser_{i}", "initial_balance": 10_000_000},
            )
            res.raise_for_status()
            ACCOUNT_IDS.append(res.json()["id"])
    print(f"Seeded {len(ACCOUNT_IDS)} accounts for load testing.")


class PayLedgerUser(HttpUser):
    @task(4)
    def transfer_funds(self):
        sender, receiver = random.sample(ACCOUNT_IDS, 2)
        self.client.post(
            "/transfers",
            json={
                "from_account_id": sender,
                "to_account_id": receiver,
                "amount": random.randint(100, 1000),
                "description": "locust benchmark",
            },
            headers={"Idempotency-Key": str(uuid.uuid4())},
            name="/transfers",
        )

    @task(1)
    def read_account(self):
        account_id = random.choice(ACCOUNT_IDS)
        self.client.get(f"/accounts/{account_id}", name="/accounts/{id}")
