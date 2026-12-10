import asyncio
import httpx
import pytest

from app.services.webhooks import validate_webhook_url, WebhookError

BASE_URL = "http://127.0.0.1:8000"


def test_ssrf_blocks_internal_and_metadata_urls():
    async def run():
        async with httpx.AsyncClient(timeout=15.0) as client:
            acc = await client.post(
                f"{BASE_URL}/accounts",
                json={"owner_name": "SSRF_Test", "initial_balance": 0},
            )
            assert acc.status_code == 201
            account_id = acc.json()["id"]

            blocked_urls = [
                "http://169.254.169.254/latest/meta-data/",
                "http://10.0.0.1/internal",
                "http://192.168.1.1/admin",
                "http://[::ffff:169.254.169.254]/latest/meta-data/",
                "http://redis:6379/",
                "http://db:5432/",
            ]

            for bad_url in blocked_urls:
                res = await client.post(
                    f"{BASE_URL}/webhooks",
                    json={"account_id": account_id, "url": bad_url},
                )
                assert res.status_code == 400, (
                    f"Expected 400 for {bad_url}, got {res.status_code}: {res.text}"
                )

    asyncio.run(run())


def test_ssrf_blocks_loopback_in_production_mode():
    async def run():
        for url in ("http://127.0.0.1:8000/hook", "http://localhost:8000/hook"):
            with pytest.raises(WebhookError) as exc_info:
                await validate_webhook_url(url, allow_loopback=False)
            assert exc_info.value.status_code == 400

    asyncio.run(run())
