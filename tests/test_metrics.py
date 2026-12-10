import asyncio
import httpx

BASE_URL = "http://127.0.0.1:8000"


def test_prometheus_metrics_endpoint():
    async def run():
        async with httpx.AsyncClient(timeout=10.0) as client:
            health = await client.get(f"{BASE_URL}/health")
            assert health.status_code == 200

            res = await client.get(f"{BASE_URL}/metrics")
            assert res.status_code == 200
            body = res.text
            assert "payledger_http_requests_total" in body
            assert "payledger_http_request_duration_seconds" in body
            assert "payledger_db_pool_connections" in body
            assert "payledger_outbox_events" in body

    asyncio.run(run())
