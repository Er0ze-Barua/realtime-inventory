import asyncio
import httpx

from app.redis_client import close_redis, get_redis, init_redis
from app.workers.projector import INDEX_KEY, PROJECT_LUA

API_URL = "http://127.0.0.1:8000"


def test_lua_rejects_stale_version():
    async def _run():
        await init_redis()
        r = get_redis()
        test_id = "999999"
        test_key = f"catalog:item:{test_id}"
        script = r.register_script(PROJECT_LUA)

        try:
            await r.delete(test_key)
            await r.srem(INDEX_KEY, test_id)

            # Apply version 10 (quantity = 20) -> should succeed (returns 1)
            applied = await script(
                keys=[test_key, INDEX_KEY],
                args=[test_id, "1", "TEST-SKU", "Test Item", "20", "10"],
            )
            assert applied == 1

            # Replay older version 5 (quantity = 99) -> should be rejected (returns 0)
            stale = await script(
                keys=[test_key, INDEX_KEY],
                args=[test_id, "1", "TEST-SKU", "Test Item", "99", "5"],
            )
            assert stale == 0

            # Confirm Redis still holds version 10 and quantity 20
            data = await r.hgetall(test_key)
            assert data["version"] == "10"
            assert data["quantity"] == "20"
        finally:
            await r.delete(test_key)
            await r.srem(INDEX_KEY, test_id)
            await close_redis()

    asyncio.run(_run())


def test_catalog_falls_back_to_postgres_when_redis_empty():
    async def _run():
        await init_redis()
        r = get_redis()
        original_ids = await r.smembers(INDEX_KEY)

        try:
            # Wipe the Redis catalog index to simulate cache loss
            await r.delete(INDEX_KEY)

            async with httpx.AsyncClient(base_url=API_URL) as client:
                resp = await client.get("/catalog")

            assert resp.status_code == 200
            body = resp.json()
            assert body["source"] == "postgres_fallback"
            assert len(body["items"]) > 0
        finally:
            # Restore Redis index so catalog returns to fast path
            if original_ids:
                await r.sadd(INDEX_KEY, *original_ids)
            await close_redis()

    asyncio.run(_run())