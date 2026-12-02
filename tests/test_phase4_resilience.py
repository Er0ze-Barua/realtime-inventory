import asyncio
import base64
import json
import uuid
import httpx

from app.db import close_db_pool, init_db_pool
from app.redis_client import close_redis, get_redis, init_redis
from app.sse_hub import STREAM_KEY
from app.workers.projector import INDEX_KEY
from app.workers.reconciler import reconcile_once

API_URL = "http://127.0.0.1:8000"


def _decode_jwt_sub(token: str) -> str:
    payload_b64 = token.split(".")[1]
    padding = "=" * (-len(payload_b64) % 4)
    data = json.loads(base64.urlsafe_b64decode(payload_b64 + padding))
    return str(data.get("sub") or data.get("user_id") or data.get("id"))


def test_sse_reconnect_replays_only_missed_events():
    async def _run():
        await init_redis()
        r = get_redis()
        username = f"sse_sup_{uuid.uuid4().hex[:8]}"
        password = "testpass123"
        id_1 = None
        id_2 = None

        try:
            async with httpx.AsyncClient(base_url=API_URL, timeout=10.0) as client:
                reg = await client.post(
                    "/auth/register",
                    json={"username": username, "password": password, "role": "supplier"},
                )
                assert reg.status_code in (200, 201), reg.text

                login = await client.post(
                    "/auth/login",
                    json={"username": username, "password": password},
                )
                assert login.status_code == 200, login.text
                token = login.json().get("access_token") or login.json().get("token")
                supplier_id = _decode_jwt_sub(token)

                # Publish 2 sequential events for this supplier directly to Redis Stream
                id_1 = await r.xadd(
                    STREAM_KEY,
                    {
                        "supplier_id": supplier_id,
                        "event_type": "inventory.updated",
                        "payload": json.dumps({"inventory_id": 901, "quantity": 50, "version": 1}),
                    },
                )
                id_2 = await r.xadd(
                    STREAM_KEY,
                    {
                        "supplier_id": supplier_id,
                        "event_type": "inventory.updated",
                        "payload": json.dumps({"inventory_id": 901, "quantity": 42, "version": 2}),
                    },
                )

                # Mint single-use ticket and reconnect with Last-Event-ID = id_1
                ticket_res = await client.post(
                    "/supplier/stream-ticket",
                    headers={"Authorization": f"Bearer {token}"},
                )
                assert ticket_res.status_code == 200, ticket_res.text
                ticket = ticket_res.json()["ticket"]

                collected_lines: list[str] = []
                async with client.stream(
                    "GET",
                    f"/supplier/stream?ticket={ticket}",
                    headers={"Last-Event-ID": id_1},
                ) as stream_resp:
                    assert stream_resp.status_code == 200

                    async def _read_until_replayed():
                        async for line in stream_resp.aiter_lines():
                            collected_lines.append(line)
                            if line.startswith("data:") and '"version": 2' in line:
                                break

                    await asyncio.wait_for(_read_until_replayed(), timeout=5.0)

                joined = "\n".join(collected_lines)
                assert f"id: {id_1}" not in joined
                assert f"id: {id_2}" in joined
                assert '"quantity": 42' in joined
        finally:
            if id_1 or id_2:
                to_del = [x for x in (id_1, id_2) if x]
                await r.xdel(STREAM_KEY, *to_del)
            await close_redis()

    asyncio.run(_run())


def test_reconciler_heals_catalog_after_redis_flushdb():
    async def _run():
        await init_db_pool()
        await init_redis()
        r = get_redis()

        try:
            # Wipe Redis completely to simulate sudden cache loss
            await r.flushdb()
            assert await r.smembers(INDEX_KEY) == set()

            # Run one reconciliation pass
            summary = await reconcile_once()
            assert summary["pg_item_count"] >= 0
            assert summary["repaired"] == summary["pg_item_count"]

            # Verify GET /catalog serves from Redis again
            if summary["pg_item_count"] > 0:
                async with httpx.AsyncClient(base_url=API_URL, timeout=10.0) as client:
                    resp = await client.get("/catalog")
                assert resp.status_code == 200
                body = resp.json()
                assert body["source"] == "redis"
                assert len(body["items"]) == summary["pg_item_count"]
        finally:
            await close_redis()
            await close_db_pool()

    asyncio.run(_run())
    