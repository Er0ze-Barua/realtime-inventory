import asyncio
import uuid

import httpx
import pytest

from app.db import close_db_pool, get_pool, init_db_pool
from app.main import app


@pytest.mark.asyncio
async def test_concurrent_orders_no_oversell_and_idempotency():
    await init_db_pool()
    pool = get_pool()
    transport = httpx.ASGITransport(app=app)

    try:
        async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
            tag = uuid.uuid4().hex[:8]

            # 1. Register & login a fresh supplier and shop
            sup_creds = {"username": f"sup_{tag}", "password": "password123", "role": "supplier"}
            shop_creds = {"username": f"shop_{tag}", "password": "password123", "role": "shop"}

            assert (await client.post("/auth/register", json=sup_creds)).status_code == 201
            assert (await client.post("/auth/register", json=shop_creds)).status_code == 201

            sup_token = (await client.post("/auth/login", json=sup_creds)).json()["access_token"]
            shop_token = (await client.post("/auth/login", json=shop_creds)).json()["access_token"]

            sup_headers = {"Authorization": f"Bearer {sup_token}"}
            shop_headers = {"Authorization": f"Bearer {shop_token}"}

            # 2. Supplier creates an item with exact stock = 50
            create_res = await client.post(
                "/inventory",
                json={"sku": f"RACE-{tag}", "name": "GPU Rig", "quantity": 50},
                headers=sup_headers,
            )
            assert create_res.status_code == 201
            inventory_id = create_res.json()["id"]

            # 3. Fire 200 concurrent orders of qty=1 against 50 stock
            async def place_one(i: int):
                headers = {**shop_headers, "Idempotency-Key": f"race-{tag}-{i}"}
                return await client.post(
                    "/orders",
                    json={"inventory_id": inventory_id, "quantity": 1},
                    headers=headers,
                )

            responses = await asyncio.gather(*(place_one(i) for i in range(200)))
            codes = [r.status_code for r in responses]

            assert codes.count(201) == 50, f"Expected 50 successes, got {codes.count(201)}"
            assert codes.count(409) == 150, f"Expected 150 conflicts, got {codes.count(409)}"

            # 4. Verify Postgres invariants directly
            final_qty = await pool.fetchval("SELECT quantity FROM inventory WHERE id = $1", inventory_id)
            order_count = await pool.fetchval("SELECT COUNT(*) FROM orders WHERE inventory_id = $1", inventory_id)
            outbox_count = await pool.fetchval(
                "SELECT COUNT(*) FROM inventory_outbox WHERE inventory_id = $1 AND event_type = 'order.created'",
                inventory_id,
            )
            assert final_qty == 0
            assert order_count == 50
            assert outbox_count == 50

            # 5. Concurrent Idempotency Retry Test (10 identical requests, 1 key)
            restock = await client.patch(
                f"/inventory/{inventory_id}/stock",
                json={"delta": 10},
                headers=sup_headers,
            )
            assert restock.status_code == 200

            shared_key = f"retry-{tag}"
            retry_headers = {**shop_headers, "Idempotency-Key": shared_key}

            retry_responses = await asyncio.gather(
                *(
                    client.post(
                        "/orders",
                        json={"inventory_id": inventory_id, "quantity": 3},
                        headers=retry_headers,
                    )
                    for _ in range(10)
                )
            )
            assert all(r.status_code == 201 for r in retry_responses)
            order_ids = {r.json()["id"] for r in retry_responses}
            assert len(order_ids) == 1, f"Duplicate orders created on retry: {order_ids}"

            qty_after_retry = await pool.fetchval("SELECT quantity FROM inventory WHERE id = $1", inventory_id)
            assert qty_after_retry == 7
    finally:
        await close_db_pool()