from fastapi import APIRouter

from app.db import get_pool
from app.redis_client import get_redis

router = APIRouter(prefix="/catalog", tags=["catalog"])

INDEX_KEY = "catalog:items"


@router.get("")
async def get_catalog():
    try:
        r = get_redis()
        item_ids = await r.smembers(INDEX_KEY)

        if item_ids:
            sorted_ids = sorted(item_ids, key=int)
            pipe = r.pipeline(transaction=False)
            for item_id in sorted_ids:
                pipe.hgetall(f"catalog:item:{item_id}")
            raw_items = await pipe.execute()

            items = []
            for data in raw_items:
                if not data:
                    continue
                items.append(
                    {
                        "inventory_id": int(data["inventory_id"]),
                        "supplier_id": int(data["supplier_id"]),
                        "sku": data.get("sku", ""),
                        "name": data.get("name", ""),
                        "quantity": int(data["quantity"]),
                        "version": int(data["version"]),
                    }
                )

            if items:
                return {"source": "redis", "items": items}
    except Exception as exc:
        print(f"[catalog] redis fallback triggered: {exc!r}")

    pool = get_pool()
    rows = await pool.fetch(
        """
        SELECT id AS inventory_id, supplier_id, sku, name, quantity, version
        FROM inventory
        ORDER BY id ASC
        """
    )
    return {
        "source": "postgres_fallback",
        "items": [dict(row) for row in rows],
    }

@router.get("/reconciler-stats")
async def get_reconciler_stats():
    r = get_redis()
    stats = await r.hgetall("reconciler:stats")
    if not stats:
        return {"status": "no_runs_recorded", "stats": {}}
    return {"status": "ok", "stats": stats}