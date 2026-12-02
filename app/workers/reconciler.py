import asyncio
import os
from datetime import datetime, timezone

from app.db import close_db_pool, get_pool, init_db_pool
from app.redis_client import close_redis, get_redis, init_redis
from app.workers.projector import INDEX_KEY, PROJECT_LUA

RECONCILE_INTERVAL_SECONDS = float(os.getenv("RECONCILE_INTERVAL_SECONDS", "10"))
STATS_KEY = "reconciler:stats"


async def reconcile_once() -> dict[str, int | str]:
    pool = get_pool()
    r = get_redis()
    script = r.register_script(PROJECT_LUA)

    rows = await pool.fetch(
        """
        SELECT id, supplier_id, sku, name, quantity, version
        FROM inventory
        ORDER BY id ASC
        """
    )

    pg_ids = {str(row["id"]) for row in rows}
    redis_ids = set(await r.smembers(INDEX_KEY))

    ordered_pg_ids = [str(row["id"]) for row in rows]
    redis_map: dict[str, dict[str, str]] = {}
    if ordered_pg_ids:
        pipe = r.pipeline(transaction=False)
        for item_id in ordered_pg_ids:
            pipe.hgetall(f"catalog:item:{item_id}")
        raw_hashes = await pipe.execute()
        for item_id, data in zip(ordered_pg_ids, raw_hashes):
            if data:
                redis_map[item_id] = data

    drift_detected = 0
    repaired = 0

    for row in rows:
        item_id = str(row["id"])
        cached = redis_map.get(item_id)

        needs_repair = False
        if not cached:
            needs_repair = True
        else:
            cached_version = int(cached.get("version", -1))
            cached_qty = int(cached.get("quantity", -1))
            if cached_version < row["version"] or (
                cached_version == row["version"] and cached_qty != row["quantity"]
            ):
                needs_repair = True

        if needs_repair:
            drift_detected += 1
            applied = await script(
                keys=[f"catalog:item:{item_id}", INDEX_KEY],
                args=[
                    item_id,
                    str(row["supplier_id"]),
                    row["sku"],
                    row["name"],
                    str(row["quantity"]),
                    str(row["version"]),
                ],
            )
            if int(applied) == 1:
                repaired += 1

    orphans = redis_ids - pg_ids
    orphans_removed = 0
    if orphans:
        pipe = r.pipeline(transaction=False)
        for orphan_id in orphans:
            pipe.srem(INDEX_KEY, orphan_id)
            pipe.delete(f"catalog:item:{orphan_id}")
        await pipe.execute()
        orphans_removed = len(orphans)

    now_iso = datetime.now(timezone.utc).isoformat()
    await r.hincrby(STATS_KEY, "total_runs", 1)
    await r.hincrby(STATS_KEY, "total_drift_detected", drift_detected)
    await r.hincrby(STATS_KEY, "total_repaired", repaired)
    await r.hincrby(STATS_KEY, "total_orphans_removed", orphans_removed)
    await r.hset(
        STATS_KEY,
        mapping={
            "last_run_at": now_iso,
            "last_drift_detected": str(drift_detected),
            "last_repaired": str(repaired),
            "pg_item_count": str(len(rows)),
            "redis_item_count": str(len(pg_ids)),
        },
    )

    return {
        "last_run_at": now_iso,
        "pg_item_count": len(rows),
        "drift_detected": drift_detected,
        "repaired": repaired,
        "orphans_removed": orphans_removed,
    }


async def run_reconciler() -> None:
    await init_db_pool()
    await init_redis()
    print(f"[reconciler] started -> checking drift every {RECONCILE_INTERVAL_SECONDS}s")

    try:
        while True:
            try:
                summary = await reconcile_once()
                if summary["drift_detected"] or summary["orphans_removed"]:
                    print(f"[reconciler] healed drift: {summary}")
            except Exception as exc:
                print(f"[reconciler] error: {exc!r}")

            await asyncio.sleep(RECONCILE_INTERVAL_SECONDS)
    except asyncio.CancelledError:
        pass
    finally:
        await close_redis()
        await close_db_pool()


if __name__ == "__main__":
    try:
        asyncio.run(run_reconciler())
    except KeyboardInterrupt:
        print("\n[reconciler] stopped")