import asyncio
import json

from app.db import close_db_pool , get_pool , init_db_pool
from app.redis_client import close_redis , get_redis , init_redis

STREAM_KEY = "inventory:events"
STREAM_MAXLEN = 10_000
BATCH_SIZE = 50
POLL_INTERVAL_SECONDS = 0.2

async def relay_batch()->int:
    pool = get_pool()
    r= get_redis()

    async with pool.acquire() as conn:
        async with conn.transaction():
            rows = await conn.fetch(
                """SELECT id, event_type , supplier_id , inventory_id, payload
                FROM inventory_outbox
                WHERE published_at IS NULL
                ORDER BY id ASC
                LIMIT $1
                FOR UPDATE SKIP LOCKED
                """, 
                BATCH_SIZE,
            )
            if not rows:
                return 0

            pipe = r.pipeline(transaction=False)
            ids:list[int] = []

            for row in rows:
                payload = row["payload"]
                payload_str = payload if isinstance(payload,str) else json.dumps(payload)

                pipe.xadd(
                    STREAM_KEY,
                    {
                        "outbox_id":str(row["id"]),
                        "event_type":row["event_type"],
                        "supplier_id":str(row["supplier_id"]),
                        "inventory_id":str(row["inventory_id"]),
                        "payload":payload_str,
                    },
                    maxlen = STREAM_MAXLEN,
                    approximate=True,
                )
                ids.append(row["id"])
            await pipe.execute()

            await conn.execute(
                """UPDATE inventory_outbox
                SET published_at = NOW()
                WHERE id = ANY($1::bigint[])
                """,
                ids,
            )
            return len(rows)

async def run_forever()->None:
    await init_db_pool()
    await init_redis()
    print(f"[outbox_relay] started -> publishing to '{STREAM_KEY}'")

    try:
        while True:
            try:
                count = await relay_batch()
                if count>0:
                    print(f"[outbox_relay] published {count} events")
                else:
                    await asyncio.sleep(POLL_INTERVAL_SECONDS)
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                print(f"[outbox_relay] error: {exc!r} - retrying in 1s")
                await asyncio.sleep(1.0)
    except asyncio.CancelledError:
        pass
    finally:
        await close_redis()
        await close_db_pool()
        print("[outbox_relay] stopped cleanly")

if __name__ == "__main__":
    try:
        asyncio.run(run_forever())
    except KeyboardInterrupt:
        pass