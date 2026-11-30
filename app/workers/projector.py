import asyncio
import json
import os
import socket

from redis.exceptions import ResponseError

from app.redis_client import close_redis, get_redis, init_redis

STREAM_KEY = "inventory:events"
INDEX_KEY = "catalog:items"
GROUP_NAME = "catalog_projectors"
CONSUMER_NAME = f"projector-{socket.gethostname()}-{os.getpid()}"

BATCH_SIZE = 50
BLOCK_MS = 2000
CLAIM_IDLE_MS = 30_000

PROJECT_LUA = """
local current_ver = tonumber(redis.call("HGET", KEYS[1], "version") or "-1")
local incoming_ver = tonumber(ARGV[6])

if incoming_ver <= current_ver then
    return 0
end

redis.call("HSET", KEYS[1],
    "inventory_id", ARGV[1],
    "supplier_id", ARGV[2],
    "quantity", ARGV[5],
    "version", ARGV[6]
)

if ARGV[3] ~= "" then
    redis.call("HSET", KEYS[1], "sku", ARGV[3])
end
if ARGV[4] ~= "" then
    redis.call("HSET", KEYS[1], "name", ARGV[4])
end

redis.call("SADD", KEYS[2], ARGV[1])
return 1
"""


async def ensure_group() -> None:
    r = get_redis()
    try:
        await r.xgroup_create(
            name=STREAM_KEY,
            groupname=GROUP_NAME,
            id="0",
            mkstream=True,
        )
    except ResponseError as exc:
        if "BUSYGROUP" not in str(exc):
            raise


async def process_entries(project_script, entries: list) -> int:
    r = get_redis()
    processed = 0

    for entry_id, fields in entries:
        if not fields:
            await r.xack(STREAM_KEY, GROUP_NAME, entry_id)
            continue

        payload = json.loads(fields["payload"])
        inventory_id = str(fields["inventory_id"])
        supplier_id = str(fields["supplier_id"])
        sku = str(payload.get("sku", ""))
        name = str(payload.get("name", ""))
        quantity = str(payload["quantity"])
        version = str(payload["version"])

        item_key = f"catalog:item:{inventory_id}"
        await project_script(
            keys=[item_key, INDEX_KEY],
            args=[inventory_id, supplier_id, sku, name, quantity, version],
        )

        await r.xack(STREAM_KEY, GROUP_NAME, entry_id)
        processed += 1

    return processed


async def reclaim_stuck(project_script) -> int:
    r = get_redis()
    _, messages, _ = await r.xautoclaim(
        name=STREAM_KEY,
        groupname=GROUP_NAME,
        consumername=CONSUMER_NAME,
        min_idle_time=CLAIM_IDLE_MS,
        start_id="0-0",
        count=BATCH_SIZE,
    )
    if not messages:
        return 0
    return await process_entries(project_script, messages)


async def run_forever() -> None:
    await init_redis()
    r = get_redis()
    await ensure_group()
    project_script = r.register_script(PROJECT_LUA)
    print(f"[projector] started ({CONSUMER_NAME}) -> listening to '{STREAM_KEY}'")

    try:
        while True:
            try:
                reclaimed = await reclaim_stuck(project_script)
                if reclaimed > 0:
                    print(f"[projector] reclaimed {reclaimed} stuck events")

                resp = await r.xreadgroup(
                    groupname=GROUP_NAME,
                    consumername=CONSUMER_NAME,
                    streams={STREAM_KEY: ">"},
                    count=BATCH_SIZE,
                    block=BLOCK_MS,
                )
                if not resp:
                    continue

                for _, entries in resp:
                    count = await process_entries(project_script, entries)
                    if count > 0:
                        print(f"[projector] projected {count} events")
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                print(f"[projector] error: {exc!r} - retrying in 1s")
                await asyncio.sleep(1.0)
    except asyncio.CancelledError:
        pass
    finally:
        await close_redis()
        print("[projector] stopped cleanly")


if __name__ == "__main__":
    try:
        asyncio.run(run_forever())
    except KeyboardInterrupt:
        pass