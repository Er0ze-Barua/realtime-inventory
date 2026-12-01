from pydantic.networks import MAX_EMAIL_LENGTH
from app.workers.outbox_relay import STREAM_KEY
import asyncio
from collections import defaultdict

from app.redis_client import get_redis

STREAM_KEY = "inventory:events"
MAX_EMAIL_QUEUE= 100

class SSEHub:
    def __init__(self) -> None:
        self._subscribers: dict[str,set[asyncio.Queue]] = defaultdict(set)
        self._task:asyncio.Task | None = None

    def subscribe(self , supplier_id:str) -> asyncio.Queue:
        queue: asyncio.Queue = asyncio.Queue(maxsize=MAX_EMAIL_QUEUE)
        self._subscribers[supplier_id].add(queue)
        return queue
    def unsubscribe(self , supplier_id:str , queue: asyncio.Queue) -> None:
        queues = self._subscribers.get(supplier_id)
        if not queues:
            return
        queues.discard(queue)
        if not queues:
            self._subscribers.pop(supplier_id,None)
    async def start(self) -> None:
        if self._task is None or self._task.done():
            self._task = asyncio.create_task(self._listen_loop())

    async def stop(self)-> None:
        if self._task is not None:
            self._task.cancel()
            try:
                await self._task
            except asyncio.CancelledError:
                pass
            self._task = None
    async def _listen_loop(self)->None:
        last_id = "$"
        while True:
            try:
                r = get_redis()
                resp = await r.xread(streams = {STREAM_KEY:last_id} , count = 100 , block = 2000,)
                if not resp:
                    continue
                for _,entries in resp:
                    for entry_id, fields in entries:
                        last_id = entry_id
                        if not fields:
                            continue

                        supplier_id = str(fields.get("supplier_id", ""))
                        queues = list(self._subscribers.get(supplier_id,()))
                        for q in queues:
                            try:
                                q.put_nowait((entry_id , fields))
                            except asyncio.QueueFull:
                                self.unsubscribe(supplier_id,q)
                                try:
                                    q.get_nowait()
                                    q.put_nowait(None)
                                except Exception:
                                    pass
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                print("f[sse_hub] redis read error: {exc!r} - retrying in 1s")
                await asyncio.sleep(1.0)

sse_hub = SSEHub()
                    