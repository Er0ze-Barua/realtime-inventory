import asyncio
import secrets
from typing import Any

from fastapi import APIRouter, Depends, Header, HTTPException, Query, Request
from fastapi.responses import StreamingResponse

from app.auth import require_supplier
from app.redis_client import get_redis
from app.sse_hub import STREAM_KEY, sse_hub

router = APIRouter(prefix="/supplier", tags=["supplier-stream"])

TICKET_TTL_SECONDS = 30
HEARTBEAT_SECONDS = 15.0


def _extract_supplier_id(supplier: Any) -> str:
    if isinstance(supplier, dict):
        val = supplier.get("id") or supplier.get("user_id") or supplier.get("sub")
    else:
        val = getattr(supplier, "id", None) or getattr(supplier, "user_id", None)
    if val is None:
        raise HTTPException(status_code=500, detail="Could not resolve supplier id")
    return str(val)


def _parse_stream_id(stream_id: str) -> tuple[int, int]:
    ms_str, seq_str = stream_id.split("-", 1)
    return int(ms_str), int(seq_str)


def _format_sse(entry_id: str, fields: dict[str, str]) -> str:
    event_type = fields.get("event_type", "inventory.event")
    payload = fields.get("payload", "{}")
    return f"id: {entry_id}\nevent: {event_type}\ndata: {payload}\n\n"


@router.post("/stream-ticket")
async def create_stream_ticket(supplier=Depends(require_supplier)):
    supplier_id = _extract_supplier_id(supplier)
    ticket = secrets.token_urlsafe(24)

    r = get_redis()
    await r.setex(f"sse_ticket:{ticket}", TICKET_TTL_SECONDS, supplier_id)

    return {"ticket": ticket, "expires_in": TICKET_TTL_SECONDS}


@router.get("/stream")
async def supplier_stream(
    request: Request,
    ticket: str = Query(..., min_length=10),
    last_event_id: str | None = Header(default=None, alias="Last-Event-ID"),
    last_id_query: str | None = Query(default=None, alias="last_event_id"),
):
    r = get_redis()
    supplier_id = await r.getdel(f"sse_ticket:{ticket}")
    if not supplier_id:
        raise HTTPException(status_code=401, detail="Invalid or expired stream ticket")

    resume_from = last_event_id or last_id_query

    async def event_generator():
        queue = sse_hub.subscribe(supplier_id)
        last_sent_tuple: tuple[int, int] | None = None

        try:
            yield ": connected\n\n"

            if resume_from:
                try:
                    last_sent_tuple = _parse_stream_id(resume_from)
                    missed = await r.xrange(STREAM_KEY, min=f"({resume_from}", max="+")
                    for entry_id, fields in missed:
                        if not fields:
                            continue
                        if str(fields.get("supplier_id")) != supplier_id:
                            continue
                        last_sent_tuple = _parse_stream_id(entry_id)
                        yield _format_sse(entry_id, fields)
                except ValueError:
                    pass

            while True:
                if await request.is_disconnected():
                    break

                try:
                    item = await asyncio.wait_for(queue.get(), timeout=HEARTBEAT_SECONDS)
                except asyncio.TimeoutError:
                    yield ": heartbeat\n\n"
                    continue

                if item is None:
                    yield "event: error\ndata: {\"detail\": \"slow consumer disconnected\"}\n\n"
                    break

                entry_id, fields = item
                entry_tuple = _parse_stream_id(entry_id)
                if last_sent_tuple is not None and entry_tuple <= last_sent_tuple:
                    continue

                last_sent_tuple = entry_tuple
                yield _format_sse(entry_id, fields)
        finally:
            sse_hub.unsubscribe(supplier_id, queue)

    return StreamingResponse(
        event_generator(),
        media_type="text/event-stream",
        headers={
            "Cache-Control": "no-cache",
            "Connection": "keep-alive",
            "X-Accel-Buffering": "no",
        },
    )