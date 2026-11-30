import redis.asyncio as redis
from app.config import settings
_redis: redis.Redis | None= None

async def init_redis() -> None:
    global _redis
    _redis = redis.from_url (
        settings.redis_url,
        decode_responses=True,
        max_connections=20,
    )
    await _redis.ping()

def get_redis() ->redis.Redis:
    if _redis is None:
        raise RuntimeError("redis client is not initialized")
    return _redis

async def close_redis() -> None:
    global _redis
    if _redis is not None:
        await _redis.aclose()
        _redis = None