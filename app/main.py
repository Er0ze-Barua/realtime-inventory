from contextlib import asynccontextmanager
from fastapi import FastAPI, HTTPException
from app.db import init_db_pool, close_db_pool, get_pool
from app.routes.auth import router as auth_router
from app.routes.inventory import router as inventory_router
from app.routes.orders import router as orders_router
from app.redis_client import close_redis , get_redis , init_redis
from app.routes import auth, catalog, inventory , orders
from app.routes import catalog, stream
from app.sse_hub import sse_hub
from fastapi.responses import FileResponse
@asynccontextmanager
async def lifespan(app: FastAPI):
    await init_db_pool()
    await init_redis()
    await sse_hub.start()
    yield
    await sse_hub.stop()
    await close_redis()
    await close_db_pool()
    


app = FastAPI(title="Real-Time Inventory System", lifespan=lifespan)
app.include_router(auth_router)
app.include_router(inventory_router)
app.include_router(orders_router)
app.include_router(catalog.router)
app.include_router(stream.router)

@app.get("/health")
async def health_check():
    pg_ok = False
    redis_ok = False

    try:
        pg_ok = (await get_pool().fetchval("SELECT 1")) == 1
    except Exception:
        pg_ok = False

    try:
        redis_ok = bool(await get_redis().ping())
    except Exception:
        redis_ok = False

    return {
        "status": "ok" if (pg_ok and redis_ok) else "degraded",
        "postgres": pg_ok,
        "redis": redis_ok,
    }

@app.get("/viewer", include_in_schema=False)
async def live_viewer():
    return FileResponse("app/static/viewer.html")