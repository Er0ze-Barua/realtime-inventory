import json
import asyncpg
from fastapi import APIRouter, Depends , Header, HTTPException , status
from pydantic import BaseModel , Field

from app.auth import CurrentAccount, require_shop
from app.db import get_pool

router = APIRouter(prefix="/orders" , tags =["orders"])

class CreateOrderRequest(BaseModel):
    inventory_id:int = Field(gt=0)
    quantity:int = Field(gt=0)

@router.post("" , status_code=status.HTTP_201_CREATED)
async def create_order(
    body:CreateOrderRequest,
    idempotency_key:str = Header(...,alias="Idempotency-Key" , min_length=1,max_length=128),
    shop:CurrentAccount=Depends(require_shop)
):
    pool = get_pool()
    existing=await pool.fetchrow(
        """
        SELECT id, shop_id , supplier_id, inventory_id, quantity , idempotency_key, created_at
        FROM orders
        WHERE shop_id=$1 AND idempotency_key = $2
        """,
        shop.id,
        idempotency_key,
    )
    if existing is not None:
        if existing["inventory_id"]!= body.inventory_id or existing["quantity"] != body.quantity:
            raise HTTPException(
                status_code = status.HTTP_409_CONFLICT,
                detail="Idempotency-Key already used with different request parameters",
            )
        return dict(existing)
    try:
        async with pool.acquire() as conn:
            async with conn.transaction():
                item = await conn.fetchrow(
                """
                UPDATE inventory
                SET quantity = quantity - $1,
                version = version + 1,
                updated_at = NOW()
                WHERE id = $2 AND quantity>=$1
                RETURNING id,supplier_id,sku,name,quantity,version
                """,
                body.quantity,
                body.inventory_id,
            )
                if item is None:
                    exist = await conn.fetchval(
                        "SELECT 1 FROM inventory WHERE id = $1",
                        body.inventory_id,
                    )
                    if exist is None:
                        raise HTTPException(status_code = status.HTTP_404_NOT_FOUND, detail="item not found",)
                    raise HTTPException(status_code = status.HTTP_409_CONFLICT , detail="insufficient quantity",)

                order = await conn.fetchrow(
                    """
                    INSERT INTO orders (shop_id , supplier_id , inventory_id, quantity, idempotency_key)
                    VALUES($1,$2,$3,$4,$5)
                    RETURNING id,shop_id , supplier_id, inventory_id, quantity , idempotency_key ,created_at
                    """,
                    shop.id,
                    item["supplier_id"],
                    body.inventory_id,
                    body.quantity,
                    idempotency_key,
                )

                payload = {
                    "order_id": order["id"],
                    "shop_id":shop.id,
                    "supplier_id":item["supplier_id"],
                    "sku":item["sku"],
                    "name":item["name"],
                    "ordered_quantity":order["quantity"],
                    "quantity":item["quantity"],
                    "version":item["version"],
                }
                await conn.execute(
                    """
                    INSERT INTO inventory_outbox(event_type,supplier_id,inventory_id,payload)
                    VALUES($1,$2,$3,$4::jsonb)
                    """,
                    "order.created",
                    order["supplier_id"],
                    item["id"],
                    json.dumps(payload),
                )
    except asyncpg.UniqueViolationError:
        existing = await pool.fetchrow(
            """
            SELECT id, shop_id, supplier_id, inventory_id, quantity, idempotency_key, created_at
            FROM orders
            WHERE shop_id = $1 AND idempotency_key = $2
            """,
            shop.id,
            idempotency_key,
        )
        if existing is not None:
            if existing["inventory_id"] != body.inventory_id or existing["quantity"] != body.quantity:
                raise HTTPException(
                    status_code=status.HTTP_409_CONFLICT,
                    detail="Idempotency-Key already used with different request parameters",
                )
            return dict(existing)
        raise

    return dict(order)


@router.get("/mine")
async def list_my_orders(shop: CurrentAccount = Depends(require_shop)):
    pool = get_pool()
    rows = await pool.fetch(
        """
        SELECT id, shop_id, supplier_id, inventory_id, quantity, idempotency_key, created_at
        FROM orders
        WHERE shop_id = $1
        ORDER BY id DESC
        """,
        shop.id,
    )
    return [dict(r) for r in rows]