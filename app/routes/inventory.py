import asyncpg
import json
from fastapi import APIRouter, Depends , HTTPException , status
from pydantic import BaseModel, Field

from app.auth import CurrentAccount , require_supplier
from app.db import get_pool

router = APIRouter(prefix="/inventory" , tags = ["inventory"])

class CreateInventoryRequest(BaseModel):
    sku:str = Field(min_length= 1, max_length=64)
    name:str = Field(min_length=1 , max_length=120)
    quantity:int = Field(ge=0)

@router.post("" , status_code=status.HTTP_201_CREATED)
async def create_inventory(body:CreateInventoryRequest, supplier:CurrentAccount = Depends(require_supplier)):
    pool = get_pool()
    try:
        async with pool.acquire() as conn:
            async with conn.transaction():
                row = await conn.fetchrow("""INSERT INTO inventory (supplier_id, sku,name, quantity)
                VALUES ($1 ,$2,$3, $4)
                RETURNING id , supplier_id ,sku, name , quantity, version,updated_at
                """,
                supplier.id,
                body.sku,
                body.name,
                body.quantity,
                )

                payload = {
                    "inventory_id":row["id"],
                    "supplier_id":row["supplier_id"],
                    "sku":row["sku"],
                    "name":row["name"],
                    "quantity":row["quantity"],
                    "version":row["version"],
                }
                await conn.execute(
                    """INSERT INTO inventory_outbox(event_type , supplier_id , inventory_id , payload)
                    VALUES ($1,$2,$3,$4)
                    """,
                    "inventory.created",
                    supplier.id,
                    row["id"],
                    json.dumps(payload),
                )
    except asyncpg.UniqueViolationError:
        raise HTTPException(
            status_code=status.HTTP_409_CONFLICT,
            detail = "Inventory code already exists for this supplier"
            )
    return dict(row)
class AdjustStockRequest(BaseModel):
    delta:int

@router.patch("/{inventory_id}/stock")
async def adjust_stock(inventory_id:int , body:AdjustStockRequest , supplier:CurrentAccount = Depends(require_supplier)):
    if body.delta ==0:
        raise HTTPException(
            status_code = status.HTTP_400_BAD_REQUEST,
            detail="delta cannot be 0",
        )
    pool = get_pool()
    try:
        async with pool.acquire() as conn:
            async with conn.transaction():
                row = await conn.fetchrow(
                    """UPDATE inventory
                    SET quantity = quantity + $1,
                    version = version+1 ,
                    updated_at = NOW()
                    WHERE id = $2 AND supplier_id = $3
                    RETURNING id, supplier_id , sku, name , quantity,version, updated_at
                    """,
                    body.delta,
                    inventory_id,
                    supplier.id,
                )

                if row is None:
                    raise HTTPException(
                        status_code = status.HTTP_404_NOT_FOUND,
                        detail="item not found",
                    )
                payload = {
                    "inventory_id": row["id"],
                    "supplier_id":row["supplier_id"],
                    "sku":row["sku"],
                    "name":row["name"],
                    "quantity":row["quantity"],
                    "version":row["version"],
                }
                await conn.execute(
                    """ INSERT INTO inventory_outbox (event_type , supplier_id , inventory_id , payload)
                    VALUES ($1,$2,$3,$4)
                    """,
                    "inventory.updated",
                    supplier.id ,
                    row["id"],
                    json.dumps(payload),
                )
    except asyncpg.CheckViolationError:
        raise HTTPException(
            status_code=status.HTTP_409_CONFLICT,
            detail="Insufficients quantity for adjustment"
        )
    return dict(row)

@router.get("/mine")
async def list_my_items(supplier:CurrentAccount=Depends(require_supplier)):
    pool = get_pool()
    rows = await pool.fetch(
        """ SELECT id , supplier_id , sku , name, quantity , version , updated_at
        FROM inventory
        WHERE supplier_id = $1
        ORDER BY id ASC
        """,
        supplier.id,
    )
    return [dict(r) for r in rows]
        