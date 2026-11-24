from typing import Literal

import asyncpg
from fastapi import APIRouter, Depends, HTTPException, status
from pydantic import BaseModel , Field

from app.auth import(
    CurrentAccount,
    create_access_token,
    get_current_account,
    hash_password,
    verify_password
)
from app.db import get_pool

router = APIRouter(prefix="/auth" , tags=["auth"])

class RegisterRequest(BaseModel):
    username :str = Field(min_length=3 ,max_length=50)
    password:str = Field(min_length=6)
    role: Literal["supplier" , "shop"]

class LoginRequest(BaseModel):
    username: str
    password: str

@router.post("/register" , status_code=status.HTTP_201_CREATED)
async def register(body:RegisterRequest):
    pool = get_pool()
    pw_hash = await hash_password(body.password)

    try:
        row = await pool.fetchrow(
            """ INSERT INTO accounts (username, password_hash, role)
            VALUES ($1 ,$2 ,$3)
            RETURNING id , username, role
            """,
            body.username,
            pw_hash,
            body.role,
        )
    except asyncpg.UniqueViolationError:
        raise HTTPException(status_code = status.HTTP_409_CONFLICT,
        detail = "Username already exists",
        )
    return dict(row)

@router.post("/login")
async def login(body:LoginRequest):
    pool = get_pool()
    row = await pool.fetchrow(
        "SELECT id , username , password_hash,role FROM accounts WHERE  username = $1",
        body.username,
    )

    if row is None or not await verify_password(row["password_hash"] , body.password):
        raise HTTPException(
            status_code = status.HTTP_401_UNAUTHORIZED,
            detail="INVALID USERNAME OR PASSWORD",
        )
    token = create_access_token(row["id"] , row["role"])
    return{
        "access_token":token , 
        "token_type":"bearer" ,
        "role":row["role"],
    }
@router.get("/me")
async def me(account:CurrentAccount = Depends(get_current_account)):
    return {"id":account.id , "role":account.role}