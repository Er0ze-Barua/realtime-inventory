import asyncio
from dataclasses import dataclass
from datetime import datetime , timedelta , timezone

import jwt
from argon2 import PasswordHasher
from argon2.exceptions import VerifyMismatchError , InvalidHashError
from fastapi import Depends, HTTPException , status
from fastapi.security import HTTPAuthorizationCredentials, HTTPBearer

from app.config import settings

ph = PasswordHasher()
bearer_scheme = HTTPBearer()
JWT_ALGORITHM = "HS256"

@dataclass(frozen=True)
class CurrentAccount:
    id:int
    role:str

async def hash_password(password:str)->str:
    return await asyncio.to_thread(ph.hash,password)

async def verify_password(password_hash:str , password:str)->bool:
    try:
        return await asyncio.to_thread(ph.verify, password_hash,password)
    except (VerifyMismatchError , InvalidHashError):
        return False
    
def create_access_token(account_id: int, role:str)->str:
    now = datetime.now(timezone.utc)
    payload = {
        "sub":str(account_id),
        "role": role,
        "iat":now ,
        "exp":now + timedelta(minutes=settings.jwt_expire_minutes),
    }
    return jwt.encode(payload, settings.jwt_secret, algorithm=JWT_ALGORITHM)

def get_current_account(
    creds: HTTPAuthorizationCredentials = Depends(bearer_scheme),
) -> CurrentAccount:
    try:
        payload = jwt.decode(
            creds.credentials,
            settings.jwt_secret,
            algorithms=[JWT_ALGORITHM],
        )
        return CurrentAccount(
            id=int(payload["sub"]),
            role=payload["role"],
        )
    except (jwt.PyJWTError, KeyError, ValueError):
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail="Invalid or expired token",
        )


def require_supplier(
    account: CurrentAccount = Depends(get_current_account),
) -> CurrentAccount:
    if account.role != "supplier":
        raise HTTPException(
            status_code=status.HTTP_403_FORBIDDEN,
            detail="Supplier role required",
        )
    return account


def require_shop(
    account: CurrentAccount = Depends(get_current_account),
) -> CurrentAccount:
    if account.role != "shop":
        raise HTTPException(
            status_code=status.HTTP_403_FORBIDDEN,
            detail="Shop role required",
        )
    return account