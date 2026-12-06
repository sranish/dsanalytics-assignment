import hashlib
from typing import Annotated

from fastapi import Depends, Header, HTTPException, Request

from app.db import Database, Doc


def hash_api_key(key: str) -> str:
    return hashlib.sha256(key.encode()).hexdigest()


def get_db(request: Request) -> Database:
    db: Database = request.app.state.db
    return db


async def current_tenant(
    db: Annotated[Database, Depends(get_db)],
    x_api_key: Annotated[str | None, Header()] = None,
) -> Doc:
    tenant = None
    if x_api_key:
        tenant = await db.tenants.find_one({"key_hash": hash_api_key(x_api_key)})
    if tenant is None:
        raise HTTPException(status_code=401, detail="missing or invalid API key")
    return tenant


Db = Annotated[Database, Depends(get_db)]
Tenant = Annotated[Doc, Depends(current_tenant)]
