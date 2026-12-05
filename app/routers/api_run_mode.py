"""程序运行模式：验收 / 正常。"""
from __future__ import annotations

from fastapi import APIRouter, Depends, Header, HTTPException, Request
from pydantic import BaseModel, Field
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.orm import selectinload

from app.database import get_db
from app.models import SysUser
from app.run_mode import get_effective_run_mode, mode_payload, set_run_mode

router = APIRouter(prefix="/api/run-mode", tags=["run-mode"])


class RunModeBody(BaseModel):
    mode: int = Field(..., description="1=验收模式，0=正常模式")


async def _require_admin(db: AsyncSession, x_user_id: str | None) -> None:
    raw = (x_user_id or "").strip()
    if not raw.isdigit():
        raise HTTPException(status_code=401, detail="请先登录")
    user = await db.scalar(
        select(SysUser).options(selectinload(SysUser.role)).where(SysUser.id == int(raw)).limit(1)
    )
    if user is None:
        raise HTTPException(status_code=401, detail="请先登录")
    username = (user.username or "").strip().lower()
    role_code = ""
    if user.role is not None:
        role_code = (getattr(user.role, "code", None) or "").strip().lower()
    if username != "admin" and role_code != "admin":
        raise HTTPException(status_code=403, detail="仅管理员可切换运行模式")


@router.get("")
@router.get("/")
async def run_mode_get(
    db: AsyncSession = Depends(get_db),
    x_user_id: str | None = Header(None, alias="X-User-Id"),
):
    mode = await get_effective_run_mode(db, x_user_id=x_user_id)
    return mode_payload(mode)


@router.patch("")
@router.patch("/")
async def run_mode_patch(
    body: RunModeBody,
    request: Request,
    db: AsyncSession = Depends(get_db),
    x_user_id: str | None = Header(None, alias="X-User-Id"),
):
    if not getattr(request.state, "ops_admin", False):
        await _require_admin(db, x_user_id)
    row = await set_run_mode(db, body.mode)
    return mode_payload(row.mode)
