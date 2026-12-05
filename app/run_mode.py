"""程序运行模式：1=验收模式（默认），0=正常模式。

全局库表仍是验收；username=admin 的账号单独走正常模式（给领导用 AI）。
"""
from __future__ import annotations

import json
from typing import Any

from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from app.models import AppRunMode, SysUser
from app.timeutil import china_now_naive

ACCEPTANCE_MODE = 1
NORMAL_MODE = 0
DEFAULT_MODE = ACCEPTANCE_MODE

# 验收模式下隐藏：知识图谱 / 路径规划 / 风险管控
HIDDEN_PERMISSION_IDS = frozenset({"16", "17", "18"})
HIDDEN_TITLES = frozenset({"知识图谱", "路径规划", "风险管控"})


def normalize_mode(value: Any) -> int:
    try:
        return NORMAL_MODE if int(value) == NORMAL_MODE else ACCEPTANCE_MODE
    except (TypeError, ValueError):
        return DEFAULT_MODE


def mode_payload(mode: int) -> dict[str, Any]:
    m = normalize_mode(mode)
    return {
        "ok": True,
        "mode": m,
        "acceptance": m == ACCEPTANCE_MODE,
        "label": "验收模式" if m == ACCEPTANCE_MODE else "正常模式",
    }


async def ensure_run_mode_row(db: AsyncSession) -> AppRunMode:
    row = await db.scalar(select(AppRunMode).where(AppRunMode.id == 1).limit(1))
    if row is not None:
        return row
    row = AppRunMode(id=1, mode=DEFAULT_MODE, remark="验收模式")
    db.add(row)
    await db.flush()
    return row


async def get_run_mode(db: AsyncSession) -> int:
    row = await ensure_run_mode_row(db)
    return normalize_mode(row.mode)


def user_uses_normal_mode(user: SysUser | None) -> bool:
    """仅 admin 账号走正常模式，其它账号跟全局验收。"""
    if user is None:
        return False
    return (user.username or "").strip().lower() == "admin"


async def load_session_user(db: AsyncSession, x_user_id: str | None) -> SysUser | None:
    raw = (x_user_id or "").strip()
    if not raw.isdigit():
        return None
    return await db.scalar(select(SysUser).where(SysUser.id == int(raw)).limit(1))


async def get_effective_run_mode(
    db: AsyncSession,
    user: SysUser | None = None,
    x_user_id: str | None = None,
) -> int:
    if user is None and x_user_id:
        user = await load_session_user(db, x_user_id)
    if user_uses_normal_mode(user):
        return NORMAL_MODE
    return await get_run_mode(db)


async def is_acceptance_mode(
    db: AsyncSession,
    user: SysUser | None = None,
    x_user_id: str | None = None,
) -> bool:
    return await get_effective_run_mode(db, user=user, x_user_id=x_user_id) == ACCEPTANCE_MODE


async def set_run_mode(db: AsyncSession, mode: Any) -> AppRunMode:
    row = await ensure_run_mode_row(db)
    row.mode = normalize_mode(mode)
    row.remark = "验收模式" if row.mode == ACCEPTANCE_MODE else "正常模式"
    row.updated_at = china_now_naive()
    await db.flush()
    return row


def filter_hidden_permission_nodes(nodes: list[dict[str, Any]] | None) -> list[dict[str, Any]]:
    out: list[dict[str, Any]] = []
    for node in nodes or []:
        pid = str(node.get("id") or "").strip()
        title = str(node.get("title") or "").strip()
        if pid in HIDDEN_PERMISSION_IDS or title in HIDDEN_TITLES:
            continue
        item = dict(node)
        children = item.get("children")
        if isinstance(children, list) and children:
            item["children"] = filter_hidden_permission_nodes(children)
        out.append(item)
    return out


def merge_hidden_permission_ids(old_json: str | None, new_json: str | None) -> str:
    """验收模式下保存角色时，保留原先已勾选的隐藏权限，避免被树过滤后误删。"""
    try:
        old = json.loads(old_json or "[]")
    except Exception:
        old = []
    try:
        new = json.loads(new_json or "[]")
    except Exception:
        new = []
    old_ids = {str(x).strip() for x in old if x is not None and str(x).strip()}
    new_ids = [str(x).strip() for x in new if x is not None and str(x).strip()]
    seen = set(new_ids)
    for hid in HIDDEN_PERMISSION_IDS:
        if hid in old_ids and hid not in seen:
            new_ids.append(hid)
            seen.add(hid)
    return json.dumps(new_ids, ensure_ascii=False)
