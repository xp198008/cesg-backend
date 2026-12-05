"""违章记录地址补全：读取或列表展示时按需逆地理并落库。"""
from __future__ import annotations

import re

from sqlalchemy.ext.asyncio import AsyncSession

from app.amap_regeo import resolve_address_wgs84
from app.models import VehicleViolation
from app.ttl_cache import ttl_get, ttl_set

_FAIL_TTL_SEC = 1800.0

_PLACEHOLDERS = {"", "0", "1", "--", "—", "-", "null", "none", "nil"}
_COORD_ADDR = re.compile(r"^-?\d+(?:\.\d+)?\s*,\s*-?\d+(?:\.\d+)?$")


def address_is_blank(value: str | None) -> bool:
    text = (value or "").strip()
    if not text or text.lower() in _PLACEHOLDERS:
        return True
    return bool(_COORD_ADDR.fullmatch(text))


def coords_usable(lat, lng) -> bool:
    try:
        la, ln = float(lat), float(lng)
    except (TypeError, ValueError):
        return False
    if abs(la) < 1e-5 and abs(ln) < 1e-5:
        return False
    return -90 <= la <= 90 and -180 <= ln <= 180


async def ensure_violation_address(
    db: AsyncSession,
    row: VehicleViolation,
    *,
    force: bool = False,
) -> str:
    """有坐标且 address 为空/占位时逆地理，写入 row.address 并返回。"""
    current = (row.address or "").strip()
    if current and not force and not address_is_blank(current):
        return current[:512]
    if not coords_usable(row.lat, row.lng):
        return "" if address_is_blank(current) else current[:512]
    addr = await resolve_address_wgs84(db, row.lat, row.lng, existing=None if address_is_blank(current) else current)
    if addr:
        row.address = addr
        await db.flush()
    return (row.address or "").strip()[:512]


async def fill_violation_addresses(
    db: AsyncSession,
    rows: list[VehicleViolation],
    *,
    max_network: int = 12,
) -> int:
    """给当前页有坐标无地址的记录补全，限制联网条数以免拖慢列表。"""
    filled = 0
    networked = 0
    for row in rows:
        if networked >= max_network:
            break
        if not address_is_blank(row.address):
            continue
        if not coords_usable(row.lat, row.lng):
            continue
        fail_key = f"regeo-fail:{int(row.id)}"
        if ttl_get(fail_key, _FAIL_TTL_SEC):
            continue
        networked += 1
        await ensure_violation_address(db, row)
        if not address_is_blank(row.address):
            filled += 1
        else:
            ttl_set(fail_key, 1)
    if filled:
        await db.flush()
    return filled
