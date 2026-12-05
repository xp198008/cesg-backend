"""按报警类型字典（启用状态 / 最小间隔 / 安全级别）做入库闸门。"""
from __future__ import annotations

import logging
import re
from datetime import datetime, timedelta
from typing import Any

from sqlalchemy import and_, func, not_, or_, select, true
from sqlalchemy.ext.asyncio import AsyncSession

from app.models import AlarmTypeDict, VehicleViolation
from app.ttl_cache import ttl_get_or_set_async
from app.violation_risk import risk_from_safety_level

logger = logging.getLogger(__name__)

_DISABLED_NAMES_TTL = 60.0
_RISK_MAP_TTL = 60.0
# 与 violation_ai_assessment 证据不足误报备注对齐，避免闸门把这类误报当成间隔锚点
_INSUFFICIENT_EVIDENCE_REMARK_MARK = "缺少3张照片及1段视频"


async def load_alarm_type_by_name(db: AsyncSession, type_name: str) -> AlarmTypeDict | None:
    name = (type_name or "").strip()
    if not name:
        return None
    return await db.scalar(select(AlarmTypeDict).where(AlarmTypeDict.type_name == name).limit(1))


async def load_disabled_alarm_type_names(db: AsyncSession) -> list[str]:
    async def _load() -> list[str]:
        rows = (
            await db.execute(
                select(AlarmTypeDict.type_name).where(AlarmTypeDict.status == "停用").order_by(AlarmTypeDict.id.asc())
            )
        ).scalars().all()
        return [str(x).strip() for x in rows if str(x or "").strip()]

    return list(await ttl_get_or_set_async("alarm:disabled_type_names", _DISABLED_NAMES_TTL, _load))


async def load_enabled_alarm_type_names(db: AsyncSession) -> list[str]:
    async def _load() -> list[str]:
        rows = (
            await db.execute(
                select(AlarmTypeDict.type_name).where(AlarmTypeDict.status == "启用").order_by(AlarmTypeDict.id.asc())
            )
        ).scalars().all()
        return [str(x).strip() for x in rows if str(x or "").strip()]

    return list(await ttl_get_or_set_async("alarm:enabled_type_names", _DISABLED_NAMES_TTL, _load))


def alarm_type_name_is_enabled(type_name: str, enabled_names: list[str] | None) -> bool:
    """名称是否落在启用中的系统报警类型（含一/二/三级、OBD 超速别名）。"""
    incoming = (type_name or "").strip()
    if not incoming:
        return False
    catalog: set[str] = set()
    for name in enabled_names or []:
        catalog.update(_expand_one_violation_type_query_name(name))
        catalog.update(disabled_alarm_type_name_aliases(name))
    keys = {incoming, _strip_type_level_suffix(incoming)}
    keys.update(_expand_one_violation_type_query_name(incoming))
    keys.update(disabled_alarm_type_name_aliases(incoming))
    keys.discard("")
    catalog.discard("")
    return bool(keys & catalog)


def disabled_alarm_type_name_aliases(name: str) -> list[str]:
    """兼容历史「二级/2级」等写法，使停用软隐藏能盖住旧记录。"""
    text = (name or "").strip()
    if not text:
        return []
    aliases = {text}
    replacements = (
        ("一级", "1级"),
        ("二级", "2级"),
        ("三级", "3级"),
        ("1级", "一级"),
        ("2级", "二级"),
        ("3级", "三级"),
    )
    for src, dst in replacements:
        if text.endswith(src):
            aliases.add(text[: -len(src)] + dst)
    return [a for a in aliases if a]


def expand_disabled_alarm_type_names(disabled_names: list[str] | None) -> list[str]:
    names: list[str] = []
    for n in disabled_names or []:
        names.extend(disabled_alarm_type_name_aliases(n))
    seen: set[str] = set()
    uniq: list[str] = []
    for n in names:
        if n in seen:
            continue
        seen.add(n)
        uniq.append(n)
    return uniq


_LEVEL_VARIANTS = ("一级", "二级", "三级", "1级", "2级", "3级")
_SPEEDING_BASES = ("超速报警", "OBD超速", "OBD区域超速", "OBD限速路段超速")
_LEVEL_STRIP_RE = re.compile(r"(一级|二级|三级|1级|2级|3级)$")


def _strip_type_level_suffix(name: str) -> str:
    return _LEVEL_STRIP_RE.sub("", (name or "").strip()).strip()


def aggregate_alarm_type_display_name(name: str | None) -> str:
    """与安全监控报警类型下拉一致：去掉末尾一/二/三级，OBD超速并入「超速报警」。"""
    text = (name or "").strip()
    if not text:
        return ""
    base = _strip_type_level_suffix(text) or text
    if _is_speeding_type_base(base):
        return "超速报警"
    return base


def _is_speeding_type_base(base: str) -> bool:
    text = (base or "").strip()
    if not text:
        return False
    if text in _SPEEDING_BASES:
        return True
    return text.upper().startswith("OBD") and "超速" in text


def _expand_one_violation_type_query_name(selected: str) -> set[str]:
    """单个筛选项：选基名覆盖一/二/三级及 OBD 超速别名；选带级别则只匹配该级。"""
    text = (selected or "").strip()
    if not text:
        return set()
    base = _strip_type_level_suffix(text) or text
    selected_has_level = bool(base) and text != base
    level = text[len(base) :] if selected_has_level else ""

    bases = [base]
    if _is_speeding_type_base(base):
        for alias in _SPEEDING_BASES:
            if alias not in bases:
                bases.append(alias)

    names: set[str] = set()
    for item in bases:
        if selected_has_level:
            names.add(f"{item}{level}")
            names.update(disabled_alarm_type_name_aliases(f"{item}{level}"))
            continue
        names.add(item)
        for suffix in _LEVEL_VARIANTS:
            names.add(f"{item}{suffix}")
    return {name for name in names if name}


def expand_violation_type_query_names(selected: str) -> list[str]:
    """列表筛选：支持逗号分隔多选。选基名覆盖一/二/三级及 OBD 超速别名；选带级别则只匹配该级。"""
    text = (selected or "").strip()
    if not text:
        return []
    names: set[str] = set()
    for part in text.replace("，", ",").split(","):
        names.update(_expand_one_violation_type_query_name(part))
    return [name for name in names if name]


def build_disabled_alarm_type_exclusion_clause(disabled_names: list[str] | None):
    """列表软隐藏：隐藏类型名等于「停用」报警类型的历史记录。"""
    uniq = expand_disabled_alarm_type_names(disabled_names)
    if not uniq:
        return true()
    col = func.trim(VehicleViolation.violation_type_name)
    return or_(
        VehicleViolation.violation_type_name.is_(None),
        VehicleViolation.violation_type_name == "",
        not_(col.in_(uniq)),
    )


def risk_level_from_alarm_type(row: AlarmTypeDict | None, fallback_name: str | None = None) -> str:
    if row is not None:
        return risk_from_safety_level(row.safety_level)
    from app.violation_risk import RISK_MID

    return RISK_MID


async def load_alarm_type_risk_map(db: AsyncSession) -> dict[str, str]:
    """type_name → high/mid/low，供列表/补全按类型安全级别展示。"""

    async def _load() -> dict[str, str]:
        rows = (await db.execute(select(AlarmTypeDict.type_name, AlarmTypeDict.safety_level))).all()
        out: dict[str, str] = {}
        for type_name, safety_level in rows:
            name = str(type_name or "").strip()
            if not name:
                continue
            out[name] = risk_from_safety_level(safety_level)
        return out

    cached = await ttl_get_or_set_async("alarm:type_risk_map", _RISK_MAP_TTL, _load)
    return dict(cached)


def _prior_insufficient_evidence_false_alarm_clause():
    """前一条因缺 3 图 + 1 视频被落成误报，不占用最小间隔。"""
    return and_(
        VehicleViolation.status == "误报",
        VehicleViolation.handler_remark.isnot(None),
        VehicleViolation.handler_remark.contains(_INSUFFICIENT_EVIDENCE_REMARK_MARK),
    )


def interval_match_type_names(type_name: str, extra: list[str] | None = None) -> list[str]:
    """间隔判定：同基名的一/二/三级及别名视为同一类型。"""
    names: set[str] = set()
    for raw in [type_name, *(extra or [])]:
        text = (raw or "").strip()
        if not text:
            continue
        base = _strip_type_level_suffix(text) or text
        names.update(_expand_one_violation_type_query_name(base))
        names.update(disabled_alarm_type_name_aliases(text))
        names.update(disabled_alarm_type_name_aliases(base))
    return [name for name in names if name]


async def _within_min_interval(
    db: AsyncSession,
    *,
    vehicle_id: int | None,
    type_names: list[str],
    alarm_time: datetime,
    minutes: int,
    ignore_insufficient_false_alarm: bool = False,
    exclude_id: int | None = None,
) -> bool:
    if minutes <= 0 or vehicle_id is None or alarm_time is None:
        return False
    names = [n.strip() for n in type_names if (n or "").strip()]
    if not names:
        return False
    since = alarm_time - timedelta(minutes=int(minutes))
    # 下界用「> since」：距上次满整分钟（如 15 分钟）时允许再入，避免卡在边界永远被挡
    conds = [
        VehicleViolation.vehicle_id == vehicle_id,
        func.trim(VehicleViolation.violation_type_name).in_(names),
        VehicleViolation.violation_time > since,
        VehicleViolation.violation_time <= alarm_time,
    ]
    if exclude_id is not None:
        conds.append(VehicleViolation.id != int(exclude_id))
    if ignore_insufficient_false_alarm:
        conds.append(not_(_prior_insufficient_evidence_false_alarm_clause()))
    exists = await db.scalar(select(VehicleViolation.id).where(*conds).limit(1))
    return exists is not None


async def evaluate_alarm_type_ingest(
    db: AsyncSession,
    *,
    type_name: str,
    vehicle_id: int | None,
    alarm_time: datetime,
    interval_type_names: list[str] | None = None,
    relax_interval_when_full_evidence: bool = False,
) -> dict[str, Any]:
    """
    入库闸门：
    - 字典中不存在 / 停用 → 不入库
    - 最小间隔内同车同类型已有记录 → 不入库
    interval_type_names：间隔判定时额外纳入的历史类型名（兼容改名前旧记录）
    relax_interval_when_full_evidence：本条已满 3 图 + 1 视频时，
    前一条因证据不足自动误报不占用间隔
    """
    name = (type_name or "").strip()
    row = await load_alarm_type_by_name(db, name)
    if row is None:
        return {
            "allow": False,
            "reason": "missing",
            "alarm_type": None,
            "risk_level": risk_level_from_alarm_type(None, name),
        }
    if (row.status or "").strip() != "启用":
        return {
            "allow": False,
            "reason": "disabled",
            "alarm_type": row,
            "risk_level": risk_level_from_alarm_type(row, name),
        }
    interval = int(row.min_interval_minutes or 0)
    interval_names = interval_match_type_names(name, interval_type_names)
    if await _within_min_interval(
        db,
        vehicle_id=vehicle_id,
        type_names=interval_names,
        alarm_time=alarm_time,
        minutes=interval,
        ignore_insufficient_false_alarm=relax_interval_when_full_evidence,
    ):
        return {
            "allow": False,
            "reason": "interval",
            "alarm_type": row,
            "risk_level": risk_level_from_alarm_type(row, name),
        }
    return {
        "allow": True,
        "reason": None,
        "alarm_type": row,
        "risk_level": risk_level_from_alarm_type(row, name),
    }


def log_alarm_type_gate(
    *,
    source: str,
    external_id: str,
    alarm_type_name: str,
    reason: str,
    plate: str = "",
    interval_minutes: int | None = None,
) -> None:
    logger.info(
        "主动安全报警按类型字典跳过入库: source=%s ext_id=%s plate=%s type=%s reason=%s interval=%s",
        source,
        external_id,
        plate or "-",
        alarm_type_name,
        reason,
        interval_minutes if interval_minutes is not None else "-",
    )
