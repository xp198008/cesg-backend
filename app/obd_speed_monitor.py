"""OBD 时速监测：定时读 Redis 车辆 OBD 数据，按私有地图规则判定超速违章。

数据链路：
1. 车速只认 OBD：Redis ``{设备号}_OBD`` 与 QUEUE 落库的
   ``obd_energy_snapshot.raw.speed``（取更新的一条）。禁止用 1201 / 定位 GPS 时速。
   现网 ``*_OBD`` 常停在停车后的 0，开车时以能耗队列 OBD 车速为准。
2. 只处理时速 > 下限（默认 10 km/h）且 ≤ 上限（默认 120 km/h）的车辆
   超过上限视为终端毛刺，不按超速落待处理，已入库的待处理记录回填为误报
3. 设备号 → CESG 车辆（复用 JT808 同步的设备号变体匹配）
4. 车辆坐标：与实时监控页同源——JT808 OpenAPI 1201 定位接口（WGS84），
   失败时兜底 vehicle_location 快照
4b. WGS84→GCJ02 后调用高德轨迹纠偏 API，将漂移点吸附到道路再判定。
    若车旁近距离内有两条以上限速，按较高的那条判断，不超过就不报
5. 规则匹配：车辆 → 规则类别(assigned_vehicle_ids) → 私有规则(category_ids)，
   坐标转 GCJ02 后做几何命中（围栏=点在形内；限速折线=点距折线 <= 缓冲带）
5b. 按车辆坐标查询实况天气，套用类别 weather_speed_limits 调整生效限速
6. 优先级仲裁（仅重叠时生效）：按规则 ``priority_level`` 1–10，数字越小越高；
   未配置或历史数据默认 5 级；同级多条命中时随机取一条
7. 超过生效限速后先做防抖：在配置的秒数内连续重读 OBD 车速，
   任一采样未超速则放弃、下次超速重新计时；连续达到该时长才开会话。
   会话结束或满 15 分钟拆段，且持续时长达到防抖秒数时写本地 OBD超速。
   抓拍图保存后，用触发时的 OBD 速度核对限速并推 1303。图片上的速度也改成这个 OBD 值。
   未超限、识别失败、图片看不清或没有读出车速，都删除这条记录。
"""
from __future__ import annotations

import asyncio
import hashlib
import json
import logging
import math
import os
import random
import time
from dataclasses import dataclass, field
from datetime import datetime, timedelta
from pathlib import Path
from threading import Lock
from typing import Any

from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from collections import deque

from app.alarm_type_gate import (
    evaluate_alarm_type_ingest,
    load_alarm_type_by_name,
    log_alarm_type_gate,
    risk_level_from_alarm_type,
)
from app.amap_grasp_road import GraspTrailPoint, grasp_road_with_keys
from app.config import settings
from app.database import AsyncSessionLocal
from app.geo_utils import geometry_distance_m, geometry_hit, snap_gcj_to_road_geometry, wgs84_to_gcj02
from app.header_weather import _fetch_weather_by_coords
from app.jt808_alarm_sync import _vehicle_by_terminal
from app.jt808_vehicle import _terminal_variants
from app.jt808_car_alarm_1303 import (
    OverspeedSession,
    OverspeedTick,
    advance_overspeed_sessions,
    build_session_alarm_payload,
    list_open_overspeed_sessions,
    open_session_count,
    schedule_flush_1303,
    session_status_snapshot,
    take_all_overspeed_sessions,
)
from app.jt808_openapi_client import Jt808OpenApiError, jt808_openapi_client
from app.map_rule_weather import WEATHER_TYPE_OPTIONS, effective_limit_kmh, weather_text_to_type_code
from app.jt808_violation_sync import lookup_company_name, notify_violation_created
from app.overspeed_evidence import schedule_overspeed_evidence
from app.models import (
    AlarmTypeDict,
    MapRuleCategory,
    ObdEnergySnapshot,
    PrivateMapRule,
    PrivateMapRuleWeather,
    Vehicle,
    VehicleLocation,
    VehicleViolation,
)
from app.scheduler_lock import should_run_schedulers
from app.shared_scheduler_flag import obd_speed_flag
from app.timeutil import china_now_naive
from app.violation_address_fill import ensure_violation_address
from app.violation_risk import derive_risk_level

logger = logging.getLogger(__name__)

SOURCE_OBD_SPEED = "obd_speed"
OBD_VIOLATION_TYPE_NAME = "OBD超速"
# 改名前旧类型名，间隔闸门一并计入，避免 5 分钟内再出一条
OBD_VIOLATION_TYPE_ALIASES = ("OBD超速", "OBD限速路段超速", "OBD区域超速")
_ABNORMAL_SPEED_HANDLER = "系统自动判定"
_PREVIEW_SPEED_KEYS = ("obd_speed_kmh", "start_speed_kmh", "end_speed_kmh", "peak_speed_kmh")


_DEBOUNCE_DEFAULT_SECONDS = 5
_DEBOUNCE_MAX_SECONDS = 300


def _debounce_path() -> Path:
    raw = (os.getenv("CESG_SCHEDULER_LOCK") or "").strip()
    base = Path(raw).parent if raw else Path("/tmp")
    return base / "obd_speed_debounce.seconds"


def get_overspeed_debounce_seconds() -> int:
    """超速防抖秒数。连续超速达到该时长才允许生成报警，默认 5 秒，0 表示不防抖。"""
    path = _debounce_path()
    try:
        text = path.read_text(encoding="utf-8").strip()
        seconds = int(text)
    except (OSError, ValueError):
        return _DEBOUNCE_DEFAULT_SECONDS
    return max(0, min(_DEBOUNCE_MAX_SECONDS, seconds))


def set_overspeed_debounce_seconds(seconds: int) -> int:
    value = max(0, min(_DEBOUNCE_MAX_SECONDS, int(seconds)))
    path = _debounce_path()
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(str(value), encoding="utf-8")
    return value


def speed_exceeds_posted_limit(speed: float, limit: float) -> bool:
    """超出设定限速 1km/h 以上才算超速。刚好到限速、或只超不到 1km/h，不算。"""
    try:
        speed_f = float(speed)
        limit_f = float(limit)
    except (TypeError, ValueError):
        return False
    if limit_f <= 0 or speed_f != speed_f:
        return False
    return speed_f > limit_f + float(settings.obd_overspeed_margin_kmh)


def abnormal_obd_speed_limit_kmh() -> float:
    return float(getattr(settings, "obd_max_speed_kmh", 120.0) or 120.0)


def is_abnormal_obd_speed(speed: float | int | None) -> bool:
    if speed is None or speed == "":
        return False
    try:
        return float(speed) > abnormal_obd_speed_limit_kmh()
    except (TypeError, ValueError):
        return False


def _speed_text(speed: float) -> str:
    return str(int(speed)) if float(speed).is_integer() else str(round(float(speed), 1))


def _abnormal_speed_remark(speed: float) -> str:
    limit = int(abnormal_obd_speed_limit_kmh())
    return f"OBD 时速异常（{_speed_text(speed)} km/h > {limit}），系统自动判定为误报"


def _session_peak_speed(session: Any) -> float:
    values = []
    for raw in (
        getattr(session, "peak_speed", None),
        getattr(session, "start_speed", None),
        getattr(session, "end_speed", None),
    ):
        try:
            if raw is not None and raw != "":
                values.append(float(raw))
        except (TypeError, ValueError):
            continue
    return max(values) if values else 0.0


def _session_has_abnormal_speed(session: Any) -> bool:
    return is_abnormal_obd_speed(_session_peak_speed(session))


def _track_meters(lat1: Any, lng1: Any, lat2: Any, lng2: Any) -> float | None:
    try:
        a1, o1, a2, o2 = float(lat1), float(lng1), float(lat2), float(lng2)
    except (TypeError, ValueError):
        return None
    if min(abs(a1), abs(o1), abs(a2), abs(o2)) < 0.5:
        return None
    radius = 6_371_000.0
    p1, p2 = math.radians(a1), math.radians(a2)
    dp = math.radians(a2 - a1)
    dl = math.radians(o2 - o1)
    h = math.sin(dp / 2) ** 2 + math.cos(p1) * math.cos(p2) * math.sin(dl / 2) ** 2
    return 2 * radius * math.asin(min(1.0, math.sqrt(h)))


def obd_speed_disagrees_with_track(
    *,
    speed: float,
    duration_sec: int,
    start_lat: Any,
    start_lng: Any,
    end_lat: Any,
    end_lng: Any,
) -> tuple[bool, float | None, float | None]:
    """OBD 报得很快，但起止定位几乎没动。返回 (不符, 位移米, 按位移推算的时速)。

    时长不够或坐标缺失时不判断。超速是否成立改由抓拍后的 OBD 复测决定。
    """
    if speed < 40 or duration_sec < 30:
        return False, None, None
    meters = _track_meters(start_lat, start_lng, end_lat, end_lng)
    if meters is None:
        return False, None, None
    implied = meters / duration_sec * 3.6
    # 位移时速不到 OBD 的四分之一，并且本身不到 20：车没有按这个时速在走。
    disagrees = implied < 20 and implied < speed * 0.25
    return disagrees, meters, implied


def _track_mismatch_remark(speed: float, meters: float, implied: float) -> str:
    return (
        f"OBD 时速 {_speed_text(speed)} km/h，但这 {int(meters)} 米位移只相当于约 "
        f"{_speed_text(implied)} km/h，与车速不符，系统自动判定为误报"
    )


def _session_track_mismatch(session: Any) -> tuple[bool, float | None, float | None]:
    return obd_speed_disagrees_with_track(
        speed=_session_peak_speed(session),
        duration_sec=int(session.duration_sec() or 0),
        start_lat=getattr(session, "start_lat", None),
        start_lng=getattr(session, "start_lng", None),
        end_lat=getattr(session, "end_lat", None),
        end_lng=getattr(session, "end_lng", None),
    )


def _preview_speed_values(raw: str | None) -> list[float]:
    if not raw:
        return []
    try:
        data = json.loads(raw)
    except (TypeError, ValueError, json.JSONDecodeError):
        return []
    if not isinstance(data, dict):
        return []
    out: list[float] = []
    for key in _PREVIEW_SPEED_KEYS:
        try:
            value = data.get(key)
            if value is not None and value != "":
                out.append(float(value))
        except (TypeError, ValueError):
            continue
    snap = data.get("obd_snapshot")
    if isinstance(snap, dict):
        try:
            value = snap.get("speed")
            if value is not None and value != "":
                out.append(float(value))
        except (TypeError, ValueError):
            pass
    return out


def _mark_system_false_alarm(row: VehicleViolation, remark: str) -> None:
    row.status = "误报"
    row.pre_audit_kind = "false_alarm"
    row.handler_name = _ABNORMAL_SPEED_HANDLER
    row.handler_remark = remark
    row.handled_at = china_now_naive()
    try:
        from app.violation_alert_cache import discard_violation_alerts

        discard_violation_alerts([getattr(row, "id", None)])
    except Exception:
        pass


async def backfill_abnormal_obd_speed_false_alarms(
    db: AsyncSession,
    *,
    limit: int = 400,
    before_id: int | None = None,
) -> tuple[int, int | None, int]:
    """把待处理里时速超过上限，或定位位移和 OBD 车速对不上的记录按误报落库。"""
    stmt = select(VehicleViolation).where(
        VehicleViolation.status == "待处理",
        VehicleViolation.source == SOURCE_OBD_SPEED,
    )
    if before_id is not None:
        stmt = stmt.where(VehicleViolation.id < int(before_id))
    rows = (
        await db.execute(stmt.order_by(VehicleViolation.id.desc()).limit(max(1, int(limit))))
    ).scalars().all()
    n = 0
    min_id: int | None = before_id
    for row in rows:
        min_id = int(row.id)
        speeds = _preview_speed_values(row.raw_preview)
        if not speeds:
            continue
        peak = max(speeds)
        if is_abnormal_obd_speed(peak):
            _mark_system_false_alarm(row, _abnormal_speed_remark(peak))
            n += 1
            continue
        try:
            preview = json.loads(row.raw_preview or "{}")
        except (TypeError, ValueError, json.JSONDecodeError):
            preview = {}
        if not isinstance(preview, dict):
            continue
        try:
            duration = int(preview.get("duration_sec") or 0)
        except (TypeError, ValueError):
            duration = 0
        disagrees, meters, implied = obd_speed_disagrees_with_track(
            speed=peak,
            duration_sec=duration,
            start_lat=row.lat,
            start_lng=row.lng,
            end_lat=preview.get("end_lat"),
            end_lng=preview.get("end_lng"),
        )
        if disagrees and meters is not None and implied is not None:
            _mark_system_false_alarm(row, _track_mismatch_remark(peak, meters, implied))
            n += 1
    if n:
        await db.flush()
        logger.info("回填 OBD 时速异常 → 误报：本批 %s 条", n)
    return n, min_id, len(rows)


_WEATHER_CODE_LABEL = {str(x["code"]): str(x["label"]) for x in WEATHER_TYPE_OPTIONS}

# 已超速语音：同车仍在超速时每 30 秒再播一次，回到限速以内即停
_NOTIFY_COOLDOWN_SEC = 30
_notify_cooldown: dict[int, float] = {}
_notify_cooldown_lock = Lock()
_notify_bg_tasks: set[asyncio.Task] = set()

# 接近限速预警冷却（与超速即时通知分开计数）
_WARN_COOLDOWN_SEC = 300
_warn_cooldown: dict[int, float] = {}
_warn_cooldown_lock = Lock()
_warn_bg_tasks: set[asyncio.Task] = set()

DEFAULT_WARN_CONTENT = "车路协同数字平台提醒您，您已达到限速值的百分之SS，请注意文明驾驶！"


def _weather_label(code: str | None) -> str:
    c = (code or "").strip().lower() or "sunny"
    return _WEATHER_CODE_LABEL.get(c, c)


# ---------------------------------------------------------------------------
# OBD JSON 解析（字段名做多别名兼容）
# ---------------------------------------------------------------------------

_SPEED_KEYS = (
    "speed",
    "velocity",
    "vehicle_speed",
    "vehicleSpeed",
    "cs",
    "sd",
    "clsd",
    "dqcs",
    "sudu",
    "时速",
    "车速",
)
_MILEAGE_KEYS = ("mileage", "total_mileage", "totalMileage", "odometer", "licheng", "总里程", "里程")
_TS_KEYS = ("ts", "timestamp", "time", "gpstime", "report_time", "reportTime", "时间戳", "时间")


def _pick(data: dict, keys: tuple[str, ...]) -> Any:
    for k in keys:
        if k in data and data[k] is not None and data[k] != "":
            return data[k]
    return None


def _parse_ts(raw: Any) -> datetime | None:
    """兼容 epoch 秒/毫秒 与常见字符串格式。"""
    if raw is None:
        return None
    if isinstance(raw, (int, float)):
        v = float(raw)
        if v > 1e12:  # 毫秒
            v /= 1000.0
        if v > 1e9:  # 合理的 epoch 秒
            try:
                return datetime.fromtimestamp(v)
            except (OSError, OverflowError, ValueError):
                return None
        return None
    s = str(raw).strip()
    if not s:
        return None
    if s.isdigit():
        return _parse_ts(int(s))
    for fmt in ("%Y%m%d%H%M%S", "%Y-%m-%d %H:%M:%S", "%Y/%m/%d %H:%M:%S"):
        try:
            return datetime.strptime(s, fmt)
        except ValueError:
            pass
    try:
        return datetime.fromisoformat(s)
    except ValueError:
        return None


@dataclass
class ObdReading:
    device_no: str
    speed_kmh: float
    mileage_km: float | None
    report_at: datetime | None
    raw: str


# 与实时监控油车/电车 OBD 列对齐的快照字段（写入 raw_preview.obd_snapshot）
_OBD_YC_SNAPSHOT_KEYS = (
    "speed",
    "dqyl",
    "fdjjscnj",
    "mcnj",
    "fdjzs",
    "fdjrlll",
    "scrnox1",
    "scrnox2",
    "fyjyl",
    "jql",
    "scrwd1",
    "scrwd2",
    "dpfyc",
    "fdjncywd",
    "yxyw",
    "zlc",
    "bclc",
    "ts",
    "carno",
    "car_id",
)
_OBD_DC_SNAPSHOT_KEYS = (
    "speed",
    "clzt",
    "cdzt",
    "zlc",
    "zdy",
    "zdl",
    "soc",
    "dw",
    "jydz",
    "cddjzt",
    "cddjzs",
    "cddjzj",
    "cddjwd",
    "jsdbbcxfd",
    "zddbcxfd",
    "fxpdqzxjd",
    "ts",
    "carno",
    "car_id",
)
_OBD_YC_HINT_KEYS = ("fdjzs", "fdjrlll", "yxyw", "scrnox1", "dqyl", "dpfyc")
_OBD_DC_HINT_KEYS = ("soc", "zdy", "zdl", "cddjzs", "cddjwd", "clzt")


def _json_dict(raw: str | None) -> dict[str, Any]:
    if not raw:
        return {}
    try:
        data = json.loads(raw)
    except (TypeError, ValueError):
        return {}
    return data if isinstance(data, dict) else {}


def _dict_get_ci(data: dict[str, Any], key: str) -> Any:
    if key in data and data[key] is not None and data[key] != "":
        return data[key]
    low = key.lower()
    for k, v in data.items():
        if str(k).lower() == low and v is not None and v != "":
            return v
    return None


def _infer_obd_type(data: dict[str, Any], energy_type: str | None = None) -> str:
    et = (energy_type or "").strip().lower()
    if et in ("oil", "yc"):
        return "yc"
    if et in ("ev", "dc", "electric"):
        return "dc"
    yc_hits = sum(1 for k in _OBD_YC_HINT_KEYS if _dict_get_ci(data, k) is not None)
    dc_hits = sum(1 for k in _OBD_DC_HINT_KEYS if _dict_get_ci(data, k) is not None)
    if dc_hits > yc_hits:
        return "dc"
    return "yc"


def _ts_char14(dt: datetime | None) -> str | None:
    if dt is None:
        return None
    try:
        return dt.strftime("%Y%m%d%H%M%S")
    except (ValueError, OSError):
        return None


def _pick_snapshot_fields(data: dict[str, Any], keys: tuple[str, ...]) -> dict[str, Any]:
    out: dict[str, Any] = {}
    for key in keys:
        val = _dict_get_ci(data, key)
        if val is not None and val != "":
            out[key] = val
    return out


def build_obd_snapshot(
    *,
    reading: ObdReading,
    plate_no: str | None,
    energy_raw: str | None = None,
    energy_type: str | None = None,
) -> tuple[dict[str, Any], str]:
    """组装与实时监控字段对齐的 OBD 快照，供违章 raw_preview 落库。"""
    merged: dict[str, Any] = {}
    merged.update(_json_dict(energy_raw))
    merged.update(_json_dict(reading.raw))
    # 触发报警的时速/里程以监测读数为准
    merged["speed"] = reading.speed_kmh
    if reading.mileage_km is not None:
        merged.setdefault("zlc", reading.mileage_km)
        merged.setdefault("bclc", reading.mileage_km)
    ts = _ts_char14(reading.report_at) or _dict_get_ci(merged, "ts")
    if ts is not None:
        merged["ts"] = ts
    if plate_no:
        merged["carno"] = str(plate_no).strip()
    obd_type = _infer_obd_type(merged, energy_type)
    keys = _OBD_DC_SNAPSHOT_KEYS if obd_type == "dc" else _OBD_YC_SNAPSHOT_KEYS
    snapshot = _pick_snapshot_fields(merged, keys)
    if "speed" not in snapshot:
        snapshot["speed"] = reading.speed_kmh
    if ts and "ts" not in snapshot:
        snapshot["ts"] = ts
    if plate_no and "carno" not in snapshot:
        snapshot["carno"] = str(plate_no).strip()
    return snapshot, obd_type


async def _latest_energy_raw(
    db: AsyncSession, device_no: str
) -> tuple[str | None, str | None]:
    """取该设备当日最新油/电 OBD 原始报文（QUEUE 消费落库），优先油车。"""
    day = china_now_naive().strftime("%Y%m%d")
    for etype, mapped in (("oil", "yc"), ("ev", "dc")):
        row = (
            await db.execute(
                select(ObdEnergySnapshot).where(
                    ObdEnergySnapshot.device_no == str(device_no),
                    ObdEnergySnapshot.day == day,
                    ObdEnergySnapshot.energy_type == etype,
                )
            )
        ).scalar_one_or_none()
        if row and (row.raw or "").strip():
            return str(row.raw), mapped
    return None, None


def parse_obd_payload(device_no: str, payload: str) -> ObdReading | None:
    try:
        data = json.loads(payload)
    except (TypeError, ValueError):
        return None
    if not isinstance(data, dict):
        return None
    speed = _pick(data, _SPEED_KEYS)
    try:
        speed_kmh = float(speed)
    except (TypeError, ValueError):
        return None
    mileage = _pick(data, _MILEAGE_KEYS)
    try:
        mileage_km = float(mileage) if mileage is not None else None
    except (TypeError, ValueError):
        mileage_km = None
    return ObdReading(
        device_no=device_no,
        speed_kmh=speed_kmh,
        mileage_km=mileage_km,
        report_at=_parse_ts(_pick(data, _TS_KEYS)),
        raw=payload[:2000],
    )


def _device_merge_key(device_no: str) -> str:
    text = str(device_no or "").strip()
    if not text:
        return ""
    if text.isdigit():
        return text.lstrip("0") or "0"
    return text


def _merge_readings(*groups: list[ObdReading]) -> dict[str, ObdReading]:
    """同一设备多源时留更新的一条；同时刻取时速更高的。"""
    merged: dict[str, ObdReading] = {}
    for group in groups:
        for reading in group:
            key = _device_merge_key(reading.device_no)
            if not key:
                continue
            old = merged.get(key)
            if old is None:
                merged[key] = reading
                continue
            old_at = old.report_at or datetime.min
            new_at = reading.report_at or datetime.min
            if new_at > old_at or (new_at == old_at and reading.speed_kmh > old.speed_kmh):
                merged[key] = reading
    return merged


async def _load_energy_snapshot_readings(
    db: AsyncSession,
    now: datetime,
    stale_after: timedelta,
) -> list[ObdReading]:
    """QUEUE_OBD 落库的当日新鲜快照。现网开车时 speed 在这里，不在 *_OBD。"""
    day = now.strftime("%Y%m%d")
    cutoff = now - stale_after
    rows = (
        await db.execute(
            select(
                ObdEnergySnapshot.device_no,
                ObdEnergySnapshot.raw,
                ObdEnergySnapshot.report_time,
            ).where(
                ObdEnergySnapshot.day == day,
                ObdEnergySnapshot.report_time >= cutoff,
                ObdEnergySnapshot.device_no.is_not(None),
            )
        )
    ).all()
    out: list[ObdReading] = []
    for device_no, raw, report_time in rows:
        if not device_no or not raw:
            continue
        reading = parse_obd_payload(str(device_no), raw)
        if reading is None:
            continue
        if reading.report_at is None and report_time is not None:
            reading = ObdReading(
                device_no=reading.device_no,
                speed_kmh=reading.speed_kmh,
                mileage_km=reading.mileage_km,
                report_at=report_time,
                raw=reading.raw,
            )
        out.append(reading)
    return out


def _position_for_device(positions: dict[str, dict[str, Any]], device_no: str) -> dict[str, Any] | None:
    if not device_no:
        return None
    hit = positions.get(device_no)
    if hit:
        return hit
    for variant in _terminal_variants(device_no):
        hit = positions.get(variant)
        if hit:
            return hit
    return positions.get(_device_merge_key(device_no))


# ---------------------------------------------------------------------------
# 规则仲裁
# ---------------------------------------------------------------------------

@dataclass
class RuleHit:
    rule: PrivateMapRule
    category: MapRuleCategory
    limit_kmh: int
    weather_rule_row: PrivateMapRuleWeather | None = None

    @property
    def is_self_drawn(self) -> bool:
        return self.rule.ref_public_rule_id is None

    @property
    def is_speed_rule(self) -> bool:
        return (self.rule.rule_type_code or "").strip().lower() == "speed_rule"

    def limit_at_weather(self, weather_type_code: str) -> int:
        return effective_limit_kmh(
            self.rule,
            self.category,
            weather_type_code,
            weather_rule_row=self.weather_rule_row,
        )


_weather_loc_cache: dict[str, tuple[str, float]] = {}
_weather_loc_lock = Lock()
_WEATHER_LOC_TTL = 15 * 60


async def _weather_code_at(lat: float, lng: float) -> str:
    """按车辆坐标取实况天气编码，同网格 15 分钟缓存。"""
    key = f"{round(lat, 2)}:{round(lng, 2)}"
    now = time.time()
    with _weather_loc_lock:
        hit = _weather_loc_cache.get(key)
        if hit and now - hit[1] < _WEATHER_LOC_TTL:
            return hit[0]
    data = await _fetch_weather_by_coords(lat, lng) or {}
    code = weather_text_to_type_code(str(data.get("weather") or ""))
    with _weather_loc_lock:
        if len(_weather_loc_cache) > 2000:
            _weather_loc_cache.clear()
        _weather_loc_cache[key] = (code, now)
    return code


def rule_user_priority(h: RuleHit) -> int:
    """地图管理配置的 1–10 级（1 最高）。缺省按 5 级。"""
    try:
        n = int(getattr(h.rule, "priority_level", None) or 5)
    except (TypeError, ValueError):
        n = 5
    return max(1, min(10, n))


def rule_priority_rank(h: RuleHit) -> int:
    """兼容旧字段：现在与 ``priority_level`` 相同（1 最高，10 最低）。"""
    return rule_user_priority(h)


def snap_point_to_road_rules(
    candidates: list[RuleHit],
    lng_gcj: float,
    lat_gcj: float,
    max_m: float,
) -> tuple[float, float, str, float] | None:
    """收到最近的客户绘制路段上。返回 (lng, lat, 规则名, 原距离米)。"""
    best_key: tuple[float, int, int] | None = None
    best: tuple[float, float, str, float] | None = None
    for hit in candidates:
        shape = (hit.rule.draw_shape_type or "").strip().lower()
        geom = hit.rule.geometry_json if isinstance(hit.rule.geometry_json, dict) else None
        if geom is None:
            continue
        snapped = snap_gcj_to_road_geometry(lng_gcj, lat_gcj, shape, geom, max_m)
        if snapped is None:
            continue
        key = (float(snapped[2]), rule_user_priority(hit), int(hit.rule.id or 0))
        if best_key is None or key < best_key:
            best_key = key
            best = (snapped[0], snapped[1], (hit.rule.rule_name or "").strip(), float(snapped[2]))
    return best


async def snap_display_for_vehicle(
    db: AsyncSession,
    vehicle_id: int,
    lng_wgs: float,
    lat_wgs: float,
) -> dict[str, Any] | None:
    """详情地图：GPS 在已分配路段附近时，返回路段上的 GCJ02 坐标，不再走高德纠偏。"""
    candidates = await _load_candidates_for_vehicle(db, int(vehicle_id))
    if not candidates:
        return None
    lng_gcj, lat_gcj = wgs84_to_gcj02(float(lng_wgs), float(lat_wgs))
    snapped = snap_point_to_road_rules(
        candidates,
        lng_gcj,
        lat_gcj,
        float(settings.obd_rule_snap_m),
    )
    if snapped is None:
        return None
    return {
        "map_lng": snapped[0],
        "map_lat": snapped[1],
        "map_snap": "rule",
        "map_rule_name": snapped[2],
        "map_snap_m": round(snapped[3], 1),
    }


def nearby_limit_hits(
    candidates: list[RuleHit],
    lng_gcj: float,
    lat_gcj: float,
    weather_code: str,
    near_m: float,
) -> list[RuleHit]:
    """车旁 near_m 米内、限速大于 0 的规则。含点已经落在里面的规则。"""
    found: list[RuleHit] = []
    for hit in candidates:
        geom = hit.rule.geometry_json if isinstance(hit.rule.geometry_json, dict) else None
        if geom is None:
            continue
        dist = geometry_distance_m(
            lng_gcj,
            lat_gcj,
            hit.rule.draw_shape_type,
            geom,
            max_m=near_m,
        )
        if dist is None:
            continue
        limit = hit.limit_at_weather(weather_code)
        if limit <= 0:
            continue
        found.append(
            RuleHit(
                rule=hit.rule,
                category=hit.category,
                limit_kmh=limit,
                weather_rule_row=hit.weather_rule_row,
            )
        )
    return found


def arbitrate(hits: list[RuleHit], *, stable: bool = False) -> RuleHit | None:
    """重叠命中时挑一条生效规则：

    1. 按地图管理 1–10 级，数字越小越高
    2. 同级多条：监测随机取一条；界面气泡按规则 id 稳定取一条，避免闪烁
    """
    if not hits:
        return None
    best = min(rule_user_priority(h) for h in hits)
    top = [h for h in hits if rule_user_priority(h) == best]
    if stable:
        return min(top, key=lambda h: (int(h.rule.id or 0), int(h.category.id or 0)))
    return random.choice(top)


async def _load_candidates_for_vehicle(db: AsyncSession, vehicle_id: int) -> list[RuleHit]:
    """只加载已分配给该车的类别及其绑定规则（与监测同一套分配关系）。"""
    categories = (await db.execute(select(MapRuleCategory))).scalars().all()
    matched_cats: list[MapRuleCategory] = []
    for cat in categories:
        ids = cat.assigned_vehicle_ids if isinstance(cat.assigned_vehicle_ids, list) else []
        for vid in ids:
            try:
                if int(vid) == int(vehicle_id):
                    matched_cats.append(cat)
                    break
            except (TypeError, ValueError):
                continue
    if not matched_cats:
        return []
    cat_ids = {int(c.id) for c in matched_cats}
    cat_by_id = {int(c.id): c for c in matched_cats}
    rules = (await db.execute(select(PrivateMapRule))).scalars().all()
    weather_rows = (await db.execute(select(PrivateMapRuleWeather))).scalars().all()
    weather_by_id = {int(wr.id): wr for wr in weather_rows}
    out: list[RuleHit] = []
    for rule in rules:
        rule_cat_ids: set[int] = set()
        raw_ids = rule.category_ids if isinstance(rule.category_ids, list) else []
        for cid in raw_ids:
            try:
                rule_cat_ids.add(int(cid))
            except (TypeError, ValueError):
                continue
        matched = rule_cat_ids & cat_ids
        if not matched:
            continue
        cat = cat_by_id.get(next(iter(matched)))
        if cat is None:
            continue
        weather_rule_row = weather_by_id.get(int(cat.weather_rule_id)) if cat.weather_rule_id else None
        limit = effective_limit_kmh(rule, cat, "sunny", weather_rule_row=weather_rule_row)
        if limit <= 0:
            continue
        out.append(RuleHit(rule=rule, category=cat, limit_kmh=limit, weather_rule_row=weather_rule_row))
    return out


def _empty_rule_speed() -> dict[str, Any]:
    return {
        "hit": False,
        "speed_limit_kmh": None,
        "rule_id": None,
        "rule_name": None,
        "category_name": None,
        "priority_rank": None,
        "priority_level": None,
        "hit_count": 0,
        "weather_type_code": None,
    }


def _winner_at_point(
    candidates: list[RuleHit],
    lng: float,
    lat: float,
    *,
    coord_is_wgs84: bool,
    weather_code: str,
) -> tuple[RuleHit | None, int]:
    """已加载的车辆规则上，按一个坐标挑出生效限速。返回 (命中, 参与仲裁的条数)。"""
    if coord_is_wgs84:
        lng_gcj, lat_gcj = wgs84_to_gcj02(float(lng), float(lat))
    else:
        lng_gcj, lat_gcj = float(lng), float(lat)
    buffer_m = float(settings.obd_polyline_buffer_m)
    hits: list[RuleHit] = []
    for h in candidates:
        if not geometry_hit(lng_gcj, lat_gcj, h.rule.draw_shape_type, h.rule.geometry_json, buffer_m):
            continue
        limit = h.limit_at_weather(weather_code)
        if limit <= 0:
            continue
        hits.append(
            RuleHit(
                rule=h.rule,
                category=h.category,
                limit_kmh=limit,
                weather_rule_row=h.weather_rule_row,
            )
        )
    return arbitrate(hits, stable=True), len(hits)


def _rule_speed_payload(winner: RuleHit | None, hit_count: int, weather_code: str) -> dict[str, Any]:
    if winner is None:
        return {**_empty_rule_speed(), "weather_type_code": weather_code or None, "hit_count": 0}
    return {
        "hit": True,
        "speed_limit_kmh": int(winner.limit_kmh),
        "rule_id": int(winner.rule.id) if winner.rule.id is not None else None,
        "rule_name": (winner.rule.rule_name or "").strip() or None,
        "category_name": (winner.category.type_name or "").strip() or None,
        "priority_rank": rule_user_priority(winner),
        "priority_level": rule_user_priority(winner),
        "hit_count": hit_count,
        "weather_type_code": weather_code or None,
    }


async def resolve_vehicle_rule_speed(
    db: AsyncSession,
    *,
    vehicle: Vehicle,
    lng: float,
    lat: float,
    coord_is_wgs84: bool = True,
    weather_text: str | None = None,
    weather_type_code: str | None = None,
) -> dict[str, Any]:
    """按车辆当前位置命中用户已分配的地图规则，重叠时走同一套优先级。"""
    candidates = await _load_candidates_for_vehicle(db, int(vehicle.id))
    if not candidates:
        return _empty_rule_speed()
    weather_code = (weather_type_code or "").strip().lower()
    if not weather_code and (weather_text or "").strip():
        weather_code = weather_text_to_type_code(weather_text)
    if not weather_code:
        weather_code = await _weather_code_at(float(lat), float(lng))
    winner, hit_count = _winner_at_point(
        candidates,
        lng,
        lat,
        coord_is_wgs84=coord_is_wgs84,
        weather_code=weather_code,
    )
    return _rule_speed_payload(winner, hit_count, weather_code)


async def resolve_vehicle_rule_speeds(
    db: AsyncSession,
    *,
    vehicle: Vehicle,
    points: list[tuple[float, float]],
    coord_is_wgs84: bool = True,
) -> list[int | None]:
    """同一辆车的一批坐标，各点返回生效限速。规则只加载一次，相近点复用结果。"""
    count = len(points)
    if count == 0:
        return []
    candidates = await _load_candidates_for_vehicle(db, int(vehicle.id))
    if not candidates:
        return [None] * count

    cell_keys: list[str | None] = []
    cells: dict[str, tuple[float, float]] = {}
    for lng, lat in points:
        try:
            flng = float(lng)
            flat = float(lat)
        except (TypeError, ValueError):
            cell_keys.append(None)
            continue
        if not (flng == flng and flat == flat):
            cell_keys.append(None)
            continue
        key = f"{flng:.4f},{flat:.4f}"
        cell_keys.append(key)
        cells.setdefault(key, (flng, flat))

    grids: dict[str, tuple[float, float]] = {}
    for flng, flat in cells.values():
        grids.setdefault(f"{round(flat, 2)}:{round(flng, 2)}", (flat, flng))
    weather_by_grid: dict[str, str] = {}
    if grids:
        sem = asyncio.Semaphore(4)

        async def _one(gkey: str, flat: float, flng: float) -> None:
            async with sem:
                weather_by_grid[gkey] = await _weather_code_at(flat, flng)

        await asyncio.gather(*(_one(gkey, flat, flng) for gkey, (flat, flng) in grids.items()))

    limits_by_cell: dict[str, int | None] = {}
    for key, (flng, flat) in cells.items():
        gkey = f"{round(flat, 2)}:{round(flng, 2)}"
        winner, _hit_count = _winner_at_point(
            candidates,
            flng,
            flat,
            coord_is_wgs84=coord_is_wgs84,
            weather_code=weather_by_grid.get(gkey) or "",
        )
        limits_by_cell[key] = int(winner.limit_kmh) if winner is not None else None
    return [None if key is None else limits_by_cell.get(key) for key in cell_keys]


# ---------------------------------------------------------------------------
# 同步执行体
# ---------------------------------------------------------------------------

@dataclass
class ObdSyncResult:
    scanned_keys: int = 0
    parsed: int = 0
    skipped_low_speed: int = 0
    skipped_abnormal_speed: int = 0
    skipped_stale: int = 0
    skipped_no_vehicle: int = 0
    skipped_no_position: int = 0
    skipped_no_rule: int = 0
    checked: int = 0
    grasp_road_corrected: int = 0
    grasp_road_fallback: int = 0
    violations_inserted: int = 0
    overspeed_active: int = 0
    session_opened: int = 0
    session_updated: int = 0
    session_closed: int = 0
    session_split: int = 0
    alarm_1303_pushed: int = 0
    warn_scheduled: int = 0
    debounce_dropped: int = 0
    open_sessions: int = 0
    error: str | None = None
    detail: list[dict[str, Any]] = field(default_factory=list)


def _external_id(vehicle_id: int, rule_id: int, bucket: str) -> str:
    return f"obd_speed:{vehicle_id}:{rule_id}:{bucket}"


def _cooldown_bucket(at: datetime, interval_minutes: int = 5) -> str:
    """按间隔分钟分桶：同一车辆+规则在该桶内只入库一条（默认 5 分钟，与类型表间隔对齐）。"""
    step = max(1, int(interval_minutes or 5))
    total_min = at.hour * 60 + at.minute
    bucket_idx = total_min // step
    return f"{at.strftime('%Y%m%d')}{bucket_idx:04d}"


async def _ensure_obd_alarm_type(db: AsyncSession) -> AlarmTypeDict:
    """字典缺 OBD超速 时自动补一条（启用/高/15分钟），避免闸门把超速全部拒掉。"""
    row = await load_alarm_type_by_name(db, OBD_VIOLATION_TYPE_NAME)
    if row is not None:
        return row
    stamp = china_now_naive().strftime("%Y%m%d%H%M%S")
    row = AlarmTypeDict(
        type_code=f"AT{stamp}OBD1",
        type_name=OBD_VIOLATION_TYPE_NAME,
        description="OBD 时速监测超速（限速路段/区域）",
        alarm_level="高级",
        safety_level="高",
        min_interval_minutes=30,
        status="启用",
        data_source="obd_speed",
        ttx_atp_code=None,
    )
    db.add(row)
    await db.flush()
    logger.info("已自动补齐报警类型: %s interval=%s", OBD_VIOLATION_TYPE_NAME, 30)
    return row


def _stable_biz_no(external_id: str, violation_time: datetime) -> str:
    digest = hashlib.md5(external_id.encode("utf-8")).hexdigest()[:8].upper()  # noqa: S324
    return f"WZ{violation_time.strftime('%Y%m%d%H%M%S')}{digest}"


async def _scan_obd_keys(redis) -> dict[str, str]:
    """SCAN 全部 *_OBD Key，返回 {device_no: payload}。"""
    out: dict[str, str] = {}
    pattern = settings.obd_redis_key_pattern
    async for key in redis.scan_iter(match=pattern, count=500):
        name = key if isinstance(key, str) else key.decode("utf-8", "ignore")
        if not name.endswith("_OBD"):
            continue
        device_no = name[: -len("_OBD")].strip()
        if not device_no:
            continue
        try:
            payload = await redis.get(name)
        except Exception:  # noqa: BLE001
            continue
        if payload is None:
            continue
        out[device_no] = payload if isinstance(payload, str) else payload.decode("utf-8", "ignore")
    return out


def _new_redis():
    """构造 Redis 客户端：连接失败不做客户端级重试（定时器每轮本身就是重试）。"""
    from redis import asyncio as aioredis
    from redis.backoff import NoBackoff
    from redis.retry import Retry

    return aioredis.Redis(
        host=settings.obd_redis_host,
        port=settings.obd_redis_port,
        password=settings.obd_redis_password or None,
        db=settings.obd_redis_db,
        socket_timeout=8,
        socket_connect_timeout=5,
        decode_responses=True,
        retry=Retry(NoBackoff(), 0),
    )


async def ping_redis() -> dict[str, Any]:
    """主动连一次 Redis：PING + 扫描 OBD Key + 抓取样例数据，用于状态页诊断。"""
    import time as _time

    info: dict[str, Any] = {
        "target": f"{settings.obd_redis_host}:{settings.obd_redis_port}/{settings.obd_redis_db}",
        "connected": False,
        "ping_ms": None,
        "obd_key_count": 0,
        "sample_keys": [],
        "sample_payload": None,
        "sample_parsed": None,
        "error": None,
    }
    redis = _new_redis()
    try:
        t0 = _time.perf_counter()
        await redis.ping()
        info["ping_ms"] = round((_time.perf_counter() - t0) * 1000, 1)
        info["connected"] = True

        keys: list[str] = []
        async for key in redis.scan_iter(match=settings.obd_redis_key_pattern, count=500):
            name = key if isinstance(key, str) else key.decode("utf-8", "ignore")
            if name.endswith("_OBD"):
                keys.append(name)
            if len(keys) >= 500:
                break
        info["obd_key_count"] = len(keys)
        info["sample_keys"] = keys[:10]
        if keys:
            payload = await redis.get(keys[0])
            if payload is not None:
                text = payload if isinstance(payload, str) else payload.decode("utf-8", "ignore")
                info["sample_payload"] = text[:500]
                reading = parse_obd_payload(keys[0][: -len("_OBD")], text)
                if reading is not None:
                    info["sample_parsed"] = {
                        "device_no": reading.device_no,
                        "speed_kmh": reading.speed_kmh,
                        "mileage_km": reading.mileage_km,
                        "report_at": reading.report_at.isoformat(sep=" ", timespec="seconds")
                        if reading.report_at
                        else None,
                    }
    except Exception as exc:  # noqa: BLE001
        info["error"] = str(exc)
    finally:
        try:
            await redis.aclose()
        except Exception:  # noqa: BLE001
            pass
    return info


async def _fetch_positions(device_nos: list[str]) -> dict[str, dict[str, Any]]:
    """经 JT808 OpenAPI 1201 批量取车辆坐标（与实时监控页数据同源）。

    返回 {device_no: {lng, lat, gpstime}}，坐标为 WGS84。
    """
    result: dict[str, dict[str, Any]] = {}
    if not device_nos or not jt808_openapi_client.configured():
        return result
    for i in range(0, len(device_nos), 50):
        chunk = device_nos[i : i + 50]
        try:
            data = await jt808_openapi_client.list_positions(chunk)
        except Exception as exc:  # noqa: BLE001
            logger.warning("OBD 监测取车辆坐标失败: %s", exc)
            continue
        rows = data.get("data") if isinstance(data.get("data"), list) else []
        for item in rows:
            if not isinstance(item, dict):
                continue
            tid = str(item.get("tid") or item.get("deviceId") or item.get("car_id") or "").strip()
            if not tid:
                continue
            for variant in _terminal_variants(tid):
                result[variant] = item
            result[tid] = item
    return result


def _position_from_item(item: dict[str, Any]) -> tuple[float, float] | None:
    try:
        lng = float(item.get("lng"))
        lat = float(item.get("lat"))
    except (TypeError, ValueError):
        return None
    if not lng or not lat:
        return None
    return lng, lat


def _direction_from_item(item: dict[str, Any] | None) -> float | None:
    if not item:
        return None
    try:
        direction = float(item.get("direction") or item.get("dir") or 0)
    except (TypeError, ValueError):
        return None
    if 0 < direction < 360:
        return direction
    return None


def _pos_time_from_item(item: dict[str, Any] | None, fallback: datetime | None, now: datetime) -> datetime:
    if item:
        parsed = _parse_ts(item.get("gpstime") or item.get("systime") or item.get("ts"))
        if parsed is not None:
            return parsed
    return fallback or now


@dataclass
class _TrailPoint:
    lng_gcj: float
    lat_gcj: float
    speed_kmh: float
    angle: float | None
    at: datetime


_device_trails: dict[str, deque[_TrailPoint]] = {}
_trail_lock = Lock()
_TRAIL_MAX_POINTS = 12
_TRAIL_MAX_AGE = timedelta(minutes=10)


def _append_device_trail(device_no: str, point: _TrailPoint) -> list[GraspTrailPoint]:
    with _trail_lock:
        trail = _device_trails.setdefault(device_no, deque(maxlen=_TRAIL_MAX_POINTS))
        if trail:
            last = trail[-1]
            if (
                abs(last.lng_gcj - point.lng_gcj) < 1e-6
                and abs(last.lat_gcj - point.lat_gcj) < 1e-6
                and abs((last.at - point.at).total_seconds()) < 3
            ):
                trail[-1] = point
            else:
                trail.append(point)
        else:
            trail.append(point)
        cutoff = point.at - _TRAIL_MAX_AGE
        while trail and trail[0].at < cutoff:
            trail.popleft()
        return [
            GraspTrailPoint(p.lng_gcj, p.lat_gcj, p.speed_kmh, p.angle, p.at)
            for p in trail
        ]


async def _load_rule_index(db: AsyncSession) -> dict[int, list[RuleHit]]:
    """构建 vehicle_id → 候选规则列表（含类别，未做几何判定；限速在判定时按天气解析）。"""
    categories = (await db.execute(select(MapRuleCategory))).scalars().all()
    rules = (await db.execute(select(PrivateMapRule))).scalars().all()
    weather_rows = (await db.execute(select(PrivateMapRuleWeather))).scalars().all()
    weather_by_id = {int(wr.id): wr for wr in weather_rows}

    cat_by_id: dict[int, MapRuleCategory] = {c.id: c for c in categories}
    vehicle_cats: dict[int, set[int]] = {}
    for cat in categories:
        ids = cat.assigned_vehicle_ids if isinstance(cat.assigned_vehicle_ids, list) else []
        for vid in ids:
            try:
                vehicle_cats.setdefault(int(vid), set()).add(cat.id)
            except (TypeError, ValueError):
                continue

    index: dict[int, list[RuleHit]] = {}
    for rule in rules:
        rule_cat_ids = rule.category_ids if isinstance(rule.category_ids, list) else []
        rule_cat_set = set()
        for cid in rule_cat_ids:
            try:
                rule_cat_set.add(int(cid))
            except (TypeError, ValueError):
                continue
        if not rule_cat_set:
            continue
        for vid, cats in vehicle_cats.items():
            matched = cats & rule_cat_set
            if not matched:
                continue
            cat = cat_by_id.get(next(iter(matched)))
            if cat is None:
                continue
            weather_rule_row = weather_by_id.get(int(cat.weather_rule_id)) if cat.weather_rule_id else None
            limit = effective_limit_kmh(rule, cat, "sunny", weather_rule_row=weather_rule_row)
            if limit <= 0:
                continue
            index.setdefault(vid, []).append(
                RuleHit(rule=rule, category=cat, limit_kmh=limit, weather_rule_row=weather_rule_row)
            )
    return index


async def run_obd_speed_check_once() -> ObdSyncResult:
    """完整执行一轮：读 Redis → 关联车辆 → 取坐标 → 规则判定 → 违章入库。"""
    try:
        from app.obd_photo_speed_gate import release_stale_photo_speed_gates, retry_deferred_1303

        await release_stale_photo_speed_gates()
        await retry_deferred_1303()
    except Exception:
        logger.exception("OBD 图片车速核验超时释放失败")
    result = ObdSyncResult()
    redis = _new_redis()
    try:
        payloads = await _scan_obd_keys(redis)
    except Exception as exc:  # noqa: BLE001
        result.error = f"Redis 读取失败: {exc}"
        await redis.aclose()
        return result
    await redis.aclose()

    result.scanned_keys = len(payloads)
    now = china_now_naive()
    min_speed = float(settings.obd_min_speed_kmh)
    stale_after = timedelta(seconds=max(30, int(settings.obd_stale_seconds)))

    redis_readings: list[ObdReading] = []
    for device_no, payload in payloads.items():
        reading = parse_obd_payload(device_no, payload)
        if reading is not None:
            redis_readings.append(reading)

    overspeed_ticks: dict[int, OverspeedTick] = {}
    async with AsyncSessionLocal() as db:
        energy_readings = await _load_energy_snapshot_readings(db, now, stale_after)
        merged = _merge_readings(redis_readings, energy_readings)
        result.scanned_keys = max(result.scanned_keys, len(merged))
        result.parsed = len(merged)

        readings: list[ObdReading] = []
        for reading in merged.values():
            if reading.speed_kmh <= min_speed:
                result.skipped_low_speed += 1
                continue
            if is_abnormal_obd_speed(reading.speed_kmh):
                result.skipped_abnormal_speed += 1
                continue
            if reading.report_at is not None and now - reading.report_at > stale_after:
                result.skipped_stale += 1
                continue
            readings.append(reading)

        if not readings:
            await _apply_session_pair_flush(result, overspeed_ticks)
            return result

        vehicle_by_device: dict[str, Vehicle] = {}
        for reading in readings:
            vehicle = await _vehicle_by_terminal(db, reading.device_no)
            if vehicle is None:
                result.skipped_no_vehicle += 1
                continue
            vehicle_by_device[reading.device_no] = vehicle

        if not vehicle_by_device:
            await _apply_session_pair_flush(result, overspeed_ticks)
            return result

        # 1201 只用于围栏坐标，不参与时速
        positions = await _fetch_positions(list(vehicle_by_device.keys()))
        rule_index = await _load_rule_index(db)
        await _ensure_obd_alarm_type(db)
        # 本轮仍超速 → 刷新会话。确认超速后立刻抓前方照片，复测仍超速才保留报警。

        for reading in readings:
            vehicle = vehicle_by_device.get(reading.device_no)
            if vehicle is None:
                continue
            candidates = rule_index.get(vehicle.id) or []
            if not candidates:
                result.skipped_no_rule += 1
                continue

            pos_item = _position_for_device(positions, reading.device_no)
            lng_lat = _position_from_item(pos_item) if pos_item else None
            pos_time: datetime | None = None
            address = ""
            if lng_lat is None:
                loc = await db.scalar(
                    select(VehicleLocation).where(VehicleLocation.vehicle_id == vehicle.id).limit(1)
                )
                if loc is not None and loc.lng and loc.lat:
                    lng_lat = (float(loc.lng), float(loc.lat))
                    pos_time = loc.pos_time
                    address = loc.current_position or ""
            else:
                address = str(pos_item.get("address") or "")
                pos_time = _pos_time_from_item(pos_item, reading.report_at, now)
            if lng_lat is None:
                result.skipped_no_position += 1
                continue
            # 坐标过旧同样跳过，避免用停车前的位置误判
            if pos_time is not None and now - pos_time > stale_after:
                result.skipped_no_position += 1
                continue

            # 地址空着留给库外回填，避免开着写事务打高德

            lng_gcj, lat_gcj = wgs84_to_gcj02(lng_lat[0], lng_lat[1])
            weather_code = await _weather_code_at(lng_lat[1], lng_lat[0])
            # 用纠偏前的坐标看附近限速。纠偏会把点吸到小路，两条路的距离就被拉大。
            near_hits = nearby_limit_hits(
                candidates,
                lng_gcj,
                lat_gcj,
                weather_code,
                float(settings.obd_rule_snap_m),
            )
            near_limits = {int(h.limit_kmh) for h in near_hits}
            ambiguous = len(near_hits) >= 2 and len(near_limits) >= 2
            winner: RuleHit | None = None
            if ambiguous:
                top_limit = max(near_limits)
                result.checked += 1
                # 两条限速挨得很近，GPS 可能判错。车速不超过较高的那条就不报。
                if not speed_exceeds_posted_limit(reading.speed_kmh, top_limit):
                    continue
                winner = arbitrate([h for h in near_hits if int(h.limit_kmh) == top_limit])
            else:
                direction = _direction_from_item(pos_item)
                pos_at = _pos_time_from_item(pos_item, reading.report_at, now)
                grasp_trail = _append_device_trail(
                    reading.device_no,
                    _TrailPoint(lng_gcj, lat_gcj, reading.speed_kmh, direction, pos_at),
                )
                grasp_result = await grasp_road_with_keys(db, grasp_trail)
                if grasp_result.lng is not None and grasp_result.lat is not None:
                    lng_gcj, lat_gcj = float(grasp_result.lng), float(grasp_result.lat)
                    result.grasp_road_corrected += 1
                else:
                    result.grasp_road_fallback += 1
                buffer_m = float(settings.obd_polyline_buffer_m)
                hits: list[RuleHit] = []
                for h in candidates:
                    if not geometry_hit(lng_gcj, lat_gcj, h.rule.draw_shape_type, h.rule.geometry_json, buffer_m):
                        continue
                    limit = h.limit_at_weather(weather_code)
                    if limit <= 0:
                        continue
                    hits.append(
                        RuleHit(
                            rule=h.rule,
                            category=h.category,
                            limit_kmh=limit,
                            weather_rule_row=h.weather_rule_row,
                        )
                    )
                result.checked += 1
                winner = arbitrate(hits)
            if winner is None:
                continue

            # 未超速但达到预警百分比：提前下发预警（不写违章）
            if not speed_exceeds_posted_limit(reading.speed_kmh, winner.limit_kmh):
                if schedule_speed_warn(
                    vehicle_id=int(vehicle.id),
                    device_id=reading.device_no,
                    plate_no=vehicle.plate_no or "",
                    speed_kmh=float(reading.speed_kmh),
                    limit_kmh=float(winner.limit_kmh),
                    category=winner.category,
                ):
                    result.warn_scheduled += 1
                continue

            violation_time = reading.report_at or now
            kind = "限速路段超速" if winner.is_speed_rule else "区域超速"
            weather_text = _weather_label(weather_code)
            energy_raw, energy_mapped = await _latest_energy_raw(db, reading.device_no)
            obd_snapshot, obd_type = build_obd_snapshot(
                reading=reading,
                plate_no=vehicle.plate_no,
                energy_raw=energy_raw,
                energy_type=energy_mapped,
            )
            cat = winner.category
            notify_on = bool(getattr(cat, "instant_notify_enabled", False))
            broadcast = (getattr(cat, "broadcast_content", None) or "").strip() or None
            overspeed_ticks[int(vehicle.id)] = OverspeedTick(
                vehicle_id=int(vehicle.id),
                device_id=reading.device_no,
                speed_kmh=reading.speed_kmh,
                lat=lng_lat[1],
                lng=lng_lat[0],
                mileage_km=reading.mileage_km,
                at=violation_time,
                limit_kmh=winner.limit_kmh,
                rule_id=int(winner.rule.id) if winner.rule.id is not None else None,
                rule_name=winner.rule.rule_name,
                kind=kind,
                address=address,
                plate_no=vehicle.plate_no,
                company_id=int(vehicle.company_id) if vehicle.company_id is not None else None,
                weather=weather_text,
                obd_snapshot=obd_snapshot,
                obd_type=obd_type,
                category_id=int(cat.id) if getattr(cat, "id", None) is not None else None,
                instant_notify_enabled=notify_on and bool(broadcast),
                # 模板原文落会话（含 XX），下发时再替换为生效限速
                broadcast_content=broadcast if notify_on else None,
            )
        await db.commit()

    await _apply_debounce_hold(result, overspeed_ticks)
    await _apply_session_pair_flush(result, overspeed_ticks)
    return result


async def _latest_speed_kmh(device_no: str) -> float | None:
    """防抖窗口内重读该车最新 OBD 车速。Redis 与能耗快照取更新的一条。"""
    readings: list[ObdReading] = []
    redis = _new_redis()
    try:
        variants = _terminal_variants(device_no) or [device_no]
        for variant in variants:
            payload = await redis.get(f"{variant}_OBD")
            if not payload:
                continue
            text = payload if isinstance(payload, str) else str(payload)
            reading = parse_obd_payload(str(variant), text)
            if reading is not None:
                readings.append(reading)
            break
    except Exception as exc:  # noqa: BLE001
        logger.debug("防抖读取 Redis OBD 失败 device=%s: %s", device_no, exc)
    finally:
        try:
            await redis.aclose()
        except Exception:  # noqa: BLE001
            pass
    try:
        async with AsyncSessionLocal() as db:
            raw, _mapped = await _latest_energy_raw(db, device_no)
        if raw:
            reading = parse_obd_payload(device_no, raw)
            if reading is not None:
                readings.append(reading)
    except Exception as exc:  # noqa: BLE001
        logger.debug("防抖读取能耗快照失败 device=%s: %s", device_no, exc)
    merged = _merge_readings(readings)
    if not merged:
        return None
    best = next(iter(merged.values()))
    if best.report_at is not None:
        stale_after = timedelta(seconds=max(30, int(settings.obd_stale_seconds)))
        if china_now_naive() - best.report_at > stale_after:
            return None
    return float(best.speed_kmh)


def _speed_still_over_limit(speed: float | None, limit_kmh: float) -> bool:
    if speed is None or limit_kmh <= 0:
        return False
    if speed <= float(settings.obd_min_speed_kmh):
        return False
    if is_abnormal_obd_speed(speed):
        return False
    return speed_exceeds_posted_limit(speed, limit_kmh)


async def _confirm_overspeed_hold(device_no: str, limit_kmh: float, seconds: int) -> bool:
    """在防抖时长内每秒重读一次 OBD。任一采样未连续超速则放弃。"""
    if seconds <= 0:
        return True
    deadline = time.monotonic() + seconds
    while time.monotonic() < deadline:
        await asyncio.sleep(1)
        speed = await _latest_speed_kmh(device_no)
        if not _speed_still_over_limit(speed, limit_kmh):
            return False
    return True


async def _apply_debounce_hold(result: ObdSyncResult, ticks: dict[int, OverspeedTick]) -> None:
    """尚无超速会话的车辆先做连续超速确认；未通过的从本轮超速集合移除。"""
    seconds = get_overspeed_debounce_seconds()
    if seconds <= 0 or not ticks:
        return
    open_ids = {int(session.vehicle_id) for session in list_open_overspeed_sessions()}
    pending = [vid for vid in list(ticks) if vid not in open_ids]
    if not pending:
        return
    sem = asyncio.Semaphore(6)

    async def _one(vid: int) -> None:
        tick = ticks.get(vid)
        if tick is None:
            return
        limit = float(tick.limit_kmh or 0)
        async with sem:
            ok = await _confirm_overspeed_hold(tick.device_id, limit, seconds)
        if not ok:
            ticks.pop(vid, None)
            result.debounce_dropped += 1
            logger.info(
                "超速防抖放弃 plate=%s device=%s limit=%s window=%ss",
                tick.plate_no or "-",
                tick.device_id,
                limit,
                seconds,
            )
            return
        finished = china_now_naive()
        tick.end_at = finished
        start_floor = finished - timedelta(seconds=seconds)
        if tick.at > start_floor:
            tick.at = start_floor

    await asyncio.gather(*(_one(vid) for vid in pending))


async def _persist_session_pair(session: OverspeedSession, *, reason: str) -> dict[str, bool]:
    """会话落库：先记一条核验中的 OBD超速，列表不展示。

    遵守基础报警类型：停用/缺失/最小间隔内 → 本地与 1303 都不写。
    正常超速只拍前方摄像头连续 4 张，拍完再读一次 OBD。
    仍然超速才保留，并把车速改成这次复测值，再做路面核验后推 1303。
    拍完已经不超速、没有图片或读不到车速，就删除，不记超速。
    异常时速误报仍立即通知，不推 1303。
    """
    out = {"local": False, "alarm_1303": False}
    ext_id = session.external_alarm_id()
    if getattr(session, "photo_evidence", False) and reason != "photo_open":
        logger.info(
            "超速已改由前方抓拍复测，会话结束不再补记 plate=%s reason=%s",
            session.plate_no or "-",
            reason,
        )
        return out
    defer_1303 = False
    async with AsyncSessionLocal() as db:
        # 与改会话前一致：同车同类型必须满足报警类型最小间隔（如 15 分钟）
        gate = await evaluate_alarm_type_ingest(
            db,
            type_name=OBD_VIOLATION_TYPE_NAME,
            vehicle_id=session.vehicle_id,
            alarm_time=session.start_at,
            interval_type_names=list(OBD_VIOLATION_TYPE_ALIASES),
        )
        if not gate.get("allow"):
            log_alarm_type_gate(
                source=SOURCE_OBD_SPEED,
                external_id=ext_id,
                alarm_type_name=OBD_VIOLATION_TYPE_NAME,
                reason=str(gate.get("reason") or "blocked"),
                plate=(session.plate_no or ""),
                interval_minutes=getattr(gate.get("alarm_type"), "min_interval_minutes", None),
            )
            return out

        alarm_row = gate.get("alarm_type") or await load_alarm_type_by_name(db, OBD_VIOLATION_TYPE_NAME)

        exists = await db.scalar(
            select(VehicleViolation.id).where(VehicleViolation.external_alarm_id == ext_id).limit(1)
        )
        if exists is None:
            risk = str(
                gate.get("risk_level")
                or risk_level_from_alarm_type(alarm_row, OBD_VIOLATION_TYPE_NAME)
                or derive_risk_level(OBD_VIOLATION_TYPE_NAME)
            )
            company_name = await lookup_company_name(db, session.company_id)
            peak_speed = _session_peak_speed(session)
            speed_false = _session_has_abnormal_speed(session)
            track_false, track_meters, track_speed = (False, None, None)
            if not speed_false:
                track_false, track_meters, track_speed = _session_track_mismatch(session)
            auto_false = speed_false or track_false
            false_remark = None
            if speed_false:
                false_remark = _abnormal_speed_remark(peak_speed)
            elif track_false and track_meters is not None and track_speed is not None:
                false_remark = _track_mismatch_remark(peak_speed, track_meters, track_speed)
            preview_payload = {
                "session_reason": reason,
                "limit_kmh": session.limit_kmh,
                "obd_speed_kmh": session.start_speed,
                "start_speed_kmh": session.start_speed,
                "end_speed_kmh": session.end_speed,
                "peak_speed_kmh": session.peak_speed,
                "duration_sec": session.duration_sec(),
                "bjlc_km": session.bjlc_km(),
                "start_mileage_km": session.start_mileage,
                "end_mileage_km": session.end_mileage,
                "mileage_km": session.start_mileage,
                "end_lat": session.end_lat,
                "end_lng": session.end_lng,
                "end_at": session.end_at.isoformat(sep=" ", timespec="seconds"),
                "rule_id": session.rule_id,
                "rule_name": session.rule_name,
                "kind": session.kind,
                "tick_count": session.tick_count,
                "track_meters": None if track_meters is None else round(track_meters, 1),
                "track_speed_kmh": None if track_speed is None else round(track_speed, 1),
                "weather": session.weather,
                # 处理页 OBD 详情：优先读入库时的 obd_snapshot
                "obd_type": session.obd_type or "yc",
                "obd_snapshot": session.obd_snapshot or {
                    "speed": session.start_speed,
                    "carno": session.plate_no,
                    "ts": session.start_at.strftime("%Y%m%d%H%M%S"),
                },
            }
            if not auto_false:
                # 前方连拍并复测 OBD 后再通知、再推 1303；列表在核验完成前不展示
                preview_payload["photo_speed_gate"] = "pending"
                preview_payload["pending_1303"] = build_session_alarm_payload(session)
                defer_1303 = True
            row = VehicleViolation(
                biz_no=_stable_biz_no(ext_id, session.start_at),
                external_alarm_id=ext_id,
                terminal_id=(session.device_id or "")[:32],
                vehicle_id=session.vehicle_id,
                plate_no=(session.plate_no or "")[:16],
                company_id=session.company_id,
                company_name=company_name,
                violation_type_code=None,
                violation_type_name=OBD_VIOLATION_TYPE_NAME,
                risk_level=str(risk),
                violation_time=session.start_at,
                lat=session.start_lat,
                lng=session.start_lng,
                address=(session.address or "")[:512],
                source=SOURCE_OBD_SPEED,
                weather=(session.weather or "")[:32] or None,
                private_rule_name=(session.rule_name or "").strip()[:200] or None,
                rule_category_name=None,
                raw_preview=json.dumps(preview_payload, ensure_ascii=False),
                status="误报" if auto_false else "待处理",
                pre_audit_kind="false_alarm" if auto_false else None,
                handler_name=_ABNORMAL_SPEED_HANDLER if auto_false else None,
                handler_remark=false_remark if auto_false else None,
                handled_at=china_now_naive() if auto_false else None,
            )
            db.add(row)
            await db.flush()
            try:
                await ensure_violation_address(db, row)
            except Exception as exc:  # noqa: BLE001
                logger.debug("OBD超速地址补全失败 ext_id=%s: %s", ext_id, exc)
            if auto_false:
                logger.info(
                    "OBD 超速自动误报: plate=%s peak=%s track_m=%s track_kmh=%s reason=%s ext_id=%s",
                    session.plate_no,
                    peak_speed,
                    track_meters,
                    track_speed,
                    "speed" if speed_false else "track",
                    ext_id,
                )
                await notify_violation_created(db, row)
            await db.commit()
            out["local"] = True
            if not auto_false:
                schedule_overspeed_evidence(
                    violation_id=int(row.id),
                    terminal_id=(session.device_id or "")[:32],
                    plate_no=(session.plate_no or "")[:16],
                    external_alarm_id=ext_id,
                    front_burst=True,
                )
        else:
            existing = await db.scalar(
                select(VehicleViolation.raw_preview).where(VehicleViolation.external_alarm_id == ext_id).limit(1)
            )
            try:
                existing_preview = json.loads(existing) if existing else {}
            except json.JSONDecodeError:
                existing_preview = {}
            if not isinstance(existing_preview, dict):
                existing_preview = {}
            if (
                existing_preview.get("photo_speed_gate") == "pending"
                or existing_preview.get("pending_1303")
                or existing_preview.get("photo_speed_1303")
            ):
                defer_1303 = True
            await db.rollback()

    if (
        not defer_1303
        and not _session_has_abnormal_speed(session)
        and schedule_flush_1303(session, reason=reason)
    ):
        out["alarm_1303"] = True
    return out


def _render_broadcast_for_limit(template: str, limit_kmh: float | int | None) -> str:
    """将播报模板中的 XX 替换为生效限速值后再下发。"""
    text = (template or "").strip()
    if not text:
        return ""
    limit_str = ""
    if limit_kmh is not None:
        try:
            n = float(limit_kmh)
            if n > 0:
                limit_str = str(int(round(n))) if abs(n - round(n)) < 1e-6 else f"{n:g}"
        except (TypeError, ValueError):
            limit_str = ""
    if limit_str:
        for token in ("XX", "xx", "ＸＸ"):
            text = text.replace(token, limit_str)
    return text


async def _send_instant_notify(session: OverspeedSession) -> bool:
    """规则类别开启即时通知时，对车辆下发 808 文字（默认语音播报）。"""
    if not session.instant_notify_enabled:
        return False
    content = _render_broadcast_for_limit(session.broadcast_content or "", session.limit_kmh)
    device_id = (session.device_id or "").strip()
    if not content or not device_id:
        return False
    if not jt808_openapi_client.configured():
        logger.debug("即时通知跳过：JT808 OpenAPI 未配置 device=%s", device_id)
        return False

    now = time.time()
    with _notify_cooldown_lock:
        last = _notify_cooldown.get(int(session.vehicle_id))
        if last is not None and now - last < _NOTIFY_COOLDOWN_SEC:
            logger.debug(
                "即时通知冷却中 plate=%s remain=%.0fs",
                session.plate_no,
                _NOTIFY_COOLDOWN_SEC - (now - last),
            )
            return False
        _notify_cooldown[int(session.vehicle_id)] = now
        if len(_notify_cooldown) > 5000:
            cutoff = now - _NOTIFY_COOLDOWN_SEC
            stale = [k for k, t in _notify_cooldown.items() if t < cutoff]
            for k in stale:
                _notify_cooldown.pop(k, None)

    try:
        # 规则即时通知：默认直接语音播报（voice=1）
        await jt808_openapi_client.send_text_message(
            device_id=device_id,
            content=content,
            voice=True,
            display=False,
            urgent=False,
            smart=False,
            send_type="instant",
        )
        logger.info(
            "规则即时通知已下发 plate=%s device=%s category=%s limit=%s content=%s",
            session.plate_no,
            device_id,
            session.category_id,
            session.limit_kmh,
            content[:40],
        )
        return True
    except Jt808OpenApiError as exc:
        logger.warning(
            "规则即时通知失败 plate=%s device=%s: %s",
            session.plate_no,
            device_id,
            exc,
        )
        return False
    except Exception as exc:  # noqa: BLE001
        logger.warning(
            "规则即时通知异常 plate=%s device=%s: %s",
            session.plate_no,
            device_id,
            exc,
        )
        return False


def schedule_instant_notify(session: OverspeedSession) -> bool:
    """后台下发即时通知，不阻塞超速主循环。"""
    if not session.instant_notify_enabled or not (session.broadcast_content or "").strip():
        return False
    try:
        loop = asyncio.get_running_loop()
    except RuntimeError:
        logger.warning("即时通知无事件循环，跳过 plate=%s", session.plate_no)
        return False

    async def _runner() -> None:
        try:
            await _send_instant_notify(session)
        except Exception as exc:  # noqa: BLE001
            logger.warning("即时通知后台任务异常 plate=%s: %s", session.plate_no, exc)

    task = loop.create_task(_runner(), name=f"obd-notify-{session.device_id}")
    _notify_bg_tasks.add(task)
    task.add_done_callback(_notify_bg_tasks.discard)
    return True


def _render_warn_content(template: str, percent: int) -> str:
    """将预警模板中的 SS 替换为设定百分比。"""
    text = (template or "").strip() or DEFAULT_WARN_CONTENT
    pct = str(int(percent))
    for token in ("SS", "ss", "ＳＳ"):
        text = text.replace(token, pct)
    return text


def _category_warn_threshold(category: MapRuleCategory | None, limit_kmh: float) -> tuple[bool, int, float, str]:
    """返回 (是否启用, 百分比, 阈值车速, 文案模板)。"""
    if category is None or limit_kmh <= 0:
        return False, 0, 0.0, ""
    if not bool(getattr(category, "warn_enabled", False)):
        return False, 0, 0.0, ""
    try:
        pct = int(getattr(category, "warn_percent", None) or 0)
    except (TypeError, ValueError):
        return False, 0, 0.0, ""
    if pct < 1 or pct > 100:
        return False, 0, 0.0, ""
    threshold = float(limit_kmh) * pct / 100.0
    content = (getattr(category, "warn_content", None) or "").strip() or DEFAULT_WARN_CONTENT
    return True, pct, threshold, content


async def _send_speed_warn(
    *,
    vehicle_id: int,
    device_id: str,
    plate_no: str,
    percent: int,
    content_template: str,
    limit_kmh: float,
    speed_kmh: float,
) -> bool:
    content = _render_warn_content(content_template, percent)
    device = (device_id or "").strip()
    if not content or not device:
        return False
    if not jt808_openapi_client.configured():
        logger.debug("限速预警跳过：JT808 OpenAPI 未配置 device=%s", device)
        return False

    now = time.time()
    with _warn_cooldown_lock:
        last = _warn_cooldown.get(int(vehicle_id))
        if last is not None and now - last < _WARN_COOLDOWN_SEC:
            logger.debug(
                "限速预警冷却中 plate=%s remain=%.0fs",
                plate_no,
                _WARN_COOLDOWN_SEC - (now - last),
            )
            return False
        _warn_cooldown[int(vehicle_id)] = now
        if len(_warn_cooldown) > 5000:
            cutoff = now - _WARN_COOLDOWN_SEC
            stale = [k for k, t in _warn_cooldown.items() if t < cutoff]
            for k in stale:
                _warn_cooldown.pop(k, None)

    try:
        await jt808_openapi_client.send_text_message(
            device_id=device,
            content=content,
            voice=True,
            display=False,
            urgent=False,
            smart=False,
            send_type="instant",
        )
        logger.info(
            "限速预警已下发 plate=%s device=%s speed=%s limit=%s percent=%s content=%s",
            plate_no,
            device,
            speed_kmh,
            limit_kmh,
            percent,
            content[:40],
        )
        return True
    except Jt808OpenApiError as exc:
        logger.warning("限速预警失败 plate=%s device=%s: %s", plate_no, device, exc)
        return False
    except Exception as exc:  # noqa: BLE001
        logger.warning("限速预警异常 plate=%s device=%s: %s", plate_no, device, exc)
        return False


def schedule_speed_warn(
    *,
    vehicle_id: int,
    device_id: str,
    plate_no: str,
    speed_kmh: float,
    limit_kmh: float,
    category: MapRuleCategory | None,
) -> bool:
    """规则范围内且车速达到限速百分比时，后台下发预警语音。"""
    enabled, pct, threshold, template = _category_warn_threshold(category, limit_kmh)
    if not enabled:
        return False
    if float(speed_kmh) < threshold:
        return False
    # 已超速走即时通知，不在此重复预警
    if float(speed_kmh) > float(limit_kmh):
        return False
    try:
        loop = asyncio.get_running_loop()
    except RuntimeError:
        logger.warning("限速预警无事件循环，跳过 plate=%s", plate_no)
        return False

    async def _runner() -> None:
        try:
            await _send_speed_warn(
                vehicle_id=vehicle_id,
                device_id=device_id,
                plate_no=plate_no,
                percent=pct,
                content_template=template,
                limit_kmh=limit_kmh,
                speed_kmh=speed_kmh,
            )
        except Exception as exc:  # noqa: BLE001
            logger.warning("限速预警后台任务异常 plate=%s: %s", plate_no, exc)

    task = loop.create_task(_runner(), name=f"obd-warn-{device_id}")
    _warn_bg_tasks.add(task)
    task.add_done_callback(_warn_bg_tasks.discard)
    return True


async def _apply_session_pair_flush(
    result: ObdSyncResult,
    overspeed_ticks: dict[int, OverspeedTick],
) -> None:
    """会话结束/拆段：本地违章与 1303 成对落库；超速未结束则每 30 秒播报已超速。"""
    result.overspeed_active = len(overspeed_ticks)
    try:
        session_stats, flushes, just_opened = advance_overspeed_sessions(overspeed_ticks)
        result.session_opened = int(session_stats.get("opened") or 0)
        result.session_updated = int(session_stats.get("updated") or 0)
        result.session_closed = int(session_stats.get("closed") or 0)
        result.session_split = int(session_stats.get("split") or 0)
        for session in just_opened:
            if _session_has_abnormal_speed(session):
                continue
            session.photo_evidence = True
            pair = await _persist_session_pair(session, reason="photo_open")
            if pair.get("local"):
                result.violations_inserted += 1
        for active in list_open_overspeed_sessions():
            if active.duration_sec() < get_overspeed_debounce_seconds():
                continue
            if _session_has_abnormal_speed(active):
                continue
            schedule_instant_notify(active)
        pushed = 0
        debounce_sec = get_overspeed_debounce_seconds()
        for session, reason in flushes:
            if session.duration_sec() < debounce_sec:
                result.debounce_dropped += 1
                logger.info(
                    "超速未达防抖时长，不生成报警 plate=%s duration=%ss need=%ss reason=%s",
                    session.plate_no or "-",
                    session.duration_sec(),
                    debounce_sec,
                    reason,
                )
                continue
            pair = await _persist_session_pair(session, reason=reason)
            if pair.get("local"):
                result.violations_inserted += 1
                result.detail.append(
                    {
                        "plate_no": session.plate_no,
                        "device_no": session.device_id,
                        "speed": session.peak_speed,
                        "limit": session.limit_kmh,
                        "rule": session.rule_name,
                        "duration_sec": session.duration_sec(),
                        "session_reason": reason,
                    }
                )
            if pair.get("alarm_1303"):
                pushed += 1
        result.alarm_1303_pushed = pushed
    except Exception as exc:  # noqa: BLE001
        logger.warning("超速会话成对落库失败: %s", exc)
    result.open_sessions = open_session_count()


def _vehicle_category_sets(categories: list[MapRuleCategory]) -> dict[int, set[int]]:
    vehicle_cats: dict[int, set[int]] = {}
    for cat in categories:
        ids = cat.assigned_vehicle_ids if isinstance(cat.assigned_vehicle_ids, list) else []
        for vid in ids:
            try:
                vehicle_cats.setdefault(int(vid), set()).add(int(cat.id))
            except (TypeError, ValueError):
                continue
    return vehicle_cats


def _rule_category_id_set(rule: PrivateMapRule) -> set[int]:
    out: set[int] = set()
    for cid in rule.category_ids if isinstance(rule.category_ids, list) else []:
        try:
            out.add(int(cid))
        except (TypeError, ValueError):
            continue
    return out


def _matched_category_for_vehicle(
    *,
    vehicle_id: int,
    rule: PrivateMapRule,
    vehicle_cats: dict[int, set[int]],
    cat_by_id: dict[int, MapRuleCategory],
) -> MapRuleCategory | None:
    matched = vehicle_cats.get(int(vehicle_id), set()) & _rule_category_id_set(rule)
    if not matched:
        return None
    return cat_by_id.get(next(iter(matched)))


async def backfill_obd_speed_violation_limits(db: AsyncSession) -> dict[str, Any]:
    """按当前限速规则重算 obd_speed 违章 raw_preview.limit_kmh，并清零围栏规则遗留限速。"""
    categories = (await db.execute(select(MapRuleCategory))).scalars().all()
    rules = (await db.execute(select(PrivateMapRule))).scalars().all()
    weather_rows = (await db.execute(select(PrivateMapRuleWeather))).scalars().all()
    weather_by_id = {int(wr.id): wr for wr in weather_rows}
    cat_by_id: dict[int, MapRuleCategory] = {int(c.id): c for c in categories}
    rule_by_id: dict[int, PrivateMapRule] = {int(r.id): r for r in rules}
    vehicle_cats = _vehicle_category_sets(categories)

    rules_cleared = 0
    for rule in rules:
        if (rule.rule_type_code or "").strip().lower() == "speed_rule":
            continue
        if not _rule_category_id_set(rule):
            continue
        if int(rule.speed_limit_kmh or 0) > 0:
            rule.speed_limit_kmh = 0
            rules_cleared += 1

    rows = (
        await db.execute(select(VehicleViolation).where(VehicleViolation.source == SOURCE_OBD_SPEED))
    ).scalars().all()
    updated = 0
    skipped = 0
    for row in rows:
        try:
            preview = json.loads(row.raw_preview or "{}")
        except json.JSONDecodeError:
            skipped += 1
            continue
        if not isinstance(preview, dict):
            skipped += 1
            continue
        try:
            rule_id = int(preview.get("rule_id"))
        except (TypeError, ValueError):
            skipped += 1
            continue
        rule = rule_by_id.get(rule_id)
        if rule is None or not row.vehicle_id:
            skipped += 1
            continue
        cat = _matched_category_for_vehicle(
            vehicle_id=int(row.vehicle_id),
            rule=rule,
            vehicle_cats=vehicle_cats,
            cat_by_id=cat_by_id,
        )
        if cat is None:
            skipped += 1
            continue
        weather_code = str(preview.get("weather_code") or "sunny").strip().lower() or "sunny"
        weather_rule_row = weather_by_id.get(int(cat.weather_rule_id)) if cat.weather_rule_id else None
        new_limit = effective_limit_kmh(rule, cat, weather_code, weather_rule_row=weather_rule_row)
        if int(preview.get("limit_kmh") or 0) == new_limit:
            continue
        preview["limit_kmh"] = new_limit
        row.raw_preview = json.dumps(preview, ensure_ascii=False)[:4000]
        updated += 1

    await db.commit()
    return {
        "total": len(rows),
        "updated": updated,
        "skipped": skipped,
        "fence_rules_cleared": rules_cleared,
    }


# ---------------------------------------------------------------------------
# 调度器
# ---------------------------------------------------------------------------

class ObdSpeedScheduler:
    def __init__(self) -> None:
        self._task: asyncio.Task | None = None
        self._watch_task: asyncio.Task | None = None
        self._running = False
        self._last_result: dict[str, Any] | None = None
        self._last_error: str | None = None
        self._last_run_at: datetime | None = None

    @property
    def running(self) -> bool:
        return self._running and self._task is not None and not self._task.done()

    def _write_heartbeat(self, *, running: bool | None = None) -> None:
        if not should_run_schedulers():
            return
        try:
            obd_speed_flag.write_state(
                {
                    "running": self.running if running is None else running,
                    "desired": obd_speed_flag.get_desired(default=True),
                    "last_run_at": (
                        self._last_run_at.isoformat(sep=" ", timespec="seconds")
                        if self._last_run_at
                        else None
                    ),
                    "last_result": self._last_result,
                    "last_error": self._last_error,
                }
            )
        except OSError as exc:
            logger.warning("写入 OBD 调度心跳失败: %s", exc)

    def status(self) -> dict[str, Any]:
        holder = should_run_schedulers()
        st = obd_speed_flag.read_state() if not holder else {}
        if holder:
            last_run_at = (
                self._last_run_at.isoformat(sep=" ", timespec="seconds") if self._last_run_at else None
            )
            last_result = self._last_result
            last_error = self._last_error
            self._write_heartbeat()
        else:
            last_run_at = st.get("last_run_at")
            last_result = st.get("last_result")
            last_error = st.get("last_error")
        return {
            "running": obd_speed_flag.resolve_running(local_running=self.running, is_holder=holder),
            "desired": obd_speed_flag.get_desired(default=True),
            "interval_seconds": settings.obd_speed_check_interval_seconds,
            "redis": f"{settings.obd_redis_host}:{settings.obd_redis_port}/{settings.obd_redis_db}",
            "min_speed_kmh": settings.obd_min_speed_kmh,
            "max_speed_kmh": abnormal_obd_speed_limit_kmh(),
            "debounce_seconds": get_overspeed_debounce_seconds(),
            "push_1303_enabled": bool(getattr(settings, "obd_speed_push_1303_enabled", True)),
            "session_max_seconds": int(getattr(settings, "obd_speed_session_max_seconds", 900) or 900),
            "open_overspeed_sessions": open_session_count(),
            "open_session_preview": session_status_snapshot()[:10],
            "last_run_at": last_run_at,
            "last_result": last_result,
            "last_error": last_error,
        }

    def start(self, **_kwargs) -> None:
        """启动调度循环（服务启动时默认自动运行）。"""
        obd_speed_flag.set_desired(True)
        if should_run_schedulers():
            self._start_local()
        else:
            logger.info("已请求启动 OBD 时速调度，等待持锁进程接管")

    def _start_local(self) -> None:
        if self.running:
            self._write_heartbeat(running=True)
            return
        self._running = True
        self._task = asyncio.create_task(self._loop(), name="obd-speed-check")
        self._write_heartbeat(running=True)
        logger.info("本进程已启动 OBD 时速违章监测循环")

    async def stop(self, **_kwargs) -> None:
        """运维页停止：所有进程看到已停止，持锁进程退出循环。"""
        obd_speed_flag.set_desired(False)
        if should_run_schedulers():
            await self._stop_local()
        else:
            logger.info("已请求停止 OBD 时速调度，等待持锁进程退出循环")

    async def stop_local(self) -> None:
        """进程退出时只停本机循环，不改运维页开关。"""
        await self._stop_local()

    async def _stop_local(self) -> None:
        self._running = False
        if self._task and not self._task.done():
            self._task.cancel()
            try:
                await self._task
            except asyncio.CancelledError:
                pass
        self._task = None
        try:
            pending = take_all_overspeed_sessions(reason="scheduler_stop")
            local_n = 0
            alarm_n = 0
            for session, reason in pending:
                if session.duration_sec() < get_overspeed_debounce_seconds():
                    continue
                pair = await _persist_session_pair(session, reason=reason)
                if pair.get("local"):
                    local_n += 1
                if pair.get("alarm_1303"):
                    alarm_n += 1
            if pending:
                logger.info(
                    "OBD 调度停止：未结束会话成对落库 local=%s 1303=%s total=%s",
                    local_n,
                    alarm_n,
                    len(pending),
                )
        except Exception as exc:  # noqa: BLE001
            logger.warning("OBD 调度停止时落库超速会话失败: %s", exc)
        self._write_heartbeat(running=False)

    def start_watch(self) -> None:
        if not should_run_schedulers():
            return
        if self._watch_task and not self._watch_task.done():
            return
        self._watch_task = asyncio.create_task(self._watch_desired(), name="obd-speed-check-watch")

    async def _watch_desired(self) -> None:
        while True:
            try:
                want = obd_speed_flag.get_desired(default=True)
                if want and not self.running:
                    self._start_local()
                elif not want and (self._running or self.running):
                    await self._stop_local()
                else:
                    self._write_heartbeat()
            except Exception as exc:  # noqa: BLE001
                logger.warning("OBD 调度开关同步失败: %s", exc)
            await asyncio.sleep(1)

    async def run_once(self) -> ObdSyncResult:
        result = await run_obd_speed_check_once()
        self._last_run_at = china_now_naive()
        self._last_result = {k: v for k, v in result.__dict__.items() if k != "detail"} | {
            "detail": result.detail[:20]
        }
        self._last_error = result.error
        self._write_heartbeat()
        if result.violations_inserted:
            logger.info(
                "OBD 时速监测：本轮新增违章 %s 条（扫描 %s Key，有效读数 %s）",
                result.violations_inserted,
                result.scanned_keys,
                result.parsed,
            )
        return result

    async def _loop(self) -> None:
        logger.info("OBD 时速违章监测调度已启动")
        while self._running:
            if not obd_speed_flag.get_desired(default=True):
                self._running = False
                self._write_heartbeat(running=False)
                break
            try:
                await self.run_once()
            except Exception as exc:  # noqa: BLE001
                self._last_error = str(exc)
                logger.warning("OBD 时速违章监测执行失败: %s", exc)
            await asyncio.sleep(max(10, int(settings.obd_speed_check_interval_seconds)))


obd_speed_scheduler = ObdSpeedScheduler()
