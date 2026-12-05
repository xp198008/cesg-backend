"""智慧看板 Redis 队列消费器：LPOP 三个队列并落库供看板展示。

数据链路：
1. 车辆故障码 / OBD 数据 → Redis 队列（QUEUE_GZM / QUEUE_OBD_YC / QUEUE_OBD_DC）
2. 定时器 LPOP 三个队列，每轮最多取 redis_queue_batch_size 条
3. 故障码 → vehicle_fault_live（设备号 → 车辆匹配，复用 _terminal_variants）
4. OBD 能耗 → obd_energy_snapshot（同设备同日 upsert，避免表膨胀）
5. 油车日油耗 → obd_fuel_daily（一车一日，供燃油消耗报表）
6. 日油耗 upsert 后 best-effort 同步 808 镜像表 cesg_obd_fuel_daily
7. 智慧看板 board-stats 接口读取能耗快照汇总展示

字段名未完全确定，解析层沿用 obd_speed_monitor 的多别名兼容模式（_pick），
部署后可用 /api/dashboard/redis-peek 抓样例回填 _XXX_KEYS 别名表。
"""
from __future__ import annotations

import asyncio
import json
import logging
from datetime import datetime, timedelta
from typing import Any

from sqlalchemy import and_, delete, or_, select
from app.db_upsert import upsert_stmt
from sqlalchemy.ext.asyncio import AsyncSession

from app.config import settings
from app.database import AsyncSessionLocal
from app.jt808_alarm_sync import _vehicle_by_terminal
from app.jt808_obd_fuel_sync import notify_obd_fuel_daily_by_keys
from app.jt808_vehicle import _terminal_variants
from app.models import ObdEnergySnapshot, ObdFuelDaily, VehicleFaultLive
from app.timeutil import china_now_naive

logger = logging.getLogger(__name__)


# ---------------------------------------------------------------------------
# 字段别名表（部署后用 /api/dashboard/redis-peek 抓样例回填）
# ---------------------------------------------------------------------------

_DEVICE_KEYS = (
    "device_no", "deviceId", "deviceNo", "terminal_id", "terminalId",
    "terminelNo", "terminal", "tid", "设备号", "终端号",
)
_PLATE_KEYS = (
    "plate_no", "plateNo", "plate", "cph", "CPH", "车牌", "车牌号",
)
_FAULT_CODE_KEYS = (
    "fault_code", "faultCode", "code", "gzm", "GZM", "faultCode4",
    "alarmCode", "alarm_code", "故障码",
)
_FAULT_LEVEL_KEYS = (
    "level", "fault_level", "faultLevel", "grade", "等级", "级别",
)
_FUEL_KEYS = (
    "oil", "fuel", "fuel_consumption", "fuelConsumption", "油耗", "耗油",
    "ryl", "RYL", "oil_consumption",
    # 注意：QUEUE_OBD_YC 里没有「今日耗油量(L)」字段！
    # jql=进气量(mg/st)、fyjyl=反应剂余量(%)、fdjrlll=燃料流量(L/h)、bclc=本次里程(km)
    # 不可当作油耗累加，日油耗仍走 808 接口 1253/1169。
)
_POWER_KEYS = (
    "power", "electric", "elec", "kwh", "KWH", "电量", "耗电",
    "dl", "DL", "electricity", "energy",
    # 电车 QUEUE_OBD_DC：soc/zdl 等，待有数据后补充
    "soc", "zdl",
)
_OBD_FLOW_KEYS = ("fdjrlll", "FDJRLLL")  # 发动机燃料流量 L/h，用于积分估算日油耗
# 仅取「本次里程」；禁止回落 zlc/总里程——多车求和会把表显里程加爆，且不能当今日行驶
_MILEAGE_KEYS = ("bclc",)
_TS_KEYS = (
    "ts", "timestamp", "time", "gpstime", "gpsTime", "report_time",
    "reportTime", "时间戳", "时间",
)


# 固件四档 CAN 未锁定时塞进 41 01 的占位码，不是车上真实故障。
_PLACEHOLDER_FAULT = "6E000301"


def _without_placeholder_fault(code: str) -> str:
    kept = []
    for token in str(code or "").split(","):
        text = token.strip()
        if not text:
            continue
        hexed = "".join(ch for ch in text.upper() if ch in "0123456789ABCDEF")
        if hexed == _PLACEHOLDER_FAULT:
            continue
        kept.append(text)
    return ",".join(kept)


def _fault_code_value(data: dict) -> Any:
    """41 01 的故障码在 listGZM 里，不是 fault_code。"""
    picked = _pick(data, _FAULT_CODE_KEYS)
    if isinstance(picked, (list, tuple)):
        text = ",".join(str(item).strip() for item in picked if str(item).strip())
        return text or None
    if picked is not None:
        return picked
    raw = data.get("listGZM")
    if raw is None:
        raw = data.get("listGzm")
    if isinstance(raw, (list, tuple)):
        text = ",".join(str(item).strip() for item in raw if str(item).strip())
        return text or None
    if raw not in (None, ""):
        return raw
    return None


def _pick(data: dict, keys: tuple[str, ...]) -> Any:
    for k in keys:
        if k in data and data[k] is not None and data[k] != "":
            return data[k]
    return None


def _parse_ts(raw: Any) -> datetime | None:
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


def _to_float(raw: Any) -> float | None:
    if raw is None:
        return None
    try:
        v = float(raw)
    except (TypeError, ValueError):
        return None
    if v != v or v in (float("inf"), float("-inf")):  # NaN / inf
        return None
    return v


def _normalize_fault_level(raw: Any) -> str | None:
    """把各种等级表达归一化到 高/中/低；无法识别时原样返回字符串。"""
    if raw is None:
        return None
    s = str(raw).strip()
    if not s:
        return None
    low = s.lower()
    if low in ("高", "high", "1", "一级", "严重", "critical"):
        return "高"
    if low in ("中", "mid", "middle", "2", "二级", "一般", "normal"):
        return "中"
    if low in ("低", "low", "3", "三级", "轻微", "minor"):
        return "低"
    return s[:16]


# ---------------------------------------------------------------------------
# Redis 客户端（复用 obd_redis_* 连接参数）
# ---------------------------------------------------------------------------

_redis_client = None


def _new_redis():
    from redis import asyncio as aioredis
    from redis.backoff import NoBackoff
    from redis.retry import Retry

    return aioredis.Redis(
        host=settings.obd_redis_host,
        port=settings.obd_redis_port,
        password=settings.obd_redis_password or None,
        db=settings.obd_redis_db,
        socket_timeout=15,
        socket_connect_timeout=8,
        decode_responses=True,
        retry=Retry(NoBackoff(), 1),
        health_check_interval=30,
    )


async def _get_redis():
    """复用连接，避免每 3 秒握手一次把 Redis 打到超时。"""
    global _redis_client
    if _redis_client is None:
        _redis_client = _new_redis()
    try:
        await _redis_client.ping()
        return _redis_client
    except Exception:
        try:
            await _redis_client.aclose()
        except Exception:
            pass
        _redis_client = _new_redis()
        await _redis_client.ping()
        return _redis_client


# ---------------------------------------------------------------------------
# 落库
# ---------------------------------------------------------------------------

async def _resolve_vehicle(db: AsyncSession, device_no: str):
    """设备号 → (vehicle_id, plate_no, company_id)；找不到返回 (None, None, None)。"""
    if not device_no:
        return None, None, None
    try:
        vehicle = await _vehicle_by_terminal(db, device_no)
    except Exception as exc:  # noqa: BLE001
        logger.debug("vehicle_by_terminal failed for %s: %s", device_no, exc)
        return None, None, None
    if vehicle is None:
        return None, None, None
    return vehicle.id, vehicle.plate_no, getattr(vehicle, "company_id", None)


async def _handle_fault(db: AsyncSession, data: dict, raw_text: str) -> None:
    device_no = _pick(data, _DEVICE_KEYS)
    plate_raw = _pick(data, _PLATE_KEYS)
    report_time = _parse_ts(_pick(data, _TS_KEYS)) or china_now_naive()
    fault_code = _fault_code_value(data)
    fault_level = _normalize_fault_level(_pick(data, _FAULT_LEVEL_KEYS))
    code = str(fault_code).strip() if fault_code is not None else ""
    # 空心跳和 CAN 未锁定占位码都不进故障记录。
    code = _without_placeholder_fault(code)
    if not code:
        return

    vehicle_id, plate_from_vehicle, company_id = await _resolve_vehicle(db, str(device_no or ""))
    plate_no = str(plate_raw or plate_from_vehicle or "").strip() or None
    device_text = str(device_no).strip() if device_no is not None else ""

    keys = []
    if vehicle_id:
        keys.append(VehicleFaultLive.vehicle_id == int(vehicle_id))
    if device_text:
        keys.append(VehicleFaultLive.device_no == device_text)
    if plate_no:
        keys.append(VehicleFaultLive.plate_no == plate_no)
    existing = None
    if keys and code:
        existing = (
            await db.execute(
                select(VehicleFaultLive)
                .where(or_(*keys), VehicleFaultLive.fault_code == code)
                .order_by(VehicleFaultLive.id.desc())
                .limit(1)
            )
        ).scalar_one_or_none()
        if existing is not None:
            if existing.report_time is None or report_time >= existing.report_time:
                existing.report_time = report_time
            if device_text and not existing.device_no:
                existing.device_no = device_text
            if plate_no and not existing.plate_no:
                existing.plate_no = plate_no
            if vehicle_id and not existing.vehicle_id:
                existing.vehicle_id = vehicle_id
            if company_id and not existing.company_id:
                existing.company_id = company_id
            await db.flush()
            return

    row = VehicleFaultLive(
        device_no=device_text or None,
        plate_no=plate_no,
        vehicle_id=vehicle_id,
        company_id=company_id,
        fault_code=code or None,
        fault_level=fault_level,
        report_time=report_time,
        handled=False,
        raw=raw_text[:2000],
    )
    db.add(row)
    await db.flush()


def _flow_from_raw(raw: str | None) -> float | None:
    if not raw:
        return None
    try:
        return _to_float(json.loads(raw).get("fdjrlll"))
    except (json.JSONDecodeError, TypeError, AttributeError):
        return None


def _last_bclc(existing: ObdEnergySnapshot | None) -> float | None:
    if existing is None or not existing.raw:
        return None
    try:
        return _to_float(json.loads(existing.raw).get("bclc"))
    except (json.JSONDecodeError, TypeError, AttributeError):
        return None


_MAX_OBD_STEP_KM = 20.0
_MAX_OBD_DAY_KM = 250.0


def _accumulate_day_km(
    existing: ObdEnergySnapshot | None,
    new_bclc: float | None,
) -> float | None:
    """把 OBD「本次点火里程」累成当日行驶公里。

    bclc 是本次点火累计，跨日不会自己清零。新的一天必须从 0 起，只加今天的增量；
    单次采样跳变（>20km）视为毛刺，单车当日封顶 250km，避免一辆加出一千多公里。
    """
    if new_bclc is None:
        return float(existing.mileage) if existing and existing.mileage is not None else None
    if existing is None:
        return 0.0
    acc = float(existing.mileage or 0)
    last = _last_bclc(existing)
    if last is None:
        return round(min(_MAX_OBD_DAY_KM, acc), 3)
    if new_bclc + 0.01 >= last:
        delta = new_bclc - last
    else:
        delta = new_bclc
    if delta < 0:
        delta = 0.0
    if delta > _MAX_OBD_STEP_KM:
        delta = 0.0
    return round(min(_MAX_OBD_DAY_KM, acc + delta), 3)


async def repair_obd_cross_day_mileage(db: AsyncSession) -> int:
    """扣掉已写入今日快照的昨天点火里程（只修 leftover 被整段带进来的车）。"""
    today = china_now_naive().strftime("%Y%m%d")
    yest = (china_now_naive() - timedelta(days=1)).strftime("%Y%m%d")
    rows = (
        await db.execute(select(ObdEnergySnapshot).where(ObdEnergySnapshot.day == today))
    ).scalars().all()
    n = 0
    for row in rows:
        if not row.device_no:
            continue
        yest_row = await db.scalar(
            select(ObdEnergySnapshot).where(
                ObdEnergySnapshot.device_no == row.device_no,
                ObdEnergySnapshot.day == yest,
                ObdEnergySnapshot.energy_type == row.energy_type,
            )
        )
        leftover = _last_bclc(yest_row)
        acc = float(row.mileage or 0)
        if leftover is None or leftover < 30:
            continue
        # 只修「今日累计几乎就是昨天点火里程」的整段误带入；禁止每次重启都再扣一遍 leftover
        band = max(15.0, leftover * 0.08)
        if abs(acc - leftover) > band:
            continue
        new_acc = round(max(0.0, acc - leftover), 3)
        if abs(new_acc - acc) < 0.05:
            continue
        logger.info(
            "跨日里程去重 device=%s %s→%s（扣除昨天点火里程 %s）",
            row.device_no,
            acc,
            new_acc,
            leftover,
        )
        row.mileage = new_acc
        n += 1
    if n:
        await db.flush()
    return n


def _accumulate_oil_fuel(
    existing: ObdEnergySnapshot | None,
    new_flow: float | None,
    report_time: datetime,
) -> float | None:
    """用 fdjrlll(L/h) 对相邻两条 OBD 采样做梯形积分，估算当日累计油耗(L)。"""
    if new_flow is None:
        return float(existing.fuel) if existing and existing.fuel is not None else None
    acc = float(existing.fuel or 0) if existing else 0.0
    if existing and existing.report_time and report_time > existing.report_time:
        old_flow = _flow_from_raw(existing.raw)
        dt_h = (report_time - existing.report_time).total_seconds() / 3600
        dt_h = min(max(dt_h, 0.0), 2.0)  # 间隔过大视为离线，避免一次跳变
        if dt_h > 0:
            avg = ((old_flow if old_flow is not None else new_flow) + new_flow) / 2
            acc += avg * dt_h
    return round(acc, 3)


async def _handle_obd(db: AsyncSession, data: dict, raw_text: str, energy_type: str) -> tuple[str, str] | None:
    device_no = _pick(data, _DEVICE_KEYS)
    report_time = _parse_ts(_pick(data, _TS_KEYS)) or china_now_naive()
    day = report_time.strftime("%Y%m%d")

    existing = None
    if device_no is not None:
        existing = (
            await db.execute(
                select(ObdEnergySnapshot).where(
                    ObdEnergySnapshot.device_no == str(device_no),
                    ObdEnergySnapshot.day == day,
                    ObdEnergySnapshot.energy_type == energy_type,
                )
            )
        ).scalar_one_or_none()

    if energy_type == "oil":
        explicit = _to_float(_pick(data, _FUEL_KEYS))
        flow = _to_float(_pick(data, _OBD_FLOW_KEYS))
        fuel = explicit if explicit is not None else _accumulate_oil_fuel(existing, flow, report_time)
    else:
        fuel = _to_float(_pick(data, _POWER_KEYS))
    mileage = _accumulate_day_km(existing, _to_float(_pick(data, _MILEAGE_KEYS)))

    # 同设备同日同类型 upsert（SQLite ON CONFLICT / MySQL ON DUPLICATE KEY）
    values = {
        "device_no": str(device_no) if device_no is not None else None,
        "energy_type": energy_type,
        "fuel": fuel,
        "mileage": mileage,
        "report_time": report_time,
        "day": day,
        "raw": raw_text[:2000],
        "created_at": china_now_naive(),
    }
    stmt = upsert_stmt(
        ObdEnergySnapshot,
        values,
        ["device_no", "day", "energy_type"],
        ["fuel", "mileage", "report_time", "raw", "created_at"],
    )
    await db.execute(stmt)
    await db.flush()

    zlc = _to_float(_pick(data, ("zlc", "A01", "total_mileage", "totalMileage", "odometer")))
    if device_no is not None and zlc is not None:
        try:
            from app.obd_mileage_daily import upsert_obd_mileage_tick

            await upsert_obd_mileage_tick(
                db,
                device_no=str(device_no),
                zlc=zlc,
                report_time=report_time,
                lat=_to_float(_pick(data, ("lat", "latitude"))),
                lng=_to_float(_pick(data, ("lng", "longitude"))),
                plate_no=str(_pick(data, _PLATE_KEYS) or "") or None,
            )
        except Exception as exc:  # noqa: BLE001
            logger.debug("OBD 日里程写入跳过: %s", exc)

    # 燃油报表事实表：仅油车且算出耗油量时写入（一车一日）
    if energy_type == "oil" and device_no is not None and fuel is not None:
        vehicle_id, plate_from_vehicle, company_id = await _resolve_vehicle(db, str(device_no))
        plate_raw = _pick(data, _PLATE_KEYS)
        plate_no = str(plate_raw or plate_from_vehicle or "").strip() or None
        now = china_now_naive()
        fuel_values = {
            "device_no": str(device_no),
            "plate_no": plate_no,
            "vehicle_id": vehicle_id,
            "company_id": company_id,
            "day": day,
            "fuel_l": float(fuel),
            "drive_km": None,  # 行驶里程由报表叠 808 日里程，避免用 bclc 当分母
            "start_mileage": None,
            "end_mileage": None,
            "fuel_per_100km": None,
            "source": "obd_fdjrlll",
            "report_time": report_time,
            "updated_at": now,
            "created_at": now,
        }
        fuel_stmt = upsert_stmt(
            ObdFuelDaily,
            fuel_values,
            ["device_no", "day"],
            ["plate_no", "vehicle_id", "company_id", "fuel_l", "source", "report_time", "updated_at"],
        )
        await db.execute(fuel_stmt)
        await db.flush()
        return str(device_no), day
    return None


async def _purge_old_faults(db: AsyncSession) -> int:
    cutoff = china_now_naive() - timedelta(hours=int(settings.redis_queue_fault_ttl_hours))
    result = await db.execute(
        delete(VehicleFaultLive).where(
            or_(
                and_(VehicleFaultLive.report_time.is_not(None), VehicleFaultLive.report_time < cutoff),
                and_(VehicleFaultLive.report_time.is_(None), VehicleFaultLive.created_at < cutoff),
            )
        )
    )
    deleted = result.rowcount or 0
    if deleted:
        await db.commit()
    return deleted


# ---------------------------------------------------------------------------
# 单轮消费
# ---------------------------------------------------------------------------

async def consume_once() -> dict[str, Any]:
    """LPOP 三个队列各最多 redis_queue_batch_size 条，落库后返回统计。"""
    stats = {"gzm": 0, "obd_yc": 0, "obd_dc": 0, "errors": 0, "purged": 0, "error": None}
    try:
        redis = await _get_redis()
    except Exception as exc:  # noqa: BLE001
        stats["error"] = f"redis connect failed: {exc}"
        logger.warning("Redis 队列消费器连接失败: %s", exc)
        return stats

    queues = (
        (settings.redis_queue_gzm, "gzm", None),
        (settings.redis_queue_obd_yc, "obd_yc", "oil"),
        (settings.redis_queue_obd_dc, "obd_dc", "ev"),
    )
    batch = max(1, int(settings.redis_queue_batch_size))

    pending: list[tuple[str, str | None, dict, str]] = []
    for qname, stat_key, etype in queues:
        for _ in range(batch):
            try:
                raw = await redis.lpop(qname)
            except Exception as exc:  # noqa: BLE001
                stats["errors"] += 1
                logger.warning("LPOP %s 失败: %s", qname, exc)
                break
            if raw is None:
                break
            text = raw if isinstance(raw, str) else raw.decode("utf-8", "ignore")
            try:
                data = json.loads(text)
            except (TypeError, ValueError):
                stats["errors"] += 1
                continue
            if not isinstance(data, dict):
                stats["errors"] += 1
                continue
            pending.append((stat_key, etype, data, text))

    fuel_notifies: list[tuple[str, str]] = []
    async with AsyncSessionLocal() as db:
        for stat_key, etype, data, text in pending:
            try:
                if etype is None:
                    await _handle_fault(db, data, text)
                else:
                    fuel_key = await _handle_obd(db, data, text, etype)
                    if fuel_key:
                        fuel_notifies.append(fuel_key)
                stats[stat_key] += 1
            except Exception as exc:  # noqa: BLE001
                stats["errors"] += 1
                logger.warning("处理 %s 队列消息失败: %s", stat_key, exc)
        try:
            await db.commit()
        except Exception as exc:  # noqa: BLE001
            stats["error"] = f"commit failed: {exc}"
            logger.warning("Redis 队列消费器提交失败: %s", exc)
            await db.rollback()
        else:
            stats["purged"] = await _purge_old_faults(db)

    for device_no, day in fuel_notifies:
        try:
            async with AsyncSessionLocal() as db:
                await notify_obd_fuel_daily_by_keys(db, device_no=device_no, day=day)
                await db.commit()
        except Exception as exc:  # noqa: BLE001
            logger.debug("日油耗同步 808 跳过: %s", exc)

    return stats


# ---------------------------------------------------------------------------
# 调度器（模式与 ObdSpeedScheduler 一致）
# ---------------------------------------------------------------------------

class RedisQueueScheduler:
    def __init__(self) -> None:
        self._task: asyncio.Task | None = None
        self._running = False
        self._last_result: dict[str, Any] | None = None
        self._last_error: str | None = None
        self._last_run_at: datetime | None = None

    @property
    def running(self) -> bool:
        return self._running and self._task is not None and not self._task.done()

    def status(self) -> dict[str, Any]:
        return {
            "enabled": bool(settings.redis_queue_enabled),
            "running": self.running,
            "interval_seconds": int(settings.redis_queue_interval_seconds),
            "batch_size": int(settings.redis_queue_batch_size),
            "fault_ttl_hours": int(settings.redis_queue_fault_ttl_hours),
            "redis": f"{settings.obd_redis_host}:{settings.obd_redis_port}/{settings.obd_redis_db}",
            "queues": {
                "gzm": settings.redis_queue_gzm,
                "obd_yc": settings.redis_queue_obd_yc,
                "obd_dc": settings.redis_queue_obd_dc,
            },
            "last_run_at": self._last_run_at.isoformat(sep=" ", timespec="seconds") if self._last_run_at else None,
            "last_result": self._last_result,
            "last_error": self._last_error,
        }

    def start(self, *, force: bool = False) -> None:
        if not force and not bool(settings.redis_queue_enabled):
            logger.info("Redis 队列消费器未启用（redis_queue_enabled=False）")
            return
        if self.running:
            return
        self._running = True
        self._task = asyncio.create_task(self._loop(), name="redis-queue-consumer")

    async def stop(self) -> None:
        self._running = False
        if self._task and not self._task.done():
            self._task.cancel()
            try:
                await self._task
            except asyncio.CancelledError:
                pass

    async def run_once(self) -> dict[str, Any]:
        result = await consume_once()
        self._last_run_at = china_now_naive()
        self._last_result = result
        self._last_error = result.get("error")
        if any((result.get("gzm", 0), result.get("obd_yc", 0), result.get("obd_dc", 0))):
            logger.info(
                "Redis 队列消费：故障 %s / 油车OBD %s / 电车OBD %s，清理过期 %s",
                result.get("gzm", 0),
                result.get("obd_yc", 0),
                result.get("obd_dc", 0),
                result.get("purged", 0),
            )
        return result

    async def _loop(self) -> None:
        logger.info("Redis 队列消费调度已启动")
        try:
            async with AsyncSessionLocal() as db:
                n = await repair_obd_cross_day_mileage(db)
                await db.commit()
            if n:
                logger.info("启动已扣除 %s 条跨日未清零的今日里程", n)
        except Exception as exc:  # noqa: BLE001
            logger.warning("启动回修跨日里程失败: %s", exc)
        while self._running:
            try:
                await self.run_once()
            except Exception as exc:  # noqa: BLE001
                self._last_error = str(exc)
                logger.warning("Redis 队列消费执行失败: %s", exc)
            await asyncio.sleep(max(3, int(settings.redis_queue_interval_seconds)))


redis_queue_scheduler = RedisQueueScheduler()


# ---------------------------------------------------------------------------
# 只读 peek（供 /api/dashboard/redis-peek 调试接口与字段校准）
# ---------------------------------------------------------------------------

_PEEK_ALLOWED = {
    settings.redis_queue_gzm,
    settings.redis_queue_obd_yc,
    settings.redis_queue_obd_dc,
}


async def peek_queue(key: str, count: int = 3) -> dict[str, Any]:
    """LRANGE 0 count-1，**不移除数据**，用于部署后看真实字段。"""
    info: dict[str, Any] = {"key": key, "count": count, "samples": [], "error": None}
    if key not in _PEEK_ALLOWED:
        info["error"] = "key not allowed"
        return info
    count = max(1, min(int(count or 3), 20))
    redis = _new_redis()
    try:
        await redis.ping()
        try:
            llen = await redis.llen(key)
        except Exception as exc:  # noqa: BLE001
            info["error"] = f"llen failed: {exc}"
            return info
        info["llen"] = llen
        try:
            items = await redis.lrange(key, 0, count - 1)
        except Exception as exc:  # noqa: BLE001
            info["error"] = f"lrange failed: {exc}"
            return info
        for item in items:
            text = item if isinstance(item, str) else item.decode("utf-8", "ignore")
            entry: dict[str, Any] = {"raw": text[:1000]}
            try:
                entry["parsed"] = json.loads(text)
            except (TypeError, ValueError):
                entry["parsed"] = None
            info["samples"].append(entry)
    except Exception as exc:  # noqa: BLE001
        info["error"] = f"redis connect failed: {exc}"
    finally:
        try:
            await redis.aclose()
        except Exception:  # noqa: BLE001
            pass
    return info
