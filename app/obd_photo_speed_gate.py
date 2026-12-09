"""OBD 超速：前方连拍后再读一次 OBD，仍然超速才保留报警。

图片上终端自带的速度不采用。确认超速后，照片改写成这次复测的 OBD 速度。
没有抓拍图、读不到车速、或已经不超速，删除这条记录，不记超速。
车速仍然超限后，再看车外画面前方是不是路面；不是路面则记为误报，不推 1303。
"""
from __future__ import annotations

import asyncio
import json
import logging
import shutil
from datetime import timedelta
from pathlib import Path
from typing import Any

from sqlalchemy import delete, or_, select

from app.database import AsyncSessionLocal
from app.jt808_car_alarm_1303 import push_stored_car_alarm_1303
from app.jt808_violation_sync import notify_violation_created
from app.models import OverspeedEvidence, VehicleViolation
from app.timeutil import china_now_naive

logger = logging.getLogger(__name__)

PHOTO_SPEED_GATE_PENDING = "pending"
PHOTO_SPEED_GATE_AWAIT_ROAD = "await_road"
_EVIDENCE_ROOT = Path(__file__).resolve().parent.parent / "data" / "overspeed_evidence"


class _FreshSpeedUnset:
    pass


_FRESH_UNSET = _FreshSpeedUnset()
_locks: dict[int, asyncio.Lock] = {}


def _lock_for(violation_id: int) -> asyncio.Lock:
    lock = _locks.get(violation_id)
    if lock is None:
        lock = asyncio.Lock()
        _locks[violation_id] = lock
        if len(_locks) > 500:
            stale = [k for k, item in _locks.items() if k != violation_id and not item.locked()]
            for key in stale[:200]:
                _locks.pop(key, None)
    return lock


def _preview(raw: str | None) -> dict[str, Any]:
    if not raw:
        return {}
    try:
        data = json.loads(raw)
    except json.JSONDecodeError:
        return {}
    return data if isinstance(data, dict) else {}


def _as_float(value: Any) -> float | None:
    if value is None or value == "":
        return None
    try:
        number = float(value)
    except (TypeError, ValueError):
        return None
    if number != number:
        return None
    return number


def _first_saved_jpeg(violation_id: int) -> bytes | None:
    folder = _EVIDENCE_ROOT / str(int(violation_id))
    if not folder.is_dir():
        return None
    for path in sorted(folder.glob("ch*.jpg")):
        try:
            raw = path.read_bytes()
        except OSError:
            continue
        if len(raw) >= 32 and raw[:2] == b"\xff\xd8":
            return raw
    return None


def _dump(preview: dict[str, Any]) -> str:
    return json.dumps(preview, ensure_ascii=False)


async def settle_obd_photo_speed(
    violation_id: int,
    image: bytes | None,
    *,
    reason: str = "",
    fresh_speed: Any = _FRESH_UNSET,
) -> str:
    """核验一条 OBD 超速。传入 fresh_speed 时用拍完后的车速，不再用触发时的车速。"""
    async with _lock_for(int(violation_id)):
        return await _settle_locked(int(violation_id), image, reason=reason, fresh_speed=fresh_speed)


async def _settle_locked(
    violation_id: int,
    image: bytes | None,
    *,
    reason: str,
    fresh_speed: Any = _FRESH_UNSET,
) -> str:
    from app.obd_speed_monitor import _speed_still_over_limit, speed_exceeds_posted_limit

    async with AsyncSessionLocal() as db:
        row = await db.get(VehicleViolation, violation_id)
        if row is None or (row.source or "").strip() != "obd_speed":
            return "ignored"
        preview = _preview(row.raw_preview)
        gate = str(preview.get("photo_speed_gate") or "").strip()
        if gate != PHOTO_SPEED_GATE_PENDING:
            return gate or "ignored"

        limit = _as_float(preview.get("limit_kmh"))
        if limit is None or limit <= 0:
            limit = _as_float(preview.get("speed_limit_kmh"))
        note = (reason or "").strip()
        if image is None or len(image) < 32:
            image = _first_saved_jpeg(violation_id)
        used_fresh = fresh_speed is not _FRESH_UNSET
        if used_fresh:
            obd_speed = _as_float(fresh_speed)
        else:
            obd_speed = _as_float(preview.get("obd_speed_kmh_device"))
            if obd_speed is None:
                obd_speed = _as_float(preview.get("obd_speed_kmh"))
        if image is None or len(image) < 32:
            note = note or "没有抓拍图片"
        elif used_fresh and obd_speed is None:
            note = note or "拍完后读不到OBD车速"
        has_image = image is not None and len(image) >= 32
        if used_fresh:
            over = bool(has_image and limit is not None and limit > 0 and _speed_still_over_limit(obd_speed, limit))
        else:
            over = bool(
                has_image
                and obd_speed is not None
                and obd_speed >= 0
                and limit is not None
                and limit > 0
                and speed_exceeds_posted_limit(obd_speed, limit)
            )
        if not over:
            if used_fresh and obd_speed is not None and not note:
                note = "拍完后已不超速"
            logger.info(
                "OBD 超速未用 OBD 速度确认，丢弃报警 plate=%s id=%s obd=%s limit=%s note=%s",
                row.plate_no,
                violation_id,
                obd_speed,
                limit,
                note or "-",
            )
            await _drop_violation(db, row, violation_id)
            return "dropped"

        if used_fresh:
            if preview.get("trigger_speed_kmh") is None:
                trigger = _as_float(preview.get("obd_speed_kmh_device"))
                if trigger is None:
                    trigger = _as_float(preview.get("obd_speed_kmh"))
                if trigger is not None:
                    preview["trigger_speed_kmh"] = trigger
            if not preview.get("overspeed_started_at") and row.violation_time is not None:
                preview["overspeed_started_at"] = row.violation_time.strftime("%Y-%m-%d %H:%M:%S")
            preview["obd_speed_kmh"] = obd_speed
            preview["obd_speed_kmh_device"] = obd_speed
            preview["start_speed_kmh"] = obd_speed
            preview["end_speed_kmh"] = obd_speed
            preview["peak_speed_kmh"] = obd_speed
            preview["speed_rechecked_after_photo"] = True
            row.violation_time = china_now_naive()
            pending = preview.get("pending_1303")
            if isinstance(pending, dict):
                pending["gpstime"] = row.violation_time.strftime("%Y%m%d%H%M%S")
                pending["end_gpstime"] = pending["gpstime"]
                pending["speed"] = round(float(obd_speed), 2)
                pending["end_speed"] = round(float(obd_speed), 2)
                preview["pending_1303"] = pending
        preview["photo_speed_kmh"] = obd_speed
        preview["photo_speed_gate"] = PHOTO_SPEED_GATE_AWAIT_ROAD
        preview["photo_speed_source"] = "obd"
        preview.pop("photo_speed_note", None)
        row.raw_preview = _dump(preview)
        await db.commit()
        logger.info(
            "OBD 超速车速已超过限速，等待路面识别 plate=%s id=%s obd=%s limit=%s",
            row.plate_no,
            violation_id,
            obd_speed,
            limit,
        )
        return PHOTO_SPEED_GATE_AWAIT_ROAD


async def finalize_overspeed_road(violation_id: int) -> str:
    """车速已超限后看车外前方是不是路面。不是路面记误报；看不清则仍按超速确认。"""
    from app.obd_photo_road import front_view_is_road, load_evidence_jpegs

    async with _lock_for(int(violation_id)):
        async with AsyncSessionLocal() as db:
            row = await db.get(VehicleViolation, int(violation_id))
            if row is None or (row.source or "").strip() != "obd_speed":
                return "ignored"
            preview = _preview(row.raw_preview)
            if str(preview.get("photo_speed_gate") or "") != PHOTO_SPEED_GATE_AWAIT_ROAD:
                return "ignored"
            images = load_evidence_jpegs(_EVIDENCE_ROOT, int(violation_id))
            road = await front_view_is_road(images) if images else None
            preview["photo_road"] = road
            if road is False:
                preview["photo_speed_gate"] = "not_road"
                preview.pop("pending_1303", None)
                row.raw_preview = _dump(preview)
                row.status = "误报"
                row.pre_audit_kind = "false_alarm"
                row.handler_name = "系统自动判定"
                row.handler_remark = "抓拍画面前方不是路面，超速不成立"
                row.handled_at = china_now_naive()
                await db.commit()
                logger.info("OBD 超速前方不是路面，记为误报 plate=%s id=%s", row.plate_no, violation_id)
                return "not_road"

            speed = _as_float(preview.get("photo_speed_kmh"))
            preview["photo_speed_gate"] = "confirmed"
            if road is None:
                preview["photo_road_note"] = "路面无法判断，按车速确认"
            pushed = await _push_deferred_1303(preview, speed=speed)
            row.raw_preview = _dump(preview)
            try:
                await notify_violation_created(db, row)
            except Exception as exc:  # noqa: BLE001
                logger.warning("路面核验后报警通知失败 id=%s: %s", violation_id, exc)
            await db.commit()
            logger.info(
                "OBD 超速路面核验通过 plate=%s id=%s road=%s 1303=%s",
                row.plate_no,
                violation_id,
                road,
                pushed,
            )
            return "confirmed"


async def _drop_violation(db, row: VehicleViolation, violation_id: int) -> None:
    await db.execute(delete(OverspeedEvidence).where(OverspeedEvidence.violation_id == violation_id))
    await db.delete(row)
    await db.commit()
    shutil.rmtree(_EVIDENCE_ROOT / str(violation_id), ignore_errors=True)


async def _push_deferred_1303(preview: dict[str, Any], *, speed: float | None) -> bool:
    payload = preview.get("pending_1303")
    if not isinstance(payload, dict):
        return False
    body = dict(payload)
    if speed is not None:
        body["speed"] = round(float(speed), 2)
    try:
        ok = await push_stored_car_alarm_1303(body)
    except Exception as exc:  # noqa: BLE001
        logger.warning("图片核验后 1303 推送失败: %s", exc)
        return False
    if ok:
        preview.pop("pending_1303", None)
        preview["photo_speed_1303"] = "pushed"
    return ok


async def retry_deferred_1303(limit: int = 20) -> int:
    """核验已结束但 1303 还没推成功的，下一轮补推。"""
    async with AsyncSessionLocal() as db:
        rows = (
            await db.execute(
                select(VehicleViolation)
                .where(
                    VehicleViolation.source == "obd_speed",
                    VehicleViolation.raw_preview.like('%"pending_1303"%'),
                    ~VehicleViolation.raw_preview.like('%"photo_speed_gate": "pending"%'),
                )
                .limit(int(limit))
            )
        ).scalars().all()
        pushed = 0
        for row in rows:
            preview = _preview(row.raw_preview)
            speed = _as_float(preview.get("photo_speed_kmh")) if preview.get("photo_speed_gate") == "confirmed" else None
            if await _push_deferred_1303(preview, speed=speed):
                row.raw_preview = _dump(preview)
                pushed += 1
        if pushed:
            await db.commit()
            logger.info("补推图片核验后的 1303 %s 条", pushed)
        return pushed


async def release_stale_photo_speed_gates(max_age_sec: int = 240, limit: int = 20) -> int:
    """抓拍或识别卡住、一直没读出车速的，超时后丢掉，避免停在核验中。"""
    cutoff = china_now_naive() - timedelta(seconds=max(60, int(max_age_sec)))
    async with AsyncSessionLocal() as db:
        rows = (
            await db.execute(
                select(VehicleViolation.id, VehicleViolation.raw_preview)
                .where(
                    VehicleViolation.source == "obd_speed",
                    VehicleViolation.created_at < cutoff,
                    or_(
                        VehicleViolation.raw_preview.like('%"photo_speed_gate": "pending"%'),
                        VehicleViolation.raw_preview.like('%"photo_speed_gate": "await_road"%'),
                    ),
                )
                .limit(int(limit))
            )
        ).all()
    released = 0
    for vid, raw_preview in rows:
        preview = _preview(raw_preview)
        if str(preview.get("photo_speed_gate") or "") == PHOTO_SPEED_GATE_AWAIT_ROAD:
            outcome = await finalize_overspeed_road(int(vid))
            if outcome in ("not_road", "confirmed"):
                released += 1
            continue
        outcome = await settle_obd_photo_speed(
            int(vid),
            None,
            reason="抓拍超时，未能识别车速",
        )
        if outcome == "dropped":
            released += 1
    if released:
        logger.info("OBD 图片车速核验超时丢弃 %s 条", released)
    return released
