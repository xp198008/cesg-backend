"""系统生成的报警落库后抓拍，图片另存证据目录。

OBD 超速以照片为准：只拍前方摄像头，连续 4 张，拍完再读一次 OBD。
仍然超速才保留报警；已经不超速就删掉，不记超速。
禁入、禁出仍按车辆通道各拍一张，最多 4 路。
对应关系写入 overspeed_evidence。设备上报的报警不走这里。
"""
from __future__ import annotations

import asyncio
import json
import logging
import time
from datetime import timedelta
from pathlib import Path

import pymysql
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from app.config import settings
from app.database import AsyncSessionLocal
from app.jt808_openapi_client import Jt808OpenApiError, jt808_openapi_client
from app.models import OverspeedEvidence, VehicleViolation
from app.obd_photo_speed_gate import (
    PHOTO_SPEED_GATE_AWAIT_ROAD,
    finalize_overspeed_road,
    settle_obd_photo_speed,
)
from app.timeutil import china_now_naive

logger = logging.getLogger(__name__)

_SNAPSHOT_SOURCES = frozenset({"obd_speed", "fence_access"})
_MAX_CHANNELS = 4
_FRONT_SHOTS = 4
_FRONT_NAME_KEYS = ("前向", "前方", "前置", "前视", "车头", "正面")
_WAIT_PER_CHANNEL_SEC = 12
_RECENT_SEC = 180
# 4 路各等 12 秒再加排队；超过这个时间还 pending/sent，按抓拍中断处理
_STALE_PENDING_SEC = 180
_MAX_BYTES = 8 * 1024 * 1024
_sem = asyncio.Semaphore(2)

_EVIDENCE_ROOT = Path(__file__).resolve().parent.parent / "data" / "overspeed_evidence"


def schedule_overspeed_evidence(
    *,
    violation_id: int,
    terminal_id: str,
    plate_no: str,
    external_alarm_id: str | None,
    front_burst: bool = False,
) -> None:
    """后台抓拍，不挡住超速主循环。front_burst 只给 OBD 超速：前方连拍 4 张。"""
    try:
        loop = asyncio.get_running_loop()
    except RuntimeError:
        logger.warning("超速抓拍无事件循环，跳过 plate=%s", plate_no)
        return
    loop.create_task(
        _capture_guard(
            violation_id=int(violation_id),
            terminal_id=(terminal_id or "").strip(),
            plate_no=(plate_no or "").strip(),
            external_alarm_id=(external_alarm_id or "").strip() or None,
            front_burst=bool(front_burst),
        ),
        name=f"overspeed-photo-{int(violation_id)}",
    )


def _row_age_sec(ts) -> float | None:
    if ts is None:
        return None
    try:
        return (china_now_naive() - ts).total_seconds()
    except TypeError:
        return None


def _pending_is_fresh(item: OverspeedEvidence) -> bool:
    age = _row_age_sec(getattr(item, "created_at", None))
    if age is None:
        return True
    return age <= _STALE_PENDING_SEC


async def list_speed_evidence(db: AsyncSession, row: VehicleViolation) -> dict:
    items = (
        await db.execute(
            select(OverspeedEvidence)
            .where(OverspeedEvidence.violation_id == int(row.id))
            .order_by(OverspeedEvidence.channel.asc(), OverspeedEvidence.id.asc())
        )
    ).scalars().all()
    images = []
    capturing = False
    stale_pending = False
    message = ""
    camera_count = 0
    for item in items:
        if item.status in ("pending", "sent"):
            if _pending_is_fresh(item):
                capturing = True
            else:
                stale_pending = True
        if int(item.channel or 0) <= 0 or item.status == "no_camera":
            message = item.error or "该车未配置摄像头"
            continue
        camera_count += 1
        if item.status != "saved" or not item.file_rel:
            continue
        rel = str(item.file_rel).lstrip("/").replace("\\", "/")
        if ".." in rel.split("/"):
            continue
        version = 0
        photo = _EVIDENCE_ROOT / rel
        try:
            version = int(photo.stat().st_mtime)
        except OSError:
            version = 0
        images.append(
            {
                "channel": int(item.channel),
                "channel_name": item.channel_name or f"CH-{item.channel}",
                "url": f"/cmmedia/overspeed-evidence/{rel}?v={version}",
            }
        )
    if not items:
        created = getattr(row, "created_at", None)
        fresh = False
        age = _row_age_sec(created)
        if age is not None:
            fresh = age <= _RECENT_SEC
        source = (row.source or "").strip()
        if fresh and source in _SNAPSHOT_SOURCES:
            capturing = True
            message = "正在抓拍，请稍候"
        elif source in _SNAPSHOT_SOURCES:
            message = "暂无图片证据"
    elif capturing:
        message = "正在抓拍，请稍候"
    elif stale_pending and not images:
        message = "抓拍未完成，终端未回传图片"
    elif stale_pending:
        message = "部分通道抓拍未完成"
    elif not images and not message:
        message = "终端未回传图片"
    front_images = [img for img in images if int(img["channel"]) >= 1000]
    if front_images:
        images = front_images
    return {
        "ok": True,
        "capturing": capturing,
        "camera_count": camera_count,
        "message": message,
        "images": images[:_MAX_CHANNELS],
    }


async def resume_pending_overspeed_evidence(limit: int = 20) -> int:
    """进程重启后，把还停在 pending/sent 的抓拍重新丢进队列。"""
    async with AsyncSessionLocal() as db:
        ids = (
            await db.execute(
                select(OverspeedEvidence.violation_id)
                .where(OverspeedEvidence.status.in_(("pending", "sent")))
                .distinct()
                .limit(int(limit))
            )
        ).scalars().all()
        rows = []
        if ids:
            rows = (
                await db.execute(select(VehicleViolation).where(VehicleViolation.id.in_([int(i) for i in ids])))
            ).scalars().all()
        seen = {int(row.id) for row in rows}
        pending_rows = (
            await db.execute(
                select(VehicleViolation)
                .where(
                    VehicleViolation.source == "obd_speed",
                    VehicleViolation.raw_preview.like('%"photo_speed_gate": "pending"%'),
                )
                .limit(int(limit))
            )
        ).scalars().all()
        for row in pending_rows:
            if int(row.id) not in seen:
                rows.append(row)
                seen.add(int(row.id))
    n = 0
    for row in rows:
        schedule_overspeed_evidence(
            violation_id=int(row.id),
            terminal_id=row.terminal_id or "",
            plate_no=row.plate_no or "",
            external_alarm_id=row.external_alarm_id,
            front_burst=(row.source or "").strip() == "obd_speed",
        )
        n += 1
    if n:
        logger.info("恢复中断的超速抓拍 %s 条", n)
    return n


async def _capture_guard(**kwargs) -> None:
    async with _sem:
        try:
            await _capture(**kwargs)
        except Exception:
            logger.exception("超速抓拍失败 plate=%s", kwargs.get("plate_no"))


async def _capture(
    *,
    violation_id: int,
    terminal_id: str,
    plate_no: str,
    external_alarm_id: str | None,
    front_burst: bool = False,
) -> None:
    if not terminal_id:
        await _ensure_rows(violation_id, terminal_id, plate_no, external_alarm_id, [], error="缺少终端号")
        await _settle_first_photo(violation_id, None)
        return
    prepared = await asyncio.to_thread(
        _prepare_channels,
        terminal_id,
        16 if front_burst else _MAX_CHANNELS,
    )
    channels = prepared.get("channels") or []
    if front_burst:
        front = _pick_front_channel(channels)
        store_channels = _front_shot_specs(front) if front else []
    else:
        front = None
        store_channels = channels
    await _ensure_rows(
        violation_id,
        terminal_id,
        plate_no,
        external_alarm_id,
        store_channels,
        error="" if store_channels else (prepared.get("error") or "该车未配置摄像头"),
    )
    if not store_channels:
        logger.info("超速抓拍跳过 plate=%s：%s", plate_no, prepared.get("error") or "无摄像头")
        await _settle_first_photo(violation_id, None)
        return
    if not jt808_openapi_client.configured():
        await _mark_open(violation_id, "failed", "808接口未配置")
        await _settle_first_photo(violation_id, None)
        return

    await _touch_open(violation_id)
    try:
        if front_burst and front is not None:
            await _close_other_channels(violation_id, {int(ch["channel"]) for ch in store_channels})
            await _capture_front_burst(
                violation_id=violation_id,
                terminal_id=terminal_id,
                prepared=prepared,
                front=front,
                shots=store_channels,
                plate_no=plate_no,
            )
        else:
            await _capture_channels(
                violation_id=violation_id,
                prepared=prepared,
                channels=channels,
                plate_no=plate_no,
            )
    finally:
        await finalize_overspeed_road(violation_id)


def _is_front_name(name: str) -> bool:
    text = (name or "").strip()
    if not text:
        return False
    folded = text.lower()
    if folded.startswith("ch-") and folded[3:].isdigit():
        return False
    if folded.startswith("ch") and folded[2:].isdigit():
        return False
    if any(key in text for key in _FRONT_NAME_KEYS):
        return True
    return "前" in text and "后" not in text


def _pick_front_channel(channels: list[dict]) -> dict | None:
    if not channels:
        return None
    named = [ch for ch in channels if _is_front_name(str(ch.get("name") or ""))]
    pool = named or list(channels)
    return sorted(pool, key=lambda ch: int(ch["channel"]))[0]


def _front_shot_specs(front: dict) -> list[dict]:
    hardware = int(front["channel"])
    baseline = int(front["baseline"])
    return [
        {
            "channel": 1000 + index,
            "hardware": hardware,
            "name": f"前方{index}",
            "baseline": baseline,
        }
        for index in range(1, _FRONT_SHOTS + 1)
    ]


async def _capture_front_burst(
    *,
    violation_id: int,
    terminal_id: str,
    prepared: dict,
    front: dict,
    shots: list[dict],
    plate_no: str,
) -> None:
    """只拍前方摄像头，连续 4 张，拍完再读一次 OBD。不超速就丢掉这条报警。"""
    from app.obd_speed_monitor import _latest_speed_kmh

    car_id = str(prepared["car_id"])
    hardware = int(front["channel"])
    baseline = int(front["baseline"])
    saved = 0
    offline = False
    for spec in shots:
        slot = int(spec["channel"])
        if offline:
            await _mark_channel(violation_id, slot, "failed", error="终端不在线")
            continue
        try:
            data = await jt808_openapi_client.take_photo(device_id=car_id, channel=hardware)
        except Jt808OpenApiError as exc:
            await _mark_channel(violation_id, slot, "failed", error=str(exc)[:200])
            continue
        payload = data.get("data") if isinstance(data, dict) else None
        if not isinstance(payload, dict) or not payload.get("tid"):
            offline = True
            await _mark_channel(violation_id, slot, "failed", error="终端不在线")
            await _mark_open(violation_id, "failed", "终端不在线")
            logger.info("超速前方抓拍终端不在线 plate=%s", plate_no)
            continue
        await _mark_channel(violation_id, slot, "sent")
        photo_id = await _wait_channel(
            violation_id=violation_id,
            car_id=car_id,
            tid=str(prepared.get("tid") or ""),
            channel=hardware,
            baseline=baseline,
            save_as=slot,
            stamp=False,
        )
        if photo_id:
            baseline = int(photo_id)
            saved += 1
            logger.info("超速前方抓拍已保存 plate=%s shot=%s photo=%s", plate_no, slot, photo_id)
        else:
            await _mark_channel(violation_id, slot, "failed", error="未回传图片")
        await asyncio.sleep(0.4)

    image = await asyncio.to_thread(_read_saved_jpeg, violation_id, 1001) if saved else None
    if image is None and saved:
        image = await asyncio.to_thread(_first_saved_file, violation_id)
    fresh = None
    if image is not None:
        try:
            fresh = await _latest_speed_kmh(terminal_id)
        except Exception:
            logger.exception("前方抓拍后读取 OBD 失败 plate=%s", plate_no)
            fresh = None
    if saved < _FRONT_SHOTS:
        logger.info("超速前方抓拍未满 %s 张 plate=%s saved=%s", _FRONT_SHOTS, plate_no, saved)
    result = await settle_obd_photo_speed(
        violation_id,
        image,
        fresh_speed=fresh,
        reason="前方连拍后复测OBD" if image is not None else "前方连拍没有图片",
    )
    if result == PHOTO_SPEED_GATE_AWAIT_ROAD:
        await _restamp_saved_photos(violation_id)


async def _capture_channels(
    *,
    violation_id: int,
    prepared: dict,
    channels: list[dict],
    plate_no: str,
) -> None:
    car_id = str(prepared["car_id"])
    first_channel = int(channels[0]["channel"])
    existing_first = await asyncio.to_thread(_read_saved_jpeg, violation_id, first_channel)
    if existing_first and await _settle_first_photo(violation_id, existing_first) == "dropped":
        return
    for ch in channels:
        channel = int(ch["channel"])
        try:
            data = await jt808_openapi_client.take_photo(device_id=car_id, channel=channel)
        except Jt808OpenApiError as exc:
            await _mark_channel(violation_id, channel, "failed", error=str(exc)[:200])
            if channel == first_channel and await _settle_first_photo(violation_id, None) == "dropped":
                return
            continue
        payload = data.get("data") if isinstance(data, dict) else None
        if not isinstance(payload, dict) or not payload.get("tid"):
            await _mark_channel(violation_id, channel, "failed", error="终端不在线")
            await _mark_open(violation_id, "failed", "终端不在线")
            logger.info("超速抓拍终端不在线 plate=%s", plate_no)
            await _settle_first_photo(violation_id, None)
            return
        await _mark_channel(violation_id, channel, "sent")
        saved = await _wait_channel(
            violation_id=violation_id,
            car_id=car_id,
            tid=str(prepared.get("tid") or ""),
            channel=channel,
            baseline=int(ch["baseline"]),
        )
        if saved:
            logger.info("超速抓拍已保存 plate=%s channel=%s", plate_no, channel)
        else:
            await _mark_channel(violation_id, channel, "failed", error="未回传图片")
        if channel == first_channel:
            image = await asyncio.to_thread(_read_saved_jpeg, violation_id, channel) if saved else None
            if await _settle_first_photo(violation_id, image) == "dropped":
                return
        await asyncio.sleep(0.6)


def _connect():
    return pymysql.connect(
        host=settings.jt808_mysql_host,
        port=int(settings.jt808_mysql_port),
        user=settings.jt808_mysql_user,
        password=settings.jt808_mysql_password,
        database=settings.jt808_mysql_database,
        charset="utf8mb4",
        connect_timeout=8,
        read_timeout=20,
        autocommit=True,
    )


def _prepare_channels(terminal_id: str, limit: int = _MAX_CHANNELS) -> dict:
    conn = _connect()
    try:
        cur = conn.cursor()
        cur.execute(
            "SELECT id, tid FROM tgps_car WHERE tid=%s LIMIT 1",
            (terminal_id,),
        )
        row = cur.fetchone()
        if row is None:
            cur.execute("SELECT id, tid FROM tgps_car WHERE id=%s LIMIT 1", (terminal_id,))
            row = cur.fetchone()
        if row is None:
            return {"error": "未找到车辆", "channels": []}
        car_id = str(row[0])
        tid = str(row[1] or "")
        cur.execute(
            "SELECT tdh, IFNULL(name,'') FROM tgps_car_tdh WHERE car_id=%s "
            "ORDER BY CAST(tdh AS UNSIGNED) ASC LIMIT %s",
            (car_id, max(1, int(limit))),
        )
        channels = []
        for tdh, name in cur.fetchall():
            try:
                channel = int(str(tdh).strip())
            except (TypeError, ValueError):
                continue
            if channel <= 0:
                continue
            cur.execute(
                "SELECT COALESCE(MAX(id),0) FROM tgps_car_photo "
                "WHERE (car_id=%s OR car_id=%s) AND CAST(tdh AS UNSIGNED)=%s",
                (car_id, tid, channel),
            )
            baseline = int(cur.fetchone()[0] or 0)
            label = (name or "").strip() or f"CH-{channel}"
            channels.append({"channel": channel, "name": label[:64], "baseline": baseline})
        return {"car_id": car_id, "tid": tid, "channels": channels, "error": "" if channels else "该车未配置摄像头"}
    finally:
        conn.close()


def _pull_photo(car_id: str, tid: str, channel: int, baseline: int) -> tuple[int, str] | None:
    conn = _connect()
    try:
        cur = conn.cursor()
        cur.execute(
            "SELECT id, path FROM tgps_car_photo "
            "WHERE (car_id=%s OR car_id=%s) AND CAST(tdh AS UNSIGNED)=%s AND id>%s "
            "ORDER BY id ASC LIMIT 1",
            (car_id, tid, channel, baseline),
        )
        row = cur.fetchone()
        if not row or not row[1]:
            return None
        return int(row[0]), str(row[1])
    finally:
        conn.close()


def _save_jpeg(download_path: str, dest: Path) -> bool:
    raw = _read_photo_bytes(download_path)
    if not raw or len(raw) < 32 or len(raw) > _MAX_BYTES or raw[:2] != b"\xff\xd8":
        return False
    dest.parent.mkdir(parents=True, exist_ok=True)
    dest.write_bytes(raw)
    return True


def _load_stamp_font(size: int):
    from PIL import ImageFont

    candidates = (
        "/usr/share/fonts/truetype/dejavu/DejaVuSans.ttf",
        "/usr/share/fonts/truetype/liberation/LiberationSans-Regular.ttf",
        r"C:\Windows\Fonts\arial.ttf",
        "/usr/share/fonts/truetype/dejavu/DejaVuSans-Bold.ttf",
    )
    for path in candidates:
        if Path(path).is_file():
            return ImageFont.truetype(path, size=size)
    return ImageFont.load_default()


def _osd_lum(pixel: tuple[int, int, int]) -> float:
    return pixel[0] * 0.3 + pixel[1] * 0.59 + pixel[2] * 0.11


def _find_speed_glyphs(image) -> tuple[list[tuple[int, int]], int, int, int, int] | None:
    """右下角速度是一行小白字，靠上下对比把它从路面亮色里分开。"""
    from collections import Counter

    width, height = image.size
    px = image.load()
    x_from = int(width * 0.80)
    y_from = int(height * 0.84)
    points: list[tuple[int, int]] = []
    for y in range(y_from, height - 1):
        for x in range(x_from, width - 2):
            if _osd_lum(px[x, y]) < 215:
                continue
            above = _osd_lum(px[x, max(0, y - 3)])
            below = _osd_lum(px[x, min(height - 1, y + 3)])
            if above < 175 or below < 175:
                points.append((x, y))
    if len(points) < 12:
        return None
    counts = Counter(y for _, y in points)
    peak = max(counts.values())
    keep = {y for y, count in counts.items() if count >= max(3, int(peak * 0.45))}
    rows = sorted(keep)
    if not rows:
        return None
    best: list[int] = []
    run = [rows[0]]
    for y in rows[1:]:
        if y == run[-1] + 1:
            run.append(y)
        else:
            if len(run) > len(best):
                best = run
            run = [y]
    if len(run) > len(best):
        best = run
    band = set(best)
    chosen = [(x, y) for x, y in points if y in band]
    if len(chosen) < 8:
        return None
    xs = [x for x, _ in chosen]
    ys = [y for _, y in chosen]
    return chosen, min(xs), min(ys), max(xs), max(ys)


def _erase_osd_glyphs(image, points: list[tuple[int, int]]) -> None:
    """只用字上方的画面盖住旧速度，不铺色块。"""
    px = image.load()
    width, height = image.size
    covered: set[tuple[int, int]] = set()
    for x, y in points:
        for dy in (-1, 0, 1):
            for dx in (-1, 0, 1):
                xx, yy = x + dx, y + dy
                if 0 <= xx < width and 0 <= yy < height:
                    covered.add((xx, yy))
    for x, y in covered:
        source = None
        for step in range(1, 16):
            yy = y - step
            if yy < 0:
                break
            if (x, yy) not in covered:
                source = (x, yy)
                break
        if source is None:
            continue
        px[x, y] = px[source]


def _fit_osd_font(draw, label: str, target_h: int):
    best = _load_stamp_font(8)
    low, high = 6, 32
    while low <= high:
        mid = (low + high) // 2
        font = _load_stamp_font(mid)
        bbox = draw.textbbox((0, 0), label, font=font)
        if bbox[3] - bbox[1] <= max(target_h + 2, 8):
            best = font
            low = mid + 1
        else:
            high = mid - 1
    return best


def _draw_osd_speed(image, label: str, x1: int, y0: int, y1: int) -> None:
    from PIL import ImageDraw

    draw = ImageDraw.Draw(image)
    font = _fit_osd_font(draw, label, max(7, y1 - y0 + 1))
    bbox = draw.textbbox((0, 0), label, font=font)
    text_w = bbox[2] - bbox[0]
    text_h = bbox[3] - bbox[1]
    tx = max(0, x1 - text_w)
    ty = y0 + (y1 - y0 + 1 - text_h) / 2 - bbox[1]
    draw.text((tx, ty), label, fill=(255, 255, 255), font=font)


def _find_time_glyphs(image) -> tuple[list[tuple[int, int]], int, int, int, int] | None:
    """顶部正中的设备时间。左右的通道号和经纬度不在这个范围内。"""
    from collections import Counter

    width, height = image.size
    px = image.load()
    x_from = int(width * 0.30)
    x_to = int(width * 0.68)
    y_to = max(24, int(height * 0.12))
    points: list[tuple[int, int]] = []
    for y in range(0, y_to):
        for x in range(x_from, x_to):
            bright = _osd_lum(px[x, y])
            if bright < 165:
                continue
            contrast = False
            for dy in (-2, -1, 1, 2):
                yy = y + dy
                if yy < 0 or yy >= height:
                    continue
                if _osd_lum(px[x, yy]) <= bright - 40:
                    contrast = True
                    break
            if contrast:
                points.append((x, y))
    if len(points) < 20:
        return None
    counts = Counter(y for _, y in points)
    peak = max(counts.values())
    keep = {y for y, count in counts.items() if count >= max(4, int(peak * 0.35))}
    rows = sorted(keep)
    if not rows:
        return None
    best: list[int] = []
    run = [rows[0]]
    for y in rows[1:]:
        if y <= run[-1] + 2:
            run.append(y)
        else:
            if len(run) > len(best):
                best = run
            run = [y]
    if len(run) > len(best):
        best = run
    if len(best) < 4:
        return None
    y_top = best[0]
    while y_top > 0 and counts.get(y_top - 1, 0) >= 3:
        y_top -= 1
    y_bot = best[-1]
    while y_bot + 1 < y_to and counts.get(y_bot + 1, 0) >= 3:
        y_bot += 1
    best = list(range(y_top, y_bot + 1))
    band = set(best)
    chosen = [(x, y) for x, y in points if y in band]
    xs = sorted({x for x, _ in chosen})
    if len(xs) < 8:
        return None
    clusters: list[tuple[int, int]] = []
    start = prev = xs[0]
    for x in xs[1:]:
        if x - prev <= 16:
            prev = x
            continue
        clusters.append((start, prev))
        start = prev = x
    clusters.append((start, prev))
    wide = [(a, b) for a, b in clusters if 0.08 * width <= (b - a) <= 0.30 * width]
    if not wide:
        return None
    center = width / 2
    x0, x1 = min(wide, key=lambda item: abs((item[0] + item[1]) / 2 - center))
    glyph = [(x, y) for x, y in chosen if x0 - 1 <= x <= x1 + 1]
    if len(glyph) < 16:
        return None
    ys = [y for _, y in glyph]
    y0, y1 = min(ys), max(ys)
    if y1 - y0 > 9:
        peak_y = Counter(ys).most_common(1)[0][0]
        glyph = [(x, y) for x, y in glyph if abs(y - peak_y) <= 4]
        if len(glyph) < 16:
            return None
        xs = [x for x, _ in glyph]
        ys = [y for _, y in glyph]
        x0, x1 = min(xs), max(xs)
        y0, y1 = min(ys), max(ys)
    return glyph, x0, y0, x1, y1


def _fallback_time_box(width: int, height: int) -> tuple[int, int, int, int]:
    """640x360 上测得的终端时间位置，其它分辨率按比例放。"""
    x0 = int(round(width * 258 / 640))
    x1 = int(round(width * 367 / 640))
    y0 = int(round(height * 14 / 360))
    y1 = int(round(height * 21 / 360))
    return x0, y0, x1, y1


def _restore_time_background(image, x0: int, y0: int, x1: int, y1: int) -> None:
    """时间那几行按每一列上下最近的画面补上，不使用同一块颜色。"""
    px = image.load()
    width, height = image.size
    x0 = max(0, x0)
    y0 = max(0, y0)
    x1 = min(width - 1, x1)
    y1 = min(height - 1, y1)
    top_y = max(0, y0 - 2)
    bot_y = min(height - 1, y1 + 2)
    span = max(1, bot_y - top_y)
    for y in range(y0, y1 + 1):
        blend = (y - top_y) / span
        for x in range(x0, x1 + 1):
            above = px[x, top_y]
            below = px[x, bot_y]
            px[x, y] = tuple(
                int(above[channel] * (1 - blend) + below[channel] * blend + 0.5) for channel in range(3)
            )


def _clear_time_fringe(image, x0: int, y0: int, x1: int, y1: int) -> None:
    """清掉时间行外面残留的旧描边，不动已经接近背景的像素。"""
    px = image.load()
    width, height = image.size
    x0 = max(0, x0)
    x1 = min(width - 1, x1)
    ref_y = max(0, y0 - 6)
    for y in list(range(max(0, y0 - 5), y0)) + list(range(y1 + 1, min(height, y1 + 6))):
        for x in range(x0, x1 + 1):
            current = _osd_lum(px[x, y])
            reference = _osd_lum(px[x, ref_y])
            if current < 90 or current > reference + 18:
                px[x, y] = px[x, ref_y]


def _inpaint_time_glyphs(image, points: list[tuple[int, int]]) -> None:
    """只补字本身，每个点取上下最近的画面，字与字之间的背景不动。"""
    px = image.load()
    width, height = image.size
    covered: set[tuple[int, int]] = set()
    for x, y in points:
        for dy in (-1, 0, 1):
            for dx in (-1, 0, 1):
                xx, yy = x + dx, y + dy
                if 0 <= xx < width and 0 <= yy < height:
                    covered.add((xx, yy))
    for x, y in covered:
        for step in range(1, 12):
            replaced = False
            for yy in (y - step, y + step):
                if yy < 0 or yy >= height or (x, yy) in covered:
                    continue
                px[x, y] = px[x, yy]
                replaced = True
                break
            if replaced:
                break


def _fit_osd_font_box(draw, label: str, target_h: int, target_w: int):
    best = _load_stamp_font(6)
    low, high = 6, 28
    while low <= high:
        mid = (low + high) // 2
        font = _load_stamp_font(mid)
        bbox = draw.textbbox((0, 0), label, font=font)
        if bbox[3] - bbox[1] <= max(target_h + 1, 7) and bbox[2] - bbox[0] <= max(target_w, 40):
            best = font
            low = mid + 1
        else:
            high = mid - 1
    return best


def _draw_osd_time(image, label: str, x0: int, y0: int, x1: int, y1: int) -> None:
    """先放大画出连续笔画，再缩回。不把半透明边缘砍成断点。"""
    from PIL import Image, ImageDraw

    scale = 3
    target_h = max(12, y1 - y0 + 1)
    target_w = max(48, x1 - x0 + 1)
    overlay = Image.new("RGBA", (image.size[0] * scale, image.size[1] * scale), (0, 0, 0, 0))
    draw = ImageDraw.Draw(overlay)
    font = _fit_osd_font_box(draw, label, target_h * scale, target_w * scale)
    bbox = draw.textbbox((0, 0), label, font=font)
    text_w = bbox[2] - bbox[0]
    text_h = bbox[3] - bbox[1]
    tx = (x0 + (x1 - x0 + 1 - text_w / scale) / 2) * scale - bbox[0]
    ty = (y0 + (y1 - y0 + 1 - text_h / scale) / 2) * scale - bbox[1]
    for dx, dy in ((-2, 0), (2, 0), (0, -2), (0, 2), (-2, -2), (2, -2), (-2, 2), (2, 2)):
        draw.text((tx + dx, ty + dy), label, fill=(0, 0, 0, 230), font=font)
    draw.text((tx, ty), label, fill=(255, 255, 255, 255), font=font)
    small = overlay.resize(image.size, Image.Resampling.LANCZOS)
    image.paste(Image.alpha_composite(image.convert("RGBA"), small).convert("RGB"))


def _fill_time_pixels(image, points: list[tuple[int, int]]) -> None:
    """每个字点用本列上下最近的画面补上，字缝不动。"""
    if not points:
        return
    px = image.load()
    height = image.size[1]
    covered = set(points)
    top: dict[int, int] = {}
    bottom: dict[int, int] = {}
    for x, y in covered:
        top[x] = y if x not in top else min(top[x], y)
        bottom[x] = y if x not in bottom else max(bottom[x], y)
    for x, y in covered:
        above_y = top[x] - 1
        below_y = bottom[x] + 1
        if above_y < 0:
            above_y = min(height - 1, below_y)
        if below_y >= height:
            below_y = max(0, above_y)
        span = max(1, below_y - above_y)
        blend = (y - above_y) / span
        above = px[x, above_y]
        below = px[x, below_y]
        px[x, y] = tuple(int(above[channel] * (1 - blend) + below[channel] * blend + 0.5) for channel in range(3))


def _time_pixels_to_cover(image, points: list[tuple[int, int]], x0: int, y0: int, x1: int, y1: int) -> list[tuple[int, int]]:
    """白字加上紧挨着的深色描边，不把整行都算进去。"""
    px = image.load()
    width, height = image.size
    covered = {(x, y) for x, y in points}
    y_from = max(0, y0 - 3)
    y_to = min(height - 1, y1 + 3)
    x_from = max(0, x0)
    x_to = min(width - 1, x1)
    extra: set[tuple[int, int]] = set()
    for y in range(y_from, y_to + 1):
        for x in range(x_from, x_to + 1):
            if (x, y) in covered or _osd_lum(px[x, y]) >= 100:
                continue
            if any((x + dx, y + dy) in covered for dx in (-2, -1, 0, 1, 2) for dy in (-2, -1, 0, 1, 2)):
                extra.add((x, y))
    return list(covered | extra)


def stamp_obd_time_file(dest: Path, when) -> bool:
    """擦掉终端顶部的抓拍时间，按同样的白字写上 OBD 报警时间。失败则保留原图。"""
    try:
        from PIL import Image
    except ImportError:
        logger.warning("未安装 Pillow，超速证据不改时间水印")
        return False
    try:
        label = when.strftime("%Y/%m/%d %H:%M:%S")
    except AttributeError:
        return False
    try:
        image = Image.open(dest).convert("RGB")
        width, height = image.size
        found = _find_time_glyphs(image)
        if found:
            _points, x0, _y0, x1, _y1 = found
        else:
            x0, _y0, x1, _y1 = _fallback_time_box(width, height)
        clear_top = max(0, int(round(height * 8 / 360)))
        clear_bottom = min(height - 1, int(round(height * 24 / 360)))
        _restore_time_background(image, max(0, x0 - 2), clear_top, min(width - 1, x1 + 2), clear_bottom)
        _draw_osd_time(image, label, x0, clear_top + 1, x1, clear_bottom - 1)
        image.save(dest, format="JPEG", quality=90)
        return True
    except Exception:
        logger.exception("超速证据改写时间失败 %s", dest)
        return False


def stamp_obd_speed_file(dest: Path, speed_kmh: float) -> bool:
    """擦掉终端右下角的速度，按同样的白字再写上 OBD 速度。失败则保留原图。"""
    try:
        from PIL import Image
    except ImportError:
        logger.warning("未安装 Pillow，超速证据不改速度水印")
        return False
    label = f"{int(round(float(speed_kmh)))}KM/H"
    try:
        image = Image.open(dest).convert("RGB")
        width, height = image.size
        found = _find_speed_glyphs(image)
        if found:
            points, _x0, y0, x1, y1 = found
            _erase_osd_glyphs(image, points)
        else:
            # 640x360 上测得的终端水印位置，其它分辨率按比例放
            x1 = width - 1 - max(4, int(round(width * 58 / 640)))
            y1 = height - 1 - max(4, int(round(height * 22 / 360)))
            y0 = y1 - max(7, int(round(height * 7 / 360))) + 1
        _draw_osd_speed(image, label, x1, y0, y1)
        image.save(dest, format="JPEG", quality=90)
        return True
    except Exception:
        logger.exception("超速证据改写速度失败 %s", dest)
        return False


async def _stamp_saved_photo(violation_id: int, dest: Path) -> None:
    async with AsyncSessionLocal() as db:
        row = await db.get(VehicleViolation, int(violation_id))
        if row is None or (row.source or "").strip() != "obd_speed":
            return
        when = row.violation_time
        speed_kmh = None
        try:
            preview = json.loads(row.raw_preview or "{}")
        except json.JSONDecodeError:
            preview = None
        if isinstance(preview, dict):
            speed = preview.get("obd_speed_kmh_device")
            if speed is None:
                speed = preview.get("obd_speed_kmh")
            try:
                speed_kmh = float(speed)
            except (TypeError, ValueError):
                speed_kmh = None
            if speed_kmh is None or speed_kmh != speed_kmh or speed_kmh < 0:
                speed_kmh = None
    if speed_kmh is not None:
        await asyncio.to_thread(stamp_obd_speed_file, dest, speed_kmh)
    if when is not None:
        await asyncio.to_thread(stamp_obd_time_file, dest, when)


def _read_saved_jpeg(violation_id: int, channel: int) -> bytes | None:
    dest = _EVIDENCE_ROOT / f"{int(violation_id)}/ch{int(channel)}.jpg"
    try:
        if not dest.is_file():
            return None
        raw = dest.read_bytes()
    except OSError:
        return None
    if len(raw) < 32 or raw[:2] != b"\xff\xd8":
        return None
    return raw


async def _settle_first_photo(violation_id: int, image: bytes | None) -> str:
    try:
        return await settle_obd_photo_speed(int(violation_id), image)
    except Exception:
        logger.exception("OBD 图片车速核验失败 id=%s", violation_id)
        return "error"


def _read_photo_bytes(download_path: str) -> bytes | None:
    path = (download_path or "").strip()
    if path.startswith("/download/"):
        rel = path[len("/download/") :]
    else:
        rel = path.lstrip("/")
    if not rel or ".." in Path(rel).parts:
        return None
    root = Path((settings.jt808_photo_root or "").strip() or "/home/huanwei/jt808/jt808_server/files")
    local = root / rel
    try:
        if local.is_file():
            return local.read_bytes()
    except OSError:
        return None
    return None


async def _wait_channel(
    *,
    violation_id: int,
    car_id: str,
    tid: str,
    channel: int,
    baseline: int,
    save_as: int | None = None,
    stamp: bool = True,
) -> int | None:
    slot = int(save_as if save_as is not None else channel)
    deadline = time.monotonic() + _WAIT_PER_CHANNEL_SEC
    while time.monotonic() < deadline:
        found = await asyncio.to_thread(_pull_photo, car_id, tid, channel, baseline)
        if found:
            photo_id, download_path = found
            rel = f"{int(violation_id)}/ch{slot}.jpg"
            dest = _EVIDENCE_ROOT / rel
            ok = await asyncio.to_thread(_save_jpeg, download_path, dest)
            if ok:
                if stamp:
                    await _stamp_saved_photo(violation_id, dest)
                await _mark_channel(
                    violation_id,
                    slot,
                    "saved",
                    file_rel=rel,
                    photo_id=photo_id,
                )
                return int(photo_id)
        await asyncio.sleep(1.0)
    return None


def _first_saved_file(violation_id: int) -> bytes | None:
    folder = _EVIDENCE_ROOT / str(int(violation_id))
    if not folder.is_dir():
        return None
    for path in sorted(folder.glob("ch*.jpg")):
        raw = _read_saved_jpeg(violation_id, _channel_from_name(path.name))
        if raw:
            return raw
    return None


def _channel_from_name(name: str) -> int:
    stem = Path(name).stem
    digits = stem[2:] if stem.lower().startswith("ch") else stem
    try:
        return int(digits)
    except (TypeError, ValueError):
        return 0


async def _restamp_saved_photos(violation_id: int) -> None:
    folder = _EVIDENCE_ROOT / str(int(violation_id))
    if not folder.is_dir():
        return
    for path in sorted(folder.glob("ch*.jpg")):
        await _stamp_saved_photo(violation_id, path)


async def _close_other_channels(violation_id: int, keep: set[int]) -> None:
    async with AsyncSessionLocal() as db:
        rows = (
            await db.execute(
                select(OverspeedEvidence).where(OverspeedEvidence.violation_id == int(violation_id))
            )
        ).scalars().all()
        changed = False
        for row in rows:
            if int(row.channel or 0) in keep or row.status not in ("pending", "sent"):
                continue
            row.status = "failed"
            row.error = "改拍前方摄像头"
            changed = True
        if changed:
            await db.commit()


async def _ensure_rows(
    violation_id: int,
    terminal_id: str,
    plate_no: str,
    external_alarm_id: str | None,
    channels: list[dict],
    *,
    error: str,
) -> None:
    async with AsyncSessionLocal() as db:
        existing = {
            int(channel)
            for channel in (
                await db.execute(
                    select(OverspeedEvidence.channel).where(OverspeedEvidence.violation_id == int(violation_id))
                )
            ).scalars().all()
        }
        specs = list(channels)
        if not specs:
            if existing:
                return
            specs = [{"channel": 0, "name": ""}]
        added = False
        for ch in specs:
            channel = int(ch["channel"])
            if channel in existing:
                continue
            db.add(
                OverspeedEvidence(
                    violation_id=int(violation_id),
                    external_alarm_id=external_alarm_id,
                    terminal_id=(terminal_id or "")[:32],
                    plate_no=(plate_no or "")[:16],
                    channel=channel,
                    channel_name=(ch.get("name") or "")[:64],
                    status="pending" if channel > 0 else "no_camera",
                    error=None if channel > 0 else (error or "该车未配置摄像头")[:255],
                )
            )
            existing.add(channel)
            added = True
        if added:
            await db.commit()


async def _mark_channel(
    violation_id: int,
    channel: int,
    status: str,
    *,
    error: str | None = None,
    file_rel: str | None = None,
    photo_id: int | None = None,
) -> None:
    async with AsyncSessionLocal() as db:
        row = await db.scalar(
            select(OverspeedEvidence).where(
                OverspeedEvidence.violation_id == int(violation_id),
                OverspeedEvidence.channel == int(channel),
            )
        )
        if row is None or row.status == "saved":
            return
        row.status = status[:16]
        if error is not None:
            row.error = error[:255]
        if file_rel:
            row.file_rel = file_rel[:255]
        if photo_id:
            row.jt808_photo_id = int(photo_id)
        if status == "saved":
            row.saved_at = china_now_naive()
            row.error = None
        await db.commit()


async def _touch_open(violation_id: int) -> None:
    async with AsyncSessionLocal() as db:
        rows = (
            await db.execute(
                select(OverspeedEvidence).where(
                    OverspeedEvidence.violation_id == int(violation_id),
                    OverspeedEvidence.status.in_(("pending", "sent")),
                )
            )
        ).scalars().all()
        now = china_now_naive()
        for row in rows:
            row.created_at = now
        if rows:
            await db.commit()


async def _mark_open(violation_id: int, status: str, error: str) -> None:
    async with AsyncSessionLocal() as db:
        rows = (
            await db.execute(
                select(OverspeedEvidence).where(
                    OverspeedEvidence.violation_id == int(violation_id),
                    OverspeedEvidence.status.in_(("pending", "sent")),
                )
            )
        ).scalars().all()
        for row in rows:
            row.status = status[:16]
            row.error = error[:255]
        await db.commit()
