"""OBD 时速违章监测管理接口 + 独立状态页。"""
from __future__ import annotations

import bcrypt
from fastapi import APIRouter, HTTPException, Query, Request
from fastapi.responses import HTMLResponse, JSONResponse
from pydantic import BaseModel, Field
from sqlalchemy import select

from app.database import AsyncSessionLocal
from app.models import SysUser
from app.ops_session import attach_ops_cookie, extract_ops_token, issue_ops_token, ops_token_ok

from app.jt808_openapi_client import jt808_openapi_client
from app.jt808_obd_fuel_sync import (
    TABLE_NAME as OBD_FUEL_TABLE_NAME,
    force_full_sync_obd_fuel_daily,
    jt808_obd_fuel_sync_status,
)
from app.jt808_violation_sync import TABLE_NAME, jt808_violation_sync_status
from app.obd_speed_monitor import (
    backfill_obd_speed_violation_limits,
    obd_speed_scheduler,
    ping_redis,
    set_overspeed_debounce_seconds,
)
from app.park_alarm_scheduler import park_alarm_scheduler
from app.vehicle_jt808_sync import queue_snapshot, vehicle_jt808_sync_scheduler
from app.org_jt808_sync import org_jt808_sync_scheduler
from app.ftp_video_upload import upload_queue_snapshot
from app.disk_cleanup_scheduler import disk_cleanup_scheduler

router = APIRouter(tags=["obd-speed-check"])


@router.get("/api/obd-speed-check/status")
async def obd_speed_check_status():
    sync_info: dict = {}
    fuel_sync_info: dict = {}
    async with AsyncSessionLocal() as db:
        try:
            sync_info = await jt808_violation_sync_status(db)
        except Exception as exc:  # noqa: BLE001
            sync_info = {
                "local_vehicle_violation_count": None,
                "jt808_mirror": {"table": TABLE_NAME, "error": str(exc), "mysql_ok": False},
            }
        try:
            fuel_sync_info = await jt808_obd_fuel_sync_status(db)
        except Exception as exc:  # noqa: BLE001
            fuel_sync_info = {
                "local_obd_fuel_daily_count": None,
                "jt808_mirror": {
                    "table": OBD_FUEL_TABLE_NAME,
                    "error": str(exc),
                    "mysql_ok": False,
                },
            }
    try:
        vehicle_sync_info = await queue_snapshot()
    except Exception as exc:  # noqa: BLE001
        vehicle_sync_info = {
            "total": None,
            "pending": None,
            "success": None,
            "scheduler": vehicle_jt808_sync_scheduler.status(),
            "error": str(exc),
        }
    run_mode_info = {"mode": 1, "acceptance": True, "label": "验收模式"}
    try:
        from app.run_mode import get_run_mode, mode_payload

        async with AsyncSessionLocal() as db:
            run_mode_info = mode_payload(await get_run_mode(db))
    except Exception:
        pass
    return {
        "ok": True,
        "scheduler": obd_speed_scheduler.status(),
        "jt808_openapi_configured": jt808_openapi_client.configured(),
        "violation_sync": sync_info,
        "obd_fuel_sync": fuel_sync_info,
        "park_alarm_scheduler": park_alarm_scheduler.status(),
        "vehicle_jt808_sync": vehicle_sync_info,
        "org_jt808_sync": org_jt808_sync_scheduler.status(),
        "ftp_upload": await upload_queue_snapshot(),
        "disk_cleanup": await disk_cleanup_scheduler.full_status(),
        "run_mode": run_mode_info,
    }


@router.get("/api/obd-speed-check/ping")
async def obd_speed_check_ping():
    """主动测试 Redis 连接并抓取 OBD 数据样例。"""
    return {"ok": True, "redis": await ping_redis()}


@router.post("/api/obd-speed-check/run-once")
async def obd_speed_check_run_once():
    try:
        result = await obd_speed_scheduler.run_once()
    except Exception as exc:  # noqa: BLE001
        raise HTTPException(status_code=400, detail=str(exc)) from exc
    return {"ok": True, "result": result.__dict__}


@router.post("/api/obd-speed-check/backfill-limits")
async def obd_speed_check_backfill_limits():
    """重算已有 OBD 超速记录的限速值，并清零围栏规则遗留的自身限速。"""
    async with AsyncSessionLocal() as db:
        try:
            stats = await backfill_obd_speed_violation_limits(db)
        except Exception as exc:  # noqa: BLE001
            raise HTTPException(status_code=400, detail=str(exc)) from exc
    return {"ok": True, **stats}


@router.post("/api/obd-speed-check/sync-obd-fuel")
async def obd_speed_check_sync_obd_fuel():
    """立即把本地 obd_fuel_daily 全量同步到 808 cesg_obd_fuel_daily。"""
    async with AsyncSessionLocal() as db:
        try:
            result = await force_full_sync_obd_fuel_daily(db)
        except Exception as exc:  # noqa: BLE001
            raise HTTPException(status_code=400, detail=str(exc)) from exc
    if not result.get("ok"):
        raise HTTPException(status_code=400, detail=result.get("error") or "同步失败")
    return {"ok": True, **result}


@router.post("/api/obd-speed-check/start")
async def obd_speed_check_start():
    """启动定时调度。"""
    obd_speed_scheduler.start()
    return {"ok": True, "scheduler": obd_speed_scheduler.status()}


@router.post("/api/obd-speed-check/stop")
async def obd_speed_check_stop():
    """停止定时调度（服务重启后会再次自动启动）。"""
    await obd_speed_scheduler.stop()
    return {"ok": True, "scheduler": obd_speed_scheduler.status()}


class OverspeedDebounceBody(BaseModel):
    seconds: int = Field(5, ge=0, le=300)


@router.post("/api/obd-speed-check/debounce")
async def obd_speed_check_debounce(body: OverspeedDebounceBody):
    """保存超速防抖时长（秒）。连续超速达到该时长才生成报警，0 表示不防抖。"""
    seconds = set_overspeed_debounce_seconds(body.seconds)
    return {
        "ok": True,
        "debounce_seconds": seconds,
        "scheduler": obd_speed_scheduler.status(),
    }


@router.post("/api/obd-speed-check/vehicle-sync/run-once")
async def vehicle_jt808_sync_run_once():
    """立即扫一轮待同步车辆（pending → 808，成功后标 success）。"""
    try:
        result = await vehicle_jt808_sync_scheduler.run_once()
        snap = await queue_snapshot()
    except Exception as exc:  # noqa: BLE001
        raise HTTPException(status_code=400, detail=str(exc)) from exc
    return {"ok": True, "result": result, **snap}


@router.post("/api/obd-speed-check/disk-cleanup/run-once")
async def disk_cleanup_run_once():
    """立即按规则清理：空间不足则逐步缩短 binlog 保留天数（最少 2 天）。"""
    try:
        result = await disk_cleanup_scheduler.run_once(force=True)
    except Exception as exc:  # noqa: BLE001
        raise HTTPException(status_code=400, detail=str(exc)) from exc
    return {"ok": True, "result": result, "scheduler": await disk_cleanup_scheduler.full_status()}


@router.post("/api/obd-speed-check/disk-cleanup/start")
async def disk_cleanup_start():
    disk_cleanup_scheduler.start()
    return {"ok": True, "scheduler": await disk_cleanup_scheduler.full_status()}


@router.post("/api/obd-speed-check/disk-cleanup/stop")
async def disk_cleanup_stop():
    await disk_cleanup_scheduler.stop()
    return {"ok": True, "scheduler": await disk_cleanup_scheduler.full_status()}


@router.post("/api/obd-speed-check/park-alarm/run-once")
async def park_alarm_run_once():
    """立即执行一轮停车超限扫描（1202/1105 stops → 808 cesg_park_alarm）。"""
    try:
        result = await park_alarm_scheduler.run_once()
    except Exception as exc:  # noqa: BLE001
        raise HTTPException(status_code=400, detail=str(exc)) from exc
    return {"ok": True, "result": result, "scheduler": park_alarm_scheduler.status()}


@router.get("/api/obd-speed-check/obd-anomaly")
async def obd_speed_check_obd_anomaly(
    stale_minutes: int = 15,
    gps_fresh_minutes: int = 15,
):
    """GPS 正在跑或当天跑过（5 < 车速 < 120），但 OBD 停滞超过 15 分钟或停在昨天以前。"""
    from app.obd_anomaly_scan import GPS_MAX_KMH, GPS_MIN_KMH, scan_obd_anomaly

    minutes = max(1, min(180, int(stale_minutes or 15)))
    fresh = max(1, min(180, int(gps_fresh_minutes or 15)))
    async with AsyncSessionLocal() as db:
        try:
            data = await scan_obd_anomaly(
                db,
                stale_minutes=minutes,
                gps_min_kmh=GPS_MIN_KMH,
                gps_max_kmh=GPS_MAX_KMH,
                gps_fresh_minutes=fresh,
            )
        except Exception as exc:  # noqa: BLE001
            raise HTTPException(status_code=400, detail=str(exc)) from exc
    return {"ok": True, **data}


@router.get("/api/obd-speed-check/alarm-blocked")
async def alarm_blocked_list(
    reason: str | None = Query(None),
    plate_no: str | None = Query(None),
    start_time: str | None = Query(None),
    end_time: str | None = Query(None),
    page: int = Query(1, ge=1),
    page_size: int = Query(50, ge=1, le=200),
):
    """被挡住、处理列表看不到的主动安全报警。"""
    from datetime import datetime

    from app.alarm_blocked import list_alarm_blocked

    def _parse(raw: str | None) -> datetime | None:
        text = (raw or "").strip()
        if not text:
            return None
        for fmt in ("%Y-%m-%d %H:%M:%S", "%Y-%m-%d"):
            try:
                return datetime.strptime(text[:19] if " " in text else text[:10], fmt)
            except ValueError:
                continue
        return None

    async with AsyncSessionLocal() as db:
        data = await list_alarm_blocked(
            db,
            reason_code=reason,
            plate_no=plate_no,
            start_time=_parse(start_time),
            end_time=_parse(end_time),
            page=page,
            page_size=page_size,
        )
    return {"ok": True, **data}


@router.get("/api/obd-speed-check/alarm-blocked/stats")
async def alarm_blocked_stats_api(hours: int = Query(24, ge=1, le=168)):
    from app.alarm_blocked import alarm_blocked_stats

    async with AsyncSessionLocal() as db:
        data = await alarm_blocked_stats(db, hours=hours)
    return {"ok": True, **data}


@router.post("/api/obd-speed-check/alarm-blocked/scan")
async def alarm_blocked_scan(hours: int = Query(12, ge=1, le=72)):
    """对照 808 近 N 小时，把平台没有的报警按原因记入异常表。"""
    from app.alarm_blocked import scan_recent_blocked_from_808

    async with AsyncSessionLocal() as db:
        try:
            data = await scan_recent_blocked_from_808(db, hours=hours)
            await db.commit()
        except Exception as exc:  # noqa: BLE001
            await db.rollback()
            raise HTTPException(status_code=400, detail=str(exc)) from exc
    if not data.get("ok") and not data.get("fetched"):
        raise HTTPException(status_code=400, detail=data.get("error") or "扫描失败")
    return {"ok": True, **data}


@router.post("/api/obd-speed-check/park-alarm/reset-cursors")
async def park_alarm_reset_cursors():
    """清空停车扫描游标，下一轮按 lookback 窗口重扫。"""
    try:
        result = await park_alarm_scheduler.reset_cursors()
    except Exception as exc:  # noqa: BLE001
        raise HTTPException(status_code=400, detail=str(exc)) from exc
    return {**result, "scheduler": park_alarm_scheduler.status()}


@router.get("/api/obd-speed-check/park-alarm/diagnose")
async def park_alarm_diagnose(plate: str = "渝DX7610", hours: int = 48, time_stop: int = 3):
    """诊断：按车牌拉 1202/1105 停车点样例（不写库、不推进游标）。"""
    from datetime import timedelta

    from sqlalchemy import select

    from app.database import AsyncSessionLocal
    from app.jt808_openapi_client import jt808_openapi_client
    from app.models import Vehicle, VehicleDevice
    from app.park_alarm_scheduler import _duration_minutes, _extract_lng_lat, _fmt_hms, _parse_dt, _pick
    from app.timeutil import china_now_naive

    plate_q = (plate or "").strip()
    if not plate_q:
        raise HTTPException(status_code=400, detail="plate 必填")
    async with AsyncSessionLocal() as db:
        row = (
            await db.execute(
                select(Vehicle.id, Vehicle.plate_no, VehicleDevice.device_no)
                .outerjoin(VehicleDevice, VehicleDevice.vehicle_id == Vehicle.id)
                .where(Vehicle.plate_no.like(f"%{plate_q}%"))
                .limit(1)
            )
        ).first()
    if not row:
        raise HTTPException(status_code=404, detail=f"未找到车辆 {plate_q}")
    vid, plate_no, device_no = int(row[0]), str(row[1] or ""), str(row[2] or "").strip()
    if not device_no:
        raise HTTPException(status_code=400, detail=f"{plate_no} 无设备号")
    now = china_now_naive()
    stime = _fmt_hms(now - timedelta(hours=max(1, int(hours))))
    etime = _fmt_hms(now)
    try:
        stops = await jt808_openapi_client.list_history_stops(
            device_id=device_no,
            stime=stime,
            etime=etime,
            time_stop_minutes=max(0, int(time_stop)),
        )
        err = None
    except Exception as exc:  # noqa: BLE001
        stops = []
        err = str(exc)
    samples = []
    for it in (stops or [])[:10]:
        start = _parse_dt(_pick(it, ("stime", "gpstime")))
        end = _parse_dt(_pick(it, ("etime",)))
        lng, lat = _extract_lng_lat(it)
        samples.append(
            {
                "stime": _pick(it, ("stime", "gpstime")),
                "etime": _pick(it, ("etime",)),
                "stopTime": _pick(it, ("stopTime",)),
                "duration_min": _duration_minutes(it, start, end),
                "lng": lng,
                "lat": lat,
                "keys": list(it.keys())[:20],
            }
        )
    return {
        "ok": err is None,
        "vehicle_id": vid,
        "plate_no": plate_no,
        "device_no": device_no,
        "stime": stime,
        "etime": etime,
        "time_stop_minutes": int(time_stop),
        "stops_count": len(stops or []),
        "error": err,
        "samples": samples,
    }


_STATUS_PAGE = """<!DOCTYPE html>
<html lang="zh-CN">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>后台运维 · OBD / 报警异常 / AI评估 / 报警类型 / 地图接口 / 短信平台</title>
<style>
  * { box-sizing: border-box; margin: 0; padding: 0; }
  body { font-family: "Microsoft YaHei", system-ui, sans-serif; background: #0f172a; color: #e2e8f0; min-height: 100vh; padding: 24px; }
  .wrap { max-width: 1280px; margin: 0 auto; }
  h1 { font-size: 20px; margin-bottom: 4px; }
  .sub { color: #94a3b8; font-size: 13px; margin-bottom: 16px; }
  .tabs { display: flex; gap: 8px; margin-bottom: 16px; flex-wrap: wrap; }
  .tabs button { background: #334155; color: #cbd5e1; border: 1px solid #475569; border-radius: 8px; padding: 8px 16px; font-size: 14px; cursor: pointer; }
  .tabs button:hover { background: #3f5169; }
  .tabs button.active { background: #2563eb; border-color: #2563eb; color: #fff; }
  .panel { display: none; }
  .panel.active { display: block; }
  .card { background: #1e293b; border: 1px solid #334155; border-radius: 10px; padding: 16px 18px; margin-bottom: 14px; }
  .card h2 { font-size: 15px; margin-bottom: 12px; color: #cbd5e1; display: flex; align-items: center; gap: 8px; }
  .dot { width: 10px; height: 10px; border-radius: 50%; display: inline-block; background: #64748b; }
  .dot.ok { background: #22c55e; box-shadow: 0 0 8px #22c55e88; }
  .dot.bad { background: #ef4444; box-shadow: 0 0 8px #ef444488; }
  .dot.warn { background: #eab308; }
  table { width: 100%; border-collapse: collapse; font-size: 13px; }
  td { padding: 6px 4px; border-bottom: 1px solid #33415555; vertical-align: top; }
  td:first-child { color: #94a3b8; width: 160px; white-space: nowrap; }
  .data-table th, .data-table td { padding: 8px 6px; border-bottom: 1px solid #33415566; text-align: left; color: #e2e8f0; }
  .data-table th { color: #94a3b8; font-weight: 600; white-space: nowrap; }
  .data-table td:first-child { width: auto; color: #e2e8f0; }
  .data-table .ops button { padding: 4px 10px; font-size: 12px; margin-right: 4px; }
  pre { background: #0f172a; border: 1px solid #334155; border-radius: 6px; padding: 10px; font-size: 12px; overflow-x: auto; white-space: pre-wrap; word-break: break-all; color: #a5f3fc; }
  .btns { display: flex; gap: 10px; margin-bottom: 14px; flex-wrap: wrap; align-items: center; }
  button { background: #2563eb; color: #fff; border: 0; border-radius: 8px; padding: 9px 18px; font-size: 14px; cursor: pointer; }
  button:hover { background: #1d4ed8; }
  button:disabled { background: #475569; cursor: wait; }
  button.ghost { background: #334155; }
  button.danger { background: #dc2626; }
  button.danger:hover { background: #b91c1c; }
  button.success { background: #16a34a; }
  button.success:hover { background: #15803d; }
  .err { color: #fca5a5; }
  .okc { color: #86efac; }
  .muted { color: #64748b; font-size: 12px; margin-top: 6px; }
  .filters { display: flex; flex-wrap: wrap; gap: 10px; margin-bottom: 12px; }
  .filters label { display: flex; flex-direction: column; gap: 4px; font-size: 12px; color: #94a3b8; }
  input, select, textarea {
    background: #0f172a; border: 1px solid #475569; color: #e2e8f0;
    border-radius: 6px; padding: 7px 10px; font-size: 13px; min-width: 140px;
  }
  textarea { min-width: 100%; min-height: 72px; resize: vertical; }
  .form-grid { display: grid; grid-template-columns: 140px 1fr; gap: 10px 12px; align-items: center; }
  .form-grid label { color: #94a3b8; font-size: 13px; }
  .form-grid .span { grid-column: 1 / -1; }
  .pager { display: flex; gap: 10px; align-items: center; margin-top: 12px; font-size: 13px; color: #94a3b8; }
  .modal-mask {
    position: fixed; inset: 0; background: #00000088; display: none;
    align-items: center; justify-content: center; z-index: 50; padding: 16px;
  }
  .modal-mask.show { display: flex; }
  .modal {
    background: #1e293b; border: 1px solid #475569; border-radius: 12px;
    padding: 18px; width: min(520px, 100%); max-height: 90vh; overflow: auto;
  }
  .modal h3 { margin-bottom: 14px; font-size: 16px; }
  .modal .form-grid { margin-bottom: 14px; }
  #opsGate { z-index: 80; }
  #opsGate .modal { width: min(420px, 100%); }
  #opsGateErr { color: #fca5a5; min-height: 18px; }
  .stat-row { display: flex; flex-wrap: wrap; gap: 10px; margin-bottom: 12px; }
  .stat-pill { background: #0f172a; border: 1px solid #334155; border-radius: 8px; padding: 8px 12px; min-width: 140px; }
  .stat-pill b { display: block; font-size: 18px; color: #f8fafc; }
  .tag { display: inline-block; padding: 2px 8px; border-radius: 999px; font-size: 12px; }
  .tag-out { background: #7f1d1d55; color: #fecaca; }
  .tag-hide { background: #78350f55; color: #fde68a; }
</style>
</head>
<body>
<div class="wrap">
  <h1>后台运维</h1>
  <div class="sub">OBD 监测 · OBD异常 · 报警异常 · AI 自动评估 · AI 接口 · 报警类型 · 车辆故障码 · 地图接口 · 短信平台</div>

  <div class="tabs">
    <button type="button" class="active" data-tab="status">监测状态</button>
    <button type="button" data-tab="anomaly">OBD异常</button>
    <button type="button" data-tab="blocked">报警异常</button>
    <button type="button" data-tab="ai">AI 评估</button>
    <button type="button" data-tab="aiapi">AI 接口</button>
    <button type="button" data-tab="alarms">报警类型</button>
    <button type="button" data-tab="faultcode">车辆故障码</button>
    <button type="button" data-tab="map">地图接口管理</button>
    <button type="button" data-tab="sms">短信平台接口</button>
  </div>

  <div id="panel-status" class="panel active">
    <div class="sub" id="refreshed">加载中…</div>
    <div class="btns">
      <button id="btnToggle" class="success" disabled>加载中…</button>
      <button id="btnPing">测试 Redis 连接</button>
      <button id="btnRun" class="ghost">立即执行一轮检测</button>
    </div>
    <div class="card">
      <h2>超速防抖</h2>
      <p class="muted" style="margin-bottom:10px">检测到超速后，在该时长内连续重读 OBD 车速。任一次没有超速就放弃本次，下次超速重新计时。连续达到该时长才生成报警。默认 5 秒，填 0 表示不防抖。</p>
      <div class="btns" style="margin:0">
        <label>防抖时长
          <input id="debounceSec" type="number" min="0" max="300" value="5" style="width:88px"> 秒
        </label>
        <button id="btnDebounce" type="button">保存</button>
      </div>
      <div id="debounceMsg" class="muted" style="margin-top:8px"></div>
    </div>
    <div class="card">
      <h2><span class="dot" id="dotRedis"></span>Redis 连接</h2>
      <table id="tblRedis"><tr><td>状态</td><td>尚未测试，点击上方"测试 Redis 连接"</td></tr></table>
      <div id="sampleWrap" style="display:none">
        <div class="muted">OBD 数据样例（第一个 Key）：</div>
        <pre id="samplePayload"></pre>
      </div>
    </div>
    <div class="card">
      <h2><span class="dot" id="dotSched"></span>定时调度器</h2>
      <table id="tblSched"></table>
    </div>
    <div class="card">
      <h2><span class="dot" id="dotSync"></span>808 安全报警同步表</h2>
      <table id="tblSync"><tr><td colspan="2">加载中…</td></tr></table>
    </div>
    <div class="card">
      <h2><span class="dot" id="dotFuelSync"></span>808 日油耗同步表</h2>
      <div class="btns" style="margin:0 0 10px">
        <button id="btnFuelSync" class="success">立即全量同步到 808</button>
      </div>
      <table id="tblFuelSync"><tr><td colspan="2">加载中…</td></tr></table>
    </div>
    <div class="card">
      <h2><span class="dot" id="dotVehicleSync"></span>车辆档案 808 同步</h2>
      <p class="muted" style="margin-bottom:10px">车辆有改动只标 <code>pending</code>，定时器每 10 秒扫非 <code>success</code> 的车推到 808；成功后停扫。</p>
      <div class="btns" style="margin:0 0 10px">
        <button id="btnVehicleSyncRun" class="success">立即同步一轮</button>
      </div>
      <table id="tblVehicleSync"><tr><td colspan="2">加载中…</td></tr></table>
    </div>
    <div class="card">
      <h2><span class="dot" id="dotParkAlarm"></span>停车超限报警调度</h2>
      <p class="muted" style="margin-bottom:10px">与历史回放同源：OpenAPI 1202/1105 停车点 <code>stops</code> → 过滤规则车辆 → 时长/围栏命中后写入 808 <code>cesg_park_alarm</code>。</p>
      <div class="btns" style="margin:0 0 10px">
        <button id="btnParkAlarmRun" class="success">立即扫描一轮</button>
        <button id="btnParkAlarmReset" class="ghost">清空游标并重扫窗口</button>
      </div>
      <table id="tblParkAlarm"><tr><td colspan="2">加载中…</td></tr></table>
    </div>
    <div class="card">
      <h2><span class="dot" id="dotFtpUpload"></span>历史录像上传调度</h2>
      <p class="muted" style="margin-bottom:10px">页面点上传只把任务写入队列。调度每 5 秒执行，同时最多 2 辆在线车辆下发上传。熄火、掉线或反复无数据的车整车跳过，不占名额。</p>
      <table id="tblFtpUpload"><tr><td colspan="2">加载中…</td></tr></table>
    </div>
    <div class="card">
      <h2><span class="dot" id="dotDiskCleanup"></span>系统盘自动清理</h2>
      <p class="muted" style="margin-bottom:10px">系统盘占用 ≥ 85% 或剩余不足 8GB 时，自动清理 MySQL binlog。最少保留 2 天，避免把已追上的从库打乱。也可手动立即清理。</p>
      <div class="btns" style="margin:0 0 10px">
        <button id="btnDiskCleanupToggle" class="ghost">加载中…</button>
        <button id="btnDiskCleanupRun" class="success">立即清理</button>
      </div>
      <table id="tblDiskCleanup"><tr><td colspan="2">加载中…</td></tr></table>
    </div>
    <div class="card">
      <h2><span class="dot" id="dotRun"></span>最近一轮执行结果</h2>
      <table id="tblRun"><tr><td colspan="2">暂无</td></tr></table>
    </div>
  </div>

  <div id="panel-anomaly" class="panel">
    <div class="sub" id="anomalyRefreshed">点「立即扫描」检测 GPS 在跑或当天跑过、但 OBD 已停的车辆。</div>
    <div class="btns">
      <button id="btnAnomalyScan" class="success">立即扫描</button>
      <span class="muted" id="anomalySummary"></span>
    </div>
    <div class="card">
      <h2><span class="dot" id="dotAnomaly"></span>OBD 异常车辆</h2>
      <p class="muted" style="margin-bottom:10px">
        GPS 只认 <code>大于 5 且小于 120</code> km/h。两类都会列出：
        ① 近 15 分钟正在跑，但 OBD 超过 15 分钟没收到；
        ② 当天轨迹里出现过正常 GPS 车速，但 OBD 还停在昨天或更早。
      </p>
      <table class="data-table">
        <thead>
          <tr>
            <th>车牌</th><th>设备号</th><th>公司</th>
            <th>GPS车速</th><th>GPS时间</th>
            <th>OBD车速</th><th>OBD时间</th><th>OBD停滞</th><th>说明</th>
          </tr>
        </thead>
        <tbody id="anomalyBody"><tr><td colspan="9">尚未扫描</td></tr></tbody>
      </table>
    </div>
  </div>

  <div id="panel-blocked" class="panel">
    <div class="sub" id="blockedRefreshed">车载有、处理列表没有的主动安全报警。点「扫描近12小时」对照 808 补齐刚才被挡住的记录。</div>
    <div class="btns">
      <button id="btnBlockedScan" class="success">扫描近12小时</button>
      <button id="btnBlockedRefresh" class="ghost">刷新列表</button>
      <span class="muted" id="blockedSummary"></span>
    </div>
    <div class="stat-row" id="blockedStats"></div>
    <div class="card">
      <h2><span class="dot" id="dotBlocked"></span>被挡住的报警</h2>
      <p class="muted" style="margin-bottom:10px">
        未进入平台：无图/视频、未匹配车辆、类型停用或间隔未到。<br>
        待处理看不到：停车接打电话自动误报、证据不足（未满 3 图 + 1 视频）已落在误报查询。
      </p>
      <div class="filters">
        <label>原因
          <select id="blkReason">
            <option value="">全部原因</option>
          </select>
        </label>
        <label>车牌<input id="blkPlate" placeholder="模糊"></label>
        <label>开始时间<input id="blkStart" placeholder="YYYY-MM-DD"></label>
        <label>结束时间<input id="blkEnd" placeholder="YYYY-MM-DD"></label>
      </div>
      <table class="data-table">
        <thead>
          <tr>
            <th>报警时间</th><th>车牌</th><th>公司</th><th>类型</th>
            <th>原因</th><th>图/视频</th><th>车速</th><th>平台</th><th>最近发现</th>
          </tr>
        </thead>
        <tbody id="blockedBody"><tr><td colspan="9">尚未加载</td></tr></tbody>
      </table>
      <div class="pager">
        <button type="button" class="ghost" id="blkPrev">上一页</button>
        <span id="blkPageInfo">—</span>
        <button type="button" class="ghost" id="blkNext">下一页</button>
      </div>
    </div>
  </div>

  <div id="panel-ai" class="panel">
    <div class="sub" id="aiRefreshed">加载中…</div>
    <div class="btns">
      <button id="btnAiToggle" class="success" disabled>加载中…</button>
      <button id="btnAiRun" class="ghost">立即评估一轮</button>
      <button id="btnAiRefresh" class="ghost">刷新统计</button>
    </div>
    <div class="card">
      <h2><span class="dot" id="dotAi"></span>自动 AI 评估调度</h2>
      <p class="muted" style="margin-bottom:10px">独立调度：待处理 + 非OBD超速 + 报警类型过滤可见 + 未AI评估 + 有图/视频证据 → 按处理弹窗同一规则询问模型并落库罚单建议。</p>
      <table id="tblAi"></table>
    </div>
    <div class="card">
      <h2>今日询问模型条数</h2>
      <table id="tblAiToday"><tr><td colspan="2">加载中…</td></tr></table>
    </div>
    <div class="card">
      <h2>最近已评估记录（最新 30 条）</h2>
      <div class="muted" style="margin-bottom:8px">这些已落库，打开处理界面会直接显示 AI 说明，不会再问模型。</div>
      <table class="data-table">
        <thead>
          <tr>
            <th>评估时间</th><th>ID</th><th>车牌</th><th>报警类型</th><th>状态</th><th>罚单建议</th><th>报警时间</th>
          </tr>
        </thead>
        <tbody id="aiRecentBody"><tr><td colspan="7">加载中…</td></tr></tbody>
      </table>
    </div>
    <div class="card">
      <h2>最近一轮结果</h2>
      <table id="tblAiRun"><tr><td colspan="2">暂无</td></tr></table>
    </div>
  </div>

  <div id="panel-alarms" class="panel">
    <div class="card">
      <h2>报警类型</h2>
      <div class="filters">
        <label>类型编码<input id="alCode" placeholder="模糊"></label>
        <label>类型名称<input id="alName" placeholder="模糊"></label>
        <label>状态
          <select id="alStatus">
            <option value="">全部</option>
            <option value="启用">启用</option>
            <option value="停用">停用</option>
          </select>
        </label>
        <label>安全级别
          <select id="alLevel">
            <option value="">全部</option>
            <option value="高">高</option>
            <option value="中">中</option>
            <option value="低">低</option>
          </select>
        </label>
      </div>
      <div class="btns">
        <button id="btnAlQuery">查询</button>
        <button id="btnAlAdd" class="success">新增</button>
        <button id="btnAlReset" class="danger">从 808 重置灌数</button>
        <span class="muted" id="alTotal"></span>
      </div>
      <table class="data-table">
        <thead>
          <tr>
            <th>编码</th><th>名称</th><th>间隔(分)</th><th>状态</th><th>级别</th><th>创建时间</th><th>操作</th>
          </tr>
        </thead>
        <tbody id="alBody"><tr><td colspan="7">加载中…</td></tr></tbody>
      </table>
      <div class="pager">
        <button id="btnAlPrev" class="ghost">上一页</button>
        <span id="alPageInfo">—</span>
        <button id="btnAlNext" class="ghost">下一页</button>
      </div>
    </div>
  </div>

  <div id="panel-map" class="panel">
    <div class="card">
      <h2>地图接口管理</h2>
      <p class="muted" style="margin-bottom:12px">维护高德 Web 端 Key（画地图）与 Web 服务 Key（逆地理/纠偏等），保存后写入本系统数据库。</p>
      <div class="form-grid" id="mapForm">
        <label>服务商</label><input id="mProvider" value="amap" readonly>
        <label>Web端 Key</label><input id="mApiKey" placeholder="高德 JS API Key">
        <label>安全密钥</label><input id="mSecret" type="password" placeholder="可选，JS 安全密钥">
        <label>Web服务 Key</label><input id="mWebKey" placeholder="逆地理、轨迹纠偏等">
        <label>默认缩放</label><input id="mZoom" type="number" min="1" max="20" placeholder="1-20">
        <label>默认经度</label><input id="mLng" placeholder="如 106.55156">
        <label>默认纬度</label><input id="mLat" placeholder="如 29.56301">
        <label>备注</label><textarea id="mRemark" placeholder="可选"></textarea>
      </div>
      <div class="btns" style="margin-top:14px;margin-bottom:0">
        <button id="btnMapSave">保存</button>
        <button id="btnMapReload" class="ghost">重新加载</button>
        <span class="muted" id="mapMsg"></span>
      </div>
    </div>
  </div>

  <div id="panel-sms" class="panel">
    <div class="card">
      <h2><span class="dot" id="dotSms"></span>短信平台接口管理（云 MAS）</h2>
      <p class="muted" style="margin-bottom:12px">
        维护中国移动云 MAS 必需项。未启用、字段不全或平台鉴权失败时，登录页「获取验证码」仅提示无法获取短信，不影响其它功能。
        HTTPS 路径一般为 <code>/sms/submit</code>；HTTP 联调示例可能为 <code>/sms/norsubmit</code>。
      </p>
      <div class="form-grid" id="smsForm">
        <label>启用</label>
        <select id="sEnabled"><option value="0">停用</option><option value="1">启用</option></select>
        <label>接口根地址</label><input id="sBaseUrl" placeholder="https://主机:端口 或 http://112.35.1.155:1992">
        <label>普通短信路径</label><input id="sSubmitPath" placeholder="/sms/submit">
        <label>模板短信路径</label><input id="sTplPath" placeholder="/sms/tmpsubmit">
        <label>企业名称 ecName</label><input id="sEcName" placeholder="云 MAS 企业名称">
        <label>接口账号 apId</label><input id="sApId" placeholder="接口用户名">
        <label>接口密码 secretKey</label><input id="sSecret" type="password" placeholder="接口密码">
        <label>签名编码 sign</label><input id="sSign" placeholder="签名下载中的签名编码">
        <label>扩展码 addSerial</label><input id="sAddSerial" placeholder="精确匹配填空；模糊匹配可填扩展码">
        <label>发送模式</label>
        <select id="sMode">
          <option value="normal">普通短信</option>
          <option value="template">模板短信</option>
        </select>
        <label>模板 ID</label><input id="sTplId" placeholder="模板模式必填">
        <label>内容模板</label><textarea id="sContentTpl" placeholder="普通短信正文，须含 {code}"></textarea>
        <label>验证码有效秒</label><input id="sTtl" type="number" min="60" max="3600" value="300">
        <label>备注</label><textarea id="sRemark" placeholder="可选"></textarea>
        <label>就绪状态</label><div id="sReadyText" class="muted">—</div>
      </div>
      <div class="btns" style="margin-top:14px;margin-bottom:0">
        <button id="btnSmsSave">保存</button>
        <button id="btnSmsReload" class="ghost">重新加载</button>
        <input id="sTestPhone" placeholder="试发手机号" style="min-width:160px">
        <button id="btnSmsTest" class="ghost">试发一条</button>
        <span class="muted" id="smsMsg"></span>
      </div>
    </div>
  </div>

  <div id="panel-aiapi" class="panel">
    <div class="card">
      <h2><span class="dot" id="dotAiApi"></span>AI 接口管理（Agent Worker）</h2>
      <p class="muted" style="margin-bottom:12px">
        维护对话、知识库、违章判定所用的 Agent Worker 地址与 API Key。保存在数据表 <code>agent_worker_config</code>，不写 .env。
        公司名会作为 <code>x-company</code> 请求头（自动 URL 编码）。视频违章判定建议超时 600 秒。
      </p>
      <div class="form-grid" id="aiApiForm">
        <label>启用</label>
        <select id="awEnabled"><option value="1">启用</option><option value="0">停用</option></select>
        <label>接口根地址</label><input id="awBaseUrl" placeholder="http://主机:端口">
        <label>API Key</label><input id="awApiKey" type="password" placeholder="Bearer Token">
        <label>默认公司 x-company</label><input id="awCompany" placeholder="三峰城服">
        <label>普通超时(秒)</label><input id="awTimeout" type="number" min="5" max="600" value="60">
        <label>视频超时(秒)</label><input id="awVideoTimeout" type="number" min="30" max="3600" value="600">
        <label>备注</label><textarea id="awRemark" placeholder="可选"></textarea>
        <label>就绪状态</label><div id="awReadyText" class="muted">—</div>
      </div>
      <div class="btns" style="margin-top:14px;margin-bottom:0">
        <button id="btnAiApiSave">保存</button>
        <button id="btnAiApiReload" class="ghost">重新加载</button>
        <button id="btnAiApiTest" class="ghost">测试连通</button>
        <span class="muted" id="aiApiMsg"></span>
      </div>
    </div>
  </div>

  <div id="panel-faultcode" class="panel">
    <div class="card">
      <h2>车辆故障码</h2>
      <p class="muted" style="margin-bottom:12px">
        数据写在 808 库 <code>jt808.vehicle_fault_code</code>，不进 CESG。实时监控用故障码对照「故障内容」，也给大模型使用。
        上传 Excel 只需四列：底盘号（或底盘型号）、发动机号（或发动机型号）、故障码、故障内容。底盘号、发动机号、故障码都相同则覆盖该条，否则追加。
      </p>
      <div class="btns">
        <input id="fcFile" type="file" accept=".xlsx,application/vnd.openxmlformats-officedocument.spreadsheetml.sheet">
        <button id="btnFcUpload" class="success" type="button">上传导入</button>
        <button id="btnFcReload" class="ghost" type="button">刷新</button>
        <span class="muted" id="fcMsg"></span>
      </div>
      <div class="filters">
        <label>关键字<input id="fcKeyword" placeholder="故障码 / 故障内容 / 底盘 / 发动机"></label>
        <button id="btnFcQuery" type="button">查询</button>
      </div>
      <table class="data-table">
        <thead>
          <tr>
            <th>底盘号</th><th>发动机号</th><th>故障码</th><th>故障内容</th>
          </tr>
        </thead>
        <tbody id="fcBody"><tr><td colspan="5">加载中…</td></tr></tbody>
      </table>
      <div class="pager">
        <button id="btnFcPrev" class="ghost" type="button">上一页</button>
        <span id="fcPageInfo">—</span>
        <button id="btnFcNext" class="ghost" type="button">下一页</button>
      </div>
    </div>
  </div>
</div>

<div class="modal-mask show" id="opsGate">
  <div class="modal">
    <h3>后台运维登录</h3>
    <p class="muted" style="margin-bottom:14px">必须输入 admin 密码。前台登录不能代替本页验证。</p>
    <div class="form-grid">
      <label>用户名</label><input value="admin" readonly>
      <label>密码</label><input id="opsPwd" type="password" placeholder="请输入 admin 密码" autocomplete="current-password">
    </div>
    <div class="btns" style="margin-bottom:0">
      <button id="btnOpsUnlock" type="button">进入</button>
      <span class="muted" id="opsGateErr"></span>
    </div>
  </div>
</div>

<div class="modal-mask" id="alModal">
  <div class="modal">
    <h3 id="alModalTitle">新增报警类型</h3>
    <div class="form-grid">
      <label>类型编码</label><input id="fCode" readonly placeholder="自动生成">
      <label>类型名称</label><input id="fName" placeholder="必填">
      <label>最小间隔(分)</label><input id="fInterval" type="number" min="0" value="30">
      <label>状态</label>
      <select id="fStatus"><option value="启用">启用</option><option value="停用">停用</option></select>
      <label>安全级别</label>
      <select id="fLevel"><option value="高">高</option><option value="中" selected>中</option><option value="低">低</option></select>
    </div>
    <div class="btns" style="margin-bottom:0">
      <button id="btnAlSave">保存</button>
      <button id="btnAlCancel" class="ghost">取消</button>
    </div>
  </div>
</div>

<script>
const $ = (id) => document.getElementById(id);
const esc = (s) => String(s ?? "").replace(/[&<>"]/g, (c) => ({"&":"&amp;","<":"&lt;",">":"&gt;",'"':"&quot;"}[c]));
const row = (k, v, cls) => `<tr><td>${esc(k)}</td><td class="${cls||""}">${v}</td></tr>`;

let opsToken = sessionStorage.getItem("obd_ops_token_v2") || "";
let opsReady = false;

function showOpsGate(msg) {
  opsReady = false;
  $("opsGate").classList.add("show");
  if (msg) $("opsGateErr").textContent = msg;
  setTimeout(() => $("opsPwd").focus(), 50);
}

function hideOpsGate() {
  $("opsGate").classList.remove("show");
  $("opsGateErr").textContent = "";
  $("opsPwd").value = "";
}

function opsApiUrl(url) {
  // 8100 直连走 /api；443 上 /api 是 808，运维接口必须走 /cmapi → CESG
  if (location.port === "8100") return url;
  if (url.indexOf("/api/") === 0) return "/cmapi/" + url.slice(5);
  return url;
}

function authFetch(url, opts) {
  opts = opts || {};
  const headers = Object.assign({}, opts.headers || {});
  if (opsToken) headers["X-Ops-Token"] = opsToken;
  return fetch(opsApiUrl(url), Object.assign({}, opts, { credentials: "include", headers }));
}

let schedRunning = false;
let alPage = 1;
const alPageSize = 20;
let alEditingId = null;
let statusTimer = null;

document.querySelectorAll(".tabs button").forEach((btn) => {
  btn.onclick = () => {
    document.querySelectorAll(".tabs button").forEach((b) => b.classList.toggle("active", b === btn));
    document.querySelectorAll(".panel").forEach((p) => p.classList.remove("active"));
    const panel = $("panel-" + btn.dataset.tab);
    if (panel) panel.classList.add("active");
    if (btn.dataset.tab === "alarms") loadAlarms();
    if (btn.dataset.tab === "faultcode") loadFaultCodes();
    if (btn.dataset.tab === "map") loadMapConfig();
    if (btn.dataset.tab === "sms") loadSmsConfig();
    if (btn.dataset.tab === "aiapi") loadAiApiConfig();
    if (btn.dataset.tab === "status") loadStatus();
    if (btn.dataset.tab === "anomaly") loadAnomaly();
    if (btn.dataset.tab === "blocked") loadBlocked();
    if (btn.dataset.tab === "ai") loadAiStatus();
  };
});

function renderToggleBtn() {
  const btn = $("btnToggle");
  btn.disabled = false;
  if (schedRunning) {
    btn.className = "danger";
    btn.textContent = "停止定时调度";
  } else {
    btn.className = "success";
    btn.textContent = "启动定时调度";
  }
}

function renderStatus(data) {
  const s = data.scheduler || {};
  schedRunning = !!s.running;
  renderToggleBtn();
  $("dotSched").className = "dot " + (s.running ? "ok" : "bad");
  $("tblSched").innerHTML =
    row("运行说明", "服务启动后默认自动运行；多进程下以共享开关为准，刷新不应再在运行中/已停止之间跳") +
    row("循环运行中", s.running ? '<span class="okc">运行中</span>' : '<span class="err">已停止</span>') +
    row("检测间隔", esc(s.interval_seconds) + " 秒") +
    row("Redis 目标", esc(s.redis)) +
    row("最低处理时速", esc(s.min_speed_kmh) + " km/h") +
    row("最高处理时速", esc(s.max_speed_kmh) + " km/h（超过按误报）") +
    row("超速防抖时长", esc(s.debounce_seconds == null ? 5 : s.debounce_seconds) + " 秒（连续超速达到后才报警）") +
    row("轨迹纠偏", '<span class="okc">已启用（高德 GraspRoad）</span>') +
    row("JT808 定位接口", data.jt808_openapi_configured ? '<span class="okc">已配置</span>' : '<span class="err">未配置（无法取车辆坐标）</span>') +
    row("最近执行时间", esc(s.last_run_at || "从未执行"));
  renderSync(data.violation_sync || {});
  renderFuelSync(data.obd_fuel_sync || {});
  renderParkAlarm(data.park_alarm_scheduler || {});
  renderFtpUpload(data.ftp_upload || {});
  renderDiskCleanup(data.disk_cleanup || {});
  renderVehicleSync(data.vehicle_jt808_sync || {});
    renderRun(s.last_result, s.last_error);
  const deb = $("debounceSec");
  if (deb && document.activeElement !== deb && s.debounce_seconds != null) deb.value = s.debounce_seconds;
}

function renderVehicleSync(vs) {
  const sch = vs.scheduler || {};
  const pending = vs.pending;
  const success = vs.success;
  const total = vs.total;
  let dot = "bad";
  if (sch.running && (pending === 0 || pending == null)) dot = "ok";
  else if (sch.running) dot = "warn";
  $("dotVehicleSync").className = "dot " + dot;
  const lr = sch.last_result || {};
  let html =
    row("车辆总数", `<b>${esc(total == null ? "—" : total)}</b> 台`) +
    row("尚未同步", `<b>${esc(pending == null ? "—" : pending)}</b> 台（pending，定时器还在扫）`) +
    row("已同步成功", `<b>${esc(success == null ? "—" : success)}</b> 台（success，不再扫）`) +
    row("调度启用", sch.enabled ? '<span class="okc">已启用</span>' : '<span class="err">已关闭</span>') +
    row("循环运行中", sch.running ? '<span class="okc">运行中</span>' : '<span class="err">已停止</span>') +
    row("扫描间隔", esc(sch.interval_seconds) + " 秒") +
    row("每轮最多", esc(sch.batch_size) + " 台") +
    row("最近执行时间", esc(sch.last_run_at || "从未执行")) +
    row("最近一轮", `扫 ${esc(lr.scanned ?? "—")} / 成功 ${esc(lr.success ?? "—")} / 失败 ${esc(lr.failed ?? "—")} / 剩余约 ${esc(lr.pending_left ?? "—")}`);
  if (sch.last_error || vs.error) {
    html += row("说明", `<span class="err">${esc(sch.last_error || vs.error)}</span>`);
  }
  if (lr.errors && lr.errors.length) {
    html += row("最近失败样例", `<pre>${esc(lr.errors.join("\\n"))}</pre>`);
  }
  $("tblVehicleSync").innerHTML = html;
}

function renderParkAlarm(ps) {
  const m = ps.jt808_mirror || {};
  const mysqlOk = !!m.mysql_ok;
  const exists = !!m.table_exists;
  let dot = "bad";
  if (ps.running && mysqlOk && exists) dot = "ok";
  else if (ps.running || mysqlOk) dot = "warn";
  $("dotParkAlarm").className = "dot " + dot;
  const lr = ps.last_result || {};
  let html =
    row("启用配置", ps.enabled ? '<span class="okc">已启用</span>' : '<span class="err">已关闭</span>') +
    row("循环运行中", ps.running ? '<span class="okc">运行中</span>' : '<span class="err">已停止</span>') +
    row("扫描间隔", esc(ps.interval_seconds) + " 秒") +
    row("无游标回看", esc(ps.lookback_hours) + " 小时") +
    row("JT808 OpenAPI", ps.jt808_openapi_configured ? '<span class="okc">已配置</span>' : '<span class="err">未配置</span>') +
    row("808 表名", esc(m.table || "cesg_park_alarm")) +
    row("808 MySQL", mysqlOk ? '<span class="okc">正常</span>' : '<span class="err">不可用</span>') +
    row("表是否存在", exists ? '<span class="okc">已存在</span>' : '<span class="err">尚未创建（首写时建表）</span>') +
    row("808 表记录数", `<b>${esc(m.row_count == null ? "—" : m.row_count)}</b> 条`) +
    row("最近执行时间", esc(ps.last_run_at || "从未执行")) +
    row("最近入库", `<b>${esc(lr.inserted ?? "—")}</b> 条 / 拉取 ${esc(lr.pulled ?? "—")} / 超限 ${esc(lr.over_limit ?? "—")} / 围栏命中 ${esc(lr.fence_hits ?? "—")}`) +
    row("过滤明细", `无围栏 ${esc(lr.skipped_no_fence ?? "—")} / 无坐标 ${esc(lr.skipped_no_coord ?? "—")} / 过短 ${esc(lr.skipped_short ?? "—")} / 游标跳过 ${esc(lr.skipped_cursor ?? "—")}`);
  if (ps.last_error || m.error) {
    html += row("说明", `<span class="err">${esc(ps.last_error || m.error)}</span>`);
  }
  $("tblParkAlarm").innerHTML = html;
}

function renderFtpUpload(info) {
  const ps = info.running || {};
  const counts = info.counts || {};
  const queued = (counts.queued || {}).tasks || 0;
  const uploading = (counts.uploading || {}).tasks || 0;
  const done = (counts.done || {}).tasks || 0;
  const cars = (counts.uploading || {}).cars || 0;
  let dot = "bad";
  if (ps.running && !ps.last_error) dot = "ok";
  else if (ps.running) dot = "warn";
  const el = $("dotFtpUpload");
  if (el) el.className = "dot " + dot;
  const box = $("tblFtpUpload");
  if (!box) return;
  let html =
    row("循环运行中", ps.running ? '<span class="okc">运行中</span>' : '<span class="err">已停止</span>') +
    row("扫描间隔", esc(ps.interval_seconds || 5) + " 秒") +
    row("同时上传车辆上限", `<b>${esc(ps.max_active_cars || 2)}</b> 辆在线车辆`) +
    row("连点保护", esc(ps.click_gap_seconds || 15) + " 秒内重复点击不重复入库") +
    row("排队段数", `<b>${esc(queued)}</b>`) +
    row("正在上传段数", `<b>${esc(uploading)}</b> / ${esc(cars)} 辆车`) +
    row("已完成段数", `<b>${esc(done)}</b>`) +
    row("最近执行时间", esc(ps.last_run_at || "尚未执行"));
  if (ps.last_error) html += row("说明", `<span class="err">${esc(ps.last_error)}</span>`);
  box.innerHTML = html;
}

let diskCleanupRunning = false;

function renderDiskCleanup(info) {
  const disk = info.disk || {};
  const binlog = info.binlog || {};
  diskCleanupRunning = !!info.running;
  const low = !!disk.low;
  let dot = "bad";
  if (info.running && !low && !info.last_error) dot = "ok";
  else if (info.running) dot = "warn";
  const el = $("dotDiskCleanup");
  if (el) el.className = "dot " + dot;
  const btn = $("btnDiskCleanupToggle");
  if (btn) {
    btn.disabled = false;
    if (diskCleanupRunning) {
      btn.className = "danger";
      btn.textContent = "停止自动清理";
    } else {
      btn.className = "success";
      btn.textContent = "启动自动清理";
    }
  }
  const box = $("tblDiskCleanup");
  if (!box) return;
  let html =
    row("循环运行中", info.running ? '<span class="okc">运行中</span>' : '<span class="err">已停止</span>') +
    row("检查间隔", esc(info.interval_seconds || 120) + " 秒") +
    row("触发条件", "占用 ≥ " + esc(info.threshold_used_pct || 85) + "% 或剩余 < " + esc(info.threshold_free_h || "8.0 GB")) +
    row("最少保留", esc(info.min_keep_days || 2) + " 天 binlog") +
    row("系统盘", esc(disk.path || "/") + "　" + (low ? '<span class="err">空间偏紧</span>' : '<span class="okc">正常</span>')) +
    row("容量", esc(disk.used_h || "—") + " / " + esc(disk.total_h || "—") + "（已用 " + esc(disk.used_pct ?? "—") + "%，剩余 " + esc(disk.free_h || "—") + "）") +
    row("MySQL binlog", (binlog.enabled === false ? "未启用" : ("<b>" + esc(binlog.count ?? info.last_binlog_count ?? "—") + "</b> 个，" + esc(binlog.bytes_h || info.last_binlog_h || "—")))) +
    row("最近执行", esc(info.last_run_at || "尚未执行")) +
    row("最近动作", esc(info.last_action || "—"));
  if (info.last_error) html += row("说明", `<span class="err">${esc(info.last_error)}</span>`);
  if (binlog.error) html += row("binlog", `<span class="err">${esc(binlog.error)}</span>`);
  box.innerHTML = html;
}

function renderSync(vs) {
  const m = vs.jt808_mirror || {};
  const mysqlOk = !!m.mysql_ok;
  const exists = !!m.table_exists;
  let dot = "bad";
  if (mysqlOk && exists) dot = "ok";
  else if (mysqlOk) dot = "warn";
  $("dotSync").className = "dot " + dot;
  let html =
    row("本地安全报警表", `<b>${esc(vs.local_vehicle_violation_count ?? "—")}</b> 条（CESG vehicle_violation）`) +
    row("808 镜像表名", esc(m.table || "cesg_vehicle_violation")) +
    row("808 MySQL", esc(m.mysql_target || "—")) +
    row("MySQL 连接", mysqlOk ? '<span class="okc">正常</span>' : '<span class="err">不可用</span>') +
    row("表是否存在", exists ? '<span class="okc">已存在</span>' : '<span class="err">尚未创建</span>') +
    row("808 表记录数", `<b>${esc(m.row_count == null ? "—" : m.row_count)}</b> 条`);
  if (m.error) html += row("说明", `<span class="err">${esc(m.error)}</span>`);
  $("tblSync").innerHTML = html;
}

function renderFuelSync(fs) {
  const m = fs.jt808_mirror || {};
  const mysqlOk = !!m.mysql_ok;
  const exists = !!m.table_exists;
  let dot = "bad";
  if (mysqlOk && exists) dot = "ok";
  else if (mysqlOk) dot = "warn";
  $("dotFuelSync").className = "dot " + dot;
  let html =
    row("本地日油耗表", `<b>${esc(fs.local_obd_fuel_daily_count ?? "—")}</b> 条（CESG obd_fuel_daily）`) +
    row("808 镜像表名", esc(m.table || "cesg_obd_fuel_daily")) +
    row("808 MySQL", esc(m.mysql_target || "—")) +
    row("MySQL 连接", mysqlOk ? '<span class="okc">正常</span>' : '<span class="err">不可用</span>') +
    row("表是否存在", exists ? '<span class="okc">已存在</span>' : '<span class="err">尚未创建</span>') +
    row("808 表记录数", `<b>${esc(m.row_count == null ? "—" : m.row_count)}</b> 条`) +
    row("同步时机", "Redis 油车 OBD 写入 / 报表回填后即时 upsert");
  if (m.error) html += row("说明", `<span class="err">${esc(m.error)}</span>`);
  $("tblFuelSync").innerHTML = html;
}

function renderRun(r, err) {
  if (!r) {
    $("dotRun").className = "dot";
    $("tblRun").innerHTML = row("结果", err ? `<span class="err">${esc(err)}</span>` : "暂无");
    return;
  }
  const bad = r.error;
  $("dotRun").className = "dot " + (bad ? "bad" : "ok");
  let html =
    row("扫描 OBD Key 数", esc(r.scanned_keys)) +
    row("成功解析", esc(r.parsed)) +
    row("低速跳过(≤阈值)", esc(r.skipped_low_speed)) +
    row("数据过期跳过", esc(r.skipped_stale)) +
    row("未关联车辆", esc(r.skipped_no_vehicle)) +
    row("无坐标跳过", esc(r.skipped_no_position)) +
    row("无适用规则", esc(r.skipped_no_rule)) +
    row("完成规则判定", esc(r.checked)) +
    row("轨迹纠偏成功", esc(r.grasp_road_corrected ?? 0)) +
    row("轨迹纠偏回落", esc(r.grasp_road_fallback ?? 0)) +
    row("新增违章", `<b>${esc(r.violations_inserted)}</b> 条`);
  if (bad) html += row("错误", `<span class="err">${esc(bad)}</span>`);
  if (r.detail && r.detail.length) {
    html += row("违章明细", `<pre>${esc(JSON.stringify(r.detail, null, 2))}</pre>`);
  }
  $("tblRun").innerHTML = html;
}

function renderPing(p) {
  $("dotRedis").className = "dot " + (p.connected ? "ok" : "bad");
  let html =
    row("目标", esc(p.target)) +
    row("连接", p.connected ? `<span class="okc">成功（PING ${esc(p.ping_ms)} ms）</span>` : `<span class="err">失败</span>`);
  if (p.error) html += row("错误", `<span class="err">${esc(p.error)}</span>`);
  if (p.connected) {
    html += row("OBD Key 数量", esc(p.obd_key_count));
    if (p.sample_keys && p.sample_keys.length) html += row("Key 样例", esc(p.sample_keys.join("、")));
    if (p.sample_parsed) html += row("解析结果", `<pre>${esc(JSON.stringify(p.sample_parsed, null, 2))}</pre>`);
  }
  $("tblRedis").innerHTML = html;
  if (p.sample_payload) {
    $("sampleWrap").style.display = "";
    $("samplePayload").textContent = p.sample_payload;
  } else {
    $("sampleWrap").style.display = "none";
  }
}

function renderAnomaly(data) {
  const items = data.items || [];
  const n = data.anomaly_count != null ? data.anomaly_count : items.length;
  $("dotAnomaly").className = "dot " + (n > 0 ? "warn" : "ok");
  $("anomalySummary").innerHTML =
    "此刻行驶 " + esc(data.gps_moving_count ?? 0) +
    " · 当天另有轨迹 " + esc(data.today_gps_moving_count ?? 0) +
    " · OBD 异常 <b>" + esc(n) + "</b> 台（5&lt;GPS&lt;120；OBD≥" +
    esc(data.stale_minutes ?? 15) + "分钟或停在昨天以前）";
  $("anomalyRefreshed").textContent = "扫描于 " + (data.now || new Date().toLocaleString());
  if (!items.length) {
    $("anomalyBody").innerHTML = '<tr><td colspan="9" class="okc">当前没有符合条件的 OBD 异常车辆</td></tr>';
    return;
  }
  $("anomalyBody").innerHTML = items.map((r) => {
    const lag = r.obd_age_minutes == null ? "从未收到" : (esc(r.obd_age_minutes) + " 分钟");
    return "<tr>" +
      "<td>" + esc(r.plate_no) + "</td>" +
      "<td>" + esc(r.device_no) + "</td>" +
      "<td>" + esc(r.company_name || "—") + "</td>" +
      "<td>" + esc(r.gps_speed_kmh) + "</td>" +
      "<td>" + esc(r.gps_time || "—") + "</td>" +
      "<td>" + (r.obd_speed_kmh == null ? "—" : esc(r.obd_speed_kmh)) + "</td>" +
      "<td>" + esc(r.obd_time || "—") + "</td>" +
      "<td>" + lag + "</td>" +
      "<td>" + esc(r.reason || "") + "</td>" +
      "</tr>";
  }).join("");
}

async function loadAnomaly() {
  const btn = $("btnAnomalyScan");
  if (btn) { btn.disabled = true; btn.textContent = "扫描中…"; }
  $("anomalyBody").innerHTML = '<tr><td colspan="9">扫描中…</td></tr>';
  $("anomalySummary").textContent = "";
  try {
    const res = await authFetch("/api/obd-speed-check/obd-anomaly");
    if (res.status === 401) { showOpsGate("请输入 admin 密码"); return; }
    const data = await res.json();
    if (!res.ok) throw new Error((data && data.detail) || "扫描失败");
    renderAnomaly(data);
  } catch (e) {
    $("dotAnomaly").className = "dot bad";
    $("anomalyRefreshed").textContent = "扫描失败：" + e;
    $("anomalyBody").innerHTML = '<tr><td colspan="9" class="err">' + esc(e.message || e) + "</td></tr>";
  }
  if (btn) { btn.disabled = false; btn.textContent = "立即扫描"; }
}

let blkPage = 1;
const blkPageSize = 50;
let blkReasonsLoaded = false;

function blockedQuery() {
  const q = new URLSearchParams();
  q.set("page", String(blkPage));
  q.set("page_size", String(blkPageSize));
  const reason = ($("blkReason").value || "").trim();
  const plate = ($("blkPlate").value || "").trim();
  const start = ($("blkStart").value || "").trim();
  const end = ($("blkEnd").value || "").trim();
  if (reason) q.set("reason", reason);
  if (plate) q.set("plate_no", plate);
  if (start) q.set("start_time", start);
  if (end) q.set("end_time", end);
  return q.toString();
}

function renderBlockedStats(data) {
  const parts = [];
  parts.push('<div class="stat-pill">全部记录<b>' + esc(data.total) + "</b></div>");
  parts.push('<div class="stat-pill">近 ' + esc(data.recent_hours) + " 小时<b>" + esc(data.recent_count) + "</b></div>");
  parts.push('<div class="stat-pill">未进平台<b>' + esc(data.not_on_platform) + "</b></div>");
  (data.by_reason || []).slice(0, 6).forEach((r) => {
    parts.push('<div class="stat-pill">' + esc(r.label) + "<b>" + esc(r.count) + "</b></div>");
  });
  $("blockedStats").innerHTML = parts.join("");
}

function renderBlockedList(data) {
  if (!blkReasonsLoaded && data.reasons) {
    const sel = $("blkReason");
    const cur = sel.value;
    sel.innerHTML = '<option value="">全部原因</option>' + data.reasons.map((r) =>
      '<option value="' + esc(r.code) + '">' + esc(r.label) + "</option>"
    ).join("");
    sel.value = cur;
    blkReasonsLoaded = true;
  }
  const items = data.items || [];
  $("blockedSummary").textContent = "共 " + (data.total || 0) + " 条";
  $("dotBlocked").className = "dot " + (data.total ? "warn" : "ok");
  $("blkPageInfo").textContent = "第 " + data.page + " 页 / 每页 " + data.page_size + " / 共 " + data.total;
  $("blkPrev").disabled = data.page <= 1;
  $("blkNext").disabled = data.page * data.page_size >= data.total;
  if (!items.length) {
    $("blockedBody").innerHTML = '<tr><td colspan="9">没有被挡住的记录。可点「扫描近12小时」对照 808。</td></tr>';
    return;
  }
  $("blockedBody").innerHTML = items.map((r) => {
    const vis = r.visible_on_platform
      ? '<span class="tag tag-hide">仅误报可见</span>'
      : '<span class="tag tag-out">未进平台</span>';
    return "<tr>" +
      "<td>" + esc(r.alarm_time || "—") + "</td>" +
      "<td>" + esc(r.plate_no || "—") + "</td>" +
      "<td>" + esc(r.company_name || "—") + "</td>" +
      "<td>" + esc(r.violation_type_name || "—") + "</td>" +
      "<td>" + esc(r.reason_text || r.reason_code || "") + "</td>" +
      "<td>" + esc(r.image_count) + " / " + esc(r.video_count) + "</td>" +
      "<td>" + (r.speed == null ? "—" : esc(r.speed)) + "</td>" +
      "<td>" + vis + "</td>" +
      "<td>" + esc(r.last_seen_at || "—") + "</td>" +
      "</tr>";
  }).join("");
}

async function loadBlocked() {
  $("blockedBody").innerHTML = '<tr><td colspan="9">加载中…</td></tr>';
  try {
    const [listRes, statRes] = await Promise.all([
      authFetch("/api/obd-speed-check/alarm-blocked?" + blockedQuery()),
      authFetch("/api/obd-speed-check/alarm-blocked/stats?hours=24"),
    ]);
    if (listRes.status === 401 || statRes.status === 401) { showOpsGate("请输入 admin 密码"); return; }
    const listData = await listRes.json();
    const statData = await statRes.json();
    if (!listRes.ok) throw new Error((listData && listData.detail) || "加载失败");
    renderBlockedList(listData);
    if (statRes.ok) renderBlockedStats(statData);
    $("blockedRefreshed").textContent = "刷新于 " + new Date().toLocaleString();
  } catch (e) {
    $("dotBlocked").className = "dot bad";
    $("blockedRefreshed").textContent = "加载失败：" + e;
    $("blockedBody").innerHTML = '<tr><td colspan="9" class="err">' + esc(e.message || e) + "</td></tr>";
  }
}

async function scanBlocked() {
  const btn = $("btnBlockedScan");
  btn.disabled = true;
  btn.textContent = "扫描中…";
  $("blockedSummary").textContent = "正在对照 808…";
  try {
    const res = await authFetch("/api/obd-speed-check/alarm-blocked/scan?hours=12", { method: "POST" });
    if (res.status === 401) { showOpsGate("请输入 admin 密码"); return; }
    const data = await res.json();
    if (!res.ok) throw new Error((data && data.detail) || "扫描失败");
    $("blockedSummary").textContent = "扫描完成：808 " + esc(data["808_total"]) +
      " / 本页拉取 " + esc(data.fetched) +
      " / 新记 " + esc(data.recorded) +
      " / 已在平台 " + esc(data.already_in);
    blkPage = 1;
    await loadBlocked();
  } catch (e) {
    $("blockedSummary").textContent = "";
    alert("扫描失败：" + (e.message || e));
  }
  btn.disabled = false;
  btn.textContent = "扫描近12小时";
}

$("btnBlockedScan").onclick = scanBlocked;
$("btnBlockedRefresh").onclick = () => { blkPage = 1; loadBlocked(); };
$("blkPrev").onclick = () => { if (blkPage > 1) { blkPage -= 1; loadBlocked(); } };
$("blkNext").onclick = () => { blkPage += 1; loadBlocked(); };
["blkReason", "blkPlate", "blkStart", "blkEnd"].forEach((id) => {
  $(id).addEventListener("change", () => { blkPage = 1; loadBlocked(); });
});
$("blkPlate").addEventListener("keydown", (ev) => {
  if (ev.key === "Enter") { ev.preventDefault(); blkPage = 1; loadBlocked(); }
});

async function loadStatus() {
  try {
    const res = await authFetch("/api/obd-speed-check/status");
    if (res.status === 401) { showOpsGate("请输入 admin 密码"); return; }
    renderStatus(await res.json());
    $("refreshed").textContent = "状态刷新于 " + new Date().toLocaleString() + "（每 15 秒自动刷新）";
  } catch (e) {
    $("refreshed").textContent = "状态接口请求失败：" + e;
  }
}

$("btnToggle").onclick = async () => {
  const btn = $("btnToggle");
  btn.disabled = true;
  btn.textContent = schedRunning ? "停止中…" : "启动中…";
  try {
    const res = await authFetch(schedRunning ? "/api/obd-speed-check/stop" : "/api/obd-speed-check/start", { method: "POST" });
    const data = await res.json();
    schedRunning = !!(data.scheduler && data.scheduler.running);
  } catch (e) {
    alert("操作失败：" + e);
  }
  renderToggleBtn();
  loadStatus();
};

$("btnDebounce").onclick = async () => {
  const btn = $("btnDebounce");
  const msg = $("debounceMsg");
  const seconds = Number($("debounceSec").value);
  if (!Number.isFinite(seconds) || seconds < 0 || seconds > 300) {
    msg.textContent = "请填写 0 到 300 之间的秒数";
    return;
  }
  btn.disabled = true;
  try {
    const res = await authFetch("/api/obd-speed-check/debounce", {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ seconds: Math.round(seconds) }),
    });
    const data = await res.json();
    if (!res.ok || !data.ok) {
      msg.textContent = "保存失败：" + (data.detail || res.status);
      return;
    }
    msg.textContent = "已保存，当前防抖 " + data.debounce_seconds + " 秒";
  } catch (e) {
    msg.textContent = "保存失败：" + e;
  }
  btn.disabled = false;
  loadStatus();
};

$("btnAnomalyScan").onclick = () => loadAnomaly();

$("btnPing").onclick = async () => {
  const btn = $("btnPing");
  btn.disabled = true; btn.textContent = "连接中…";
  try {
    const res = await authFetch("/api/obd-speed-check/ping");
    renderPing((await res.json()).redis || {});
  } catch (e) {
    renderPing({ connected: false, error: String(e), target: "-" });
  }
  btn.disabled = false; btn.textContent = "测试 Redis 连接";
};

$("btnRun").onclick = async () => {
  const btn = $("btnRun");
  btn.disabled = true; btn.textContent = "执行中…";
  try {
    const res = await authFetch("/api/obd-speed-check/run-once", { method: "POST" });
    const data = await res.json();
    renderRun(data.result, data.result && data.result.error);
  } catch (e) {
    renderRun(null, String(e));
  }
  btn.disabled = false; btn.textContent = "立即执行一轮检测";
  loadStatus();
};

$("btnFuelSync").onclick = async () => {
  const btn = $("btnFuelSync");
  btn.disabled = true; btn.textContent = "同步中…";
  try {
    const data = await apiJson("/api/obd-speed-check/sync-obd-fuel", { method: "POST" });
    alert("同步完成：写入 " + (data.upserted ?? 0) + " 条，808 现有 " + (data.row_count ?? "—") + " 条");
  } catch (e) {
    alert("同步失败：" + e);
  }
  btn.disabled = false; btn.textContent = "立即全量同步到 808";
  loadStatus();
};

$("btnVehicleSyncRun").onclick = async () => {
  const btn = $("btnVehicleSyncRun");
  btn.disabled = true; btn.textContent = "同步中…";
  try {
    const data = await apiJson("/api/obd-speed-check/vehicle-sync/run-once", { method: "POST" });
    const r = data.result || {};
    alert(
      "本轮完成：扫 " + (r.scanned ?? 0) +
      "，成功 " + (r.success ?? 0) +
      "，失败 " + (r.failed ?? 0) +
      "，还剩 " + (data.pending ?? r.pending_left ?? "—") + " 台未同步"
    );
  } catch (e) {
    alert("同步失败：" + e);
  }
  btn.disabled = false; btn.textContent = "立即同步一轮";
  loadStatus();
};

$("btnDiskCleanupToggle").onclick = async () => {
  const btn = $("btnDiskCleanupToggle");
  btn.disabled = true;
  btn.textContent = diskCleanupRunning ? "停止中…" : "启动中…";
  try {
    await apiJson(
      diskCleanupRunning ? "/api/obd-speed-check/disk-cleanup/stop" : "/api/obd-speed-check/disk-cleanup/start",
      { method: "POST" }
    );
  } catch (e) {
    alert("操作失败：" + e);
  }
  loadStatus();
};

$("btnDiskCleanupRun").onclick = async () => {
  const btn = $("btnDiskCleanupRun");
  btn.disabled = true; btn.textContent = "清理中…";
  try {
    const data = await apiJson("/api/obd-speed-check/disk-cleanup/run-once", { method: "POST" });
    const r = data.result || {};
    alert(r.action || "已执行");
  } catch (e) {
    alert("清理失败：" + e);
  }
  btn.disabled = false; btn.textContent = "立即清理";
  loadStatus();
};

$("btnParkAlarmRun").onclick = async () => {
  const btn = $("btnParkAlarmRun");
  btn.disabled = true; btn.textContent = "扫描中…";
  try {
    const data = await apiJson("/api/obd-speed-check/park-alarm/run-once", { method: "POST" });
    const r = data.result || {};
    alert(
      "扫描完成：入库 " + (r.inserted ?? 0) +
      "，拉取 " + (r.pulled ?? 0) +
      "，超限 " + (r.over_limit ?? 0) +
      "，围栏命中 " + (r.fence_hits ?? 0) +
      "，无围栏 " + (r.skipped_no_fence ?? 0) +
      "，无坐标 " + (r.skipped_no_coord ?? 0)
    );
  } catch (e) {
    alert("扫描失败：" + e);
  }
  btn.disabled = false; btn.textContent = "立即扫描一轮";
  loadStatus();
};

$("btnParkAlarmReset").onclick = async () => {
  if (!confirm("清空停车扫描游标后，将按回看窗口重新拉取 1240。确定？")) return;
  const btn = $("btnParkAlarmReset");
  btn.disabled = true; btn.textContent = "处理中…";
  try {
    const reset = await apiJson("/api/obd-speed-check/park-alarm/reset-cursors", { method: "POST" });
    const data = await apiJson("/api/obd-speed-check/park-alarm/run-once", { method: "POST" });
    const r = data.result || {};
    alert(
      "已清空游标 " + (reset.deleted ?? 0) + " 条，重扫入库 " + (r.inserted ?? 0) +
      "，拉取 " + (r.pulled ?? 0) +
      "，围栏命中 " + (r.fence_hits ?? 0) +
      "，无围栏 " + (r.skipped_no_fence ?? 0)
    );
  } catch (e) {
    alert("重扫失败：" + e);
  }
  btn.disabled = false; btn.textContent = "清空游标并重扫窗口";
  loadStatus();
};

async function apiJson(url, opts) {
  const res = await authFetch(url, opts);
  const data = await res.json().catch(() => ({}));
  if (res.status === 401) {
    showOpsGate(typeof data.detail === "string" ? data.detail : "请输入 admin 密码");
    throw new Error(typeof data.detail === "string" ? data.detail : "未登录");
  }
  if (!res.ok) {
    const detail = data.detail;
    const msg = typeof detail === "string" ? detail : (detail && JSON.stringify(detail)) || res.statusText;
    throw new Error(msg || "请求失败");
  }
  return data;
}

async function loadAlarms() {
  const qs = new URLSearchParams({
    page: String(alPage),
    page_size: String(alPageSize),
  });
  const code = $("alCode").value.trim();
  const name = $("alName").value.trim();
  const status = $("alStatus").value;
  const level = $("alLevel").value;
  if (code) qs.set("type_code", code);
  if (name) qs.set("type_name", name);
  if (status) qs.set("status", status);
  if (level) qs.set("safety_level", level);
  try {
    const data = await apiJson("/api/alarm-type/list?" + qs.toString());
    const items = data.items || [];
    const total = data.total || 0;
    $("alTotal").textContent = "共 " + total + " 条";
    $("alPageInfo").textContent = "第 " + alPage + " 页 / 共 " + Math.max(1, Math.ceil(total / alPageSize)) + " 页";
    if (!items.length) {
      $("alBody").innerHTML = '<tr><td colspan="7">暂无数据</td></tr>';
      return;
    }
    $("alBody").innerHTML = items.map((it) => {
      const created = (it.created_at || "").replace("T", " ").slice(0, 19);
      return `<tr>
        <td>${esc(it.type_code)}</td>
        <td>${esc(it.type_name)}</td>
        <td>${esc(it.min_interval_minutes)}</td>
        <td>${esc(it.status)}</td>
        <td>${esc(it.safety_level)}</td>
        <td>${esc(created)}</td>
        <td class="ops">
          <button type="button" class="ghost" data-edit="${it.id}">编辑</button>
          <button type="button" class="danger" data-del="${it.id}">删除</button>
        </td>
      </tr>`;
    }).join("");
    $("alBody").querySelectorAll("[data-edit]").forEach((b) => {
      b.onclick = () => openAlarmModal(items.find((x) => String(x.id) === b.dataset.edit));
    });
    $("alBody").querySelectorAll("[data-del]").forEach((b) => {
      b.onclick = () => removeAlarm(b.dataset.del);
    });
  } catch (e) {
    $("alBody").innerHTML = `<tr><td colspan="7" class="err">${esc(e.message || e)}</td></tr>`;
  }
}

function openAlarmModal(row) {
  alEditingId = row ? row.id : null;
  $("alModalTitle").textContent = row ? "编辑报警类型" : "新增报警类型";
  $("fCode").value = row ? (row.type_code || "") : "";
  $("fName").value = row ? (row.type_name || "") : "";
  $("fInterval").value = row ? (row.min_interval_minutes ?? 30) : 30;
  $("fStatus").value = row ? (row.status || "启用") : "启用";
  $("fLevel").value = row ? (row.safety_level || "中") : "中";
  $("alModal").classList.add("show");
}

function closeAlarmModal() {
  $("alModal").classList.remove("show");
  alEditingId = null;
}

async function removeAlarm(id) {
  if (!confirm("确认删除该报警类型？")) return;
  try {
    await apiJson("/api/alarm-type/" + id, { method: "DELETE" });
    loadAlarms();
  } catch (e) {
    alert("删除失败：" + e.message);
  }
}

$("btnAlQuery").onclick = () => { alPage = 1; loadAlarms(); };
$("btnAlAdd").onclick = () => openAlarmModal(null);
$("btnAlCancel").onclick = closeAlarmModal;
$("btnAlPrev").onclick = () => { if (alPage > 1) { alPage -= 1; loadAlarms(); } };
$("btnAlNext").onclick = () => { alPage += 1; loadAlarms(); };
$("btnAlSave").onclick = async () => {
  const body = {
    type_name: $("fName").value.trim(),
    min_interval_minutes: Number($("fInterval").value || 0),
    status: $("fStatus").value,
    safety_level: $("fLevel").value,
  };
  if (!body.type_name) { alert("请填写类型名称"); return; }
  try {
    if (alEditingId) {
      await apiJson("/api/alarm-type/" + alEditingId, {
        method: "PATCH",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify(body),
      });
    } else {
      await apiJson("/api/alarm-type", {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify(body),
      });
    }
    closeAlarmModal();
    loadAlarms();
  } catch (e) {
    alert("保存失败：" + e.message);
  }
};
$("btnAlReset").onclick = async () => {
  if (!confirm("将清空全部报警类型并从 808 目录重新灌入，确认？")) return;
  try {
    const data = await apiJson("/api/alarm-type/reset-from-jt808", { method: "POST" });
    alert("已重置：清除 " + (data.cleared ?? 0) + "，写入 " + (data.inserted ?? 0));
    alPage = 1;
    loadAlarms();
  } catch (e) {
    alert("重置失败：" + e.message);
  }
};

function fillMapForm(d) {
  d = d || {};
  $("mProvider").value = d.provider || "amap";
  $("mApiKey").value = d.api_key || "";
  $("mSecret").value = d.secret_key || "";
  $("mWebKey").value = d.web_service_key || "";
  $("mZoom").value = d.default_zoom != null ? d.default_zoom : 12;
  $("mLng").value = d.default_center_lng != null ? d.default_center_lng : "106.55156";
  $("mLat").value = d.default_center_lat != null ? d.default_center_lat : "29.56301";
  $("mRemark").value = d.remark || "";
}

async function loadMapConfig() {
  $("mapMsg").textContent = "加载中…";
  try {
    const data = await apiJson("/api/map-api-config?provider=amap");
    fillMapForm(data.data);
    $("mapMsg").textContent = data.data ? ("已加载" + (data.data.updated_at ? " · 更新于 " + data.data.updated_at.replace("T", " ").slice(0, 19) : "")) : "尚无配置，可直接填写保存";
  } catch (e) {
    $("mapMsg").textContent = "加载失败：" + e.message;
  }
}

$("btnMapReload").onclick = () => loadMapConfig();
$("btnMapSave").onclick = async () => {
  const body = {
    provider: "amap",
    api_key: $("mApiKey").value.trim() || null,
    secret_key: $("mSecret").value.trim() || null,
    web_service_key: $("mWebKey").value.trim() || null,
    default_zoom: $("mZoom").value === "" ? null : Number($("mZoom").value),
    default_center_lng: $("mLng").value === "" ? null : Number($("mLng").value),
    default_center_lat: $("mLat").value === "" ? null : Number($("mLat").value),
    remark: $("mRemark").value.trim() || null,
  };
  try {
    await apiJson("/api/map-api-config", {
      method: "PUT",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify(body),
    });
    $("mapMsg").textContent = "保存成功 " + new Date().toLocaleString();
    loadMapConfig();
  } catch (e) {
    $("mapMsg").textContent = "保存失败：" + e.message;
    alert("保存失败：" + e.message);
  }
};

function fillSmsForm(d) {
  d = d || {};
  $("sEnabled").value = d.enabled ? "1" : "0";
  $("sBaseUrl").value = d.base_url || "";
  $("sSubmitPath").value = d.submit_path || "/sms/submit";
  $("sTplPath").value = d.template_path || "/sms/tmpsubmit";
  $("sEcName").value = d.ec_name || "";
  $("sApId").value = d.ap_id || "";
  $("sSecret").value = d.secret_key || "";
  $("sSign").value = d.sign || "";
  $("sAddSerial").value = d.add_serial || "";
  $("sMode").value = d.send_mode === "template" ? "template" : "normal";
  $("sTplId").value = d.template_id || "";
  $("sContentTpl").value = d.content_template || "您的验证码为{code}，5分钟内有效。";
  $("sTtl").value = d.code_ttl_seconds != null ? d.code_ttl_seconds : 300;
  $("sRemark").value = d.remark || "";
  const ready = !!d.ready;
  $("dotSms").className = "dot " + (ready ? "ok" : "bad");
  $("sReadyText").innerHTML = ready
    ? '<span class="okc">就绪，可发送验证码</span>'
    : ('<span class="err">未就绪：' + esc(d.ready_reason || "请完善并启用配置") + "</span>");
}

async function loadSmsConfig() {
  $("smsMsg").textContent = "加载中…";
  try {
    const data = await apiJson("/api/sms-api-config?provider=mas");
    fillSmsForm(data.data || {});
    $("smsMsg").textContent = data.data
      ? ("已加载" + (data.data.updated_at ? " · 更新于 " + String(data.data.updated_at).replace("T", " ").slice(0, 19) : ""))
      : "尚无配置，填写后保存";
  } catch (e) {
    $("smsMsg").textContent = "加载失败：" + e.message;
  }
}

$("btnSmsReload").onclick = () => loadSmsConfig();
$("btnSmsSave").onclick = async () => {
  const body = {
    provider: "mas",
    enabled: $("sEnabled").value === "1",
    base_url: $("sBaseUrl").value.trim() || null,
    submit_path: $("sSubmitPath").value.trim() || "/sms/submit",
    template_path: $("sTplPath").value.trim() || "/sms/tmpsubmit",
    ec_name: $("sEcName").value.trim() || null,
    ap_id: $("sApId").value.trim() || null,
    secret_key: $("sSecret").value.trim() || null,
    sign: $("sSign").value.trim() || null,
    add_serial: $("sAddSerial").value.trim(),
    send_mode: $("sMode").value,
    template_id: $("sTplId").value.trim() || null,
    content_template: $("sContentTpl").value.trim() || null,
    code_ttl_seconds: $("sTtl").value === "" ? 300 : Number($("sTtl").value),
    remark: $("sRemark").value.trim() || null,
  };
  try {
    const data = await apiJson("/api/sms-api-config", {
      method: "PUT",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify(body),
    });
    fillSmsForm(data.data || {});
    $("smsMsg").textContent = "保存成功 " + new Date().toLocaleString()
      + (data.ready ? " · 已就绪" : (" · 未就绪：" + (data.ready_reason || "")));
  } catch (e) {
    $("smsMsg").textContent = "保存失败：" + e.message;
    alert("保存失败：" + e.message);
  }
};
function fillAiApiForm(d) {
  d = d || {};
  $("awEnabled").value = d.enabled ? "1" : "0";
  $("awBaseUrl").value = d.base_url || "";
  $("awApiKey").value = d.api_key || "";
  $("awCompany").value = d.default_company || "三峰城服";
  $("awTimeout").value = d.timeout_seconds != null ? d.timeout_seconds : 60;
  $("awVideoTimeout").value = d.video_timeout_seconds != null ? d.video_timeout_seconds : 600;
  $("awRemark").value = d.remark || "";
  const ready = !!d.ready;
  $("dotAiApi").className = "dot " + (ready ? "ok" : "bad");
  $("awReadyText").innerHTML = ready
    ? '<span class="okc">就绪，可调用对话 / 知识库 / 违章判定</span>'
    : ('<span class="err">未就绪：' + esc(d.ready_reason || "请完善并启用配置") + "</span>");
}

async function loadAiApiConfig() {
  $("aiApiMsg").textContent = "加载中…";
  try {
    const data = await apiJson("/api/ai/worker-config");
    fillAiApiForm(data.data || {});
    $("aiApiMsg").textContent = data.data
      ? ("已加载" + (data.data.updated_at ? " · 更新于 " + String(data.data.updated_at).replace("T", " ").slice(0, 19) : ""))
      : "尚无配置，填写后保存";
  } catch (e) {
    $("aiApiMsg").textContent = "加载失败：" + e.message;
  }
}

$("btnAiApiReload").onclick = () => loadAiApiConfig();
$("btnAiApiSave").onclick = async () => {
  const body = {
    provider: "agent",
    enabled: $("awEnabled").value === "1",
    base_url: $("awBaseUrl").value.trim() || null,
    api_key: $("awApiKey").value.trim() || null,
    default_company: $("awCompany").value.trim() || "三峰城服",
    timeout_seconds: $("awTimeout").value === "" ? 60 : Number($("awTimeout").value),
    video_timeout_seconds: $("awVideoTimeout").value === "" ? 600 : Number($("awVideoTimeout").value),
    remark: $("awRemark").value.trim() || null,
  };
  try {
    const data = await apiJson("/api/ai/worker-config", {
      method: "PUT",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify(body),
    });
    fillAiApiForm(data.data || {});
    $("aiApiMsg").textContent = "保存成功 " + new Date().toLocaleString()
      + (data.ready ? " · 已就绪" : (" · 未就绪：" + (data.ready_reason || "")));
  } catch (e) {
    $("aiApiMsg").textContent = "保存失败：" + e.message;
    alert("保存失败：" + e.message);
  }
};
$("btnAiApiTest").onclick = async () => {
  $("aiApiMsg").textContent = "探测中…";
  try {
    const data = await apiJson("/api/ai/worker-config/test", { method: "POST" });
    $("aiApiMsg").textContent = data.ok ? "连通正常" : ("探测失败：" + (data.message || ""));
    if (!data.ok) alert("探测失败：" + (data.message || ""));
  } catch (e) {
    $("aiApiMsg").textContent = "探测失败：" + e.message;
    alert("探测失败：" + e.message);
  }
};

$("btnSmsTest").onclick = async () => {
  const phone = ($("sTestPhone").value || "").trim();
  if (!/^1\\d{10}$/.test(phone)) {
    alert("请输入正确的试发手机号");
    return;
  }
  try {
    const data = await apiJson("/api/sms-api-config/test-send", {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ phone }),
    });
    alert((data.ok ? "试发成功" : "无法获取短信") + (data.detail ? ("\\n" + data.detail) : ""));
  } catch (e) {
    alert("试发失败：" + e.message);
  }
};

let aiSchedRunning = false;

function renderAiToggleBtn() {
  const btn = $("btnAiToggle");
  btn.disabled = false;
  if (aiSchedRunning) {
    btn.className = "danger";
    btn.textContent = "停止 AI 评估调度";
  } else {
    btn.className = "success";
    btn.textContent = "启动 AI 评估调度";
  }
}

function renderAiStatus(s) {
  s = s || {};
  aiSchedRunning = !!s.running;
  renderAiToggleBtn();
  let dot = "bad";
  if (s.running && s.agent_worker_configured) dot = "ok";
  else if (s.running || s.agent_worker_configured) dot = "warn";
  $("dotAi").className = "dot " + dot;
  $("tblAi").innerHTML =
    row("运行中", s.running ? '<span class="okc">是</span>' : '<span class="err">否</span>') +
    row("配置启用", s.enabled ? '<span class="okc">是</span>' : '<span class="err">否</span>') +
    row("处理节奏", "一条完成后立刻下一条（无间隔；仅无候选时歇 10 秒）") +
    row("每轮条数", esc(s.batch_size ?? 1)) +
    row("取数顺序", esc(s.order_label || "优先最新")) +
    row("Agent Worker", s.agent_worker_configured ? '<span class="okc">已配置</span>' : '<span class="err">未配置</span>') +
    row("Worker 地址", esc(s.agent_worker_base_url || "—")) +
    row("调度用户", esc(s.user_id || "—")) +
    row("暂缓条数", esc(s.deferred_count ?? 0) + "（无证据/失败暂缓）") +
    row("待评估积压", `<b>${esc(s.pending_unassessed_estimate ?? "—")}</b> 条`) +
    row("最近执行", esc(s.last_run_at || "从未执行")) +
    row("规则说明", esc(s.rules || ""));
  $("tblAiToday").innerHTML =
    row("今日询问模型并落库", `<b style="font-size:22px;color:#86efac">${esc(s.today_assessed_db ?? 0)}</b> 条`) +
    row("统计口径", "violation_ai_assessment.created_at 属今日（东八区）的成功评估数");
  const recent = s.recent_assessed || [];
  if (!recent.length) {
    $("aiRecentBody").innerHTML = '<tr><td colspan="7">暂无已评估记录</td></tr>';
  } else {
    $("aiRecentBody").innerHTML = recent.map((it) => {
      const ticket = it.ticket_process_type
        ? (it.ticket_process_type === "罚款" ? ("罚款 " + (it.ticket_amount ?? "")) : it.ticket_process_type)
        : "—";
      return `<tr>
        <td>${esc(it.assessed_at || "—")}</td>
        <td>${esc(it.violation_id)}</td>
        <td>${esc(it.plate_no || "—")}</td>
        <td>${esc(it.alarm_type || "—")}</td>
        <td>${esc(it.status || "—")}</td>
        <td>${esc(ticket)}</td>
        <td>${esc(it.violation_time || "—")}</td>
      </tr>`;
    }).join("");
  }
  const r = s.last_result || null;
  const err = s.last_error;
  if (!r && !err) {
    $("tblAiRun").innerHTML = row("结果", "暂无");
    return;
  }
  let html = "";
  if (r) {
    html +=
      row("扫描候选", esc(r.scanned)) +
      row("成功评估落库", `<b>${esc(r.assessed)}</b>`) +
      row("命中缓存", esc(r.cached)) +
      row("跳过(无证据)", esc(r.skipped_no_evidence)) +
      row("跳过(其它)", esc(r.skipped_other)) +
      row("错误", esc(r.errors));
    if (r.detail && r.detail.length) {
      html += row("明细", `<pre>${esc(JSON.stringify(r.detail, null, 2))}</pre>`);
    }
  }
  if (err) html += row("错误", `<span class="err">${esc(err)}</span>`);
  $("tblAiRun").innerHTML = html;
}

async function loadAiStatus() {
  try {
    const res = await authFetch("/api/violation-ai-assess/status");
    if (res.status === 401) { showOpsGate("请输入 admin 密码"); return; }
    const data = await res.json();
    renderAiStatus(data.scheduler || {});
    $("aiRefreshed").textContent = "AI 状态刷新于 " + new Date().toLocaleString() + "（停留本页时每 15 秒刷新）";
  } catch (e) {
    $("aiRefreshed").textContent = "AI 状态接口失败：" + e;
  }
}

$("btnAiToggle").onclick = async () => {
  const btn = $("btnAiToggle");
  btn.disabled = true;
  btn.textContent = aiSchedRunning ? "停止中…" : "启动中…";
  try {
    const res = await authFetch(aiSchedRunning ? "/api/violation-ai-assess/stop" : "/api/violation-ai-assess/start", { method: "POST" });
    const data = await res.json().catch(() => ({}));
    if (res.status === 401) { showOpsGate("请输入 admin 密码"); return; }
    if (!res.ok) {
      alert((data && data.detail) || "操作失败");
    } else if (data.scheduler) {
      renderAiStatus(data.scheduler);
    }
  } catch (e) {
    alert("操作失败：" + e);
  }
  loadAiStatus();
};

$("btnAiRun").onclick = async () => {
  const btn = $("btnAiRun");
  btn.disabled = true; btn.textContent = "评估中…";
  try {
    const res = await authFetch("/api/violation-ai-assess/run-once", { method: "POST" });
    const data = await res.json();
    if (!res.ok) alert((data && data.detail) || "执行失败");
    renderAiStatus(data.scheduler || {});
  } catch (e) {
    alert("执行失败：" + e);
  }
  btn.disabled = false; btn.textContent = "立即评估一轮";
  loadAiStatus();
};

$("btnAiRefresh").onclick = () => loadAiStatus();

let fcPage = 1;
const fcPageSize = 20;

function renderFaultCodes(data) {
  const items = (data && data.items) || [];
  const total = Number(data && data.total) || 0;
  const pages = Math.max(1, Math.ceil(total / fcPageSize));
  if (fcPage > pages) fcPage = pages;
  $("fcPageInfo").textContent = total ? ("第 " + fcPage + " / " + pages + " 页，共 " + total + " 条") : "暂无数据";
  if (!items.length) {
    if (total && fcPage > 1) {
      fcPage = pages;
      loadFaultCodes();
      return;
    }
    $("fcBody").innerHTML = '<tr><td colspan="4">暂无故障码。请上传含底盘号、发动机号、故障码、故障内容的 Excel。</td></tr>';
    return;
  }
  $("fcBody").innerHTML = items.map((item) => (
    "<tr><td>" + esc(item.chassis_no) + "</td><td>" + esc(item.engine_no) +
    "</td><td>" + esc(item.fault_code) + "</td><td>" + esc(item.fault_content) + "</td></tr>"
  )).join("");
}

async function loadFaultCodes() {
  const q = ($("fcKeyword").value || "").trim();
  const url = "/api/obd-status/fault-codes?page=" + fcPage + "&page_size=" + fcPageSize + "&q=" + encodeURIComponent(q);
  try {
    const res = await authFetch(url);
    if (res.status === 401) { showOpsGate("请输入 admin 密码"); return; }
    const data = await res.json();
    if (!res.ok) {
      $("fcMsg").textContent = (data && data.detail) || "加载失败";
      return;
    }
    renderFaultCodes(data);
  } catch (e) {
    $("fcMsg").textContent = "加载失败：" + e;
  }
}

$("btnFcQuery").onclick = () => { fcPage = 1; loadFaultCodes(); };
$("btnFcReload").onclick = () => loadFaultCodes();
$("btnFcPrev").onclick = () => { if (fcPage > 1) { fcPage -= 1; loadFaultCodes(); } };
$("btnFcNext").onclick = () => { fcPage += 1; loadFaultCodes(); };
$("fcKeyword").addEventListener("keydown", (ev) => {
  if (ev.key === "Enter") { fcPage = 1; loadFaultCodes(); }
});
$("btnFcUpload").onclick = async () => {
  const input = $("fcFile");
  const file = input.files && input.files[0];
  if (!file) { $("fcMsg").textContent = "请先选择 Excel"; return; }
  const btn = $("btnFcUpload");
  btn.disabled = true;
  $("fcMsg").textContent = "导入中…";
  try {
    const body = new FormData();
    body.append("file", file);
    const res = await authFetch("/api/obd-status/fault-codes/upload", { method: "POST", body });
    if (res.status === 401) { showOpsGate("请输入 admin 密码"); return; }
    const data = await res.json().catch(() => ({}));
    if (!res.ok) {
      $("fcMsg").textContent = (data && data.detail) || "导入失败";
      return;
    }
    $("fcMsg").textContent = "覆盖 " + (data.updated || 0) + " 条，新增 " + (data.inserted || 0) + " 条";
    input.value = "";
    fcPage = 1;
    loadFaultCodes();
  } catch (e) {
    $("fcMsg").textContent = "导入失败：" + e;
  }
  btn.disabled = false;
};

function startOpsPage() {
  if (opsReady) return;
  opsReady = true;
  hideOpsGate();
  const hash = (location.hash || "").replace("#", "");
  if (hash === "alarms" || hash === "faultcode" || hash === "map" || hash === "ai" || hash === "aiapi" || hash === "sms" || hash === "anomaly" || hash === "blocked") {
    const btn = document.querySelector('.tabs button[data-tab="' + hash + '"]');
    if (btn) btn.click();
    else loadStatus();
  } else {
    loadStatus();
  }
  if (!statusTimer) {
    statusTimer = setInterval(() => {
      if (!opsReady) return;
      if ($("panel-status").classList.contains("active")) loadStatus();
      if ($("panel-ai").classList.contains("active")) loadAiStatus();
    }, 15000);
  }
}

async function hasOpsSession() {
  try {
    const res = await authFetch("/api/obd-status/session");
    return res.ok;
  } catch (e) {
    return false;
  }
}

async function unlockOps() {
  const pwd = ($("opsPwd").value || "").trim();
  $("opsGateErr").textContent = "";
  if (!pwd) {
    $("opsGateErr").textContent = "请输入 admin 密码";
    $("opsPwd").focus();
    return;
  }
  const btn = $("btnOpsUnlock");
  btn.disabled = true;
  btn.textContent = "校验中…";
  try {
    const res = await fetch(opsApiUrl("/api/obd-status/unlock"), {
      method: "POST",
      credentials: "include",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ password: pwd }),
    });
    const data = await res.json().catch(() => ({}));
    if (!res.ok || !data.ok) {
      const detail = data.detail;
      throw new Error(typeof detail === "string" ? detail : "密码错误");
    }
    opsToken = data.session_token || "";
    if (opsToken) sessionStorage.setItem("obd_ops_token_v2", opsToken);
    sessionStorage.removeItem("obd_ops_token");
    startOpsPage();
  } catch (e) {
    $("opsGateErr").textContent = e.message || "密码错误";
    $("opsPwd").focus();
    $("opsPwd").select();
  }
  btn.disabled = false;
  btn.textContent = "进入";
}

$("btnOpsUnlock").onclick = unlockOps;
$("opsPwd").addEventListener("keydown", (ev) => {
  if (ev.key === "Enter") {
    ev.preventDefault();
    unlockOps();
  }
});

(async () => {
  if (await hasOpsSession()) startOpsPage();
  else showOpsGate();
})();
</script>
</body>
</html>"""



class ObdStatusUnlockBody(BaseModel):
    password: str = Field(..., min_length=1, max_length=128)


def _admin_password_ok(user: SysUser, password: str) -> bool:
    pwd = (password or "").strip()
    if not pwd:
        return False
    saved_hash = user.password_hash or ""
    try:
        if saved_hash and bcrypt.checkpw(pwd.encode("utf-8"), saved_hash.encode("utf-8")):
            return True
    except Exception:
        pass
    return bool(saved_hash and not saved_hash.startswith("$2") and pwd == saved_hash)


@router.get("/api/obd-status/session")
async def obd_status_session(request: Request):
    """只认运维门禁令牌，前台登录 Cookie 不能过。"""
    headers = {k.decode("latin-1").lower(): v.decode("latin-1") for k, v in request.scope.get("headers") or []}
    uid = ops_token_ok(extract_ops_token(headers))
    if uid is None:
        raise HTTPException(status_code=401, detail="请输入 admin 密码")
    return {"ok": True, "username": "admin"}


@router.post("/api/obd-status/unlock")
async def obd_status_unlock(body: ObdStatusUnlockBody):
    """运维页门禁：校验 admin 密码后签发独立 ops 会话，不复用前台登录。"""
    async with AsyncSessionLocal() as db:
        user = await db.scalar(select(SysUser).where(SysUser.username == "admin").limit(1))
        if user is None:
            raise HTTPException(status_code=401, detail="未找到 admin 账号")
        if not bool(user.is_active):
            raise HTTPException(status_code=403, detail="admin 已禁用")
        if not _admin_password_ok(user, body.password):
            raise HTTPException(status_code=401, detail="密码错误")
        token = issue_ops_token(int(user.id))
    resp = JSONResponse(
        {
            "ok": True,
            "session_token": token,
            "username": "admin",
        }
    )
    attach_ops_cookie(resp, token)
    return resp


@router.get("/obd-status", response_class=HTMLResponse, include_in_schema=False)
async def obd_status_page():
    """后台运维页：OBD / OBD异常 / 报警异常 / AI / AI 接口 / 报警类型 / 地图 / 短信。访问 /obd-status（#anomaly / #blocked / #ai / #aiapi / #alarms / #map / #sms）。"""
    return HTMLResponse(_STATUS_PAGE)
