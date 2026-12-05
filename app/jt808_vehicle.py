"""JT808 车辆联动客户端。

本地车辆增删改时 best-effort 同步到 808 平台：
- 新增/修改：OpenAPI **1251**（扩展字段写入 `ext_json`）
- 删除：OpenAPI **1216**（按 deviceId）
- 通道表：1251 成功后若 SSH 隧道可用，补充维护 `tgps_car_tdh`

失败仅记 warning，不抛出，不阻断本地车辆操作。
"""
from __future__ import annotations

import asyncio
import hashlib
import json
import logging
import re
from datetime import datetime, timedelta
from decimal import Decimal
from typing import Any

import httpx
import pymysql

from app.config import settings

logger = logging.getLogger(__name__)

DEFAULT_VERSION = "JT808-2013"

_token: str | None = None
_token_lock = asyncio.Lock()

_AUTH_HINTS = ("登录", "未登录", "登陆", "token", "令牌", "重新登录", "会话")


def _enabled() -> bool:
    return bool(settings.jt808_sync_enabled)


def _md5(s: str) -> str:
    return hashlib.md5(s.encode("utf-8")).hexdigest()


def _handler_userid(userid: str) -> str:
    temp = "1234567890qwertyuiopasdfghjklzxcvbnmQWERTYUIOPASDFGHJKLZXCVBNM_"
    return "".join(ch for ch in userid if ch in temp)


def _encode_password(pwd: str, userid: str) -> str:
    if len(pwd) == 32:
        return pwd
    return _md5(_md5(pwd) + _md5(_handler_userid(userid)))


async def _post(payload: dict[str, Any]) -> dict[str, Any]:
    timeout = httpx.Timeout(settings.jt808_sync_timeout, connect=min(5.0, settings.jt808_sync_timeout))
    async with httpx.AsyncClient(timeout=timeout, trust_env=False) as client:
        resp = await client.post(
            settings.jt808_api_base,
            json={"language": "zh-CN", **payload},
            headers={"Content-Type": "application/json"},
        )
        resp.raise_for_status()
        return resp.json()


async def _login() -> str:
    from app.jt808_openapi_credentials import load_service_password_plain, service_openapi_username

    account = service_openapi_username()
    password = await load_service_password_plain()
    enc = _encode_password(password, account)
    r = await _post({"apicode": 8003, "account": account, "password": enc})
    if r.get("code") != 1 or not r.get("token"):
        raise RuntimeError(f"JT808 登录失败: {r.get('message') or r}")
    return r["token"]


def invalidate_token() -> None:
    global _token
    _token = None


async def _ensure_token(force: bool = False) -> str:
    global _token
    async with _token_lock:
        if force or not _token:
            _token = await _login()
        return _token


def _session_rejected(r: dict[str, Any]) -> bool:
    """808 把会话失效和接口无权限都写成「无权限」，过期令牌必须重新登录。"""
    if str(r.get("code")) in {"40001", "40002"}:
        return True
    msg = str(r.get("message") or "")
    if "无权限" in msg:
        return True
    return any(h in msg for h in _AUTH_HINTS)


async def _call(payload: dict[str, Any]) -> dict[str, Any]:
    token = await _ensure_token()
    r = await _post({**payload, "lingxtoken": token})
    if r.get("code") != 1 and _session_rejected(r):
        invalidate_token()
        token = await _ensure_token(force=True)
        r = await _post({**payload, "lingxtoken": token})
    return r


def _parse_tid(tid: str) -> str:
    """与平台 Utils.parseTid 一致：去掉所有前导 0。"""
    if not tid:
        return tid
    return tid.lstrip("0") or "0"


def _terminal_variants(terminal_id: str) -> list[str]:
    t = (terminal_id or "").strip()
    if not t:
        return []
    variants = {t, _parse_tid(t)}
    if t.isdigit():
        variants.add(t.zfill(12))
    return [x for x in variants if x]


def _channel_num(n) -> int:
    try:
        n = int(n or 0)
    except (TypeError, ValueError):
        n = 0
    if n <= 0:
        n = 1
    return min(n, 32)


def _explicit_channel_numbers(data: dict) -> list[int] | None:
    """设备通道明细。返回 None 表示没有明细，沿用通道数；空列表表示一台摄像头都没装。"""
    raw = data.get("channels")
    if not isinstance(raw, (list, tuple)):
        return None
    nums: list[int] = []
    for item in raw:
        text = str(item or "").strip().upper()
        num = text[2:] if text.startswith("CH") else text
        if not num.isdigit():
            continue
        n = int(num)
        if 1 <= n <= 32:
            nums.append(n)
    return sorted(set(nums))


def _channel_num_from_data(data: dict) -> int:
    """808 通道数 = 实际勾选的摄像头路数，不按最大通道号补空通道。"""
    explicit = _explicit_channel_numbers(data)
    if explicit is not None:
        return min(len(explicit), 32)
    n = 0
    try:
        n = int(data.get("channel_count") or 0)
    except (TypeError, ValueError):
        n = 0
    if n <= 0:
        try:
            n = int(data.get("device_channel_no") or 0)
        except (TypeError, ValueError):
            n = 0
    return _channel_num(n) if n > 0 else 0


# 体积/容量类字段：同步 808 时去掉末尾单位（如 100L → 100）
_UNIT_STRIP_KEYS = frozenset(
    {
        "fuel_tank_capacity",
        "fuel_tank",
        "urea_info",
        "engine_displacement",
        "battery_capacity",
        "vehicle_payload",
        "loaded_weight",
        "curb_weight",
    }
)
_TRAILING_UNIT_RE = re.compile(r"^\s*([+-]?\d+(?:\.\d+)?)\s*[A-Za-z%]+\s*$")
_LEADING_NUMBER_RE = re.compile(r"[+-]?\d+(?:\.\d+)?")


def _strip_trailing_unit(raw: Any) -> Any:
    """去掉数值后的单位后缀（L/kg/% 等），非「数字+单位」原样返回。"""
    if raw is None or isinstance(raw, bool):
        return raw
    if isinstance(raw, (int, float, Decimal)):
        return raw
    text = str(raw).strip()
    if not text:
        return text
    m = _TRAILING_UNIT_RE.match(text)
    if not m:
        return text
    num = m.group(1)
    return int(num) if re.fullmatch(r"[+-]?\d+", num) else float(num)


def _json_val(v: Any) -> Any:
    if v is None:
        return None
    if isinstance(v, Decimal):
        return float(v)
    if isinstance(v, bool):
        return v
    if isinstance(v, (int, float, str)):
        return v
    return str(v)


def _oil_box(data: dict) -> int:
    """本地 fuel_tank_capacity（常为 100L）→ 1251 oilBox 整数升。"""
    raw = data.get("fuel_tank_capacity")
    cleaned = _strip_trailing_unit(raw)
    if cleaned is None or cleaned == "":
        return 0
    if isinstance(cleaned, (int, float, Decimal)):
        try:
            return int(float(cleaned))
        except (TypeError, ValueError):
            return 0
    text = str(cleaned).strip()
    if not text:
        return 0
    m = _LEADING_NUMBER_RE.search(text)
    if not m:
        return 0
    try:
        return int(float(m.group(0)))
    except (TypeError, ValueError):
        return 0


def _device_type(data: dict) -> str:
    t = (data.get("terminal_type") or "").strip()
    return t or DEFAULT_VERSION


_CHANNEL_FLAG_MAX = 7


def _channel_flags(data: dict) -> dict[str, int]:
    """CH1~CH7 选中标记：勾选为 1、未勾选为 0。

    优先使用设备通道明细（channels，如 ["CH1","CH3"]）；
    历史数据无明细时按 channel_count 前 N 路视为选中。
    """
    selected: set[int] = set()
    raw = data.get("channels")
    if isinstance(raw, (list, tuple)) and raw:
        for item in raw:
            text = str(item or "").strip().upper()
            num = text[2:] if text.startswith("CH") else text
            if num.isdigit():
                n = int(num)
                if 1 <= n <= _CHANNEL_FLAG_MAX:
                    selected.add(n)
    else:
        count = _channel_num(data.get("channel_count"))
        selected = set(range(1, min(count, _CHANNEL_FLAG_MAX) + 1))
    return {f"CH{i}": (1 if i in selected else 0) for i in range(1, _CHANNEL_FLAG_MAX + 1)}


def _build_ext_json(data: dict) -> str:
    """1251 扩展字段：标准列 + CESG 业务字段（含偏移量）。"""
    ch = _channel_num_from_data(data)
    ext: dict[str, Any] = {
        "sim": (data.get("sim_no") or "").strip(),
        "czxm": (data.get("driver_name") or data.get("contact_name") or "").strip(),
        "tel": (data.get("contact_phone") or "").strip(),
        "cjh": (data.get("vin") or "").strip(),
        "version": _device_type(data),
        "channel_num": ch,
        "remark": (data.get("remark") or "CESG同步").strip(),
    }
    ext.update(_channel_flags(data))
    optional_keys = (
        "engine_no",
        "product_model_code",
        "frame_no",
        "vehicle_type_code",
        "vehicle_length",
        "vehicle_width",
        "vehicle_height",
        "loaded_weight",
        "vehicle_payload",
        "curb_weight",
        "urea_info",
        "coolant_temp_high_threshold",
        "fuel_level_low_threshold",
        "reagent_level_low_threshold",
        "dpf_pressure_high_threshold",
        "scr_downstream_abnormal_threshold",
        "nox_abnormal_threshold",
        "plate_color",
        "vehicle_category",
        "vehicle_type",
        "vehicle_type_ii",
        "vehicle_usage",
        "status",
        "brand",
        "model",
        "manufacturer",
        "engine_displacement",
        "fuel_tank_capacity",
        "fuel_tank",
        "rapid_acceleration",
        "rapid_deceleration",
        "battery_capacity",
        "range_mileage",
        "battery_no",
        "motor_no",
        "vehicle_grade",
        "owner_name",
        "contact_name",
        "route",
        "agent",
        "mileage_offset",
        "mileage_factor",
        "speed_limit",
        "track_retain_days",
        "icon_id",
        "night_speed_enabled",
        "night_start_time",
        "night_end_time",
        "night_speed_percent",
        "plate_login",
        "is_connect",
    )
    for key in optional_keys:
        val = _json_val(data.get(key))
        if val is None or val == "":
            continue
        if key in _UNIT_STRIP_KEYS:
            val = _strip_trailing_unit(val)
            if val is None or val == "":
                continue
        ext[key] = val
    for date_key in ("install_date", "service_start_date", "service_end_date", "scrap_date", "inspect_date"):
        val = data.get(date_key)
        if val:
            ext[date_key] = str(val)
    return json.dumps(ext, ensure_ascii=False)


def _device_id_from_cesg(dev: str) -> str:
    """CESG 设备号转 1251 deviceId：数字设备保留 12 位前导 0。"""
    dev = (dev or "").strip()
    if dev.isdigit() and len(dev) <= 12:
        return dev.zfill(12)
    return _parse_tid(dev) if dev else dev


def _lookup_car_row_mysql(dev: str = "", plate: str = "") -> dict | None:
    dev = (dev or "").strip()
    plate = (plate or "").strip()
    conn = _connect_mysql()
    if conn is None:
        return None
    try:
        with conn.cursor() as cur:
            if dev:
                for variant in _terminal_variants(dev):
                    cur.execute(
                        "select id, tid, carno from tgps_car where tid=%s limit 1",
                        (variant,),
                    )
                    row = cur.fetchone()
                    if row:
                        return {"id": row[0], "tid": row[1], "carno": row[2]}
            if plate:
                cur.execute(
                    "select id, tid, carno from tgps_car where carno=%s limit 1",
                    (plate,),
                )
                row = cur.fetchone()
                if row:
                    return {"id": row[0], "tid": row[1], "carno": row[2]}
    except Exception as e:  # noqa: BLE001
        logger.debug("JT808 MySQL 查车失败: %s", e)
    finally:
        conn.close()
    return None


async def _lookup_car_row_via_1211(dev: str, plate: str = "") -> dict | None:
    """用 1211 + deviceId 查车（8002 grid 的 where 在当前平台不生效）。"""
    dev = (dev or "").strip()
    plate = (plate or "").strip()
    if not dev:
        return None
    target_parsed = _parse_tid(dev)
    for variant in _terminal_variants(dev):
        r = await _call({"apicode": 1211, "deviceId": variant, "page": 1, "rows": 10})
        if r.get("code") != 1:
            continue
        for row in r.get("data") or []:
            row_tid = str(row.get("tid") or "").strip()
            if _parse_tid(row_tid) != target_parsed:
                continue
            if plate and str(row.get("carno") or "").strip() != plate:
                continue
            return row
    return None


async def _lookup_car_row(dev: str, plate: str = "") -> dict | None:
    row = await _lookup_car_row_via_1211(dev, plate)
    if row:
        return row
    return await asyncio.to_thread(_lookup_car_row_mysql, dev, plate)


async def _lookup_car_id(dev: str) -> int | None:
    row = await _lookup_car_row(dev)
    if row and row.get("id") is not None:
        return int(row["id"])
    return None


async def lookup_device_owner(device_no: str) -> dict | None:
    """Best-effort：808 上占用该设备号的车辆 {id, tid, carno}。"""
    dev = (device_no or "").strip()
    if not _enabled() or not dev:
        return None
    try:
        return await _lookup_car_row(dev)
    except Exception as e:  # noqa: BLE001
        logger.debug("lookup_device_owner 失败: %s", e)
        return None


async def _lookup_car_row_by_plate(plate_no: str) -> dict | None:
    plate = (plate_no or "").strip()
    if not plate:
        return None
    row = await asyncio.to_thread(_lookup_car_row_mysql, "", plate)
    return row


async def _resolve_1251_device_id_and_car_id(dev: str, plate: str) -> tuple[str, int | None]:
    """解析 1251 的 deviceId 与 808 id。

    - 808 已有且设备号一致：带 id 更新，deviceId 用 808 返回的 tid
    - 808 没有：不带 id，deviceId 用 CESG 设备号补全 12 位
    """
    dev = (dev or "").strip()
    plate = (plate or "").strip()
    target_parsed = _parse_tid(dev)

    for row in (
        await _lookup_car_row(dev, plate),
        await _lookup_car_row_by_plate(plate) if plate else None,
    ):
        if not row or row.get("id") is None:
            continue
        row_tid = str(row.get("tid") or "").strip()
        if dev and _parse_tid(row_tid) != target_parsed:
            continue
        return row_tid or _device_id_from_cesg(dev), int(row["id"])

    return _device_id_from_cesg(dev), None


async def _lookup_tid_by_plate(plate_no: str) -> str | None:
    row = await _lookup_car_row_by_plate(plate_no)
    if row and row.get("tid"):
        return str(row["tid"]).strip()
    return None


async def _build_1251_request(data: dict, token: str) -> tuple[dict[str, Any] | None, str | None]:
    """组装 1251 完整 HTTP 请求体；失败时返回 (None, 原因)。"""
    dev = (data.get("device_no") or "").strip()
    if not dev:
        return None, "无主设备号"
    gid = data.get("group_id")
    if not gid:
        return None, "所属公司未配置 jt808_group_id"

    plate = (data.get("plate_no") or "").strip()
    device_id, car_id = await _resolve_1251_device_id_and_car_id(dev, plate)
    sim = (data.get("sim_no") or data.get("actual_sim") or "").strip()

    body: dict[str, Any] = {
        "language": "zh-CN",
        "apicode": 1251,
        "lingxtoken": token,
        "deviceId": device_id,
        "groupId": int(gid),
        "carno": plate,
        "sim": sim,
        "deviceType": _device_type(data),
        "oilBox": _oil_box(data),
        "ext_json": _build_ext_json(data),
    }
    if car_id is not None:
        body["id"] = car_id
    return body, None


async def _sync_upsert(data: dict, trace: dict | None = None) -> bool | None:
    """同步车辆到 808。

    返回值：
    - True：同步成功
    - False：已尝试同步但失败（接口异常/业务失败）
    - None：不具备同步条件，跳过（勿提示「808 失败」）
    """
    dev = (data.get("device_no") or "").strip()
    if trace is not None:
        trace["fuel_tank_capacity_raw"] = data.get("fuel_tank_capacity")
        trace["oil_box_parsed"] = _oil_box(data)
        trace["group_id"] = data.get("group_id")
        trace["device_no"] = dev or None
        trace["plate_no"] = data.get("plate_no")
    if not dev:
        logger.info("JT808 车辆同步跳过：无主设备号 vehicle_id=%s", data.get("id"))
        if trace is not None:
            trace["skip_reason"] = "无主设备号"
        return None
    gid = data.get("group_id")
    if not gid:
        logger.info("JT808 车辆同步跳过：公司无 jt808_group_id vehicle_id=%s", data.get("id"))
        if trace is not None:
            trace["skip_reason"] = "所属公司未配置 jt808_group_id"
        return None

    tid = ""
    try:
        token = await _ensure_token()
        payload, err = await _build_1251_request(data, token)
        if payload is None:
            logger.info("JT808 1251 车辆同步跳过 vehicle_id=%s: %s", data.get("id"), err)
            if trace is not None:
                trace["skip_reason"] = err
            return None
        tid = payload["deviceId"]
        plate = payload["carno"]
        car_id = payload.get("id")
        # _call 会再次附带 language/lingxtoken，这里去掉避免重复
        call_body = {k: v for k, v in payload.items() if k not in ("language", "lingxtoken")}
        if trace is not None:
            trace["request_apicode"] = 1251
            trace["api_url"] = settings.jt808_api_base
            trace["request_body"] = dict(call_body)
        r = await _call(call_body)
        if trace is not None:
            trace["response"] = r
            trace["response_code"] = r.get("code")
            trace["response_message"] = r.get("message")
    except Exception as e:  # noqa: BLE001
        logger.warning("JT808 1251 车辆同步异常 vehicle_id=%s tid=%s: %s", data.get("id"), tid, e)
        if trace is not None:
            trace["exception"] = str(e)
        return False

    if r.get("code") != 1:
        msg = str(r.get("message") or r)
        if car_id is None and "Field 'sim'" in msg:
            mid = await asyncio.to_thread(
                _mysql_ensure_car,
                tid,
                plate,
                (data.get("sim_no") or data.get("actual_sim") or "").strip(),
                int(gid),
            )
            if mid:
                payload["id"] = mid
                car_id = mid
                call_body = {k: v for k, v in payload.items() if k not in ("language", "lingxtoken")}
                r = await _call(call_body)
                if r.get("code") == 1:
                    logger.info(
                        "JT808 1251 车辆同步成功(先MySQL插入) vehicle_id=%s tid=%s carno=%s",
                        data.get("id"),
                        tid,
                        plate,
                    )
                else:
                    logger.warning(
                        "JT808 1251 更新仍失败但车已入库 vehicle_id=%s tid=%s: %s",
                        data.get("id"),
                        tid,
                        r.get("message") or r,
                    )
            else:
                logger.warning(
                    "JT808 1251 车辆同步失败 vehicle_id=%s tid=%s: %s",
                    data.get("id"),
                    tid,
                    msg,
                )
                return False
        else:
            logger.warning(
                "JT808 1251 车辆同步失败 vehicle_id=%s tid=%s: %s",
                data.get("id"),
                tid,
                msg,
            )
            return False

    if car_id is None:
        data_obj = r.get("data") or {}
        if isinstance(data_obj, dict) and data_obj.get("id") is not None:
            car_id = int(data_obj["id"])
        else:
            car_id = await _lookup_car_id(dev)

    await asyncio.to_thread(_sync_channels_mysql, tid, data, car_id)
    logger.info("JT808 1251 车辆同步成功 vehicle_id=%s tid=%s carno=%s", data.get("id"), tid, plate)
    return True


async def _sync_delete(device_no: str | None, plate_no: str | None = None) -> bool:
    dev = (device_no or "").strip()
    plate = (plate_no or "").strip()
    if not dev and not plate:
        return False

    tids = list(_terminal_variants(dev))
    if not tids and plate:
        found = await _lookup_tid_by_plate(plate)
        if found:
            tids = _terminal_variants(found)

    if not tids:
        logger.info("JT808 车辆删除跳过：无可用 deviceId device=%s plate=%s", dev, plate)
        return True

    ok = False
    for tid in tids:
        try:
            r = await _call({"apicode": 1216, "deviceId": tid})
        except Exception as e:  # noqa: BLE001
            logger.warning("JT808 1216 删除异常 device=%s: %s", tid, e)
            continue
        if r.get("code") == 1:
            ok = True
            logger.info("JT808 1216 车辆删除成功 device=%s", tid)
        else:
            msg = str(r.get("message") or "")
            if any(k in msg for k in ("不存在", "未找到", "无此", "not found")):
                ok = True
            else:
                logger.warning("JT808 1216 删除失败 device=%s: %s", tid, msg or r)

    return ok


def list_followed_cars(jt808_user_id: str | None) -> list[dict]:
    """当前 808 用户的关注车辆，直接读 tgps_car_follow / tgps_car。"""
    uid = (jt808_user_id or "").strip()
    if not uid:
        return []
    conn = _connect_mysql()
    if conn is None:
        raise RuntimeError("808 车辆库不可用")
    try:
        cur = conn.cursor()
        cur.execute(
            "SELECT c.id, c.carno, c.online, c.tid, c.speed, c.gpstime, IFNULL(g.name, '') "
            "FROM tgps_car c "
            "INNER JOIN tgps_car_follow f ON f.car_id = c.id "
            "LEFT JOIN tgps_group g ON g.id = c.group_id "
            "WHERE f.user_id = %s "
            "ORDER BY c.online DESC, c.gpstime DESC",
            (uid,),
        )
        rows = []
        for row in cur.fetchall():
            car_id, carno, online, tid, speed, gpstime, group_name = row
            rows.append({
                "id": car_id,
                "carno": carno or "",
                "online": 1 if str(online) == "1" else 0,
                "tid": tid or "",
                "speed": speed,
                "gpstime": gpstime or "",
                "group_name": group_name or "",
            })
        return rows
    finally:
        conn.close()


def lookup_tlingx_user_id(account: str) -> str | None:
    """按登录账号找 808 用户 id，供区域查车按组织过滤。"""
    name = (account or "").strip()
    if not name:
        return None
    conn = _connect_mysql()
    if conn is None:
        return None
    try:
        cur = conn.cursor()
        cur.execute("SELECT id FROM tlingx_user WHERE account=%s LIMIT 1", (name,))
        row = cur.fetchone()
        return str(row[0]).strip() if row and row[0] is not None else None
    except Exception as e:  # noqa: BLE001
        logger.debug("JT808 查用户失败 account=%s: %s", name, e)
        return None
    finally:
        conn.close()


def search_cars_in_bounds(
    min_lng: float,
    min_lat: float,
    max_lng: float,
    max_lat: float,
    *,
    jt808_user_id: str | None = None,
    plates: set[str] | None = None,
    limit: int = 5000,
) -> list[dict]:
    """按 WGS84 矩形查 tgps_car 最后定位，在线和离线都返回。"""
    if plates is not None and not plates:
        return []
    conn = _connect_mysql()
    if conn is None:
        raise RuntimeError("808 车辆库不可用")
    try:
        cur = conn.cursor()
        where = [
            "c.lat IS NOT NULL",
            "c.lng IS NOT NULL",
            "c.lat BETWEEN %s AND %s",
            "c.lng BETWEEN %s AND %s",
            "NOT (c.lat = 0 AND c.lng = 0)",
        ]
        params: list = [min_lat, max_lat, min_lng, max_lng]
        uid = (jt808_user_id or "").strip()
        if uid:
            where.append(
                "c.group_id IN (SELECT group_id FROM tgps_group_user WHERE user_id=%s)"
            )
            params.append(uid)
        if plates is not None:
            plate_list = sorted({p.strip() for p in plates if p and p.strip()})
            if not plate_list:
                return []
            where.append("c.carno IN (" + ",".join(["%s"] * len(plate_list)) + ")")
            params.extend(plate_list)
        cap = max(1, min(int(limit or 5000), 5000))
        sql = (
            "SELECT c.id, c.tid, c.carno, c.lat, c.lng, c.speed, c.direction, "
            "c.gpstime, c.systime, c.online, IFNULL(g.name, '') "
            "FROM tgps_car c LEFT JOIN tgps_group g ON g.id = c.group_id "
            "WHERE " + " AND ".join(where) + " LIMIT %s"
        )
        params.append(cap)
        cur.execute(sql, params)
        rows = []
        for rec in cur.fetchall():
            online_raw = rec[9]
            online = 1 if str(online_raw).strip() in {"1", "true", "True"} else 0
            try:
                speed = float(rec[5] or 0)
            except (TypeError, ValueError):
                speed = 0.0
            status_jt808 = 4 if online != 1 else (2 if speed > 0 else 3)
            gpstime = "".join(ch for ch in str(rec[7] or "") if ch.isdigit())[:14]
            systime = "".join(ch for ch in str(rec[8] or "") if ch.isdigit())[:14]
            plate = str(rec[2] or "").replace("\u3000", " ").strip()
            if " " in plate:
                plate = plate.split(" ", 1)[0]
            rows.append(
                {
                    "car_id": str(rec[0]),
                    "id": str(rec[0]),
                    "tid": str(rec[1] or ""),
                    "carno": plate,
                    "lat": float(rec[3]),
                    "lng": float(rec[4]),
                    "speed": speed,
                    "direction": rec[6] if rec[6] is not None else 0,
                    "gpstime": gpstime,
                    "systime": systime,
                    "online": online,
                    "status_jt808": status_jt808,
                    "group_name": str(rec[10] or ""),
                    "alarm_str": "-",
                    "status_str": "-",
                    "type": "0x0200",
                }
            )
        return rows
    finally:
        conn.close()


def _connect_mysql() -> pymysql.connections.Connection | None:
    try:
        return pymysql.connect(
            host=settings.jt808_mysql_host,
            port=int(settings.jt808_mysql_port),
            user=settings.jt808_mysql_user,
            password=settings.jt808_mysql_password,
            database=settings.jt808_mysql_database,
            charset="utf8mb4",
            connect_timeout=min(8.0, settings.jt808_sync_timeout),
            read_timeout=15,
            write_timeout=15,
        )
    except Exception as e:  # noqa: BLE001
        logger.debug("JT808 MySQL 不可用（通道同步跳过）: %s", e)
        return None


def _car_id_by_tid_mysql(cur, tid: str) -> int | None:
    cur.execute("select id from tgps_car where tid=%s limit 1", (tid,))
    row = cur.fetchone()
    return int(row[0]) if row else None


def _mysql_ensure_car(tid: str, carno: str, sim: str, group_id: int) -> int | None:
    """808 的 1251 新建不写 sim，而 tgps_car.sim 又无默认值。这里先插入再交给 1251 更新。"""
    conn = _connect_mysql()
    if conn is None:
        return None
    try:
        cur = conn.cursor()
        existed = _car_id_by_tid_mysql(cur, tid)
        if existed is not None:
            if sim:
                cur.execute("update tgps_car set sim=%s, carno=%s where id=%s", (sim, carno, existed))
                conn.commit()
            return existed
        now = datetime.now()
        now14 = now.strftime("%Y%m%d%H%M%S")
        stime = now.strftime("%Y%m%d")
        etime = (now + timedelta(days=365)).strftime("%Y%m%d")
        cur.execute(
            "insert into tgps_car(tid,carno,sim,group_id,icon_type,oiltype_id,create_time,modify_time,stime,etime) "
            "values(%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)",
            (tid, carno, sim or "", int(group_id), "car_icon_0", 0, now14, now14, stime, etime),
        )
        conn.commit()
        cid = int(cur.lastrowid) if cur.lastrowid else _car_id_by_tid_mysql(cur, tid)
        logger.info("JT808 MySQL 预插入车辆 tid=%s carno=%s id=%s", tid, carno, cid)
        return cid
    except Exception as e:  # noqa: BLE001
        logger.warning("JT808 MySQL 预插入车辆失败 tid=%s carno=%s: %s", tid, carno, e)
        return None
    finally:
        conn.close()


def _sync_channels_mysql(tid: str, data: dict, car_id: int | None = None) -> None:
    """按实际勾选的通道号写入 tgps_car_tdh。只装 2 号摄像头时只写 2 号，不补一个黑屏的 1 号。"""
    explicit = _explicit_channel_numbers(data)
    if explicit is None:
        ch = _channel_num_from_data(data)
        channels = list(range(1, ch + 1)) if ch > 0 else []
    else:
        channels = explicit
    conn = _connect_mysql()
    if conn is None:
        return
    try:
        with conn.cursor() as cur:
            cid = car_id or _car_id_by_tid_mysql(cur, tid)
            if cid is None:
                return
            cur.execute("delete from tgps_car_tdh where car_id=%s", (cid,))
            for t in channels:
                cur.execute(
                    "insert into tgps_car_tdh(car_id,tdh,name) values(%s,%s,%s)",
                    (cid, str(t), f"CH-{t}"),
                )
            cur.execute(
                "update tgps_car set channel_num=%s where id=%s",
                (len(channels), cid),
            )
        conn.commit()
    except Exception as e:  # noqa: BLE001
        try:
            conn.rollback()
        except Exception:  # noqa: BLE001
            pass
        logger.warning("JT808 通道表同步失败 tid=%s: %s", tid, e)
    finally:
        conn.close()


# ---------- 读取本地车辆 ----------

async def _load_vehicle(vehicle_id: int) -> dict | None:
    from sqlalchemy import select

    from app.database import AsyncSessionLocal
    from app.models import Driver, OrgCompany, Vehicle, VehicleDevice

    async with AsyncSessionLocal() as s:
        v = await s.scalar(select(Vehicle).where(Vehicle.id == vehicle_id).limit(1))
        if v is None:
            return None
        d = await s.scalar(
            select(VehicleDevice)
            .where(VehicleDevice.vehicle_id == vehicle_id, VehicleDevice.is_main.is_(True))
            .limit(1)
        )
        gid = None
        if v.company_id:
            co = await s.scalar(select(OrgCompany).where(OrgCompany.id == v.company_id).limit(1))
            if co and co.jt808_group_id:
                gid = int(co.jt808_group_id)
        dname = None
        if v.driver_id:
            dname = await s.scalar(select(Driver.name).where(Driver.id == v.driver_id).limit(1))
        driver_name = (v.driver_name or dname or "").strip() or None
        return {
            "id": v.id,
            "plate_no": v.plate_no,
            "plate_color": v.plate_color,
            "vin": v.vin,
            "engine_no": v.engine_no,
            "product_model_code": v.product_model_code,
            "frame_no": v.frame_no,
            "vehicle_type_code": v.vehicle_type_code,
            "vehicle_length": v.vehicle_length,
            "vehicle_width": v.vehicle_width,
            "vehicle_height": v.vehicle_height,
            "loaded_weight": v.loaded_weight,
            "vehicle_payload": v.vehicle_payload,
            "curb_weight": v.curb_weight,
            "urea_info": v.urea_info,
            "coolant_temp_high_threshold": v.coolant_temp_high_threshold,
            "fuel_level_low_threshold": v.fuel_level_low_threshold,
            "reagent_level_low_threshold": v.reagent_level_low_threshold,
            "dpf_pressure_high_threshold": v.dpf_pressure_high_threshold,
            "scr_downstream_abnormal_threshold": v.scr_downstream_abnormal_threshold,
            "nox_abnormal_threshold": v.nox_abnormal_threshold,
            "channel_count": v.channel_count,
            "channels": (d.channels if d and d.channels else []),
            "contact_name": v.contact_name,
            "contact_phone": v.contact_phone,
            "owner_name": v.owner_name,
            "remark": v.remark,
            "device_no": (d.device_no if d else None),
            "sim_no": (d.sim_no if d else None),
            "terminal_type": (d.terminal_type if d else None),
            "group_id": gid,
            "driver_name": driver_name,
            "vehicle_category": v.vehicle_category,
            "vehicle_type": v.vehicle_type,
            "vehicle_type_ii": v.vehicle_type_ii,
            "vehicle_usage": v.vehicle_usage,
            "status": v.status,
            "brand": v.brand,
            "model": v.model,
            "manufacturer": v.manufacturer,
            "engine_displacement": v.engine_displacement,
            "fuel_tank_capacity": v.fuel_tank_capacity,
            "fuel_tank": v.fuel_tank,
            "rapid_acceleration": v.rapid_acceleration,
            "rapid_deceleration": v.rapid_deceleration,
            "battery_capacity": v.battery_capacity,
            "range_mileage": v.range_mileage,
            "battery_no": v.battery_no,
            "motor_no": v.motor_no,
            "vehicle_grade": v.vehicle_grade,
            "route": v.route,
            "agent": v.agent,
            "mileage_offset": v.mileage_offset,
            "mileage_factor": v.mileage_factor,
            "speed_limit": v.speed_limit,
            "track_retain_days": v.track_retain_days,
            "icon_id": v.icon_id,
            "night_speed_enabled": v.night_speed_enabled,
            "night_start_time": v.night_start_time,
            "night_end_time": v.night_end_time,
            "night_speed_percent": v.night_speed_percent,
            "plate_login": v.plate_login,
            "is_connect": v.is_connect,
            "install_date": v.install_date.isoformat() if v.install_date else None,
            "service_start_date": v.service_start_date.isoformat() if v.service_start_date else None,
            "service_end_date": v.service_end_date.isoformat() if v.service_end_date else None,
            "scrap_date": v.scrap_date.isoformat() if v.scrap_date else None,
            "inspect_date": v.inspect_date.isoformat() if v.inspect_date else None,
        }


# ---------- 后台任务 ----------

async def bg_upsert(vehicle_id: int, old_device_no: str | None = None) -> None:
    if not _enabled():
        return
    data = await _load_vehicle(vehicle_id)
    if not data:
        return
    old = (old_device_no or "").strip()
    new = (data.get("device_no") or "").strip()
    if old and old != new:
        await _sync_delete(old, data.get("plate_no"))
    await _sync_upsert(data)


async def bg_delete(device_no: str | None, plate_no: str | None = None) -> None:
    if not _enabled():
        return
    await _sync_delete(device_no, plate_no)


async def delete_now(device_no: str | None, plate_no: str | None = None) -> bool | None:
    """立即执行删除并返回结果；None 表示同步开关关闭。"""
    if not _enabled():
        return None
    return await _sync_delete(device_no, plate_no)


async def upsert_now(vehicle_id: int, old_device_no: str | None = None) -> bool | None:
    """立即执行新增/更新同步并返回结果；None 表示同步开关关闭。"""
    if not _enabled():
        return None
    data = await _load_vehicle(vehicle_id)
    if not data:
        return False
    old = (old_device_no or "").strip()
    new = (data.get("device_no") or "").strip()
    if old and old != new:
        await _sync_delete(old, data.get("plate_no"))
    return await _sync_upsert(data)
