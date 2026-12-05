"""高德逆地理编码（与 JT808 AddressService.getAddressByGaode 对齐）。

优先使用 CESG 库 map_api_config.web_service_key（日常从 808 appkey1 同步）；
调用失败时强制从 808 再取一次并回写；仍无 Key 时不回退 JS Key。
"""
from __future__ import annotations

import asyncio
import logging
from typing import Any

import httpx
from sqlalchemy.ext.asyncio import AsyncSession

from app.amap_web_service_key import with_web_service_key
from app.geo_utils import wgs84_to_gcj02
from app.jt808_address import (
    jt808_address_enabled,
    lookup_jt808_address_cache,
    save_jt808_address_cache,
)

_logger = logging.getLogger(__name__)

_REGEO_URL = "https://restapi.amap.com/v3/geocode/regeo"
_PHOTON_URL = "https://photon.komoot.io/reverse"
_HTTP_TIMEOUT = 3.0
_PHOTON_TIMEOUT = 8.0
_MAX_ADDRESS_LEN = 512
_PHOTON_HEADERS = {
    "User-Agent": "CESG/address-regeo",
    "Accept": "application/json",
}

_mem_cache: dict[str, str] = {}
_PLACEHOLDERS = {"0", "1", "--", "—", "-", "null", "none", "nil"}


def _usable_existing(existing: str | None) -> str:
    text = (existing or "").strip()
    if not text or text.lower() in _PLACEHOLDERS:
        return ""
    return text[:_MAX_ADDRESS_LEN]


def _cache_key(lat: float, lng: float) -> str:
    return f"{round(lat, 3)}:{round(lng, 3)}"


def _valid_coord(lat: float | None, lng: float | None) -> bool:
    if lat is None or lng is None:
        return False
    try:
        la, ln = float(lat), float(lng)
    except (TypeError, ValueError):
        return False
    if la == 0 and ln == 0:
        return False
    return -90 <= la <= 90 and -180 <= ln <= 180


def _parse_regeo_body(data: dict[str, Any]) -> str | None:
    if str(data.get("status")) != "1":
        return None
    regeocode = data.get("regeocode")
    if not isinstance(regeocode, dict):
        return None
    addr = regeocode.get("formatted_address")
    if not addr:
        return None
    text = str(addr).strip()
    pois = regeocode.get("pois")
    if isinstance(pois, list) and len(pois) > 1:
        poi = pois[1]
        if isinstance(poi, dict):
            try:
                dist = int(float(poi.get("distance") or 0))
                name = str(poi.get("name") or "").strip()
                if dist and name:
                    text = f"{text},距{name}{dist}米"
            except (TypeError, ValueError):
                pass
    return text[:_MAX_ADDRESS_LEN] if text else None


async def _regeo_gcj_location(
    api_key: str,
    lat_gcj: float,
    lng_gcj: float,
    *,
    cache_lat: float | None = None,
    cache_lng: float | None = None,
) -> str | None:
    """高德逆地理：location 须为 GCJ02。缓存键可用原始查询坐标。"""
    key = (api_key or "").strip()
    if not key or not _valid_coord(lat_gcj, lng_gcj):
        return None
    ck_lat = float(cache_lat if cache_lat is not None else lat_gcj)
    ck_lng = float(cache_lng if cache_lng is not None else lng_gcj)
    ck = _cache_key(ck_lat, ck_lng)
    cached = _mem_cache.get(ck)
    if cached:
        return cached

    jt808_cached = await asyncio.to_thread(lookup_jt808_address_cache, ck_lat, ck_lng)
    if jt808_cached:
        _mem_cache[ck] = jt808_cached
        return jt808_cached

    try:
        async with httpx.AsyncClient(timeout=_HTTP_TIMEOUT) as client:
            resp = await client.get(
                _REGEO_URL,
                params={
                    "key": key,
                    "location": f"{float(lng_gcj)},{float(lat_gcj)}",
                    "extensions": "all",
                    "roadlevel": "0",
                },
            )
            data = resp.json()
    except Exception as exc:  # noqa: BLE001
        _logger.warning("高德逆地理请求失败: %s", exc)
        return None

    if not isinstance(data, dict) or str(data.get("status")) != "1":
        _logger.warning(
            "高德逆地理失败 status=%s info=%s",
            (data or {}).get("status") if isinstance(data, dict) else None,
            (data or {}).get("info") if isinstance(data, dict) else None,
        )
        return None

    address = _parse_regeo_body(data if isinstance(data, dict) else {})
    if not address:
        return None
    _mem_cache[ck] = address
    await asyncio.to_thread(save_jt808_address_cache, ck_lat, ck_lng, address)
    return address


def _parse_photon_body(data: dict[str, Any]) -> str | None:
    features = data.get("features")
    if not isinstance(features, list) or not features:
        return None
    first = features[0]
    props = first.get("properties") if isinstance(first, dict) else None
    if not isinstance(props, dict):
        return None
    parts: list[str] = []
    for key in ("state", "county", "city", "district", "street", "name"):
        val = str(props.get(key) or "").strip()
        if not val or val in parts:
            continue
        parts.append(val)
    text = "".join(parts)
    return text[:_MAX_ADDRESS_LEN] if text else None


async def _regeo_photon(lat: float, lng: float) -> str | None:
    """OSM Photon 兜底：不依赖高德 Key，坐标按 WGS84。"""
    if not _valid_coord(lat, lng):
        return None
    try:
        async with httpx.AsyncClient(timeout=_PHOTON_TIMEOUT, follow_redirects=True) as client:
            resp = await client.get(
                _PHOTON_URL,
                params={"lat": float(lat), "lon": float(lng)},
                headers=_PHOTON_HEADERS,
            )
            if resp.status_code != 200:
                _logger.warning("Photon逆地理 HTTP %s", resp.status_code)
                return None
            data = resp.json()
    except Exception as exc:  # noqa: BLE001
        _logger.warning("Photon逆地理请求失败: %s", exc)
        return None
    if not isinstance(data, dict):
        return None
    return _parse_photon_body(data)


async def _remember_address(lat: float, lng: float, address: str) -> str:
    text = (address or "").strip()[:_MAX_ADDRESS_LEN]
    if not text:
        return ""
    ck = _cache_key(float(lat), float(lng))
    _mem_cache[ck] = text
    await asyncio.to_thread(save_jt808_address_cache, float(lat), float(lng), text)
    return text


async def regeo_wgs84(api_key: str, lat: float, lng: float) -> str | None:
    if not _valid_coord(lat, lng):
        return None
    if (api_key or "").strip():
        lng_gcj, lat_gcj = wgs84_to_gcj02(float(lng), float(lat))
        addr = await _regeo_gcj_location(
            api_key, lat_gcj, lng_gcj, cache_lat=float(lat), cache_lng=float(lng)
        )
        if addr:
            return addr
    photon = await _regeo_photon(float(lat), float(lng))
    if photon:
        return await _remember_address(float(lat), float(lng), photon)
    return None


async def regeo_gcj02(api_key: str, lat: float, lng: float) -> str | None:
    """坐标已是 GCJ02 时直接逆地理（停车报警落库坐标）。"""
    return await _regeo_gcj_location(api_key, float(lat), float(lng))


async def resolve_address_wgs84(
    db: AsyncSession,
    lat: float | None,
    lng: float | None,
    *,
    existing: str | None = None,
) -> str:
    existing_ok = _usable_existing(existing)
    if existing_ok:
        return existing_ok
    if not jt808_address_enabled():
        pass  # 808 关闭时仍允许 CESG 侧补地址
    if not _valid_coord(lat, lng):
        return ""

    # 先走本地/808 地址缓存，避免无谓消耗 Key
    jt808_cached = await asyncio.to_thread(lookup_jt808_address_cache, float(lat), float(lng))
    if jt808_cached:
        return jt808_cached[:_MAX_ADDRESS_LEN]

    async def _call(key: str) -> str | None:
        # 绕过 regeo_wgs84 内失败写空缓存导致二次刷新无法再试：直接请求
        ck = _cache_key(float(lat), float(lng))
        _mem_cache.pop(ck, None)
        return await regeo_wgs84(key, float(lat), float(lng))

    resolved, _key, source = await with_web_service_key(
        db,
        _call,
        is_success=lambda addr: bool(addr and str(addr).strip()),
    )
    if resolved:
        _logger.debug("逆地理成功 source=%s", source)
        return str(resolved).strip()[:_MAX_ADDRESS_LEN]
    photon = await _regeo_photon(float(lat), float(lng))
    if photon:
        _logger.debug("高德 Key 不可用，已用 Photon 补地址")
        return await _remember_address(float(lat), float(lng), photon)
    _logger.debug("无可用逆地理结果（web_service_key / 808 appkey1 / Photon）")
    return ""


async def resolve_address_gcj02(
    db: AsyncSession,
    lat: float | None,
    lng: float | None,
    *,
    existing: str | None = None,
) -> str:
    """落库已是 GCJ02 的坐标补全地址（勿再走 WGS→GCJ）。"""
    existing_ok = _usable_existing(existing)
    if existing_ok:
        return existing_ok
    if not _valid_coord(lat, lng):
        return ""

    jt808_cached = await asyncio.to_thread(lookup_jt808_address_cache, float(lat), float(lng))
    if jt808_cached:
        return jt808_cached[:_MAX_ADDRESS_LEN]

    async def _call(key: str) -> str | None:
        ck = _cache_key(float(lat), float(lng))
        _mem_cache.pop(ck, None)
        return await regeo_gcj02(key, float(lat), float(lng))

    resolved, _key, source = await with_web_service_key(
        db,
        _call,
        is_success=lambda addr: bool(addr and str(addr).strip()),
    )
    if resolved:
        _logger.debug("GCJ逆地理成功 source=%s", source)
        return str(resolved).strip()[:_MAX_ADDRESS_LEN]
    photon = await _regeo_photon(float(lat), float(lng))
    if photon:
        return await _remember_address(float(lat), float(lng), photon)
    return ""
