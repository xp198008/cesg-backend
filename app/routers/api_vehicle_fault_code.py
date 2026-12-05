"""车辆故障码字典。数据在 808 库，不进 CESG。"""
from __future__ import annotations

import asyncio

from fastapi import APIRouter, File, HTTPException, Query, UploadFile

from app.jt808_fault_code import list_fault_codes_sync, parse_fault_code_workbook, upsert_fault_codes_sync

router = APIRouter(prefix="/api/vehicle-fault-code", tags=["vehicle-fault-code"])
ops_router = APIRouter(tags=["vehicle-fault-code"])

_MAX_UPLOAD = 8 * 1024 * 1024


@router.get("/list")
async def list_vehicle_fault_codes():
    """实时监控对照故障描述。读 808 库。"""
    try:
        data = await asyncio.to_thread(list_fault_codes_sync, unlimited=True)
    except Exception as exc:  # noqa: BLE001
        raise HTTPException(status_code=503, detail="读取 808 故障码字典失败") from exc
    return {"ok": True, "items": data["items"], "total": data["total"], "source": "jt808"}


@ops_router.get("/api/obd-status/fault-codes")
async def ops_list_fault_codes(
    q: str = Query(""),
    page: int = Query(1, ge=1),
    page_size: int = Query(20, ge=1, le=200),
):
    try:
        data = await asyncio.to_thread(
            list_fault_codes_sync,
            keyword=q,
            page=page,
            page_size=page_size,
        )
    except Exception as exc:  # noqa: BLE001
        raise HTTPException(status_code=503, detail="读取 808 故障码字典失败") from exc
    return {"ok": True, **data, "page": page, "page_size": page_size, "source": "jt808"}


@ops_router.post("/api/obd-status/fault-codes/upload")
async def ops_upload_fault_codes(file: UploadFile = File(...)):
    name = (file.filename or "").lower()
    if not name.endswith(".xlsx"):
        raise HTTPException(status_code=400, detail="请上传 .xlsx 文件，格式与 GZM.xlsx 相同")
    raw = await file.read()
    if not raw:
        raise HTTPException(status_code=400, detail="文件是空的")
    if len(raw) > _MAX_UPLOAD:
        raise HTTPException(status_code=400, detail="文件超过 8MB")
    try:
        items = await asyncio.to_thread(parse_fault_code_workbook, raw)
        result = await asyncio.to_thread(upsert_fault_codes_sync, items)
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc
    except Exception as exc:  # noqa: BLE001
        raise HTTPException(status_code=503, detail="写入 808 故障码字典失败") from exc
    return {"ok": True, "source": "jt808", **result}
