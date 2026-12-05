"""实时监控用：按选中车辆检测 OBD 接口是否异常。"""
from __future__ import annotations

import asyncio

from fastapi import APIRouter, Query

from app.database import AsyncSessionLocal
from app.obd_anomaly_scan import check_obd_anomaly_for_car_ids, live_fault_for_car

router = APIRouter(prefix="/api/obd-anomaly", tags=["obd-anomaly"])


@router.get("/check")
async def obd_anomaly_check(car_ids: str = Query("", description="808 车辆 id，逗号分隔")):
    ids: list[int] = []
    for part in str(car_ids or "").split(","):
        part = part.strip()
        if not part:
            continue
        try:
            ids.append(int(part))
        except ValueError:
            continue
    async with AsyncSessionLocal() as db:
        data = await check_obd_anomaly_for_car_ids(db, ids)
    return {"ok": True, **data}


@router.get("/live-fault")
async def obd_live_fault(
    car_id: int | None = Query(None, ge=1, description="808 车辆 id"),
    car_ids: str = Query("", description="多个 808 车辆 id，逗号分隔"),
):
    """没有 41 02 记录时，仍返回这些车已上报的故障码。"""
    ids: list[int] = []
    for part in str(car_ids or "").split(","):
        part = part.strip()
        if not part:
            continue
        try:
            ids.append(int(part))
        except ValueError:
            continue
    if ids:
        items = await asyncio.gather(*(live_fault_for_car(cid) for cid in ids[:20]))
        return {"ok": True, "items": list(items)}
    if car_id is None:
        return {"ok": True, "car_id": None, "tid": "", "code": ""}
    data = await live_fault_for_car(car_id)
    return {"ok": True, **data}
