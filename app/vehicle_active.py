"""停用车辆的业务数据只隐藏、不删除。基础数据车辆列表不受影响。"""
from __future__ import annotations

from sqlalchemy import and_, or_, select
from sqlalchemy.ext.asyncio import AsyncSession

from app.models import Vehicle

_DISABLED_STATUSES = ("停用", "disabled")
_DELETED_STATUSES = ("已删除", "deleted")


def disabled_vehicle_status_clause():
    """停用，以及逻辑删除。业务查询用它把车藏起来；基础资料列表另再排除已删除。"""
    status = Vehicle.status
    return or_(
        status.in_(_DISABLED_STATUSES + _DELETED_STATUSES),
        status.like("停用,%"),
        status.like("disabled,%"),
        status.like("已删除,%"),
        status.like("deleted,%"),
    )


def deleted_vehicle_status_clause():
    """逻辑删除：基础资料和业务数据都不再展示，记录仍保留。"""
    status = Vehicle.status
    return or_(
        status.in_(_DELETED_STATUSES),
        status.like("已删除,%"),
        status.like("deleted,%"),
    )


def hidden_vehicle_status_clause():
    return or_(disabled_vehicle_status_clause(), deleted_vehicle_status_clause())


def business_row_visible_clause(vehicle_id_col, plate_col=None):
    """业务行可见：关联车辆未停用、未逻辑删除。没有车辆主键时再按车牌排除。"""
    hidden_ids = select(Vehicle.id).where(hidden_vehicle_status_clause())
    visible = or_(vehicle_id_col.is_(None), vehicle_id_col.not_in(hidden_ids))
    if plate_col is None:
        return visible
    disabled_plates = select(Vehicle.plate_no).where(
        hidden_vehicle_status_clause(),
        Vehicle.plate_no.isnot(None),
        Vehicle.plate_no != "",
    )
    return and_(
        visible,
        or_(
            vehicle_id_col.is_not(None),
            plate_col.is_(None),
            plate_col == "",
            plate_col.not_in(disabled_plates),
        ),
    )


async def load_disabled_plate_nos(db: AsyncSession) -> set[str]:
    rows = (
        await db.scalars(
            select(Vehicle.plate_no).where(
                hidden_vehicle_status_clause(),
                Vehicle.plate_no.isnot(None),
                Vehicle.plate_no != "",
            )
        )
    ).all()
    return {str(plate).strip() for plate in rows if str(plate or "").strip()}
