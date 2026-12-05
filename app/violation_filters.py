"""报警记录列表/统计的公共过滤条件。"""
from __future__ import annotations

import json
from typing import Any

from sqlalchemy import and_, not_, or_

from app.alarm_type_gate import build_disabled_alarm_type_exclusion_clause
from app.models import VehicleViolation
from app.vehicle_active import business_row_visible_clause

# 与 obd_speed_monitor.SOURCE_OBD_SPEED 一致：无图片/视频也可展示
OBD_SPEED_SOURCE = "obd_speed"
# 禁入/禁出围栏报警：无现场照片，与 OBD 超速一样直接进入处理页
FENCE_ACCESS_SOURCE = "fence_access"

_UNKNOWN_VIOLATION_TYPE_MARKERS = (
    "未知报警类型",
    "系统将未知报警类型",
)


def is_tamper_alarm_name(name: Any) -> bool:
    """防拆报警来自终端 IO，没有主动安全取证，不要求图片/视频。"""
    return "防拆" in str(name or "")


def is_camera_obstruction_alarm_name(name: Any) -> bool:
    """遮挡摄像头：画面被挡，AI 认不出，留给人工处理。"""
    return "遮挡摄像头" in str(name or "")


def camera_obstruction_type_clause():
    return VehicleViolation.violation_type_name.like("%遮挡摄像头%")


def is_unknown_violation_type_name(name: Any) -> bool:
    """808 等平台无法识别类型码时返回的占位名称，业务侧不入库、不展示。"""
    text = str(name or "").strip()
    if not text:
        return False
    for marker in _UNKNOWN_VIOLATION_TYPE_MARKERS:
        if marker in text:
            return True
    return "未知" in text and "报警类型" in text


def violation_type_is_known_clause():
    """SQLAlchemy：排除未知报警类型名称。"""
    unknown = or_(
        *[
            VehicleViolation.violation_type_name.ilike(f"%{marker}%")
            for marker in _UNKNOWN_VIOLATION_TYPE_MARKERS
        ],
        and_(
            VehicleViolation.violation_type_name.ilike("%未知%"),
            VehicleViolation.violation_type_name.ilike("%报警类型%"),
        ),
    )
    return or_(
        VehicleViolation.violation_type_name.is_(None),
        VehicleViolation.violation_type_name == "",
        not_(unknown),
    )


def has_displayable_media_evidence(
    ttx_evidence_refs: Any = None,
    stream_snapshot_refs: Any = None,
) -> bool:
    """是否存在可展示的图片或视频（ttx_evidence_refs 或 stream_snapshot_refs）。"""
    media = ttx_evidence_refs
    if isinstance(media, str):
        try:
            media = json.loads(media)
        except json.JSONDecodeError:
            media = None
    if isinstance(media, dict):
        images = media.get("images")
        videos = media.get("videos")
        if (isinstance(images, list) and len(images) > 0) or (
            isinstance(videos, list) and len(videos) > 0
        ):
            return True

    snaps = stream_snapshot_refs
    if isinstance(snaps, str):
        try:
            snaps = json.loads(snaps)
        except json.JSONDecodeError:
            snaps = None
    if isinstance(snaps, list) and len(snaps) > 0:
        return True
    return False


def is_obd_speed_source(source: Any) -> bool:
    return str(source or "").strip().lower() == OBD_SPEED_SOURCE


def is_fence_access_source(source: Any) -> bool:
    return str(source or "").strip().lower() == FENCE_ACCESS_SOURCE


def is_fence_access_alarm_name(name: Any) -> bool:
    text = str(name or "")
    return "禁入报警" in text or "禁出报警" in text


def violation_ready_for_human_clause():
    """状态已明确、可以人工处理：OBD/人工录入，或 AI 已评估（ai_queried）。"""
    return or_(
        VehicleViolation.ai_queried.is_(True),
        VehicleViolation.source == OBD_SPEED_SOURCE,
        VehicleViolation.source.ilike(OBD_SPEED_SOURCE),
        VehicleViolation.source == FENCE_ACCESS_SOURCE,
        VehicleViolation.source.ilike(FENCE_ACCESS_SOURCE),
        VehicleViolation.source == "manual",
        VehicleViolation.source.ilike("manual"),
        VehicleViolation.violation_type_name.ilike("OBD%"),
        VehicleViolation.violation_type_name.like("%防拆%"),
        VehicleViolation.violation_type_name.like("%禁入报警%"),
        VehicleViolation.violation_type_name.like("%禁出报警%"),
        camera_obstruction_type_clause(),
    )


def human_pending_violation_clause():
    """待处理任务 / 报警记录处理：只计明确等人处理的记录。

    不含「已入库待AI分析中」：status 仍是待处理，但 ai_queried 未置位。
    仍含确认处理待审核（preprocess）。
    """
    return or_(
        and_(VehicleViolation.status == "待处理", violation_ready_for_human_clause()),
        and_(
            VehicleViolation.status == "待审核",
            VehicleViolation.pre_audit_kind == "preprocess",
        ),
    )


def is_manual_source(source: Any) -> bool:
    return str(source or "").strip().lower() == "manual"


def violation_row_is_page_visible(row: Any) -> bool:
    """页面可见性：OBD 超速 / 人工录入始终可见；其它来源须有图片/视频证据。"""
    if row is None:
        return False
    if is_obd_speed_source(getattr(row, "source", None)):
        return True
    if is_manual_source(getattr(row, "source", None)):
        return True
    if is_tamper_alarm_name(getattr(row, "violation_type_name", None)):
        return True
    if is_fence_access_source(getattr(row, "source", None)):
        return True
    if is_fence_access_alarm_name(getattr(row, "violation_type_name", None)):
        return True
    return has_displayable_media_evidence(
        getattr(row, "ttx_evidence_refs", None),
        getattr(row, "stream_snapshot_refs", None),
    )


def _ttx_or_stream_media_clause():
    """SQL：ttx_evidence_refs 含非空 images/videos，或 stream_snapshot_refs 抓拍数组非空。"""
    has_ttx_media = or_(
        VehicleViolation.ttx_evidence_refs.like('%"images":[{%'),
        VehicleViolation.ttx_evidence_refs.like('%"images": [{%'),
        VehicleViolation.ttx_evidence_refs.like('%"videos":[{%'),
        VehicleViolation.ttx_evidence_refs.like('%"videos": [{%'),
    )
    has_stream = and_(
        VehicleViolation.stream_snapshot_refs.isnot(None),
        VehicleViolation.stream_snapshot_refs != "",
        VehicleViolation.stream_snapshot_refs != "[]",
        or_(
            VehicleViolation.stream_snapshot_refs.like("[{%"),
            VehicleViolation.stream_snapshot_refs.like('["%'),
        ),
    )
    return or_(has_ttx_media, has_stream)


def violation_has_media_evidence_clause():
    """SQL：OBD 超速 / 人工录入始终可见；其它来源须证据 JSON 含图片/视频或抓拍。"""
    return or_(
        VehicleViolation.source == OBD_SPEED_SOURCE,
        VehicleViolation.source.ilike(OBD_SPEED_SOURCE),
        VehicleViolation.source == FENCE_ACCESS_SOURCE,
        VehicleViolation.source.ilike(FENCE_ACCESS_SOURCE),
        VehicleViolation.source == "manual",
        VehicleViolation.source.ilike("manual"),
        VehicleViolation.violation_type_name.like("%防拆%"),
        VehicleViolation.violation_type_name.like("%禁入报警%"),
        VehicleViolation.violation_type_name.like("%禁出报警%"),
        _ttx_or_stream_media_clause(),
    )


def violation_non_obd_has_media_clause():
    """SQL：非 OBD 且必须有图片/视频证据（供自动 AI 评估候选）。"""
    return and_(
        or_(
            VehicleViolation.source.is_(None),
            VehicleViolation.source == "",
            not_(VehicleViolation.source.ilike(OBD_SPEED_SOURCE)),
        ),
        _ttx_or_stream_media_clause(),
    )


def violation_list_visibility(disabled_alarm_type_names: list[str] | None = None):
    """列表/统计可见条件：

    - 不展示 JT808 同步且未关联 CESG 车辆的记录
    - 不展示未知类型；停用类型历史记录软隐藏
    - 除 OBD 超速、人工录入、防拆报警外，无图片/视频证据的记录不展示
    - OBD 超速第一张图车速尚未核验完的记录不展示
    """
    return and_(
        violation_type_is_known_clause(),
        or_(
            ~VehicleViolation.source.ilike("jt808%"),
            VehicleViolation.vehicle_id.isnot(None),
        ),
        violation_has_media_evidence_clause(),
        _not_pending_photo_speed_gate(),
        build_disabled_alarm_type_exclusion_clause(disabled_alarm_type_names),
        business_row_visible_clause(VehicleViolation.vehicle_id, VehicleViolation.plate_no),
    )


def _not_pending_photo_speed_gate():
    """OBD 超速等第一张图的车速核验完再展示，核验中先不进列表和统计。"""
    return or_(
        VehicleViolation.raw_preview.is_(None),
        VehicleViolation.raw_preview == "",
        ~VehicleViolation.raw_preview.like('%"photo_speed_gate": "pending"%'),
        ~VehicleViolation.raw_preview.like('%"photo_speed_gate": "await_road"%'),
    )
