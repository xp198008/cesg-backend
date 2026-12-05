"""系统盘空间不足时自动清理 MySQL binlog（OBD-STATUS 可看、可手动跑一轮）。"""
from __future__ import annotations

import asyncio
import logging
import os
import shutil
from typing import Any

from sqlalchemy import text

from app.database import DATABASE_URL, engine
from app.shared_scheduler_flag import SharedSchedulerFlag
from app.timeutil import china_now_naive

logger = logging.getLogger(__name__)

_INTERVAL_SEC = 120
_USED_PCT = 85.0
_FREE_BYTES = 8 * 1024 * 1024 * 1024
_KEEP_STEPS = (7, 5, 3, 2)
_MIN_KEEP_DAYS = 2
disk_cleanup_flag = SharedSchedulerFlag("disk-cleanup")


def _root_path() -> str:
    if os.name == "nt":
        return os.environ.get("SystemDrive", "C:") + "\\"
    return "/"


def _fmt_bytes(n: int | float | None) -> str:
    try:
        x = float(n or 0)
    except (TypeError, ValueError):
        return "—"
    for unit in ("B", "KB", "MB", "GB", "TB"):
        if x < 1024 or unit == "TB":
            if unit == "B":
                return f"{int(x)} B"
            return f"{x:.1f} {unit}"
        x /= 1024
    return "—"


def disk_snapshot() -> dict[str, Any]:
    path = _root_path()
    usage = shutil.disk_usage(path)
    total = int(usage.total)
    used = int(usage.used)
    free = int(usage.free)
    used_pct = round(100.0 * used / total, 1) if total else 0.0
    free_pct = round(100.0 * free / total, 1) if total else 0.0
    return {
        "path": path,
        "total": total,
        "used": used,
        "free": free,
        "used_pct": used_pct,
        "free_pct": free_pct,
        "total_h": _fmt_bytes(total),
        "used_h": _fmt_bytes(used),
        "free_h": _fmt_bytes(free),
        "low": _disk_low(used_pct, free),
    }


def _disk_low(used_pct: float, free: int) -> bool:
    return used_pct >= _USED_PCT or free < _FREE_BYTES


def _is_mysql() -> bool:
    return "mysql" in (DATABASE_URL or "").lower()


async def _binlog_stats() -> dict[str, Any]:
    if not _is_mysql():
        return {"enabled": False, "count": 0, "bytes": 0, "bytes_h": "—", "oldest": "", "newest": ""}
    async with engine.connect() as conn:
        rows = (await conn.execute(text("SHOW BINARY LOGS"))).mappings().all()
        expire = (
            await conn.execute(
                text(
                    "SHOW VARIABLES WHERE Variable_name IN "
                    "('binlog_expire_logs_seconds','log_bin')"
                )
            )
        ).mappings().all()
    files = []
    total = 0
    for row in rows:
        name = str(row.get("Log_name") or row.get("File") or "")
        size = int(row.get("File_size") or 0)
        files.append(name)
        total += size
    vars_map = {str(r.get("Variable_name")): str(r.get("Value") or "") for r in expire}
    return {
        "enabled": (vars_map.get("log_bin") or "").upper() in {"ON", "1"},
        "count": len(files),
        "bytes": total,
        "bytes_h": _fmt_bytes(total),
        "oldest": files[0] if files else "",
        "newest": files[-1] if files else "",
        "expire_seconds": int(vars_map.get("binlog_expire_logs_seconds") or 0),
    }


async def _purge_before_days(days: int) -> None:
    keep = int(days)
    if keep < _MIN_KEEP_DAYS:
        keep = _MIN_KEEP_DAYS
    sql = f"PURGE BINARY LOGS BEFORE DATE_SUB(NOW(), INTERVAL {keep} DAY)"
    async with engine.begin() as conn:
        await conn.exec_driver_sql(sql)


class DiskCleanupScheduler:
    def __init__(self) -> None:
        self._running = False
        self._task: asyncio.Task | None = None
        self._last_run_at = ""
        self._last_action = "尚未执行"
        self._last_keep_days: int | None = None
        self._last_error = ""
        self._last_binlog_count = 0
        self._last_binlog_bytes = 0

    def start(self) -> None:
        disk_cleanup_flag.set_desired(True)
        if self._running:
            return
        self._running = True
        self._task = asyncio.create_task(self._loop(), name="disk-cleanup")

    async def stop(self, *, persist: bool = True) -> None:
        if persist:
            disk_cleanup_flag.set_desired(False)
        self._running = False
        if self._task and not self._task.done():
            self._task.cancel()
            try:
                await self._task
            except asyncio.CancelledError:
                pass

    async def run_once(self, *, force: bool = False) -> dict[str, Any]:
        started = china_now_naive().strftime("%Y-%m-%d %H:%M:%S")
        disk = disk_snapshot()
        action = "空间充足，无需清理"
        keep_used: int | None = None
        error = ""
        binlog: dict[str, Any] = {}
        try:
            binlog = await _binlog_stats()
            low = bool(disk.get("low"))
            if not _is_mysql() or not binlog.get("enabled"):
                action = "当前不是 MySQL binlog，跳过"
            elif not force and not low:
                action = f"空间充足（已用 {disk['used_pct']}%，剩余 {disk['free_h']}）"
            else:
                before = int(binlog.get("count") or 0)
                steps = _KEEP_STEPS if low or force else (_KEEP_STEPS[0],)
                last_keep = steps[0]
                for keep in steps:
                    last_keep = keep
                    await _purge_before_days(keep)
                    disk = disk_snapshot()
                    if not disk.get("low"):
                        break
                    if keep <= _MIN_KEEP_DAYS:
                        break
                binlog = await _binlog_stats()
                after = int(binlog.get("count") or 0)
                keep_used = last_keep
                if after < before:
                    action = f"已清理 binlog（保留 {last_keep} 天，{before}→{after} 个文件）"
                elif disk.get("low"):
                    action = f"已尽量清理（仍保留 {last_keep} 天），磁盘仍然偏紧"
                else:
                    action = f"已按 {last_keep} 天保留检查，无需再删"
            self._last_error = ""
        except Exception as exc:  # noqa: BLE001
            error = str(exc)[:240]
            action = "清理失败"
            self._last_error = error
            logger.warning("系统盘自动清理失败: %s", exc)

        self._last_run_at = started
        self._last_action = action
        self._last_keep_days = keep_used
        self._last_binlog_count = int(binlog.get("count") or 0)
        self._last_binlog_bytes = int(binlog.get("bytes") or 0)
        if not error:
            if "已清理" in action:
                logger.info("系统盘自动清理：%s used=%s%% free=%s", action, disk.get("used_pct"), disk.get("free_h"))
            else:
                logger.info("系统盘检查：%s", action)
        return {
            "ok": not bool(error),
            "action": action,
            "keep_days": keep_used,
            "disk": disk,
            "binlog": binlog,
            "error": error or None,
            "run_at": started,
        }

    def status(self) -> dict[str, Any]:
        disk = disk_snapshot()
        return {
            "running": self._running,
            "interval_seconds": _INTERVAL_SEC,
            "threshold_used_pct": _USED_PCT,
            "threshold_free_h": _fmt_bytes(_FREE_BYTES),
            "min_keep_days": _MIN_KEEP_DAYS,
            "disk": disk,
            "last_run_at": self._last_run_at,
            "last_action": self._last_action,
            "last_keep_days": self._last_keep_days,
            "last_binlog_count": self._last_binlog_count,
            "last_binlog_bytes": self._last_binlog_bytes,
            "last_binlog_h": _fmt_bytes(self._last_binlog_bytes),
            "last_error": self._last_error,
        }

    async def full_status(self) -> dict[str, Any]:
        st = self.status()
        try:
            st["binlog"] = await _binlog_stats()
        except Exception as exc:  # noqa: BLE001
            st["binlog"] = {"enabled": _is_mysql(), "error": str(exc)[:200]}
        return st

    async def _loop(self) -> None:
        logger.info(
            "系统盘自动清理已启动：每 %s 秒检查，占用≥%s%% 或剩余<%s 时清 binlog（最少留 %s 天）",
            _INTERVAL_SEC,
            int(_USED_PCT),
            _fmt_bytes(_FREE_BYTES),
            _MIN_KEEP_DAYS,
        )
        while self._running:
            try:
                await self.run_once(force=False)
            except Exception as exc:  # noqa: BLE001
                self._last_error = str(exc)[:240]
                logger.warning("系统盘自动清理循环失败: %s", exc)
            await asyncio.sleep(_INTERVAL_SEC)


disk_cleanup_scheduler = DiskCleanupScheduler()
