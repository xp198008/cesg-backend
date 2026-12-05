"""车辆故障码字典放在 808 库 jt808.vehicle_fault_code，供实时监控和大模型对照。

不写入 CESG 业务库。表空时用随包的 GZM 种子灌一次。
"""
from __future__ import annotations

import json
import logging
from pathlib import Path

import pymysql
from openpyxl import load_workbook

from app.config import settings

logger = logging.getLogger(__name__)

_SEED = Path(__file__).resolve().parent / "data" / "vehicle_fault_code_seed.json"
_TABLE = "vehicle_fault_code"

_CHASSIS = ("底盘号", "底盘型号")
_ENGINE = ("发动机号", "发动机型号")
_CODE = ("故障码",)
_CONTENT = ("故障内容",)
_DDL = f"""
CREATE TABLE IF NOT EXISTS `{_TABLE}` (
  id INT NOT NULL AUTO_INCREMENT,
  chassis_no VARCHAR(64) NOT NULL DEFAULT '',
  engine_no VARCHAR(64) NOT NULL DEFAULT '',
  fault_code VARCHAR(32) NOT NULL,
  fault_content VARCHAR(512) NOT NULL DEFAULT '',
  possible_cause TEXT NULL,
  created_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,
  PRIMARY KEY (id),
  KEY ix_vehicle_fault_code_code (fault_code)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4
"""


def _connect():
    return pymysql.connect(
        host=settings.jt808_mysql_host,
        port=int(settings.jt808_mysql_port),
        user=settings.jt808_mysql_user,
        password=settings.jt808_mysql_password,
        database=settings.jt808_mysql_database,
        charset="utf8mb4",
        connect_timeout=8,
        read_timeout=60,
        write_timeout=60,
        autocommit=False,
    )


def _cell(value) -> str:
    if value is None:
        return ""
    return str(value).strip()


def _header_index(headers: list[str], names: tuple[str, ...]) -> int | None:
    for name in names:
        for i, header in enumerate(headers):
            if header == name:
                return i
    return None


def parse_fault_code_workbook(raw: bytes) -> list[dict[str, str]]:
    """按 GZM.xlsx 的列读取。表头可以在前几行，标题行会跳过。"""
    from io import BytesIO

    wb = load_workbook(BytesIO(raw), read_only=True, data_only=True)
    try:
        ws = wb[wb.sheetnames[0]]
        rows = list(ws.iter_rows(values_only=True))
    finally:
        wb.close()
    header_at = None
    indexes: dict[str, int | None] = {}
    for i, row in enumerate(rows[:8]):
        headers = [_cell(v) for v in row]
        code_i = _header_index(headers, _CODE)
        content_i = _header_index(headers, _CONTENT)
        chassis_i = _header_index(headers, _CHASSIS)
        engine_i = _header_index(headers, _ENGINE)
        if None in (code_i, content_i, chassis_i, engine_i):
            continue
        header_at = i
        indexes = {
            "chassis_no": chassis_i,
            "engine_no": engine_i,
            "fault_code": code_i,
            "fault_content": content_i,
        }
        break
    if header_at is None:
        raise ValueError("未找到表头。请包含：底盘号（或底盘型号）、发动机号（或发动机型号）、故障码、故障内容")
    items: list[dict[str, str]] = []
    for row in rows[header_at + 1 :]:
        values = list(row)

        def pick(key: str) -> str:
            idx = indexes.get(key)
            if idx is None or idx >= len(values):
                return ""
            return _cell(values[idx])

        code = pick("fault_code").upper().replace(" ", "")
        content = pick("fault_content")
        if not code or not content:
            continue
        items.append(
            {
                "chassis_no": pick("chassis_no")[:64],
                "engine_no": pick("engine_no")[:64],
                "fault_code": code[:32],
                "fault_content": content[:512],
            }
        )
    if not items:
        raise ValueError("Excel 里没有可导入的故障码行")
    return items


def _insert_rows(cur, items: list[dict[str, str]]) -> None:
    cur.executemany(
        f"""
        INSERT INTO `{_TABLE}`
          (chassis_no, engine_no, fault_code, fault_content)
        VALUES (%s, %s, %s, %s)
        """,
        [
            (
                item["chassis_no"],
                item["engine_no"],
                item["fault_code"],
                item["fault_content"],
            )
            for item in items
        ],
    )


def ensure_jt808_fault_codes_sync() -> int:
    """建表。808 库还没有数据时，用种子文件灌入。返回本次新写入条数。"""
    conn = _connect()
    try:
        with conn.cursor() as cur:
            cur.execute(_DDL)
            cur.execute(f"SELECT COUNT(*) FROM `{_TABLE}`")
            count = int(cur.fetchone()[0] or 0)
            if count or not _SEED.exists():
                conn.commit()
                return 0
            items = json.loads(_SEED.read_text(encoding="utf-8"))
            rows = []
            for item in items:
                code = _cell(item.get("fault_code")).upper().replace(" ", "")
                content = _cell(item.get("fault_content"))
                if not code or not content:
                    continue
                rows.append(
                    {
                        "chassis_no": _cell(item.get("chassis_no"))[:64],
                        "engine_no": _cell(item.get("engine_no"))[:64],
                        "fault_code": code[:32],
                        "fault_content": content[:512],
                    }
                )
            if rows:
                _insert_rows(cur, rows)
            conn.commit()
            logger.info("808 车辆故障码字典已导入 %s 条", len(rows))
            return len(rows)
    except Exception:
        conn.rollback()
        raise
    finally:
        conn.close()


def _match_key(item: dict[str, str]) -> tuple[str, str, str]:
    return (
        (item.get("chassis_no") or "").strip()[:64],
        (item.get("engine_no") or "").strip()[:64],
        (item.get("fault_code") or "").strip().upper().replace(" ", "")[:32],
    )


def upsert_fault_codes_sync(items: list[dict[str, str]]) -> dict[str, int]:
    """底盘号、发动机号、故障码都相同则覆盖故障内容，否则追加。"""
    conn = _connect()
    updated = 0
    inserted = 0
    try:
        with conn.cursor() as cur:
            cur.execute(_DDL)
            for item in items:
                chassis, engine, code = _match_key(item)
                if not code:
                    continue
                content = (item.get("fault_content") or "").strip()[:512]
                cur.execute(
                    f"SELECT id FROM `{_TABLE}` WHERE chassis_no=%s AND engine_no=%s AND fault_code=%s ORDER BY id",
                    (chassis, engine, code),
                )
                ids = [int(row[0]) for row in cur.fetchall()]
                if ids:
                    cur.execute(
                        f"UPDATE `{_TABLE}` SET fault_content=%s, possible_cause=NULL WHERE id=%s",
                        (content, ids[0]),
                    )
                    if len(ids) > 1:
                        cur.execute(
                            f"DELETE FROM `{_TABLE}` WHERE id IN ({','.join(['%s'] * (len(ids) - 1))})",
                            ids[1:],
                        )
                    updated += 1
                else:
                    cur.execute(
                        f"""
                        INSERT INTO `{_TABLE}`
                          (chassis_no, engine_no, fault_code, fault_content)
                        VALUES (%s, %s, %s, %s)
                        """,
                        (chassis, engine, code, content),
                    )
                    inserted += 1
        conn.commit()
        return {"updated": updated, "inserted": inserted, "imported": updated + inserted}
    except Exception:
        conn.rollback()
        raise
    finally:
        conn.close()


def list_fault_codes_sync(
    *,
    keyword: str = "",
    page: int = 1,
    page_size: int = 20,
    unlimited: bool = False,
) -> dict:
    conn = _connect()
    try:
        with conn.cursor() as cur:
            cur.execute(_DDL)
            where = ""
            args: list = []
            text = (keyword or "").strip()
            if text:
                like = f"%{text}%"
                where = (
                    " WHERE chassis_no LIKE %s OR engine_no LIKE %s"
                    " OR fault_code LIKE %s OR fault_content LIKE %s"
                )
                args = [like, like, like, like]
            cur.execute(f"SELECT COUNT(*) FROM `{_TABLE}`{where}", args)
            total = int(cur.fetchone()[0] or 0)
            sql = (
                "SELECT id, chassis_no, engine_no, fault_code, fault_content"
                f" FROM `{_TABLE}`{where} ORDER BY id"
            )
            query_args = list(args)
            if not unlimited:
                page = max(1, int(page))
                page_size = max(1, min(int(page_size), 200))
                sql += " LIMIT %s OFFSET %s"
                query_args.extend([page_size, (page - 1) * page_size])
            else:
                sql += " LIMIT 20000"
            cur.execute(sql, query_args)
            items = [
                {
                    "id": row[0],
                    "chassis_no": row[1] or "",
                    "engine_no": row[2] or "",
                    "fault_code": row[3] or "",
                    "fault_content": row[4] or "",
                }
                for row in cur.fetchall()
            ]
        conn.commit()
        return {"items": items, "total": total}
    finally:
        conn.close()
