"""投递库：投递、完成回执与核销记录共用同一个持久化数据库。

投递的完成事实（``done``）与核销记录放在同一个 SQLite 库中，因此完成回执
不会因为业务库（``workbench.sqlite3``）暂时不可写而丢失；核销记录先落库，
再尝试写入业务库，失败时保留为待核销，进程重启后可以继续补办。
"""
from __future__ import annotations

from contextlib import contextmanager
from contextvars import ContextVar
import os
from pathlib import Path
import sqlite3
import time
from typing import Any, Iterator

# 兼容旧库：逐列补齐投递定位与回执字段。
DELIVERY_COLUMNS: list[tuple[str, str]] = [
    ("anomaly_id", "INTEGER"),
    ("report_id", "INTEGER"),
    ("report_ref", "TEXT"),
    ("row_no", "TEXT"),
    ("field_name", "TEXT"),
    ("ack_token", "TEXT"),
    ("ack_at", "REAL"),
    ("created_at", "REAL"),
]

# 核销正在占用某个失败项的状态：同一失败项同一时刻最多只能有一条。
ACTIVE_STATUSES = ("待核销", "写入中", "已核销", "撤销待写入")


_active = ContextVar("delivery_connection", default=None)


def database_path() -> Path:
    return Path(os.environ.get("DISPATCH_DB", "runtime/dispatch.sqlite3"))


def _ensure_schema(conn: sqlite3.Connection) -> None:
    conn.execute(
        "CREATE TABLE IF NOT EXISTS deliveries ("
        "id INTEGER PRIMARY KEY, reference TEXT UNIQUE NOT NULL, "
        "message TEXT NOT NULL, worker TEXT, token TEXT, expires REAL, "
        "done INTEGER NOT NULL DEFAULT 0)"
    )
    existing = {row[1] for row in conn.execute("PRAGMA table_info(deliveries)")}
    for name, ddl in DELIVERY_COLUMNS:
        if name not in existing:
            conn.execute(f"ALTER TABLE deliveries ADD COLUMN {name} {ddl}")
    conn.execute(
        "CREATE TABLE IF NOT EXISTS reconciliations ("
        "id INTEGER PRIMARY KEY, "
        "delivery_id INTEGER NOT NULL, "
        "delivery_reference TEXT NOT NULL, "
        "receipt_token TEXT, "
        "receipt_fingerprint TEXT, "
        "target_key TEXT NOT NULL, "
        "anomaly_id INTEGER, "
        "report_id INTEGER, "
        "report_ref TEXT, "
        "row_no TEXT, "
        "field_name TEXT, "
        "status TEXT NOT NULL DEFAULT '待核销', "
        "attempt INTEGER NOT NULL DEFAULT 0, "
        "operator TEXT, "
        "remark TEXT, "
        "result TEXT, "
        "last_error TEXT, "
        "created_at REAL, "
        "applied_at REAL, "
        "revoked_at REAL, "
        "revoked_by TEXT, "
        "revoke_reason TEXT, "
        "UNIQUE(delivery_id, target_key))"
    )
    # 一条失败项同一时刻只允许一条有效核销；已撤销记录保留但不占用。
    conn.execute(
        "CREATE UNIQUE INDEX IF NOT EXISTS ux_recon_active_target "
        "ON reconciliations(target_key) WHERE status IN "
        "('待核销','写入中','已核销','撤销待写入')"
    )
    conn.execute(
        "CREATE INDEX IF NOT EXISTS ix_recon_anomaly ON reconciliations(anomaly_id)"
    )
    conn.execute(
        "CREATE INDEX IF NOT EXISTS ix_recon_report ON reconciliations(report_id)"
    )
    conn.execute(
        "CREATE INDEX IF NOT EXISTS ix_recon_delivery ON reconciliations(delivery_id)"
    )


def recover_incomplete(conn: sqlite3.Connection) -> None:
    """打开数据库时把上次崩溃遗留的“写入中”回退为待补办。

    撤销进行到一半的记录退回“撤销待写入”，核销进行到一半的退回“待核销”。
    """
    conn.execute(
        "UPDATE reconciliations SET status='待核销' WHERE status='写入中'"
    )


@contextmanager
def database() -> Iterator[sqlite3.Connection]:
    """打开投递库并开启一个立即写事务。"""
    path = database_path()
    path.parent.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(path, timeout=30, isolation_level=None)
    conn.execute("PRAGMA journal_mode=WAL")
    conn.row_factory = sqlite3.Row
    token = _active.set(conn)
    try:
        _ensure_schema(conn)
        conn.execute("BEGIN IMMEDIATE")
        recover_incomplete(conn)
        try:
            yield conn
        except BaseException:
            conn.execute("ROLLBACK")
            raise
        else:
            conn.execute("COMMIT")
    finally:
        _active.reset(token)
        conn.close()


@contextmanager
def connection() -> Iterator[sqlite3.Connection]:
    """复用当前事务内的连接；没有事务时新开一个写事务。

    核销补办等组合操作会在已有事务中被调用，复用连接可以避免自锁，
    同时保证核销记录和完成事实一起提交或一起回滚。
    """
    current = _active.get()
    if current is not None:
        yield current
        return
    with database() as conn:
        yield conn


def _value(row: sqlite3.Row | dict[str, Any], key: str):
    if isinstance(row, dict):
        return row.get(key)
    return row[key] if key in row.keys() else None


def public(row: sqlite3.Row | dict[str, Any]) -> dict[str, Any]:
    """对外暴露的投递状态，保留完成事实并附带原失败项定位。"""
    done = bool(_value(row, "done"))
    expires = _value(row, "expires") or 0
    state = "已完成" if done else ("执行中" if expires > time.time() else "待领取")
    return dict(
        id=_value(row, "id"),
        reference=_value(row, "reference"),
        message=_value(row, "message"),
        state=state,
        worker=_value(row, "worker"),
        done=done,
        anomaly_id=_value(row, "anomaly_id"),
        report_id=_value(row, "report_id"),
        report_ref=_value(row, "report_ref"),
        row_no=_value(row, "row_no"),
        field_name=_value(row, "field_name"),
        acknowledged_at=_value(row, "ack_at"),
    )


def delivery_target(row: sqlite3.Row | dict[str, Any]) -> dict[str, Any] | None:
    """读取投递给定时登记的原失败项定位信息；没有任何定位时返回 None。"""
    anomaly_id = _value(row, "anomaly_id")
    report_id = _value(row, "report_id")
    report_ref = _value(row, "report_ref")
    row_no = _value(row, "row_no")
    field_name = _value(row, "field_name")
    if not any(
        value not in (None, "")
        for value in (anomaly_id, report_id, report_ref, row_no, field_name)
    ):
        return None
    return {
        "anomaly_id": int(anomaly_id) if anomaly_id not in (None, "") else None,
        "report_id": int(report_id) if report_id not in (None, "") else None,
        "report_ref": str(report_ref) if report_ref not in (None, "") else None,
        "row_no": str(row_no) if row_no not in (None, "") else None,
        "field_name": str(field_name) if field_name not in (None, "") else None,
    }
