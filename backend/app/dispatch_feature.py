"""投递端点：投递、领取、完成回执，以及回执对原失败项的核销与撤销。

投递在登记时可以携带原失败项定位（``anomaly_id`` 或
``report_id/report_ref + row_no + field_name``）。完成回执（ack）是核销的唯一
依据：同一条失败项只核销一次，重复 ack 返回既有核销记录；已完成回执可以重投
（重新投递同一 reference 或重新提交同一 token），但不会产生第二次核销。

核销永远先写入投递库（持久化），再尝试同步到业务库。业务库暂时不可写时，
记录保持“待核销”，重启或下一次读取时自动补办。
"""
from __future__ import annotations

from contextlib import contextmanager
import time
from uuid import uuid4

from fastapi import APIRouter, HTTPException, Query
from pydantic import BaseModel, Field

from app.delivery_store import connection as delivery_connection
from app.delivery_store import public
from app.services.reconciliation import (
    apply_reconciliation,
    apply_revocation,
    describe_reconciliation,
    list_reconciliations,
    reconcile_pending,
    record_acknowledgement,
    report_review,
    resolve_target,
)

router = APIRouter(prefix="/api/dispatch", tags=["投递"])


class Delivery(BaseModel):
    reference: str = Field(min_length=1, max_length=100, pattern=r"\S")
    message: str = Field(min_length=1, max_length=2000, pattern=r"\S")
    anomaly_id: int | None = Field(default=None, ge=1)
    report_id: int | None = Field(default=None, ge=1)
    report_ref: str | None = Field(default=None, max_length=100)
    row_no: str | None = Field(default=None, max_length=50)
    field_name: str | None = Field(default=None, max_length=100)


class Lease(BaseModel):
    worker: str = Field(min_length=1, max_length=100, pattern=r"\S")


class Receipt(BaseModel):
    token: str = Field(min_length=1, max_length=100)


class Revocation(BaseModel):
    reason: str = Field(min_length=1, max_length=2000, pattern=r"\S")
    operator: str | None = Field(default=None, max_length=100)


@contextmanager
def database():
    """兼容旧调用点：投递库现在由 delivery_store 统一管理。"""
    with delivery_connection() as conn:
        yield conn


def _current_reconciliation(conn, delivery_id: int):
    try:
        target_key = _target_key(conn, delivery_id)
    except LookupError:
        return None
    if target_key is None:
        return None
    row = conn.execute(
        "SELECT * FROM reconciliations WHERE delivery_id=? AND target_key=?",
        (delivery_id, target_key),
    ).fetchone()
    return describe_reconciliation(conn, row) if row is not None else None


def _target_key(conn, delivery_id: int) -> str | None:
    row = conn.execute("SELECT * FROM deliveries WHERE id=?", (delivery_id,)).fetchone()
    if row is None:
        raise LookupError(delivery_id)
    target = resolve_target(row)
    return target["target_key"] if target else None


def _job_view(conn, row) -> dict:
    result = public(row)
    result["reconciliation"] = _current_reconciliation(conn, row["id"])
    return result


def _require_delivery(conn, job_id: int):
    row = conn.execute("SELECT * FROM deliveries WHERE id=?", (job_id,)).fetchone()
    if row is None:
        raise HTTPException(404, "投递不存在")
    return row


@router.post("/jobs")
def enqueue(item: Delivery):
    with database() as conn:
        values = item.model_dump()
        has_target = any(
            values.get(key) not in (None, "")
            for key in ("anomaly_id", "report_id", "report_ref", "row_no", "field_name")
        )
        conn.execute(
            "INSERT INTO deliveries(reference, message, anomaly_id, report_id, "
            "report_ref, row_no, field_name, created_at) "
            "VALUES (?,?,?,?,?,?,?,?) ON CONFLICT(reference) DO NOTHING",
            (
                item.reference,
                item.message,
                values.get("anomaly_id") if has_target else None,
                values.get("report_id") if has_target else None,
                values.get("report_ref") if has_target else None,
                values.get("row_no") if has_target else None,
                values.get("field_name") if has_target else None,
                time.time(),
            ),
        )
        row = conn.execute(
            "SELECT * FROM deliveries WHERE reference=?", (item.reference,)
        ).fetchone()
        if row["message"] != item.message:
            raise HTTPException(409, "该业务编号已用于另一条消息")
        # 补办可能因进程重启而滞后的核销，但不会重新关闭已撤销的项。
        reconcile_pending()
        row = conn.execute(
            "SELECT * FROM deliveries WHERE reference=?", (item.reference,)
        ).fetchone()
        return _job_view(conn, row)


@router.get("/jobs")
def jobs():
    reconcile_pending()
    with database() as conn:
        return [
            _job_view(conn, row)
            for row in conn.execute(
                "SELECT * FROM deliveries ORDER BY id DESC LIMIT 100"
            )
        ]


@router.get("/jobs/{job_id}")
def job(job_id: int):
    """查询单条投递：值班员用同一完成回执查询原办件的真实办理结果。"""
    reconcile_pending()
    with database() as conn:
        return _job_view(conn, _require_delivery(conn, job_id))


@router.post("/claim")
def claim(item: Lease):
    with database() as conn:
        now = time.time()
        row = conn.execute(
            "SELECT id FROM deliveries WHERE done=0 AND COALESCE(expires,0)<=? ORDER BY id LIMIT 1",
            (now,),
        ).fetchone()
        if row is None:
            raise HTTPException(409, "暂时没有可领取的投递")
        token = uuid4().hex
        conn.execute(
            "UPDATE deliveries SET worker=?,token=?,expires=? WHERE id=?",
            (item.worker, token, now + 60, row["id"]),
        )
        return dict(id=row["id"], token=token, expires=now + 60)


@router.post("/jobs/{job_id}/ack")
def acknowledge(job_id: int, receipt: Receipt):
    """完成回执核销原失败项；重复回执返回原核销，不再关闭第二次。"""
    with database() as conn:
        row = _require_delivery(conn, job_id)
        replayed = bool(row["done"])
        # 已完成回执允许重投：只要 token 与首次签名一致即可。
        if row["token"] != receipt.token or (
            not replayed and row["expires"] <= time.time()
        ):
            raise HTTPException(409, "租约已失效，重新领取后确认")
        if not replayed:
            conn.execute(
                "UPDATE deliveries SET done=1, ack_token=?, ack_at=? WHERE id=?",
                (receipt.token, time.time(), job_id),
            )
        row = conn.execute("SELECT * FROM deliveries WHERE id=?", (job_id,)).fetchone()
        reconciliation, created, conflict = record_acknowledgement(
            conn, row, receipt_token=row["ack_token"] or receipt.token
        )
        if reconciliation is not None:
            apply_reconciliation(conn, reconciliation["id"])
        reconcile_pending()
        view = _current_reconciliation(conn, job_id)
        return {
            "id": job_id,
            "state": "已完成",
            "done": True,
            "replayed": replayed,
            "created": created,
            "conflict": conflict,
            "reconciliation": view,
        }


@router.get("/jobs/{job_id}/reconciliation")
def delivery_reconciliation(job_id: int):
    """值班员用完成回执查询原办件：第 3 行的真实办理结果与核销依据。"""
    reconcile_pending()
    with database() as conn:
        row = _require_delivery(conn, job_id)
        return {
            "delivery": public(row),
            "reconciliation": _current_reconciliation(conn, job_id),
        }


@router.post("/jobs/{job_id}/reconciliation/revoke")
def revoke_reconciliation(job_id: int, body: Revocation):
    """质控人撤销核销：原失败项重新进入待办，已送达投递的完成事实保留。"""
    with database() as conn:
        _require_delivery(conn, job_id)
        try:
            target_key = _target_key(conn, job_id)
        except LookupError:
            target_key = None
        if target_key is None:
            raise HTTPException(409, "该投递未关联原失败项，无法撤销核销")
        current = conn.execute(
            "SELECT * FROM reconciliations WHERE delivery_id=? AND target_key=?",
            (job_id, target_key),
        ).fetchone()
        if current is None:
            raise HTTPException(409, "该投递尚无核销记录")
        if current["status"] == "已撤销":
            raise HTTPException(409, "该核销已撤销")
        if current["status"] == "撤销待写入":
            apply_revocation(conn, current["id"])
        else:
            conn.execute(
                "UPDATE reconciliations SET status='撤销待写入', revoked_at=?, "
                "revoked_by=?, revoke_reason=? WHERE id=?",
                (time.time(), body.operator, body.reason, current["id"]),
            )
            apply_revocation(conn, current["id"])
        refreshed = conn.execute(
            "SELECT * FROM reconciliations WHERE id=?", (current["id"],)
        ).fetchone()
        return {
            "ok": True,
            "message": "核销已撤销，原失败项重新进入待办；投递完成事实保留",
            "reconciliation": describe_reconciliation(conn, refreshed),
        }


@router.post("/reconcile/pending")
def reconcile_pending_endpoint():
    """补办待核销 / 待撤销记录（重启或业务库恢复可写后调用）。"""
    return reconcile_pending()


@router.get("/reconciliations")
def reconciliations(
    report_id: int | None = Query(default=None, ge=1),
    anomaly_id: int | None = Query(default=None, ge=1),
    delivery_id: int | None = Query(default=None, ge=1),
    status: str | None = Query(default=None),
):
    """核销记录查询：可按原报告、具体失败项或投递过滤。"""
    return {
        "items": list_reconciliations(
            report_id=report_id,
            anomaly_id=anomaly_id,
            delivery_id=delivery_id,
            status=status,
        )
    }


@router.get("/reports/{report_id}/review")
def review(report_id: int):
    """报告复核：逐条失败项核对是否已被完成回执实际核销。"""
    result = report_review(report_id)
    if not result.get("found"):
        raise HTTPException(404, f"校验报告 {report_id} 不存在")
    return result
