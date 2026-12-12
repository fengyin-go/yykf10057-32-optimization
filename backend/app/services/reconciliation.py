"""核销一致性服务：完成回执 → 原失败项（异常明细）的核销、复核与撤销。

职责边界：
* 投递库（``dispatch.sqlite3``）保存完成事实与核销记录，先落库，保证即使业务库
  暂时不可写，核销意图也不会丢失，重启后可以补办。
* 业务库（``workbench.sqlite3``）保存原报告与异常明细；核销/撤销最终必须落到
  具体失败项，让失败项离开或重新进入待办。

核销以“失败项”为唯一键（``target_key``）。失败项 id 最优先；没有 id 时使用
``报告 + 行号 + 字段名`` 组合，因此不同报告的同名字段不会被同一份回执误关。
"""
from __future__ import annotations

from contextlib import contextmanager
import hashlib
import json
import sqlite3
import threading
import time
from typing import Any

from app.delivery_store import ACTIVE_STATUSES, connection as delivery_connection
from app.delivery_store import delivery_target

# 需要“补办”的核销状态：待核销 / 崩溃遗留的写入中。
PENDING_APPLY = ("待核销", "写入中")

_reconcile_lock = threading.Lock()


def _placeholders(values) -> str:
    return "(" + ",".join("?" for _ in values) + ")"


# ---------------------------------------------------------------------------
# 定位：投递 → 原失败项
# ---------------------------------------------------------------------------

def _report_rows() -> list[dict[str, Any]]:
    from app.store import store

    return store.rows("report")


def _find_report(report_id: Any, report_ref: Any) -> dict[str, Any] | None:
    from app.store import store

    if report_id not in (None, ""):
        try:
            entry = store.find("report", int(report_id))
        except (TypeError, ValueError):
            entry = None
        if entry is not None:
            return entry
    if report_ref not in (None, ""):
        supply = str(report_ref).strip()
        for row in _report_rows():
            if supply in (str(row.get("id")), str(row.get("登记编号")), str(row.get("任务编号"))):
                return row
    return None


def _report_id_of_anomaly(anomaly: dict[str, Any] | None) -> int | None:
    if not anomaly:
        return None
    try:
        return int(anomaly.get("报告编号"))
    except (TypeError, ValueError):
        report = _find_report(None, anomaly.get("报告编号"))
        return int(report["id"]) if report else None


def resolve_target(delivery_row) -> dict[str, Any] | None:
    """把投递登记时的定位折算成稳定的原失败项键。"""
    target = delivery_target(delivery_row)
    anomaly_id = target["anomaly_id"] if target else None
    report_id = target["report_id"] if target else None
    report_ref = target["report_ref"] if target else None
    row_no = target["row_no"] if target else None
    field_name = target["field_name"] if target else None

    anomaly = None
    anomaly_id = int(anomaly_id) if anomaly_id not in (None, "") else None
    if anomaly_id is not None:
        from app.store import store

        anomaly = store.find("anomaly", anomaly_id)
        report_id = report_id or _report_id_of_anomaly(anomaly)
        if report_ref in (None, "") and anomaly is not None:
            report_ref = anomaly.get("报告编号")
        if row_no in (None, "") and anomaly is not None:
            row_no = anomaly.get("行号")
        if field_name in (None, "") and anomaly is not None:
            field_name = anomaly.get("字段名")

    if anomaly_id is None and not any(
        item not in (None, "") for item in (report_id, report_ref)
    ):
        return None

    report = _find_report(report_id, report_ref)
    if report is not None:
        report_id = report.get("id")
        if report_ref in (None, ""):
            report_ref = report.get("登记编号") or report.get("id")
    elif report_id is None and report_ref not in (None, ""):
        report_id = None

    if anomaly_id is not None:
        target_key = f"anomaly:{anomaly_id}"
    else:
        target_key = "report:{}:{}:{}".format(
            report_id if report_id not in (None, "") else report_ref,
            row_no if row_no not in (None, "") else "",
            field_name if field_name not in (None, "") else "",
        )
    return {
        "target_key": target_key,
        "anomaly_id": anomaly_id,
        "report_id": report_id,
        "report_ref": str(report_ref) if report_ref not in (None, "") else None,
        "row_no": str(row_no) if row_no not in (None, "") else None,
        "field_name": str(field_name) if field_name not in (None, "") else None,
    }


def target_key_for_delivery(conn: sqlite3.Connection, delivery_id: int) -> str | None:
    row = conn.execute("SELECT * FROM deliveries WHERE id=?", (delivery_id,)).fetchone()
    if row is None:
        raise LookupError(delivery_id)
    target = resolve_target(row)
    return target["target_key"] if target else None


# ---------------------------------------------------------------------------
# 业务库读写：核销 / 撤销
# ---------------------------------------------------------------------------

def _locate_anomaly(target: dict[str, Any]) -> dict[str, Any] | None:
    """在当前业务库中重新定位失败项，避免使用过期快照。"""
    from app.store import store

    anomaly_id = target.get("anomaly_id")
    if anomaly_id is not None:
        entry = store.find("anomaly", anomaly_id)
        if entry is None:
            return None
        anomaly_id = entry.get("id")
    else:
        entry = None

    if entry is not None:
        return entry

    report = _find_report(target.get("report_id"), target.get("report_ref"))
    if report is None:
        return None
    row_no = target.get("row_no")
    field_name = target.get("field_name")
    for row in store.rows("anomaly"):
        if str(row.get("报告编号")) != str(report.get("id")) and str(
            row.get("报告编号")
        ) != str(report.get("登记编号")):
            continue
        if row_no not in (None, "") and str(row.get("行号")) != str(row_no):
            continue
        if field_name not in (None, "") and str(row.get("字段名")) != str(field_name):
            continue
        return row
    return None


def _evidence_text(recon, delivery_row) -> str:
    reference = delivery_row["reference"] if delivery_row is not None else recon["delivery_reference"]
    acknowledged = recon["applied_at"] or recon["created_at"] or time.time()
    stamp = time.strftime("%Y-%m-%d %H:%M:%S", time.localtime(acknowledged))
    return f"投递 {reference} 完成回执，于 {stamp} 确认原办件已办结（核销记录 {recon['id']}）"


def _apply_anomaly(target: dict[str, Any], recon, delivery_row) -> dict[str, Any]:
    """在业务库中把失败项标记为已核销；返回更新后的记录。"""
    from app.store import store

    with store.edit("anomaly"):
        anomaly = _locate_anomaly(target)
        if anomaly is None:
            raise LookupError("原失败项暂不可用，稍后补办核销")
        delivery_message = delivery_row["message"] if delivery_row is not None else ""
        anomaly["status"] = "已确认"
        anomaly["pending"] = False
        anomaly["abnormal"] = False
        anomaly["核销状态"] = "已核销"
        anomaly["核销记录"] = recon["id"]
        anomaly["核销回执"] = recon["delivery_reference"]
        anomaly["核销时间"] = time.strftime(
            "%Y-%m-%d %H:%M:%S",
            time.localtime(recon["applied_at"] or time.time()),
        )
        anomaly["核销依据"] = _evidence_text(recon, delivery_row)
        anomaly["办理结果"] = delivery_message or "已完成"
        anomaly.pop("撤销时间", None)
        anomaly.pop("撤销人", None)
        anomaly.pop("撤销原因", None)
        anomaly.pop("撤销依据", None)
        return dict(anomaly)


def _revoke_anomaly(target: dict[str, Any], recon) -> dict[str, Any]:
    """把失败项真正退回待办；已送达的投递保持完成，不回滚完成事实。"""
    from app.store import store

    with store.edit("anomaly"):
        anomaly = _locate_anomaly(target)
        if anomaly is None:
            raise LookupError("原失败项暂不可用，稍后补办撤销")
        previous = anomaly.get("办理结果")
        anomaly["status"] = "待确认"
        anomaly["pending"] = True
        anomaly["abnormal"] = True
        anomaly["核销状态"] = "已撤销"
        anomaly["核销记录"] = recon["id"]
        anomaly["核销回执"] = recon["delivery_reference"]
        anomaly["撤销时间"] = time.strftime(
            "%Y-%m-%d %H:%M:%S",
            time.localtime(recon["revoked_at"] or time.time()),
        )
        anomaly["撤销人"] = recon["revoked_by"] or ""
        anomaly["撤销原因"] = recon["revoke_reason"] or ""
        anomaly["撤销依据"] = (
            f"质控人撤销核销记录 {recon['id']}，投递 {recon['delivery_reference']} 的完成事实保留"
        )
        if previous:
            anomaly["上次办理结果"] = previous
        anomaly["办理结果"] = ""
        anomaly["核销依据"] = ""
        anomaly["核销时间"] = ""
        return dict(anomaly)


# ---------------------------------------------------------------------------
# 投递库读写：核销记录
# ---------------------------------------------------------------------------

def _fingerprint(token: str | None) -> str | None:
    if not token:
        return None
    digest = hashlib.sha256(token.encode("utf-8")).hexdigest()[:16]
    return f"sha256:{digest}:{token[-4:]}"


def record_acknowledgement(conn, delivery_row, receipt_token: str | None):
    """为一次完成回执登记核销记录；返回 ``(记录, 是否新建, 冲突说明)``。

    同一投递 + 同一失败项只有一条记录，因此原失败项只会被核销一次；
    重复 ack 返回原记录，已撤销的记录不会被重新激活。
    """
    target = resolve_target(delivery_row)
    if target is None:
        return None, False, None
    existing = conn.execute(
        "SELECT * FROM reconciliations WHERE delivery_id=? AND target_key=?",
        (delivery_row["id"], target["target_key"]),
    ).fetchone()
    if existing is not None:
        return existing, False, None

    conflict = conn.execute(
        "SELECT * FROM reconciliations WHERE anomaly_id IS NOT NULL "
        "AND anomaly_id=? AND status IN " + _placeholders(ACTIVE_STATUSES),
        (target["anomaly_id"], *ACTIVE_STATUSES),
    ).fetchone() if target["anomaly_id"] is not None else None
    if conflict is not None:
        return None, False, (
            f"失败项 {target['anomaly_id']} 已由投递 {conflict['delivery_reference']} "
            f"的完成回执核销，本次回执不能重复关闭"
        )

    created_at = time.time()
    try:
        cursor = conn.execute(
            "INSERT INTO reconciliations("
            "delivery_id, delivery_reference, receipt_token, target_key, anomaly_id, "
            "report_id, report_ref, row_no, field_name, status, attempt, "
            "receipt_fingerprint, operator, remark, created_at"
            ") VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
            (
                delivery_row["id"],
                delivery_row["reference"],
                receipt_token,
                target["target_key"],
                target["anomaly_id"],
                target["report_id"],
                target["report_ref"],
                target["row_no"],
                target["field_name"],
                "待核销",
                1,
                _fingerprint(receipt_token),
                delivery_row["worker"],
                delivery_row["message"],
                created_at,
            ),
        )
    except sqlite3.IntegrityError:
        # 并发或已有占用：以既有记录为准，绝不二次关闭。
        existing = conn.execute(
            "SELECT * FROM reconciliations WHERE delivery_id=? AND target_key=?",
            (delivery_row["id"], target["target_key"]),
        ).fetchone()
        if existing is not None:
            return existing, False, None
        occupying = conn.execute(
            "SELECT delivery_reference FROM reconciliations WHERE target_key=? "
            "AND status IN " + _placeholders(ACTIVE_STATUSES) + " ORDER BY id LIMIT 1",
            (target["target_key"], *ACTIVE_STATUSES),
        ).fetchone()
        reference = occupying["delivery_reference"] if occupying else "其他投递"
        return None, False, (
            f"失败项 {target['target_key']} 已由投递 {reference} 的完成回执核销，"
            "本次回执不能重复关闭"
        )
    return conn.execute(
        "SELECT * FROM reconciliations WHERE id=?", (cursor.lastrowid,)
    ).fetchone(), True, None


def apply_reconciliation(conn, recon_id: int) -> bool:
    """把核销记录落到原失败项；失败时保留待核销，等待补办。"""
    recon = conn.execute(
        "SELECT * FROM reconciliations WHERE id=?", (recon_id,)
    ).fetchone()
    if recon is None or recon["status"] not in PENDING_APPLY + ("已核销",):
        return False
    if recon["status"] == "已核销":
        return True
    target = {
        "anomaly_id": recon["anomaly_id"],
        "report_id": recon["report_id"],
        "report_ref": recon["report_ref"],
        "row_no": recon["row_no"],
        "field_name": recon["field_name"],
    }
    delivery_row = conn.execute(
        "SELECT * FROM deliveries WHERE id=?", (recon["delivery_id"],)
    ).fetchone()
    now = time.time()
    conn.execute(
        "UPDATE reconciliations SET status='写入中', attempt=COALESCE(attempt,0)+1 "
        "WHERE id=?",
        (recon_id,),
    )
    try:
        with _business_available():
            snapshot = _apply_anomaly(target, recon, delivery_row)
    except Exception as error:  # 业务库暂不可写：保留待核销，重启后补办
        conn.execute(
            "UPDATE reconciliations SET status='待核销', last_error=? WHERE id=?",
            (f"{type(error).__name__}: {error}", recon_id),
        )
        return False
    conn.execute(
        "UPDATE reconciliations SET status='已核销', applied_at=?, last_error=NULL, "
        "result=? WHERE id=?",
        (
            now,
            json.dumps(
                {
                    "anomaly_id": snapshot.get("id"),
                    "status": snapshot.get("status"),
                    "办理结果": snapshot.get("办理结果"),
                    "核销依据": snapshot.get("核销依据"),
                    "报告编号": snapshot.get("报告编号"),
                    "行号": snapshot.get("行号"),
                    "字段名": snapshot.get("字段名"),
                },
                ensure_ascii=False,
            ),
            recon_id,
        ),
    )
    return True


def apply_revocation(conn, recon_id: int) -> bool:
    """执行撤销：失败项重新进入待办，投递完成事实不变。"""
    recon = conn.execute(
        "SELECT * FROM reconciliations WHERE id=?", (recon_id,)
    ).fetchone()
    if recon is None or recon["status"] not in ("撤销待写入", "已撤销"):
        return False
    if recon["status"] == "已撤销":
        return True
    target = {
        "anomaly_id": recon["anomaly_id"],
        "report_id": recon["report_id"],
        "report_ref": recon["report_ref"],
        "row_no": recon["row_no"],
        "field_name": recon["field_name"],
    }
    conn.execute(
        "UPDATE reconciliations SET attempt=COALESCE(attempt,0)+1 WHERE id=?",
        (recon_id,),
    )
    try:
        with _business_available():
            snapshot = _revoke_anomaly(target, recon)
    except Exception as error:
        conn.execute(
            "UPDATE reconciliations SET status='撤销待写入', last_error=? WHERE id=?",
            (f"{type(error).__name__}: {error}", recon_id),
        )
        return False
    conn.execute(
        "UPDATE reconciliations SET status='已撤销', last_error=NULL, result=? "
        "WHERE id=?",
        (
            json.dumps(
                {
                    "anomaly_id": snapshot.get("id"),
                    "status": snapshot.get("status"),
                    "pending": snapshot.get("pending"),
                    "报告编号": snapshot.get("报告编号"),
                    "行号": snapshot.get("行号"),
                    "字段名": snapshot.get("字段名"),
                },
                ensure_ascii=False,
            ),
            recon_id,
        ),
    )
    return True


@contextmanager
def _business_available():
    """业务库可达性检查点；真实的写入异常由调用方捕获后保留待核销。"""
    from app.store import store

    # 触发一次连接，尽早暴露路径/权限问题。
    store.rows("anomaly")
    yield


# ---------------------------------------------------------------------------
# 补办：重启后或业务库恢复可写时
# ---------------------------------------------------------------------------

def reconcile_pending() -> dict[str, Any]:
    """补办所有待核销/待撤销记录，并回填“已完成但没留下核销”的投递。"""
    if not _reconcile_lock.acquire(blocking=False):
        return {"ok": True, "skipped": True, "applied": 0, "failed": 0, "backfilled": 0}
    try:
        applied = failed = backfilled = 0
        with delivery_connection() as conn:
            backfilled = _backfill_done_deliveries(conn)
            rows = conn.execute(
                "SELECT id, status FROM reconciliations "
                "WHERE status IN ('待核销','写入中','撤销待写入') ORDER BY id"
            ).fetchall()
            for row in rows:
                if row["status"] == "撤销待写入":
                    if apply_revocation(conn, row["id"]):
                        applied += 1
                    else:
                        failed += 1
                elif apply_reconciliation(conn, row["id"]):
                    applied += 1
                else:
                    failed += 1
            remaining = conn.execute(
                "SELECT COUNT(*) FROM reconciliations "
                "WHERE status IN ('待核销','写入中','撤销待写入')"
            ).fetchone()[0]
        return {
            "ok": True,
            "applied": applied,
            "failed": failed,
            "backfilled": backfilled,
            "pending": remaining,
        }
    finally:
        _reconcile_lock.release()


def _backfill_done_deliveries(conn) -> int:
    """投递已完成、但核销记录因崩溃/跨库写入失败而缺失时补建记录。

    已撤销的投递（同一投递已有记录）不会被重新激活，旧回执不能再次关闭失败项。
    失败项已被其他有效核销占用时跳过并保留完成事实。
    """
    rows = conn.execute(
        "SELECT * FROM deliveries WHERE done=1 "
        "AND (anomaly_id IS NOT NULL OR report_id IS NOT NULL OR report_ref IS NOT NULL) "
        "ORDER BY id"
    ).fetchall()
    created = 0
    for delivery_row in rows:
        target = resolve_target(delivery_row)
        if target is None:
            continue
        existing = conn.execute(
            "SELECT id FROM reconciliations WHERE delivery_id=? AND target_key=?",
            (delivery_row["id"], target["target_key"]),
        ).fetchone()
        if existing is not None:
            continue
        if target["anomaly_id"] is not None:
            occupying = conn.execute(
                "SELECT id FROM reconciliations WHERE anomaly_id IS NOT NULL "
                "AND anomaly_id=? AND status IN " + _placeholders(ACTIVE_STATUSES),
                (target["anomaly_id"], *ACTIVE_STATUSES),
            ).fetchone()
            if occupying is not None:
                continue
        else:
            occupying = conn.execute(
                "SELECT id FROM reconciliations WHERE target_key=? "
                "AND status IN " + _placeholders(ACTIVE_STATUSES),
                (target["target_key"], *ACTIVE_STATUSES),
            ).fetchone()
            if occupying is not None:
                continue
        try:
            record, was_created, _conflict = record_acknowledgement(
                conn, delivery_row, delivery_row["ack_token"] or delivery_row["token"]
            )
        except Exception:
            continue
        if was_created:
            created += 1
    return created


# ---------------------------------------------------------------------------
# 查询视图
# ---------------------------------------------------------------------------

def _business_snapshot(target: dict[str, Any]) -> dict[str, Any] | None:
    try:
        anomaly = _locate_anomaly(target)
    except Exception:
        return None
    if anomaly is None:
        return None
    return {
        "anomaly_id": anomaly.get("id"),
        "report_id": _report_id_of_anomaly(anomaly),
        "report_ref": anomaly.get("报告编号"),
        "row_no": anomaly.get("行号"),
        "field_name": anomaly.get("字段名"),
        "status": anomaly.get("status"),
        "pending": anomaly.get("pending"),
        "abnormal": anomaly.get("abnormal"),
        "result": anomaly.get("办理结果"),
        "evidence": anomaly.get("核销依据"),
        "reconciliation_status": anomaly.get("核销状态"),
        "revoked_at": anomaly.get("撤销时间"),
        "revoked_by": anomaly.get("撤销人"),
        "revoke_reason": anomaly.get("撤销原因"),
    }


def describe_reconciliation(conn, recon) -> dict[str, Any]:
    """核销记录的统一视图：原报告、具体失败项、回执依据与真实办理结果。"""
    target = {
        "anomaly_id": recon["anomaly_id"],
        "report_id": recon["report_id"],
        "report_ref": recon["report_ref"],
        "row_no": recon["row_no"],
        "field_name": recon["field_name"],
    }
    snapshot = _business_snapshot(target)
    stored = None
    if recon["result"]:
        try:
            stored = json.loads(recon["result"])
        except (TypeError, ValueError):
            stored = None
    delivery = None
    try:
        delivery_row = conn.execute(
            "SELECT * FROM deliveries WHERE id=?", (recon["delivery_id"],)
        ).fetchone()
    except Exception:
        delivery_row = None
    if delivery_row is not None:
        delivery = {
            "id": delivery_row["id"],
            "reference": delivery_row["reference"],
            "message": delivery_row["message"],
            "done": bool(delivery_row["done"]),
            "worker": delivery_row["worker"],
            "acknowledged_at": delivery_row["ack_at"],
        }
    effective = snapshot or stored or {}
    return {
        "id": recon["id"],
        "status": recon["status"],
        "applied": recon["status"] == "已核销",
        "target_key": recon["target_key"],
        "anomaly_id": recon["anomaly_id"],
        "report_id": recon["report_id"],
        "report_ref": recon["report_ref"],
        "row_no": recon["row_no"],
        "field_name": recon["field_name"],
        "delivery_id": recon["delivery_id"],
        "delivery_reference": recon["delivery_reference"],
        "receipt_fingerprint": recon["receipt_fingerprint"],
        "created_at": recon["created_at"],
        "applied_at": recon["applied_at"],
        "attempt": recon["attempt"],
        "last_error": recon["last_error"],
        "operator": recon["operator"],
        "remark": recon["remark"],
        "delivery": delivery,
        "original": {
            "anomaly_id": effective.get("anomaly_id", recon["anomaly_id"]),
            "report_id": effective.get("report_id", recon["report_id"]),
            "report_ref": effective.get("report_ref", recon["report_ref"]),
            "row_no": effective.get("row_no", recon["row_no"]),
            "field_name": effective.get("field_name", recon["field_name"]),
            "status": effective.get("status"),
            "pending": effective.get("pending"),
            "result": effective.get("result") or effective.get("办理结果"),
            "evidence": effective.get("evidence") or effective.get("核销依据"),
        },
        "result": effective.get("result") or effective.get("办理结果"),
        "evidence": effective.get("evidence") or effective.get("核销依据"),
        "revocation": (
            {
                "at": recon["revoked_at"],
                "by": recon["revoked_by"],
                "reason": recon["revoke_reason"],
            }
            if recon["revoked_at"] or recon["status"] in ("撤销待写入", "已撤销")
            else None
        ),
        "business_visible": snapshot is not None,
    }


def list_reconciliations(
    *, report_id: int | None = None, anomaly_id: int | None = None,
    delivery_id: int | None = None, status: str | None = None,
) -> list[dict[str, Any]]:
    reconcile_pending()
    clauses = []
    params: list[Any] = []
    if report_id is not None:
        clauses.append("report_id=?")
        params.append(report_id)
    if anomaly_id is not None:
        clauses.append("anomaly_id=?")
        params.append(anomaly_id)
    if delivery_id is not None:
        clauses.append("delivery_id=?")
        params.append(delivery_id)
    if status:
        clauses.append("status=?")
        params.append(status)
    where = (" WHERE " + " AND ".join(clauses)) if clauses else ""
    with delivery_connection() as conn:
        rows = conn.execute(
            "SELECT * FROM reconciliations" + where + " ORDER BY id DESC", params
        ).fetchall()
        return [describe_reconciliation(conn, row) for row in rows]


def report_review(report_id: int) -> dict[str, Any]:
    """报告复核：逐条失败项显示是否已被完成回执实际核销、依据哪份回执。"""
    from app.store import store

    report = store.find("report", report_id)
    if report is None:
        return {"found": False, "report_id": report_id}
    reconcile_pending()
    anomalies = [
        row for row in store.rows("anomaly")
        if str(row.get("报告编号")) in (str(report_id), str(report.get("登记编号")))
    ]
    with delivery_connection() as conn:
        items = []
        for anomaly in anomalies:
            recon_rows = conn.execute(
                "SELECT * FROM reconciliations WHERE anomaly_id=? ORDER BY id DESC",
                (anomaly.get("id"),),
            ).fetchall()
            active = next(
                (r for r in recon_rows if r["status"] in ("已核销", "待核销", "写入中")),
                None,
            )
            revoked = next(
                (r for r in recon_rows if r["status"] in ("已撤销", "撤销待写入")), None
            )
            view = describe_reconciliation(conn, active) if active else (
                describe_reconciliation(conn, revoked) if revoked else None
            )
            items.append(
                {
                    "anomaly_id": anomaly.get("id"),
                    "row_no": anomaly.get("行号"),
                    "field_name": anomaly.get("字段名"),
                    "reason": anomaly.get("异常原因"),
                    "status": anomaly.get("status"),
                    "pending": anomaly.get("pending"),
                    "reconciled": bool(active and active["status"] == "已核销"),
                    "reconciliation_status": view["status"] if view else "未核销",
                    "receipt": view["delivery_reference"] if view else None,
                    "evidence": view["evidence"] if view else None,
                    "reconciliation_id": view["id"] if view else None,
                    "delivery_id": view["delivery_id"] if view else None,
                    "revoked": bool(revoked and not active),
                }
            )
    return {
        "found": True,
        "report_id": report_id,
        "report_ref": report.get("登记编号") or str(report_id),
        "total": len(items),
        "reconciled": sum(1 for item in items if item["reconciled"]),
        "pending": sum(1 for item in items if item["reconciliation_status"] in ("待核销", "写入中")),
        "unreconciled": sum(1 for item in items if item["reconciliation_status"] == "未核销"),
        "items": items,
    }


# ---------------------------------------------------------------------------
# 供异常明细动作调用的入口
# ---------------------------------------------------------------------------

def reconcile_anomaly_with_receipt(
    anomaly_id: int, reference: str | None = None,
) -> tuple[dict[str, Any] | None, str]:
    """用已有的完成回执核销异常明细；没有完成回执时拒绝核销。

    这是异常明细“核销异常”动作的入口，保证核销依据一定来自投递完成回执，
    而不是人工把状态改成已确认。
    """
    from app.store import store

    anomaly = store.find("anomaly", anomaly_id)
    if anomaly is None:
        return None, f"异常明细 {anomaly_id} 不存在或已归档"
    reconcile_pending()
    with delivery_connection() as conn:
        if reference:
            delivery_rows = conn.execute(
                "SELECT * FROM deliveries WHERE reference=? AND done=1",
                (reference,),
            ).fetchall()
        else:
            delivery_rows = conn.execute(
                "SELECT * FROM deliveries WHERE done=1 AND anomaly_id=? ORDER BY id",
                (anomaly_id,),
            ).fetchall()
        match = None
        for delivery_row in delivery_rows:
            target = resolve_target(delivery_row)
            if target is None:
                continue
            if target["anomaly_id"] == anomaly_id:
                match = delivery_row
                break
        if match is None:
            return None, "缺少完成回执：只有投递完成回执才能核销原失败项"
        recon, created, conflict = record_acknowledgement(
            conn, match, match["ack_token"] or match["token"]
        )
        if recon is None:
            return None, conflict or "无法登记核销记录"
        apply_reconciliation(conn, recon["id"])
        current = conn.execute(
            "SELECT * FROM reconciliations WHERE id=?", (recon["id"],)
        ).fetchone()
        view = describe_reconciliation(conn, current)
    updated = store.find("anomaly", anomaly_id)
    if view["status"] != "已核销":
        return updated, f"核销已登记，原失败项暂不可写：{view['last_error'] or '稍后补办'}"
    return updated, f"异常明细已按完成回执 {match['reference']} 核销"


def revoke_anomaly_reconciliation(
    anomaly_id: int, reason: str, operator: str | None = None,
) -> tuple[dict[str, Any] | None, str]:
    """按具体失败项撤销核销（异常明细“撤销核销”动作）。"""
    from app.store import store

    anomaly = store.find("anomaly", anomaly_id)
    if anomaly is None:
        return None, f"异常明细 {anomaly_id} 不存在或已归档"
    reconcile_pending()
    with delivery_connection() as conn:
        current = conn.execute(
            "SELECT * FROM reconciliations WHERE anomaly_id=? AND status IN "
            + _placeholders(ACTIVE_STATUSES) + " ORDER BY id DESC",
            (anomaly_id, *ACTIVE_STATUSES),
        ).fetchone()
        if current is None:
            return None, "该异常明细没有可撤销的核销记录"
        if current["status"] == "已撤销":
            return None, "该核销已撤销"
        if current["status"] == "撤销待写入":
            apply_revocation(conn, current["id"])
        else:
            conn.execute(
                "UPDATE reconciliations SET status='撤销待写入', revoked_at=?, "
                "revoked_by=?, revoke_reason=? WHERE id=?",
                (time.time(), operator, reason, current["id"]),
            )
            apply_revocation(conn, current["id"])
        refreshed = conn.execute(
            "SELECT * FROM reconciliations WHERE id=?", (current["id"],)
        ).fetchone()
        view = describe_reconciliation(conn, refreshed)
    updated = store.find("anomaly", anomaly_id)
    if view["status"] != "已撤销":
        return updated, f"撤销已登记，原失败项暂不可写：{view['last_error'] or '稍后补办'}"
    return updated, f"核销已撤销，异常明细重新进入待办（原回执 {view['delivery_reference']} 完成事实保留）"
