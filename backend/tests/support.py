"""测试支撑：隔离的投递库 / 业务库，以及构造“报告-失败项-投递”场景的辅助函数。"""

from __future__ import annotations

import os
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch


def temp_dirs(case: unittest.TestCase) -> tuple[str, str]:
    """返回 (业务库路径, 投递库路径)，并让两个 store 在用例结束前保持隔离。"""
    temp = case.enterContext(tempfile.TemporaryDirectory())
    root = Path(temp)
    workbench = root / "workbench.sqlite3"
    dispatch = root / "dispatch.sqlite3"
    case.enterContext(patch.dict(os.environ, {"DISPATCH_DB": str(dispatch)}))
    from app.store import store

    original_path = store.path
    store.reset(workbench)
    case.addCleanup(lambda: store.reset(original_path))
    return str(workbench), str(dispatch)


def make_report(report_id: int, reference: str) -> dict:
    from app.store import store

    with store.edit("report"):
        rows = store.rows("report")
        rows[:] = [row for row in rows if row.get("id") != report_id]
        report = {
            "id": report_id,
            "任务编号": reference,
            "校验行数": "5",
            "通过行数": "3",
            "异常行数": "2",
            "登记编号": reference,
            "负责人": "tester",
            "生效版本": "1.0",
            "附注": "",
            "status": "已确认",
            "pending": False,
            "abnormal": True,
        }
        rows.append(report)
        return dict(report)


def make_anomaly(
    anomaly_id: int, report_id: int, row_no: int, field: str, status: str = "待确认"
) -> dict:
    from app.store import store

    with store.edit("anomaly"):
        rows = store.rows("anomaly")
        rows[:] = [row for row in rows if row.get("id") != anomaly_id]
        anomaly = {
            "id": anomaly_id,
            "报告编号": str(report_id),
            "行号": str(row_no),
            "字段名": field,
            "异常原因": "规则[range]校验失败",
            "登记编号": f"ANOM-{report_id}-{anomaly_id}",
            "负责人": "tester",
            "生效版本": "1.0",
            "附注": "",
            "status": status,
            "pending": True,
            "abnormal": True,
        }
        rows.append(anomaly)
        return dict(anomaly)


def anomaly(anomaly_id: int) -> dict:
    from app.store import store

    return store.find("anomaly", anomaly_id)


def deliver(reference: str, message: str = "整改完成", **target):
    from app.dispatch_feature import Delivery, enqueue

    return enqueue(Delivery(reference=reference, message=message, **target))


def start_and_ack(reference: str, worker: str = "node-01", **target):
    """投递 → 领取 → 完成回执，返回 (投递, 回执结果)。"""
    from app.dispatch_feature import Lease, Receipt, acknowledge, claim

    delivery = deliver(reference, **target)
    lease = claim(Lease(worker=worker))
    result = acknowledge(delivery["id"], Receipt(token=lease["token"]))
    return delivery, result


def report_review(report_id: int):
    from app.services.reconciliation import report_review as review

    return review(report_id)


def delivery_reconciliation(job_id: int):
    from app.services.reconciliation import delivery_connection, describe_reconciliation

    with delivery_connection() as conn:
        row = conn.execute(
            "SELECT * FROM reconciliations WHERE delivery_id=? ORDER BY id DESC",
            (job_id,),
        ).fetchone()
        return describe_reconciliation(conn, row) if row else None
