"""异常明细领域服务：字段、状态和动作来自业务配置，数据处理骨架由基类复用；
管道路由：anomaly(异常明细) ← 校验失败行记录。

核销动作必须携带投递完成回执：``核销异常`` 用已完成的回执关闭具体失败项，
``撤销核销`` 把失败项重新放回待办，同时保留原回执的完成事实。
"""
from __future__ import annotations

from typing import Any

from app.services.base import BaseModuleService
from app.store import store


class AnomalyService(BaseModuleService):
    MODULE = "anomaly"
    ENTITY = "异常明细"
    OPERATION_TERM = "确认异常"
    ACTION_HOLD = None
    LIST_FIELDS = ["报告编号", "行号", "字段名", "异常原因", "登记编号", "负责人", "生效版本", "附注"]
    REQUIRED_FIELDS = ["报告编号", "行号", "字段名"]
    STATUS_ORDER = ["草稿", "待确认", "已确认", "已撤回"]
    ACTION_RULES = {
        "确认异常": "已确认",
        "提交确认": "待确认",
        "撤回记录": "已撤回",
    }
    NEGATIVE_ACTIONS = ["撤回记录"]
    RECONCILE_ACTIONS = ("核销异常", "撤销核销")

    def _run_action(
        self, entry_id: int, action: str, payload: dict[str, Any] | None = None
    ) -> tuple[dict[str, Any] | None, str]:
        if action not in self.RECONCILE_ACTIONS:
            return super()._run_action(entry_id, action, payload)
        payload = payload or {}
        from app.services.reconciliation import (
            reconcile_anomaly_with_receipt,
            revoke_anomaly_reconciliation,
        )

        if action == "核销异常":
            reference = payload.get("reference") or payload.get("回执编号")
            return reconcile_anomaly_with_receipt(entry_id, reference)
        reason = (
            payload.get("reason")
            or payload.get("remark")
            or payload.get("撤销原因")
            or "质控人撤销原核销"
        )
        operator = payload.get("operator") or payload.get("撤销人")
        return revoke_anomaly_reconciliation(entry_id, reason, operator)

    def record_pipeline_anomalies(
        self, report_ref: str, rule_results: list[dict[str, Any]]
    ) -> dict[str, Any]:
        """将管道执行失败行记录为异常明细。"""
        anomalies = []
        with store.edit(self.MODULE):
            rows = store.rows(self.MODULE)
            next_id = max((int(r.get("id", 0)) for r in rows), default=0) + 1
            for result in rule_results:
                if result.get("passed"):
                    continue
                for issue in result.get("issues", []):
                    anomaly = {
                        "id": next_id,
                        "报告编号": report_ref,
                        "行号": str(result.get("row_index", "")),
                        "字段名": issue.get("field", ""),
                        "异常原因": f"规则[{issue.get('rule_name','')}]校验失败: {issue.get('check_type','')}",
                        "登记编号": f"ANOM-{report_ref}-{next_id}",
                        "负责人": "pipeline",
                        "生效版本": "1.0",
                        "附注": "",
                        "status": "已确认",
                        "pending": False,
                        "abnormal": True,
                    }
                    anomalies.append(anomaly)
                    rows.append(anomaly)
                    next_id += 1
        return {"ok": True, "count": len(anomalies), "anomalies": anomalies}
