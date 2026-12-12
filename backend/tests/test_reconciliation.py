"""核销一致性验收：完成回执 ↔ 原失败项，跨库、重投、撤销与重启补办。"""

from __future__ import annotations

import os
from pathlib import Path
import sqlite3
import unittest
from unittest.mock import patch

from fastapi import HTTPException

from tests.support import (
    anomaly,
    deliver,
    delivery_reconciliation,
    make_anomaly,
    make_report,
    report_review,
    start_and_ack,
    temp_dirs,
)


class ReconciliationTests(unittest.TestCase):
    def setUp(self):
        temp_dirs(self)
        make_report(17, "RPT-17")
        make_report(18, "RPT-18")
        make_anomaly(1, 17, 3, "金额")
        make_anomaly(2, 17, 4, "数量")
        make_anomaly(3, 18, 3, "金额")

    # --- 基本核销 ---------------------------------------------------------
    def test_completed_receipt_reconciles_original_anomaly(self):
        delivery, result = start_and_ack("D15", anomaly_id=1)
        self.assertTrue(result["done"])
        self.assertEqual(result["reconciliation"]["status"], "已核销")

        item = anomaly(1)
        self.assertFalse(item["pending"])
        self.assertEqual(item["status"], "已确认")
        self.assertEqual(item["核销状态"], "已核销")
        self.assertEqual(item["核销回执"], "D15")
        self.assertIn("D15", item["核销依据"])
        self.assertEqual(item["办理结果"], "整改完成")
        self.assertEqual(item["核销记录"], result["reconciliation"]["id"])
        self.assertEqual(delivery["id"], result["id"])

    def test_reconciliation_record_persists_and_links_report_and_item(self):
        _, result = start_and_ack("D15", anomaly_id=1)
        with sqlite3.connect(os.environ["DISPATCH_DB"]) as conn:
            conn.row_factory = sqlite3.Row
            row = conn.execute(
                "SELECT * FROM reconciliations WHERE id=?", (result["reconciliation"]["id"],)
            ).fetchone()
        self.assertEqual(row["target_key"], "anomaly:1")
        self.assertEqual(row["delivery_reference"], "D15")
        self.assertEqual(row["receipt_fingerprint"][:7], "sha256:")
        view = delivery_reconciliation(result["id"])
        self.assertEqual(view["report_id"], 17)
        self.assertEqual(view["row_no"], "3")
        self.assertEqual(view["field_name"], "金额")
        self.assertEqual(view["delivery_reference"], "D15")

    def test_composite_target_does_not_close_same_named_item_in_other_report(self):
        # 同名失败：报告 17 第 3 行与报告 18 第 3 行，只用报告+行号+字段定位。
        _, result = start_and_ack("D15", report_id=17, row_no="3", field_name="金额")
        self.assertEqual(result["reconciliation"]["status"], "已核销")
        self.assertFalse(anomaly(1)["pending"])
        self.assertTrue(anomaly(3)["pending"])
        self.assertIsNone(anomaly(3).get("核销状态"))

        # 新投递只关闭报告 18 自己的第 3 行，报告 17 已核销的事实不受影响。
        _, other = start_and_ack("D18", report_id=18, row_no="3", field_name="金额")
        self.assertEqual(other["reconciliation"]["report_id"], 18)
        self.assertFalse(anomaly(3)["pending"])
        self.assertEqual(anomaly(3)["核销回执"], "D18")
        self.assertEqual(anomaly(1)["核销回执"], "D15")

    def test_same_composite_target_cannot_be_closed_twice(self):
        start_and_ack("D15", report_id=17, row_no="3", field_name="金额")
        # 另一份投递仍指向报告 17 第 3 行：失败项已被占用，不能二次关闭。
        other = deliver("D16", report_id=17, row_no="3", field_name="金额")
        from app.dispatch_feature import Lease, Receipt, acknowledge, claim

        lease = claim(Lease(worker="two"))
        result = acknowledge(other["id"], Receipt(token=lease["token"]))
        self.assertIsNone(result["reconciliation"])
        self.assertIn("不能重复关闭", result["conflict"])
        from app.delivery_store import connection

        with connection() as conn:
            count = conn.execute(
                "SELECT COUNT(*) FROM reconciliations WHERE target_key='report:17:3:金额'"
            ).fetchone()[0]
        self.assertEqual(count, 1)

    # --- 恢复与补办 -------------------------------------------------------
    def test_receipt_survives_business_write_failure_and_is_replayed_after_restart(self):
        from app.services import reconciliation as rec

        def failing_apply(target, recon, delivery_row):
            raise sqlite3.OperationalError("business database is not writable")

        with patch.object(rec, "_apply_anomaly", failing_apply):
            _, result = start_and_ack("D15", anomaly_id=1)

        pending = result["reconciliation"]
        self.assertEqual(pending["status"], "待核销")
        self.assertIn("not writable", pending["last_error"])
        self.assertTrue(anomaly(1)["pending"])
        self.assertEqual(anomaly(1).get("核销状态"), None)

        # 重启：重新加载模块并从投递库补办。
        import importlib

        import app.dispatch_feature as dispatch
        import app.services.reconciliation as reconciliation

        importlib.reload(reconciliation)
        importlib.reload(dispatch)
        outcome = reconciliation.reconcile_pending()
        self.assertEqual(outcome["pending"], 0)
        self.assertFalse(anomaly(1)["pending"])
        self.assertEqual(anomaly(1)["核销回执"], "D15")
        self.assertEqual(anomaly(1)["核销记录"], pending["id"])

    def test_done_delivery_without_record_is_backfilled_once(self):
        from app.delivery_store import connection
        from app.services.reconciliation import reconcile_pending

        with connection() as conn:
            conn.execute(
                "INSERT INTO deliveries(id,reference,message,done,anomaly_id,ack_token,ack_at,created_at) "
                "VALUES (99,'D15','整改完成',1,1,'tok',? ,?)",
                (1_700_000_000, 1_699_999_000),
            )
        outcome = reconcile_pending()
        self.assertGreaterEqual(outcome["backfilled"], 1)
        self.assertFalse(anomaly(1)["pending"])
        # 再补办一次不会重复核销。
        again = reconcile_pending()
        self.assertEqual(again["applied"], 0)
        with connection() as conn:
            count = conn.execute(
                "SELECT COUNT(*) FROM reconciliations WHERE anomaly_id=1"
            ).fetchone()[0]
        self.assertEqual(count, 1)

    # --- 重复回执 ---------------------------------------------------------
    def test_confirmed_receipt_can_be_replayed_but_item_reconciled_once(self):
        from app.dispatch_feature import Lease, Receipt, acknowledge, claim, enqueue, Delivery

        delivery = deliver("D15", anomaly_id=1)
        lease = claim(Lease(worker="one"))
        first = acknowledge(delivery["id"], Receipt(token=lease["token"]))
        second = acknowledge(delivery["id"], Receipt(token=lease["token"]))
        self.assertFalse(first["replayed"])
        self.assertTrue(second["replayed"])
        self.assertEqual(second["reconciliation"]["id"], first["reconciliation"]["id"])
        self.assertEqual(second["reconciliation"]["status"], "已核销")

        # 已完成回执可以重投：同一 reference 重新入队不会新增投递。
        again = enqueue(Delivery(reference="D15", message="整改完成"))
        self.assertEqual(again["state"], "已完成")
        self.assertEqual(again["reconciliation"]["id"], first["reconciliation"]["id"])
        with sqlite3.connect(os.environ["DISPATCH_DB"]) as conn:
            count = conn.execute(
                "SELECT COUNT(*) FROM reconciliations WHERE anomaly_id=1"
            ).fetchone()[0]
        self.assertEqual(count, 1)

    def test_ack_with_stale_token_still_rejected(self):
        from app.dispatch_feature import Receipt, acknowledge

        delivery = deliver("D15", anomaly_id=1)
        with self.assertRaises(HTTPException) as error:
            acknowledge(delivery["id"], Receipt(token="stale"))
        self.assertEqual(error.exception.status_code, 409)
        self.assertTrue(anomaly(1)["pending"])

    # --- 撤销 -------------------------------------------------------------
    def test_revocation_returns_item_to_pending_and_keeps_delivery(self):
        from app.dispatch_feature import Receipt, acknowledge

        delivery, result = start_and_ack("D15", anomaly_id=1)
        self.assertFalse(anomaly(1)["pending"])

        from app.services.reconciliation import revoke_anomaly_reconciliation

        updated, message = revoke_anomaly_reconciliation(1, "质控复核后撤销", "qc-01")
        self.assertTrue(updated["pending"])
        self.assertTrue(updated["abnormal"])
        self.assertEqual(updated["status"], "待确认")
        self.assertEqual(updated["核销状态"], "已撤销")
        self.assertIn("D15", updated["撤销依据"])
        self.assertEqual(updated["上次办理结果"], "整改完成")

        view = delivery_reconciliation(delivery["id"])
        self.assertEqual(view["status"], "已撤销")
        self.assertTrue(view["delivery"]["done"])
        self.assertEqual(view["revocation"]["reason"], "质控复核后撤销")

        with sqlite3.connect(os.environ["DISPATCH_DB"]) as conn:
            reference = conn.execute(
                "SELECT reference FROM deliveries WHERE id=?", (delivery["id"],)
            ).fetchone()[0]
        self.assertEqual(reference, "D15")

    def test_revoked_receipt_cannot_reclose_item_but_new_delivery_can(self):
        from app.dispatch_feature import Receipt, acknowledge, jobs
        from app.services.reconciliation import revoke_anomaly_reconciliation

        delivery, result = start_and_ack("D15", anomaly_id=1)
        revoke_anomaly_reconciliation(1, "撤销原核销", "qc-01")

        # D15 已完成回执可以重投，但失败项只核销一次，撤销后不能靠旧回执关闭。
        replay = acknowledge(delivery["id"], Receipt(token=delivery and self._token(delivery["id"])))
        self.assertEqual(replay["reconciliation"]["status"], "已撤销")
        self.assertTrue(anomaly(1)["pending"])

        # 撤销后另投 D16：只核销这次重新办理。
        d16, result16 = start_and_ack("D16", anomaly_id=1)
        self.assertEqual(result16["reconciliation"]["status"], "已核销")
        self.assertEqual(result16["reconciliation"]["delivery_reference"], "D16")
        self.assertFalse(anomaly(1)["pending"])
        self.assertEqual(anomaly(1)["核销回执"], "D16")

        reviews = report_review(17)
        row3 = next(item for item in reviews["items"] if item["anomaly_id"] == 1)
        self.assertTrue(row3["reconciled"])
        self.assertEqual(row3["receipt"], "D16")

    def test_revocation_before_apply_is_replayed_after_restart(self):
        from app.services import reconciliation as rec

        delivery, result = start_and_ack("D15", anomaly_id=1)

        def failing_revoke(target, recon):
            raise sqlite3.OperationalError("business database is not writable")

        with patch.object(rec, "_revoke_anomaly", failing_revoke):
            updated, message = rec.revoke_anomaly_reconciliation(1, "撤销", "qc")
        self.assertFalse(anomaly(1)["pending"])
        self.assertEqual(delivery_reconciliation(delivery["id"])["status"], "撤销待写入")

        # 业务库恢复可写后补办撤销。
        outcome = rec.reconcile_pending()
        self.assertGreaterEqual(outcome["applied"], 1)
        self.assertTrue(anomaly(1)["pending"])
        self.assertEqual(delivery_reconciliation(delivery["id"])["status"], "已撤销")

    # --- 报告复核 ---------------------------------------------------------
    def test_report_review_shows_receipt_for_actual_item(self):
        start_and_ack("D15", anomaly_id=1)
        review = report_review(17)
        self.assertTrue(review["found"])
        self.assertEqual(review["total"], 2)
        row3 = next(item for item in review["items"] if item["row_no"] == "3")
        row4 = next(item for item in review["items"] if item["row_no"] == "4")
        self.assertTrue(row3["reconciled"])
        self.assertEqual(row3["receipt"], "D15")
        self.assertIn("D15", row3["evidence"])
        self.assertFalse(row4["reconciled"])
        self.assertEqual(row4["reconciliation_status"], "未核销")

        # 另一份报告的同名失败仍未被关闭。
        other = report_review(18)
        self.assertEqual(other["reconciled"], 0)

    # --- 异常明细动作入口 -------------------------------------------------
    def test_anomaly_action_requires_completed_receipt(self):
        from app.services import service_for

        service = service_for("anomaly")
        entry, message = service.run_action(1, "核销异常")
        self.assertIsNone(entry)
        self.assertIn("完成回执", message)

        start_and_ack("D15", anomaly_id=1)
        # 已由回执核销后，再用动作核销仍然只保留一次核销。
        entry, message = service.run_action(1, "核销异常", {"reference": "D15"})
        self.assertIsNotNone(entry)
        self.assertFalse(entry["pending"])

        entry, message = service.run_action(1, "撤销核销", {"reason": "质控撤销", "operator": "qc"})
        self.assertTrue(entry["pending"])
        self.assertIn("D15", entry["撤销依据"])

    def _token(self, job_id: int):
        from app.delivery_store import connection

        with connection() as conn:
            return conn.execute(
                "SELECT token FROM deliveries WHERE id=?", (job_id,)
            ).fetchone()[0]


if __name__ == "__main__":
    unittest.main()
