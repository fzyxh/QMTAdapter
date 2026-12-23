"""QMT ORDER 确认回报与同步申报、补查、历史读取使用同一状态规则。"""
from pathlib import Path
import tempfile
from types import SimpleNamespace
import unittest
from unittest.mock import Mock, patch

from qmt_adapter.client import _normalized_wait_statuses
from qmt_side import qmt_adapter_qmt as bridge


ACCOUNT = "SIM-STOCK"
BOND = dict(client_order_id="issue", order_kind="NEW_ISSUE_SUBSCRIPTION",
            account_id=ACCOUNT, instrument="783717.SH", side="BUY",
            quantity=10000, price_type="LIMIT", limit_price="100")


def report(status, remark="", **values):
    return dict(m_strAccountID=ACCOUNT, m_strOrderSysID="A1", m_strRemark=remark,
                m_strOptName="申购买入", m_nOrderStatus=status, m_nVolumeTraded=0,
                m_strInsertTime="100005", m_dFrozenCash=0, m_dFrozenCommission=0,
                m_strInstrumentID="783717", m_strExchangeID="SH", m_strInsertDate="20261221",
                m_nVolumeTotalOriginal=10000, m_nVolumeTotal=10000) | values


class ConfirmationTests(unittest.TestCase):
    def setUp(self):
        with patch.object(bridge, "PipeServer", side_effect=[Mock(), Mock()]):
            self.runtime = bridge.BridgeRuntime(dict(db_path=":memory:", auth_token="test",
                                                     accounts=[dict(account_id=ACCOUNT)]))
        self.addCleanup(self.runtime.store.close)

    def test_account_stock_and_bond_keep_raw_quantities(self):
        for raw in [report(86), report("86", m_strInstrumentID="301698", m_strExchangeID="SZ",
                                      m_strInsertDate="20261222", m_nVolumeTotalOriginal=15000,
                                      m_nVolumeTotal=15000)]:
            self.runtime._qmt_function = lambda name: lambda *args: [SimpleNamespace(**raw)]
            order, = self.runtime.query_account_orders(dict(account_id=ACCOUNT, include_raw=True))["items"]
            self.assertEqual(order["order_status"], "CONFIRMED")
            self.assertEqual(order["raw"], raw)
            self.assertEqual(order["filled_quantity"], 0)
            self.assertEqual(order["remaining_quantity"], order["quantity"])
            self.assertIsNone(order["filled_amount"])
        for code, expected in [(50, "SUBMITTED"), (57, "REJECTED"), (255, "UNKNOWN")]:
            self.assertEqual(bridge._reported_order_status(report(code), None), expected)
        self.assertNotIn("CONFIRMED", _normalized_wait_statuses(None))

    def submit(self, callback):
        self.runtime._qmt_function = lambda name: callback
        return self.runtime._submit_resolved_order(
            BOND, "hash", "request", Mock(is_last_bar=lambda: True), 23, 11, 100.0, 10000)

    def test_confirm_before_passorder_returns_then_late_report_and_rejection(self):
        def callback(*args):
            self.runtime._persist_order_event(report(86, args[-2]))
        first = self.submit(callback)
        self.assertEqual(first["order_status"], "CONFIRMED")
        tag = first["qmt_remark"]
        self.runtime._persist_order_event(report(50, tag))
        statuses = _normalized_wait_statuses(["confirmed"])
        current, = self.runtime.wait_orders(dict(
            client_order_ids=["issue"], statuses=statuses, timeout_seconds=1, include_raw=True))["items"]
        self.assertEqual(current["raw"]["m_nOrderStatus"], 86)
        self.assertEqual(current["order_status"], "CONFIRMED")
        self.runtime._persist_order_event(report(57, tag, m_strCancelInfo="不允许重复申购"))
        self.runtime._persist_order_event(report(86, tag))
        row, = self.runtime.list_orders(dict(include_raw=True))["items"]
        self.assertEqual((row["order_status"], row["raw"]["m_nOrderStatus"]), ("REJECTED", 57))

    def test_callback_before_passorder_error_keeps_broker_confirmation(self):
        def callback(*args):
            self.runtime._persist_order_event(report(86, args[-2]))
            raise RuntimeError("after callback")
        self.assertEqual(self.submit(callback)["order_status"], "CONFIRMED")
        replay = self.runtime._existing_order_result("issue", "hash", "retry")
        self.assertEqual(replay["order_status"], "CONFIRMED")
        self.assertTrue(replay["idempotent_replay"])

    def test_late_callback_and_reconciliation(self):
        result = self.submit(lambda *args: None)
        self.assertEqual(result["order_status"], "PENDING_BROKER_ID")
        raw = report(86, result["qmt_remark"])
        self.runtime._qmt_function = lambda name: lambda *args: [SimpleNamespace(**raw)]
        self.runtime.reconcile_orders()
        self.assertEqual(self.runtime.store.get_order("issue")["status"], "CONFIRMED")
        self.runtime.enqueue_order_event(SimpleNamespace(**raw))
        self.assertEqual(self.runtime.list_orders({})["items"][0]["order_status"], "CONFIRMED")

    def test_no_callback_on_error_stays_uncertain_until_original_confirmation(self):
        callback = Mock(side_effect=RuntimeError("no receipt"))
        with self.assertRaises(bridge.UncertainError):
            self.submit(callback)
        with self.assertRaises(bridge.UncertainError):
            self.runtime._existing_order_result("issue", "hash", "retry")
        row = self.runtime.store.get_order("issue")
        self.assertEqual(row["status"], "UNKNOWN")
        self.runtime.enqueue_order_event(SimpleNamespace(**report(86, row["qmt_remark"])))
        replay = self.runtime._existing_order_result("issue", "hash", "retry")
        self.assertEqual(replay["order_status"], "CONFIRMED")
        callback.assert_called_once()

    def test_existing_raw_confirmation_survives_reopen(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = str(Path(tmp) / "orders.db")
            store = bridge.OrderStore(path)
            try:
                store.insert_order("request", BOND, "wire", "wire:", "hash")
                store.conn.execute("PRAGMA user_version=0")
                store.conn.execute("UPDATE orders SET status='SUBMITTED', raw_json=?, qmt_order_id='A1'",
                                   (bridge._canonical_json(report(86, "wire:")),))
                store.conn.commit()
            finally:
                store.close()
            for _ in range(2):
                store = bridge.OrderStore(path)
                try:
                    self.assertEqual(store.get_order("issue")["status"], "CONFIRMED")
                finally:
                    store.close()
