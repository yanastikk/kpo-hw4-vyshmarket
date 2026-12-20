import json
import tempfile
import unittest
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from unittest.mock import patch
from uuid import uuid4

import httpx
from fastapi.testclient import TestClient

from common.broker import handle_delivery
from common.db import Database
from common.errors import ServiceError
from common.events import InvalidEvent, PaymentRequest, PaymentResult, REQUEST_QUEUE, RESULT_QUEUE
from common.outbox import publish_pending
from gateway.main import create_app as gateway_app
from orders.main import create_app as orders_app
from orders.service import OrderService
from payments.main import create_app as payments_app
from payments.service import PaymentService


class MarketTest(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.orders_db = Database(str(Path(self.temp.name) / "orders.db"))
        self.payments_db = Database(str(Path(self.temp.name) / "payments.db"))
        self.orders = OrderService(self.orders_db)
        self.payments = PaymentService(self.payments_db)
        self.payments.create_account("alice")
        self.payments.top_up("alice", 1000)

    def transfer(self, db, queue_name, parse, handle, copies=1):
        def publish(queue, event_id, payload):
            self.assertEqual(queue, queue_name)
            self.assertEqual(json.loads(payload)["event_id"], event_id)
            for _ in range(copies):
                handle(parse(payload))
        return publish_pending(db, publish)

    def pay(self, copies=1):
        self.transfer(self.orders_db, REQUEST_QUEUE, PaymentRequest.parse, self.payments.charge, copies)
        self.transfer(self.payments_db, RESULT_QUEUE, PaymentResult.parse, self.orders.apply_result, copies)

    def request(self, order):
        with self.orders_db.read() as conn:
            return PaymentRequest.parse(conn.execute(
                "SELECT payload FROM outbox WHERE json_extract(payload, '$.order_id') = ?",
                (order["id"],)
            ).fetchone()["payload"])

    def test_success_and_duplicates(self):
        order = self.orders.create("alice", 300, "Book")
        self.assertEqual(order["status"], "NEW")
        self.pay(copies=5)
        self.assertEqual(self.orders.get("alice", order["id"])["status"], "FINISHED")
        self.assertEqual(self.payments.balance("alice")["balance"], 700)
        with self.payments_db.read() as conn:
            self.assertEqual(conn.execute("SELECT COUNT(*) FROM payments").fetchone()[0], 1)
            self.assertEqual(conn.execute("SELECT COUNT(*) FROM ledger WHERE delta < 0").fetchone()[0], 1)

    def test_failed_payments(self):
        a = self.orders.create("alice", 1500, "Too expensive")
        b = self.orders.create("bob", 10, "No account")
        self.pay(copies=2)
        for order, reason in [(a, "INSUFFICIENT_FUNDS"), (b, "ACCOUNT_NOT_FOUND")]:
            result = self.orders.get(order["user_id"], order["id"])
            self.assertEqual((result["status"], result["reason"]), ("CANCELLED", reason))
        self.assertEqual(self.payments.balance("alice")["balance"], 1000)

    def test_two_event_ids_for_one_order_concurrently(self):
        order = self.orders.create("alice", 100, "Book")
        event = self.request(order)
        duplicates = [event] * 8 + [PaymentRequest.create(event.order_id, "alice", 100) for _ in range(8)]
        with ThreadPoolExecutor(max_workers=8) as pool:
            list(pool.map(self.payments.charge, duplicates))
        self.assertEqual(self.payments.balance("alice")["balance"], 900)
        with self.payments_db.read() as conn:
            self.assertEqual(conn.execute("SELECT COUNT(*) FROM outbox").fetchone()[0], 1)

    def test_rejected_order_remains_rejected_after_top_up(self):
        order = self.orders.create("alice", 1200, "Book")
        self.pay()
        self.payments.top_up("alice", 500)
        duplicate = PaymentRequest.create(order["id"], "alice", 1200)
        self.payments.charge(duplicate)
        self.assertEqual(self.payments.balance("alice")["balance"], 1500)
        self.assertEqual(self.orders.get("alice", order["id"])["status"], "CANCELLED")

    def test_business_validation(self):
        with self.assertRaises(ServiceError):
            self.payments.top_up("alice", -10)
        with self.assertRaises(ServiceError):
            self.orders.create("alice", 10, " ")
        self.assertEqual(self.payments.balance("alice")["balance"], 1000)
        self.assertEqual(self.orders.list("alice"), [])

    def test_conflicting_order_id_rejected(self):
        event = self.request(self.orders.create("alice", 100, "Book"))
        self.payments.charge(event)
        with self.assertRaises(InvalidEvent):
            self.payments.charge(PaymentRequest.create(event.order_id, "alice", 200))
        self.assertEqual(self.payments.balance("alice")["balance"], 900)

    def test_parallel_charges_and_top_ups(self):
        events = [PaymentRequest.create(str(uuid4()), "alice", 100) for _ in range(25)]
        operations = [lambda e=e: self.payments.charge(e) for e in events]
        operations += [lambda: self.payments.top_up("alice", 100) for _ in range(10)]
        with ThreadPoolExecutor(max_workers=12) as pool:
            list(pool.map(lambda fn: fn(), operations))
        with self.payments_db.read() as conn:
            success = conn.execute("SELECT COUNT(*) FROM payments WHERE status='FINISHED'").fetchone()[0]
            ledger = conn.execute("SELECT SUM(delta) FROM ledger").fetchone()[0]
            balance = self.payments.balance("alice")["balance"]
            self.assertEqual(balance, 2000 - success * 100)
            self.assertEqual(balance, ledger)
            self.assertGreaterEqual(balance, 0)
            self.assertEqual(conn.execute("SELECT COUNT(*) FROM payments").fetchone()[0], 25)

    def test_two_orders_compete_for_funds(self):
        events = [PaymentRequest.create(str(uuid4()), "alice", 800) for _ in range(2)]
        with ThreadPoolExecutor(max_workers=2) as pool:
            list(pool.map(self.payments.charge, events))
        self.assertEqual(self.payments.balance("alice")["balance"], 200)
        with self.payments_db.read() as conn:
            self.assertEqual(conn.execute("SELECT COUNT(*) FROM payments WHERE status='FINISHED'").fetchone()[0], 1)

    def test_order_and_outbox_rollback(self):
        with patch("orders.service.enqueue", side_effect=RuntimeError("crash")):
            with self.assertRaises(RuntimeError):
                self.orders.create("alice", 100, "Book")
        self.assertEqual(self.orders.list("alice"), [])

    def test_payment_rollback_and_retry(self):
        order = self.orders.create("alice", 300, "Book")
        event = self.request(order)
        with patch("payments.service.enqueue", side_effect=RuntimeError("crash")):
            with self.assertRaises(RuntimeError):
                self.payments.charge(event)
        self.assertEqual(self.payments.balance("alice")["balance"], 1000)
        with self.payments_db.read() as conn:
            for table in ("inbox", "payments", "outbox"):
                self.assertEqual(conn.execute(f"SELECT COUNT(*) FROM {table}").fetchone()[0], 0)
        self.pay()
        self.assertEqual(self.payments.balance("alice")["balance"], 700)

    def test_outbox_resends_after_lost_confirmation(self):
        order = self.orders.create("alice", 300, "Book")

        def failed_confirm(queue, event_id, payload):
            self.payments.charge(PaymentRequest.parse(payload))
            raise ConnectionError("confirmation lost")
        with self.assertRaises(ConnectionError):
            publish_pending(self.orders_db, failed_confirm)
        with self.orders_db.read() as conn:
            self.assertIsNone(conn.execute("SELECT sent_at FROM outbox").fetchone()[0])
        self.pay()
        self.assertEqual(self.orders.get("alice", order["id"])["status"], "FINISHED")
        self.assertEqual(self.payments.balance("alice")["balance"], 700)

    def test_restart_with_pending_order(self):
        order = self.orders.create("alice", 300, "Book")
        self.orders = OrderService(Database(self.orders_db.path))
        self.payments = PaymentService(Database(self.payments_db.path))
        self.pay()
        self.assertEqual(self.orders.get("alice", order["id"])["status"], "FINISHED")
        self.assertEqual(self.payments.balance("alice")["balance"], 700)

    def test_result_conflict_does_not_change_final_status(self):
        order = self.orders.create("alice", 300, "Book")
        self.pay()
        conflict = PaymentResult.from_request(self.request(order), "CANCELLED", "INSUFFICIENT_FUNDS")
        with self.assertRaises(InvalidEvent):
            self.orders.apply_result(conflict)
        self.assertEqual(self.orders.get("alice", order["id"])["status"], "FINISHED")

    def test_http_payments_and_orders(self):
        headers = {"X-User-Id": "charlie"}
        with TestClient(payments_app(self.payments_db.path, False)) as client:
            self.assertEqual(client.post("/api/payments/accounts", headers=headers).status_code, 201)
            self.assertEqual(client.post("/api/payments/accounts", headers=headers).status_code, 409)
            for invalid in [0, -1, 1.5, True, "100"]:
                r = client.post("/api/payments/top-ups", headers=headers, json={"amount": invalid})
                self.assertEqual(r.status_code, 422)
            self.assertEqual(client.post("/api/payments/top-ups", headers=headers, json={"amount": 500}).json()["balance"], 500)
            self.assertEqual(client.get("/api/payments/balance", headers=headers).json()["balance"], 500)
            self.assertEqual(client.get("/api/payments/balance").status_code, 422)
        with TestClient(orders_app(self.orders_db.path, False)) as client:
            r = client.post("/api/orders", headers=headers, json={"amount": 250, "description": "Book"})
            self.assertEqual(r.status_code, 201)
            order_id = r.json()["id"]
            self.assertEqual(r.json()["status"], "NEW")
            self.pay()
            self.assertEqual(client.get("/api/orders/" + order_id, headers=headers).json()["status"], "FINISHED")
            self.assertEqual(len(client.get("/api/orders", headers=headers).json()), 1)
            other = {"X-User-Id": "stranger"}
            self.assertEqual(client.get("/api/orders/" + order_id, headers=other).status_code, 404)
            self.assertEqual(client.get("/api/orders", headers=other).json(), [])

    def test_gateway_routing_and_unavailable_service(self):
        def upstream(request):
            self.assertEqual(request.headers["X-User-Id"], "alice")
            if request.url.host == "payments":
                raise httpx.ConnectError("offline", request=request)
            self.assertEqual(request.url.host, "orders")
            self.assertEqual(request.url.path, "/api/orders")
            return httpx.Response(201, json={"status": "NEW"})
        with TestClient(gateway_app(httpx.MockTransport(upstream))) as client:
            headers = {"X-User-Id": "alice"}
            self.assertEqual(client.post("/api/orders", headers=headers, json={"amount": 100}).status_code, 201)
            self.assertEqual(client.get("/api/payments/balance", headers=headers).status_code, 503)
            self.assertEqual(client.get("/api/unknown", headers=headers).status_code, 404)

    def test_ack_and_nack_after_processing(self):
        from unittest.mock import Mock
        channel = Mock()
        handle_delivery(channel, 1, b"bad", PaymentRequest.parse, self.payments.charge)
        channel.basic_nack.assert_called_once_with(delivery_tag=1, requeue=False)
        event = PaymentRequest.create(str(uuid4()), "alice", 100)
        channel.reset_mock()

        def failed(_):
            raise RuntimeError("db unavailable")
        with self.assertRaises(RuntimeError):
            handle_delivery(channel, 2, event.to_json(), PaymentRequest.parse, failed)
        channel.basic_nack.assert_called_once_with(delivery_tag=2, requeue=True)
        channel.basic_ack.assert_not_called()
        channel.reset_mock()
        handle_delivery(channel, 3, event.to_json(), PaymentRequest.parse, self.payments.charge)
        channel.basic_ack.assert_called_once_with(delivery_tag=3)
        self.assertEqual(self.payments.balance("alice")["balance"], 900)


if __name__ == "__main__":
    unittest.main()
