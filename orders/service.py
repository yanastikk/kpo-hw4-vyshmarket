from uuid import uuid4

from common.events import InvalidEvent, PaymentRequest, REQUEST_QUEUE, valid_amount
from common.errors import ServiceError
from common.outbox import INBOX_SCHEMA, OUTBOX_SCHEMA, enqueue, register_inbox

SCHEMA = """
CREATE TABLE IF NOT EXISTS orders (
    id TEXT PRIMARY KEY,
    user_id TEXT NOT NULL,
    amount INTEGER NOT NULL CHECK(amount > 0),
    description TEXT NOT NULL,
    status TEXT NOT NULL CHECK(status IN ('NEW', 'FINISHED', 'CANCELLED')),
    reason TEXT,
    created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP
);
CREATE INDEX IF NOT EXISTS orders_user ON orders(user_id);
""" + OUTBOX_SCHEMA + INBOX_SCHEMA


class OrderService:
    def __init__(self, db):
        self.db = db
        db.initialize(SCHEMA)

    def create(self, user_id, amount, description):
        if not valid_amount(amount):
            raise ServiceError(422, "Invalid amount")
        if not isinstance(description, str) or not description.strip() or len(description) > 500:
            raise ServiceError(422, "Invalid order description")
        order_id = str(uuid4())
        with self.db.transaction() as conn:
            conn.execute(
                "INSERT INTO orders(id, user_id, amount, description, status) "
                "VALUES (?, ?, ?, ?, 'NEW')", (order_id, user_id, amount, description)
            )
            # сохраняем заказ и задачу на оплату вместе, чтобы задача не потерялась
            enqueue(conn, REQUEST_QUEUE, PaymentRequest.create(order_id, user_id, amount))
            return dict(conn.execute("SELECT * FROM orders WHERE id = ?", (order_id,)).fetchone())

    def list(self, user_id):
        with self.db.read() as conn:
            return [dict(row) for row in conn.execute(
                "SELECT * FROM orders WHERE user_id = ? ORDER BY created_at DESC, rowid DESC",
                (user_id,)
            )]

    def get(self, user_id, order_id):
        with self.db.read() as conn:
            row = conn.execute(
                "SELECT * FROM orders WHERE id = ? AND user_id = ?", (order_id, user_id)
            ).fetchone()
            if row is None:
                raise ServiceError(404, "Order not found")
            return dict(row)

    def apply_result(self, event):
        event.validate()
        with self.db.transaction() as conn:
            if not register_inbox(conn, event):
                return
            row = conn.execute("SELECT * FROM orders WHERE id = ?", (event.order_id,)).fetchone()
            if row is None or row["user_id"] != event.user_id or row["amount"] != event.amount:
                raise InvalidEvent("result does not match order")
            # меняем статус только если заказ ещё ждёт оплаты
            if row["status"] == "NEW":
                conn.execute(
                    "UPDATE orders SET status = ?, reason = ? WHERE id = ?",
                    (event.status, event.reason, event.order_id)
                )
            elif row["status"] != event.status or row["reason"] != event.reason:
                raise InvalidEvent("conflicting payment result")
