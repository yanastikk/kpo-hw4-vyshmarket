from common.events import InvalidEvent, MAX_BALANCE, PaymentResult, RESULT_QUEUE, valid_amount
from common.errors import ServiceError
from common.outbox import INBOX_SCHEMA, OUTBOX_SCHEMA, enqueue, register_inbox

SCHEMA = """
CREATE TABLE IF NOT EXISTS accounts (
    user_id TEXT PRIMARY KEY,
    balance INTEGER NOT NULL CHECK(balance >= 0 AND balance <= 1000000000000000)
);
CREATE TABLE IF NOT EXISTS payments (
    order_id TEXT PRIMARY KEY,
    user_id TEXT NOT NULL,
    amount INTEGER NOT NULL CHECK(amount > 0),
    status TEXT NOT NULL CHECK(status IN ('FINISHED', 'CANCELLED')),
    reason TEXT
);
CREATE TABLE IF NOT EXISTS ledger (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    user_id TEXT NOT NULL REFERENCES accounts(user_id),
    delta INTEGER NOT NULL CHECK(delta != 0),
    order_id TEXT UNIQUE REFERENCES payments(order_id),
    created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP
);
""" + INBOX_SCHEMA + OUTBOX_SCHEMA


class PaymentService:
    def __init__(self, db):
        self.db = db
        db.initialize(SCHEMA)

    def create_account(self, user_id):
        with self.db.transaction() as conn:
            cursor = conn.execute(
                "INSERT INTO accounts(user_id, balance) VALUES (?, 0) ON CONFLICT DO NOTHING",
                (user_id,)
            )
            if cursor.rowcount == 0:
                raise ServiceError(409, "Account already exists")
            return {"user_id": user_id, "balance": 0}

    def balance(self, user_id):
        with self.db.read() as conn:
            row = conn.execute("SELECT * FROM accounts WHERE user_id = ?", (user_id,)).fetchone()
            if row is None:
                raise ServiceError(404, "Account not found")
            return dict(row)

    def top_up(self, user_id, amount):
        if not valid_amount(amount):
            raise ServiceError(422, "Invalid amount")
        with self.db.transaction() as conn:
            updated = conn.execute(
                "UPDATE accounts SET balance = balance + ? WHERE user_id = ? AND balance <= ?",
                (amount, user_id, MAX_BALANCE - amount)
            )
            if updated.rowcount == 0:
                if not conn.execute("SELECT 1 FROM accounts WHERE user_id = ?", (user_id,)).fetchone():
                    raise ServiceError(404, "Account not found")
                raise ServiceError(409, "Balance limit exceeded")
            # записываем пополнение в историю операций
            conn.execute("INSERT INTO ledger(user_id, delta) VALUES (?, ?)", (user_id, amount))
            return dict(conn.execute("SELECT * FROM accounts WHERE user_id = ?", (user_id,)).fetchone())

    def charge(self, event):
        event.validate()
        with self.db.transaction() as conn:
            if not register_inbox(conn, event):
                return
            existing = conn.execute(
                "SELECT * FROM payments WHERE order_id = ?", (event.order_id,)
            ).fetchone()
            # защищаемся от повторной оплаты даже если у сообщения другой event_id
            if existing:
                if existing["user_id"] != event.user_id or existing["amount"] != event.amount:
                    raise InvalidEvent("order_id reused with different payment data")
                return

            # проверяем остаток и списываем деньги одним запросом
            updated = conn.execute(
                "UPDATE accounts SET balance = balance - ? WHERE user_id = ? AND balance >= ?",
                (event.amount, event.user_id, event.amount)
            )
            if updated.rowcount:
                status, reason = "FINISHED", None
            else:
                status = "CANCELLED"
                account = conn.execute("SELECT 1 FROM accounts WHERE user_id = ?", (event.user_id,)).fetchone()
                reason = "INSUFFICIENT_FUNDS" if account else "ACCOUNT_NOT_FOUND"

            conn.execute(
                "INSERT INTO payments(order_id, user_id, amount, status, reason) VALUES (?, ?, ?, ?, ?)",
                (event.order_id, event.user_id, event.amount, status, reason)
            )
            if status == "FINISHED":
                conn.execute(
                    "INSERT INTO ledger(user_id, delta, order_id) VALUES (?, ?, ?)",
                    (event.user_id, -event.amount, event.order_id)
                )
            # списание и событие с результатом сохраняются в одной транзакции
            enqueue(conn, RESULT_QUEUE, PaymentResult.from_request(event, status, reason))
