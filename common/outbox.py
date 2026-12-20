from common.events import InvalidEvent

OUTBOX_SCHEMA = """
CREATE TABLE IF NOT EXISTS outbox (
    seq INTEGER PRIMARY KEY AUTOINCREMENT,
    event_id TEXT NOT NULL UNIQUE,
    queue_name TEXT NOT NULL,
    payload TEXT NOT NULL,
    sent_at TEXT
);
CREATE INDEX IF NOT EXISTS outbox_pending ON outbox(seq) WHERE sent_at IS NULL;
"""
INBOX_SCHEMA = """
CREATE TABLE IF NOT EXISTS inbox (
    event_id TEXT PRIMARY KEY,
    payload TEXT NOT NULL,
    received_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP
);
"""


def enqueue(conn, queue_name, event):
    conn.execute(
        "INSERT INTO outbox(event_id, queue_name, payload) VALUES (?, ?, ?)",
        (event.event_id, queue_name, event.to_json()),
    )


def register_inbox(conn, event):
    previous = conn.execute(
        "SELECT payload FROM inbox WHERE event_id = ?", (event.event_id,)
    ).fetchone()
    # если событие уже есть в inbox, второй раз его не обрабатываем
    if previous:
        if previous["payload"] != event.to_json():
            raise InvalidEvent("event_id reused with different payload")
        return False
    conn.execute(
        "INSERT INTO inbox(event_id, payload) VALUES (?, ?)",
        (event.event_id, event.to_json()),
    )
    return True


def publish_pending(db, publish, limit=100):
    with db.read() as conn:
        rows = conn.execute(
            "SELECT event_id, queue_name, payload FROM outbox "
            "WHERE sent_at IS NULL ORDER BY seq LIMIT ?", (limit,)
        ).fetchall()

    for row in rows:
        # отмечаем отправку только когда брокер её подтвердил
        publish(row["queue_name"], row["event_id"], row["payload"])
        with db.transaction() as conn:
            conn.execute(
                "UPDATE outbox SET sent_at = CURRENT_TIMESTAMP "
                "WHERE event_id = ? AND sent_at IS NULL", (row["event_id"],)
            )
    return len(rows)
