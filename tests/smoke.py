"""Проверка работающей Docker Compose системы через Gateway и RabbitMQ"""
import argparse
import json
import subprocess
import time
from concurrent.futures import ThreadPoolExecutor
from urllib.error import HTTPError, URLError
from urllib.request import Request, urlopen
from uuid import uuid4

BASE_URL = "http://127.0.0.1:8080"
USER = "smoke-" + uuid4().hex[:12]


def api(path, method="GET", body=None, user=USER, expected=200):
    data = json.dumps(body).encode() if body is not None else None
    request = Request(BASE_URL + path, data=data, method=method, headers={
        "X-User-Id": user, "Content-Type": "application/json",
    })
    try:
        response = urlopen(request, timeout=10)
    except HTTPError as exc:
        response = exc
    with response:
        payload = json.load(response)
        assert response.code == expected, (method, path, response.code, payload)
        return payload


def wait_health():
    deadline = time.monotonic() + 60
    while time.monotonic() < deadline:
        try:
            api("/health")
            api("/api/orders")
            api("/api/payments/balance", user="health-" + uuid4().hex, expected=404)
            return
        except (URLError, AssertionError, TimeoutError):
            time.sleep(1)
    raise RuntimeError("Services are not ready")


def create_order(amount):
    result = api("/api/orders", "POST", {"amount": amount, "description": "Smoke test"}, expected=201)
    assert result["status"] == "NEW"
    return result["id"]


def wait_order(order_id, status=None):
    deadline = time.monotonic() + 60
    while time.monotonic() < deadline:
        result = api("/api/orders/" + order_id)
        if result["status"] != "NEW":
            if status is not None:
                assert result["status"] == status, result
            return result
        time.sleep(0.3)
    raise AssertionError("Order is still NEW: " + order_id)


def balance():
    return api("/api/payments/balance")["balance"]


def compose(*args):
    subprocess.run(["docker", "compose", *args], check=True)


def redeliver(order_id):
    # отправляем то же событие и копию с новым id, чтобы проверить двойное списание
    script = """
import json, os, sqlite3, sys, uuid
import pika
from common.broker import declare_queues
from common.events import REQUEST_QUEUE
db = sqlite3.connect(os.environ['DB_PATH'])
row = db.execute("SELECT payload FROM outbox WHERE json_extract(payload, '$.order_id') = ?", (sys.argv[1],)).fetchone()
assert row is not None
payload = json.loads(row[0])
connection = pika.BlockingConnection(pika.URLParameters(os.environ['AMQP_URL']))
channel = connection.channel()
declare_queues(channel)
channel.confirm_delivery()
for event_id in (payload['event_id'], str(uuid.uuid4())):
    payload['event_id'] = event_id
    channel.basic_publish('', REQUEST_QUEUE, json.dumps(payload).encode(),
        properties=pika.BasicProperties(message_id=event_id, delivery_mode=2), mandatory=True)
connection.close()
print(payload['event_id'])
"""
    result = subprocess.run(
        ["docker", "compose", "exec", "-T", "orders", "python", "-c", script, order_id],
        check=True, capture_output=True, text=True
    )
    duplicate_id = result.stdout.strip().splitlines()[-1]
    check = """
import os, sqlite3, sys
db = sqlite3.connect(os.environ['DB_PATH'])
row = db.execute('SELECT 1 FROM inbox WHERE event_id = ?', (sys.argv[1],)).fetchone()
sys.exit(0 if row else 1)
"""
    deadline = time.monotonic() + 60
    while time.monotonic() < deadline:
        result = subprocess.run(
            ["docker", "compose", "exec", "-T", "payments", "python", "-c", check, duplicate_id],
            stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL
        )
        if result.returncode == 0:
            return
        time.sleep(0.5)
    raise AssertionError("Duplicate event did not reach Payments")


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--failures", action="store_true", help="stop and restart services; use a test deployment")
    args = parser.parse_args()
    wait_health()
    assert api("/api/payments/accounts", "POST", expected=201)["balance"] == 0
    assert api("/api/payments/top-ups", "POST", {"amount": 1000})["balance"] == 1000
    assert api("/api/payments/accounts", "POST", expected=409)
    paid = create_order(300)
    wait_order(paid, "FINISHED")
    assert balance() == 700
    redeliver(paid)
    assert balance() == 700
    print("OK: successful payment and duplicate delivery")

    rejected = create_order(900)
    assert wait_order(rejected, "CANCELLED")["reason"] == "INSUFFICIENT_FUNDS"
    assert balance() == 700
    with ThreadPoolExecutor(4) as executor:
        ids = list(executor.map(create_order, [250] * 4))
    results = [wait_order(order_id) for order_id in ids]
    assert sum(r["status"] == "FINISHED" for r in results) == 2
    assert balance() == 200
    assert len(api("/api/orders")) == 6
    api("/api/orders/" + paid, user="other-" + USER, expected=404)
    print("OK: rejection, parallel payments and user isolation")

    if args.failures:
        compose("stop", "payments")
        try:
            order_id = create_order(50)
            assert api("/api/orders/" + order_id)["status"] == "NEW"
            api("/api/payments/balance", expected=503)
        finally:
            compose("start", "payments")
        wait_order(order_id, "FINISHED")
        assert balance() == 150
        print("OK: Payments recovery")

        compose("stop", "rabbitmq")
        try:
            order_id = create_order(50)
            assert api("/api/orders/" + order_id)["status"] == "NEW"
            assert balance() == 150
        finally:
            compose("start", "rabbitmq")
        # перезапускаем Orders, задача должна остаться в базе
        compose("restart", "orders")
        wait_health()
        wait_order(order_id, "FINISHED")
        assert balance() == 100
        print("OK: broker and Orders recovery")

    print("All smoke checks passed. User:", USER)


if __name__ == "__main__":
    main()
