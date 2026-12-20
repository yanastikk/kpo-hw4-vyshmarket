import logging
import os
import threading
from contextlib import contextmanager

from common.events import InvalidEvent, REQUEST_QUEUE, RESULT_QUEUE
from common.outbox import publish_pending

log = logging.getLogger(__name__)


def declare_queues(channel):
    for name in (REQUEST_QUEUE, RESULT_QUEUE):
        channel.queue_declare(queue=name + ".dead", durable=True)
        channel.queue_declare(
            queue=name, durable=True,
            arguments={"x-dead-letter-exchange": "", "x-dead-letter-routing-key": name + ".dead"}
        )


def handle_delivery(channel, delivery_tag, body, parse, handle):
    try:
        event = parse(body)
        handle(event)
    except InvalidEvent as exc:
        # некорректное сообщение нет смысла возвращать в очередь снова
        log.warning("Rejected invalid event: %s", exc)
        channel.basic_nack(delivery_tag=delivery_tag, requeue=False)
    except Exception:
        channel.basic_nack(delivery_tag=delivery_tag, requeue=True)
        raise
    else:
        # подтверждаем сообщение только после записи результата в базу
        channel.basic_ack(delivery_tag=delivery_tag)


class BrokerWorker:
    def __init__(self, db, queue_name, parse, handle, url=None):
        self.db = db
        self.queue_name = queue_name
        self.parse = parse
        self.handle = handle
        self.url = url or os.environ.get(
            "AMQP_URL", "amqp://market:market@rabbitmq:5672/%2F"
        )
        self.stop_event = threading.Event()

    def run(self):
        import pika

        while not self.stop_event.is_set():
            connection = None
            try:
                params = pika.URLParameters(self.url)
                params.heartbeat = 60
                params.socket_timeout = 5
                params.blocked_connection_timeout = 10
                connection = pika.BlockingConnection(params)
                channel = connection.channel()
                declare_queues(channel)
                # ждём подтверждение брокера при каждой отправке
                channel.confirm_delivery()

                def publish(queue_name, event_id, payload):
                    channel.basic_publish(
                        exchange="", routing_key=queue_name, body=payload.encode("utf-8"),
                        properties=pika.BasicProperties(
                            message_id=event_id, content_type="application/json", delivery_mode=2
                        ),
                        mandatory=True,
                    )

                while not self.stop_event.is_set():
                    # сначала отправляем то что осталось в outbox, потом читаем очередь
                    count = publish_pending(self.db, publish, limit=20)
                    method, _, body = channel.basic_get(self.queue_name, auto_ack=False)
                    if method:
                        handle_delivery(channel, method.delivery_tag, body, self.parse, self.handle)
                    connection.process_data_events(time_limit=0 if count or method else 0.2)
            except Exception:
                if not self.stop_event.is_set():
                    log.exception("Broker worker failed; reconnecting")
            finally:
                if connection is not None and connection.is_open:
                    try:
                        connection.close()
                    except Exception:
                        log.warning("Broker connection already lost")
            self.stop_event.wait(1)

    @contextmanager
    def running(self):
        thread = threading.Thread(target=self.run, name="broker-worker", daemon=True)
        thread.start()
        try:
            yield
        finally:
            self.stop_event.set()
            thread.join(timeout=15)
