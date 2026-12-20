import os
from contextlib import asynccontextmanager
from typing import Annotated

from fastapi import Depends, FastAPI
from pydantic import Field

from common.broker import BrokerWorker
from common.db import Database
from common.events import PaymentResult, RESULT_QUEUE
from common.http import AmountBody, install_error_handler, user_id
from orders.service import OrderService


class OrderBody(AmountBody):
    description: str = Field(min_length=1, max_length=500)


def create_app(db_path=None, start_worker=True):
    db = Database(db_path or os.environ.get("DB_PATH", "data/orders.db"))
    service = OrderService(db)

    @asynccontextmanager
    async def lifespan(app):
        if start_worker:
            worker = BrokerWorker(db, RESULT_QUEUE, PaymentResult.parse, service.apply_result)
            with worker.running():
                yield
        else:
            yield

    app = FastAPI(title="VyshMarket Orders", lifespan=lifespan)
    install_error_handler(app)
    User = Annotated[str, Depends(user_id)]

    @app.get("/health")
    def health():
        with db.read() as conn:
            conn.execute("SELECT 1")
        return {"status": "ok"}

    @app.post("/api/orders", status_code=201)
    def create_order(body: OrderBody, user: User):
        return service.create(user, body.amount, body.description)

    @app.get("/api/orders")
    def list_orders(user: User):
        return service.list(user)

    @app.get("/api/orders/{order_id}")
    def get_order(order_id: str, user: User):
        return service.get(user, order_id)

    return app
