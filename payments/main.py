import os
from contextlib import asynccontextmanager
from typing import Annotated

from fastapi import Depends, FastAPI

from common.broker import BrokerWorker
from common.db import Database
from common.events import PaymentRequest, REQUEST_QUEUE
from common.http import AmountBody, install_error_handler, user_id
from payments.service import PaymentService


def create_app(db_path=None, start_worker=True):
    db = Database(db_path or os.environ.get("DB_PATH", "data/payments.db"))
    service = PaymentService(db)

    @asynccontextmanager
    async def lifespan(app):
        if start_worker:
            worker = BrokerWorker(db, REQUEST_QUEUE, PaymentRequest.parse, service.charge)
            with worker.running():
                yield
        else:
            yield

    app = FastAPI(title="VyshMarket Payments", lifespan=lifespan)
    install_error_handler(app)
    User = Annotated[str, Depends(user_id)]

    @app.get("/health")
    def health():
        with db.read() as conn:
            conn.execute("SELECT 1")
        return {"status": "ok"}

    @app.post("/api/payments/accounts", status_code=201)
    def create_account(user: User):
        return service.create_account(user)

    @app.post("/api/payments/top-ups")
    def top_up(body: AmountBody, user: User):
        return service.top_up(user, body.amount)

    @app.get("/api/payments/balance")
    def balance(user: User):
        return service.balance(user)

    return app
