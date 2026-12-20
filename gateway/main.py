import os
from contextlib import asynccontextmanager

import httpx
from fastapi import FastAPI, Request, HTTPException, Response


def create_app(transport=None):
    orders_url = os.environ.get("ORDERS_URL", "http://orders:8000")
    payments_url = os.environ.get("PAYMENTS_URL", "http://payments:8000")

    @asynccontextmanager
    async def lifespan(app):
        async with httpx.AsyncClient(timeout=5, transport=transport) as client:
            app.state.client = client
            yield

    app = FastAPI(title="VyshMarket Gateway", lifespan=lifespan)

    @app.get("/health")
    async def health():
        return {"status": "ok"}

    @app.api_route("/api/{path:path}", methods=["GET", "POST", "PUT", "PATCH", "DELETE"])
    async def forward(path: str, request: Request):
        # шлюз только выбирает нужный сервис, сам оплату не проводит
        if path == "orders" or path.startswith("orders/"):
            upstream = orders_url
        elif path == "payments" or path.startswith("payments/"):
            upstream = payments_url
        else:
            raise HTTPException(404, "Unknown API route")
        headers = {
            key: value for key, value in request.headers.items()
            if key.lower() in ("x-user-id", "content-type", "accept")
        }
        try:
            result = await request.app.state.client.request(
                request.method, upstream + request.url.path,
                params=request.query_params.multi_items(),
                headers=headers, content=await request.body(),
            )
        except httpx.TimeoutException as exc:
            raise HTTPException(504, "Upstream timed out") from exc
        except httpx.RequestError as exc:
            raise HTTPException(503, "Upstream unavailable") from exc
        return Response(
            content=result.content, status_code=result.status_code,
            headers={"content-type": result.headers.get("content-type", "application/json")}
        )

    return app
