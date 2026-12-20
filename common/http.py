from typing import Annotated
from fastapi import Header, HTTPException
from pydantic import BaseModel, Field
from common.events import MAX_AMOUNT, valid_id
from common.errors import ServiceError


class AmountBody(BaseModel):
    amount: int = Field(strict=True, gt=0, le=MAX_AMOUNT)


def user_id(x_user_id: Annotated[str, Header(alias="X-User-Id")]) -> str:
    if not valid_id(x_user_id):
        raise HTTPException(422, "Invalid X-User-Id")
    return x_user_id


def install_error_handler(app):
    from fastapi.responses import JSONResponse

    @app.exception_handler(ServiceError)
    async def handle_error(request, exc):
        return JSONResponse(status_code=exc.status, content={"detail": str(exc)})
