from fastapi.encoders import jsonable_encoder
from fastapi.responses import JSONResponse, Response
from pydantic import BaseModel


def created(body: BaseModel) -> JSONResponse:
    return JSONResponse(status_code=201, content=jsonable_encoder(body))


def no_content() -> Response:
    return Response(status_code=204)
