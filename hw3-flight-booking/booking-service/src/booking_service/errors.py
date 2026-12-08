import logging

import grpc
from fastapi import Request
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse
from starlette.exceptions import HTTPException

from .interceptors import TRANSIENT_CODES, CircuitOpenError

logger = logging.getLogger('booking_service')

GRPC_TO_HTTP = {
    grpc.StatusCode.NOT_FOUND: (404, 'NOT_FOUND'),
    grpc.StatusCode.INVALID_ARGUMENT: (400, 'VALIDATION_ERROR'),
    grpc.StatusCode.RESOURCE_EXHAUSTED: (409, 'NOT_ENOUGH_SEATS'),
    grpc.StatusCode.FAILED_PRECONDITION: (409, 'FLIGHT_NOT_SCHEDULED'),
    grpc.StatusCode.ALREADY_EXISTS: (409, 'RESERVATION_CONFLICT'),
    grpc.StatusCode.UNAVAILABLE: (503, 'FLIGHT_SERVICE_UNAVAILABLE'),
    grpc.StatusCode.DEADLINE_EXCEEDED: (503, 'FLIGHT_SERVICE_UNAVAILABLE'),
}


class ApiError(Exception):
    def __init__(self, status_code: int, error_code: str, message: str):
        super().__init__(message)
        self.status_code = status_code
        self.error_code = error_code
        self.message = message


def error_response(status_code: int, error_code: str, message: str, details=None) -> JSONResponse:
    body = {'error_code': error_code, 'message': message}
    if details is not None:
        body['details'] = details
    return JSONResponse(status_code=status_code, content=body)


async def handle_api_error(request: Request, error: ApiError) -> JSONResponse:
    return error_response(error.status_code, error.error_code, error.message)


async def handle_grpc_error(request: Request, error: grpc.aio.AioRpcError) -> JSONResponse:
    if error.code() not in GRPC_TO_HTTP:
        logger.error('Flight Service failed with %s: %s', error.code().name, error.details())
        return error_response(502, 'FLIGHT_SERVICE_ERROR', 'Flight Service failed to process the request')
    status_code, error_code = GRPC_TO_HTTP[error.code()]
    if error.code() in TRANSIENT_CODES:
        return error_response(status_code, error_code, 'Flight Service is unavailable')
    return error_response(status_code, error_code, error.details() or error.code().name)


async def handle_circuit_open(request: Request, error: CircuitOpenError) -> JSONResponse:
    return error_response(503, 'FLIGHT_SERVICE_UNAVAILABLE', str(error))


async def handle_http_error(request: Request, error: HTTPException) -> JSONResponse:
    error_code = {404: 'NOT_FOUND', 405: 'METHOD_NOT_ALLOWED'}.get(error.status_code, 'HTTP_ERROR')
    return error_response(error.status_code, error_code, str(error.detail))


async def handle_unexpected_error(request: Request, error: Exception) -> JSONResponse:
    return error_response(500, 'INTERNAL_ERROR', 'Internal server error')


async def handle_validation_error(request: Request, error: RequestValidationError) -> JSONResponse:
    violations = [{'field': '.'.join(str(part) for part in item['loc']), 'message': item['msg']} for item in error.errors()]
    return error_response(400, 'VALIDATION_ERROR', 'Request validation failed', {'violations': violations})
