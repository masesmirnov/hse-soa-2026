from fastapi import Request
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse
from starlette.exceptions import HTTPException

from marketplace_api.models.error_code import ErrorCode
from marketplace_api.models.error_response import ErrorResponse

HTTP_STATUS = {
    ErrorCode.PRODUCT_NOT_FOUND: 404,
    ErrorCode.PRODUCT_INACTIVE: 409,
    ErrorCode.ORDER_NOT_FOUND: 404,
    ErrorCode.ORDER_LIMIT_EXCEEDED: 429,
    ErrorCode.ORDER_HAS_ACTIVE: 409,
    ErrorCode.INVALID_STATE_TRANSITION: 409,
    ErrorCode.INSUFFICIENT_STOCK: 409,
    ErrorCode.PROMO_CODE_INVALID: 422,
    ErrorCode.PROMO_CODE_MIN_AMOUNT: 422,
    ErrorCode.PROMO_CODE_ALREADY_EXISTS: 409,
    ErrorCode.ORDER_OWNERSHIP_VIOLATION: 403,
    ErrorCode.VALIDATION_ERROR: 400,
    ErrorCode.TOKEN_EXPIRED: 401,
    ErrorCode.TOKEN_INVALID: 401,
    ErrorCode.REFRESH_TOKEN_INVALID: 401,
    ErrorCode.INVALID_CREDENTIALS: 401,
    ErrorCode.USER_ALREADY_EXISTS: 409,
    ErrorCode.ACCESS_DENIED: 403,
    ErrorCode.NOT_FOUND: 404,
    ErrorCode.METHOD_NOT_ALLOWED: 405,
    ErrorCode.INTERNAL_ERROR: 500,
}
HTTP_ERRORS = {404: ErrorCode.NOT_FOUND, 405: ErrorCode.METHOD_NOT_ALLOWED}


class ApiError(Exception):
    def __init__(self, code: ErrorCode, message: str, details: dict | None = None):
        super().__init__(message)
        self.code = code
        self.message = message
        self.details = details


def validation_error(field: str, message: str) -> ApiError:
    return ApiError(
        ErrorCode.VALIDATION_ERROR,
        'Request validation failed',
        {'violations': [{'field': field, 'message': message}]},
    )


def error_response(code: ErrorCode, message: str, details: dict | None = None) -> JSONResponse:
    body = ErrorResponse(error_code=code, message=message, details=details)
    return JSONResponse(status_code=HTTP_STATUS[code], content=body.model_dump(mode='json'))


async def handle_api_error(request: Request, error: ApiError) -> JSONResponse:
    return error_response(error.code, error.message, error.details)


async def handle_http_error(request: Request, error: HTTPException) -> JSONResponse:
    return error_response(HTTP_ERRORS.get(error.status_code, ErrorCode.INTERNAL_ERROR), str(error.detail))


async def handle_validation_error(request: Request, error: RequestValidationError) -> JSONResponse:
    violations = [
        {'field': '.'.join(str(part) for part in item['loc']), 'message': item['msg']}
        for item in error.errors()
    ]
    return error_response(ErrorCode.VALIDATION_ERROR, 'Request validation failed', {'violations': violations})
