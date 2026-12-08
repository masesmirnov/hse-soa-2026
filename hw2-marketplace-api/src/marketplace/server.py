import logging
from contextlib import asynccontextmanager
from pathlib import Path

import yaml
from fastapi.exceptions import RequestValidationError
from starlette.exceptions import HTTPException

from marketplace_api.main import app
from marketplace_api.security_api import get_token_bearerAuth

from . import users
from .config import settings
from .errors import ApiError, handle_api_error, handle_http_error, handle_validation_error
from .request_logging import RequestLoggingMiddleware
from .security import authenticate

CONTRACT = yaml.safe_load((Path(__file__).resolve().parents[2] / 'openapi' / 'marketplace.yaml').read_text(encoding='utf-8'))

logging.basicConfig(level=logging.INFO, format='%(message)s')


@asynccontextmanager
async def lifespan(_):
    if settings.admin_email and settings.admin_password:
        await users.ensure_admin(settings.admin_email, settings.admin_password)
    yield


app.router.lifespan_context = lifespan
app.openapi = lambda: CONTRACT
app.dependency_overrides[get_token_bearerAuth] = authenticate
app.add_exception_handler(ApiError, handle_api_error)
app.add_exception_handler(RequestValidationError, handle_validation_error)
app.add_exception_handler(HTTPException, handle_http_error)
app.add_middleware(RequestLoggingMiddleware)
