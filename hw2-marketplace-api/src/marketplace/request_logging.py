import json
import logging
import time
import uuid
from datetime import datetime, timezone

from marketplace_api.models.error_code import ErrorCode

from .errors import error_response

logger = logging.getLogger('marketplace.api')

MUTATING_METHODS = {'POST', 'PUT', 'PATCH', 'DELETE'}
SENSITIVE_FIELDS = {'password', 'access_token', 'refresh_token'}


def mask(value):
    if isinstance(value, dict):
        return {key: '***' if key in SENSITIVE_FIELDS else mask(item) for key, item in value.items()}
    if isinstance(value, list):
        return [mask(item) for item in value]
    return value


def parse_body(raw: bytes):
    if not raw:
        return None
    try:
        return mask(json.loads(raw))
    except ValueError:
        return f'<invalid JSON, {len(raw)} bytes>'


class RequestLoggingMiddleware:
    def __init__(self, app):
        self.app = app

    async def __call__(self, scope, receive, send):
        if scope['type'] != 'http':
            await self.app(scope, receive, send)
            return

        request_id = str(uuid.uuid4())
        timestamp = datetime.now(timezone.utc).isoformat()
        started = time.perf_counter()
        body = bytearray()
        response = {'status_code': 500, 'started': False}
        scope.setdefault('state', {})

        async def receive_with_body():
            message = await receive()
            if message['type'] == 'http.request':
                body.extend(message.get('body', b''))
            return message

        async def send_with_request_id(message):
            if message['type'] == 'http.response.start':
                response['status_code'] = message['status']
                response['started'] = True
                message['headers'] = [*message.get('headers', []), (b'x-request-id', request_id.encode())]
            await send(message)

        try:
            await self.app(scope, receive_with_body, send_with_request_id)
        except Exception:
            logger.exception('unhandled error in request %s', request_id)
            if response['started']:
                raise
            await error_response(ErrorCode.INTERNAL_ERROR, 'Internal server error')(scope, receive, send_with_request_id)
        finally:
            record = {
                'request_id': request_id,
                'method': scope['method'],
                'endpoint': scope['path'],
                'status_code': response['status_code'],
                'duration_ms': round((time.perf_counter() - started) * 1000, 2),
                'user_id': scope['state'].get('user_id'),
                'timestamp': timestamp,
            }
            if scope['method'] in MUTATING_METHODS:
                record['request_body'] = parse_body(bytes(body))
            logger.info(json.dumps(record, ensure_ascii=False))
