import asyncio
import logging
import random
import time
from collections import deque
from contextvars import ContextVar

import grpc

logger = logging.getLogger('booking_service.grpc')

TRANSIENT_CODES = {grpc.StatusCode.UNAVAILABLE, grpc.StatusCode.DEADLINE_EXCEEDED}

request_deadline: ContextVar[float | None] = ContextVar('request_deadline', default=None)


class CircuitOpenError(Exception):
    pass


class ApiKeyInterceptor(grpc.aio.UnaryUnaryClientInterceptor):
    def __init__(self, api_key: str):
        self.api_key = api_key

    async def intercept_unary_unary(self, continuation, client_call_details, request):
        metadata = [*(client_call_details.metadata or ()), ('x-api-key', self.api_key)]
        return await continuation(client_call_details._replace(metadata=metadata), request)


class RetryInterceptor(grpc.aio.UnaryUnaryClientInterceptor):
    def __init__(self, attempts: int, base_delay_ms: int, deadline_seconds: float):
        self.attempts = attempts
        self.base_delay = base_delay_ms / 1000
        self.deadline_seconds = deadline_seconds

    async def intercept_unary_unary(self, continuation, client_call_details, request):
        started = time.monotonic()
        deadline = request_deadline.get() or started + self.deadline_seconds
        for attempt in range(1, self.attempts + 1):
            left = deadline - time.monotonic()
            try:
                return await (await continuation(client_call_details._replace(timeout=min(client_call_details.timeout, left)), request))
            except grpc.aio.AioRpcError as error:
                if error.code() not in TRANSIENT_CODES:
                    raise
                delay = random.uniform(0, self.base_delay * 2 ** (attempt - 1))
                spent = time.monotonic() - started
                if attempt == self.attempts or started + spent + delay >= deadline:
                    logger.error(
                        'retry %s gave up after %d attempts in %d ms: %s',
                        client_call_details.method.decode(), attempt, spent * 1000, error.code().name,
                    )
                    raise
                await asyncio.sleep(delay)


class CircuitBreakerInterceptor(grpc.aio.UnaryUnaryClientInterceptor):
    def __init__(self, failure_threshold: int, window_seconds: float, open_timeout_seconds: float):
        self.failure_threshold = failure_threshold
        self.window_seconds = window_seconds
        self.open_timeout_seconds = open_timeout_seconds
        self.state = 'CLOSED'
        self.failures = deque()
        self.opened_at = 0.0
        self.probe_in_flight = False

    def _move_to(self, state: str) -> None:
        logger.warning('circuit breaker %s -> %s', self.state, state)
        self.state = state

    def _open(self) -> None:
        self.opened_at = time.monotonic()
        self.failures.clear()
        self.probe_in_flight = False
        self._move_to('OPEN')

    def _on_failure(self) -> None:
        if self.state == 'OPEN':
            return
        if self.state == 'HALF_OPEN':
            self._open()
            return
        now = time.monotonic()
        self.failures.append(now)
        while self.failures and self.failures[0] < now - self.window_seconds:
            self.failures.popleft()
        if len(self.failures) >= self.failure_threshold:
            self._open()

    def _on_success(self) -> None:
        if self.state == 'HALF_OPEN':
            self.probe_in_flight = False
            self.failures.clear()
            self._move_to('CLOSED')

    async def intercept_unary_unary(self, continuation, client_call_details, request):
        if self.state == 'OPEN':
            if time.monotonic() - self.opened_at < self.open_timeout_seconds:
                raise CircuitOpenError('Flight Service is unavailable, circuit breaker is OPEN')
            self._move_to('HALF_OPEN')
        if self.state == 'HALF_OPEN':
            if self.probe_in_flight:
                raise CircuitOpenError('Flight Service is unavailable, circuit breaker is HALF_OPEN and probing')
            self.probe_in_flight = True

        try:
            response = await (await continuation(client_call_details, request))
        except grpc.aio.AioRpcError as error:
            if error.code() in TRANSIENT_CODES:
                self._on_failure()
            else:
                self._on_success()
            raise
        except BaseException:
            self.probe_in_flight = False
            raise
        self._on_success()
        return response
