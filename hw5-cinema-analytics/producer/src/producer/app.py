import asyncio
import logging
import random
import uuid
from contextlib import asynccontextmanager
from datetime import date, datetime, timezone
from typing import Literal, Self

from fastapi import FastAPI, Request
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse
from fastavro.validation import ValidationError
from pydantic import AwareDatetime, BaseModel, Field, model_validator

from .config import settings
from .generator import LiveUsers, SessionFactory, history, live_session
from .publisher import PublishError, Publisher, to_record

logging.basicConfig(level=logging.INFO, format='%(asctime)s %(levelname)s %(name)s %(message)s')
logger = logging.getLogger('producer')


class MovieEventIn(BaseModel):
    event_id: uuid.UUID | None = None
    user_id: str = Field(min_length=1, max_length=64)
    movie_id: str = Field(min_length=1, max_length=64)
    event_type: Literal['VIEW_STARTED', 'VIEW_FINISHED', 'VIEW_PAUSED', 'VIEW_RESUMED', 'LIKED', 'SEARCHED']
    timestamp: AwareDatetime | None = None
    device_type: Literal['MOBILE', 'DESKTOP', 'TV', 'TABLET']
    session_id: str = Field(min_length=1, max_length=64)
    progress_seconds: int | None = Field(default=None, ge=0, le=86400)

    @model_validator(mode='after')
    def check_progress(self) -> Self:
        if (self.progress_seconds is None) == self.event_type.startswith('VIEW_'):
            raise ValueError('progress_seconds is required for VIEW_* events and not allowed for others')
        return self


class PublishedEvent(BaseModel):
    event_id: uuid.UUID
    partition: int
    offset: int


async def run_generator(publisher: Publisher) -> None:
    first_seen: dict[str, date] = {}
    if settings.generator_backfill_days:
        events = history(settings.generator_backfill_days, settings.generator_users_per_day, datetime.now(timezone.utc).date())
        try:
            await asyncio.to_thread(publisher.publish, events)
        except PublishError as error:
            logger.error('backfill was not published: %s', error)
        else:
            logger.info('backfill published %d events for %d days', len(events), settings.generator_backfill_days)
            for event in events:
                first_seen.setdefault(event['user_id'], event['timestamp'].date())
    rng = random.Random()
    sessions = SessionFactory(rng, f'live/{uuid.uuid4()}')
    users = LiveUsers(rng, first_seen)
    pause = 60 / settings.generator_live_sessions_per_minute
    while True:
        try:
            await asyncio.to_thread(publisher.publish, live_session(rng, sessions, users))
        except PublishError as error:
            logger.error('live session was not published: %s', error)
        await asyncio.sleep(pause)


@asynccontextmanager
async def lifespan(app: FastAPI):
    app.state.publisher = Publisher(settings)
    task = asyncio.create_task(run_generator(app.state.publisher)) if settings.generator_enabled else None
    yield
    if task is not None:
        task.cancel()


app = FastAPI(title='Movie Service', lifespan=lifespan)


@app.exception_handler(RequestValidationError)
async def handle_validation_error(request: Request, error: RequestValidationError) -> JSONResponse:
    violations = [{'field': '.'.join(str(part) for part in item['loc']), 'message': item['msg']} for item in error.errors()]
    return JSONResponse(status_code=400, content={'error_code': 'VALIDATION_ERROR', 'message': 'Event is invalid', 'details': {'violations': violations}})


@app.exception_handler(ValidationError)
async def handle_schema_error(request: Request, error: ValidationError) -> JSONResponse:
    return JSONResponse(status_code=400, content={'error_code': 'VALIDATION_ERROR', 'message': str(error)})


@app.exception_handler(PublishError)
async def handle_publish_error(request: Request, error: PublishError) -> JSONResponse:
    logger.error('event was not published: %s', error)
    return JSONResponse(status_code=503, content={'error_code': 'KAFKA_UNAVAILABLE', 'message': str(error)})


@app.post('/events', status_code=201)
async def publish_event(request: Request, event: MovieEventIn) -> PublishedEvent:
    record = to_record(
        event.event_id or uuid.uuid4(),
        event.user_id,
        event.movie_id,
        event.event_type,
        event.timestamp or datetime.now(timezone.utc),
        event.device_type,
        event.session_id,
        event.progress_seconds,
    )
    publisher: Publisher = request.app.state.publisher
    [(partition, offset)] = await asyncio.to_thread(publisher.publish, [record])
    return PublishedEvent(event_id=record['event_id'], partition=partition, offset=offset)


@app.get('/health')
async def health() -> dict:
    return {'status': 'ok'}
