import asyncio
import logging
import threading
import time
from contextlib import asynccontextmanager
from datetime import date, datetime, timedelta, timezone

import clickhouse_connect
from fastapi import FastAPI, Request

from .config import settings
from .exporter import Exporter
from .metrics import compute, materialize
from .storage import MetricsStorage

logging.basicConfig(level=logging.INFO, format='%(asctime)s %(levelname)s %(name)s %(message)s')
logger = logging.getLogger('aggregator')


class Aggregator:
    def __init__(self):
        self.clickhouse = clickhouse_connect.get_client(
            host=settings.clickhouse_host,
            username=settings.clickhouse_user,
            password=settings.clickhouse_password,
            database=settings.clickhouse_database,
        )
        self.storage = MetricsStorage(settings.database_url, settings.write_attempts)
        self.exporter = Exporter(settings, self.storage)
        self.lock = threading.Lock()
        self.pending_exports: set[date] = set()
        self.exported: tuple[date, int] | None = None

    def aggregate(self, day: date) -> dict:
        started = time.perf_counter()
        logger.info('aggregation for %s started', day)
        aggregates = compute(self.clickhouse, day, settings.top_movies)
        if aggregates.events == 0:
            logger.info('aggregation for %s skipped: no events', day)
            return {'date': day.isoformat(), 'events': 0}
        materialize(self.clickhouse, aggregates)
        self.storage.save(aggregates)
        duration = time.perf_counter() - started
        logger.info('aggregation for %s finished: %d events processed in %.2f s, metrics %s', day, aggregates.events, duration, aggregates.metrics)
        return {'date': day.isoformat(), 'events': aggregates.events, 'metrics': aggregates.metrics,
                'top_movies': len(aggregates.top_movies), 'seconds': round(duration, 2)}

    def export(self, day: date) -> str:
        try:
            location = self.exporter.export(day)
        except Exception:
            self.pending_exports.add(day)
            logger.exception('export for %s failed, will retry on the next run', day)
            raise
        self.pending_exports.discard(day)
        return location

    def run_cycle(self) -> None:
        with self.lock:
            started = time.perf_counter()
            total = 0
            today = datetime.now(timezone.utc).date()
            logger.info('cycle started for %d days up to %s', settings.window_days, today)
            for offset in range(settings.window_days - 1, -1, -1):
                day = today - timedelta(days=offset)
                try:
                    events = self.aggregate(day)['events']
                except Exception:
                    logger.exception('aggregation for %s failed, will retry on the next run', day)
                    continue
                total += events
                if offset == 1 and events and (day, events) != self.exported:
                    self.pending_exports.add(day)
                    self.exported = (day, events)
            for day in sorted(self.pending_exports):
                try:
                    self.export(day)
                except Exception:
                    pass
            logger.info('cycle finished: %d events processed in %.2f s', total, time.perf_counter() - started)


async def schedule(aggregator: Aggregator) -> None:
    while True:
        await asyncio.to_thread(aggregator.run_cycle)
        await asyncio.sleep(settings.interval_seconds)


@asynccontextmanager
async def lifespan(app: FastAPI):
    app.state.aggregator = Aggregator()
    task = asyncio.create_task(schedule(app.state.aggregator))
    yield
    task.cancel()


app = FastAPI(title='Aggregation Service', lifespan=lifespan)


def run_locked(aggregator: Aggregator, action, day: date):
    with aggregator.lock:
        return action(day)


@app.post('/aggregate/{day}')
async def aggregate(request: Request, day: date) -> dict:
    return await asyncio.to_thread(run_locked, request.app.state.aggregator, request.app.state.aggregator.aggregate, day)


@app.post('/export/{day}')
async def export(request: Request, day: date) -> dict:
    location = await asyncio.to_thread(run_locked, request.app.state.aggregator, request.app.state.aggregator.export, day)
    return {'date': day.isoformat(), 'location': location}


@app.get('/health')
async def health() -> dict:
    return {'status': 'ok'}
