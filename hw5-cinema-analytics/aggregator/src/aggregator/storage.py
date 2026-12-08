import logging
import random
import time
from datetime import date

import psycopg

from .metrics import DayAggregates

logger = logging.getLogger('aggregator.storage')


class MetricsStorage:
    def __init__(self, database_url: str, attempts: int):
        self.database_url = database_url
        self.attempts = attempts

    def save(self, aggregates: DayAggregates) -> None:
        for attempt in range(1, self.attempts + 1):
            try:
                self._save(aggregates)
                return
            except psycopg.OperationalError as error:
                if attempt == self.attempts:
                    raise
                logger.warning('PostgreSQL write for %s failed (%s), attempt %d of %d', aggregates.day, error, attempt, self.attempts)
                time.sleep(random.uniform(0, 0.5 * 2 ** (attempt - 1)))

    def _save(self, aggregates: DayAggregates) -> None:
        with psycopg.connect(self.database_url) as connection, connection.transaction():
            connection.cursor().executemany(
                '''INSERT INTO daily_metrics (metric_date, metric_name, value, computed_at)
                   VALUES (%s, %s, %s, %s)
                   ON CONFLICT (metric_date, metric_name)
                   DO UPDATE SET value = EXCLUDED.value, computed_at = EXCLUDED.computed_at''',
                [(aggregates.day, name, value, aggregates.computed_at) for name, value in aggregates.metrics.items()],
            )
            connection.execute('DELETE FROM daily_top_movies WHERE metric_date = %s', (aggregates.day,))
            connection.cursor().executemany(
                'INSERT INTO daily_top_movies (metric_date, rank, movie_id, views, computed_at) VALUES (%s, %s, %s, %s, %s)',
                [(aggregates.day, rank, movie_id, views, aggregates.computed_at) for rank, movie_id, views in aggregates.top_movies],
            )

    def load(self, day: date) -> tuple[list[tuple], list[tuple]]:
        with psycopg.connect(self.database_url) as connection:
            metrics = connection.execute(
                'SELECT metric_name, value, computed_at FROM daily_metrics WHERE metric_date = %s ORDER BY metric_name', (day,)
            ).fetchall()
            top = connection.execute(
                'SELECT rank, movie_id, views, computed_at FROM daily_top_movies WHERE metric_date = %s ORDER BY rank', (day,)
            ).fetchall()
        return metrics, top
