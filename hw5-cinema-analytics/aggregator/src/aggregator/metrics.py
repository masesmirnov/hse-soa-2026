import math
from dataclasses import dataclass
from datetime import date, datetime, timezone

from clickhouse_connect.driver.client import Client

DAILY_METRICS = '''
SELECT
    count() AS events,
    uniqExact(user_id) AS dau,
    avgIf(progress_seconds, event_type = 'VIEW_FINISHED') AS avg_view_seconds,
    countIf(event_type = 'VIEW_FINISHED') / nullIf(countIf(event_type = 'VIEW_STARTED'), 0) AS conversion
FROM movie_events FINAL
WHERE event_date = {day:Date}
'''

TOP_MOVIES = '''
SELECT rank, movie_id, views
FROM (
    SELECT
        movie_id,
        countIf(event_type = 'VIEW_STARTED') AS views,
        row_number() OVER (ORDER BY views DESC, movie_id) AS rank
    FROM movie_events FINAL
    WHERE event_date = {day:Date}
    GROUP BY movie_id
)
WHERE rank <= {limit:UInt32} AND views > 0
ORDER BY rank
'''

COHORT = '''
WITH first_seen AS (
    SELECT user_id, min(event_date) AS cohort_date
    FROM movie_events FINAL
    GROUP BY user_id
    HAVING cohort_date = {day:Date}
)
SELECT
    day_number,
    retained_users,
    max(retained_users) OVER () AS cohort_size
FROM (
    SELECT dateDiff('day', f.cohort_date, e.event_date) AS day_number, uniqExact(e.user_id) AS retained_users
    FROM movie_events AS e FINAL
    INNER JOIN first_seen AS f ON e.user_id = f.user_id
    WHERE e.event_date BETWEEN {day:Date} AND {day:Date} + 7
    GROUP BY day_number
)
ORDER BY day_number
'''

RETURNED = '''
SELECT
    dateDiff('day', cohort_date, {day:Date}) AS day_number,
    countIf(user_id IN (SELECT user_id FROM movie_events FINAL WHERE event_date = {day:Date})) AS retained_users,
    count() AS cohort_size
FROM (
    SELECT user_id, min(event_date) AS cohort_date
    FROM movie_events FINAL
    GROUP BY user_id
    HAVING cohort_date IN ({day:Date} - 1, {day:Date} - 7)
)
GROUP BY day_number
'''


@dataclass
class DayAggregates:
    day: date
    computed_at: datetime
    events: int
    metrics: dict[str, float]
    top_movies: list[tuple[int, str, int]]
    cohort: list[tuple[int, int, int]]


def compute(client: Client, day: date, top_limit: int) -> DayAggregates:
    computed_at = datetime.now(timezone.utc)
    events, dau, avg_view_seconds, conversion = client.query(DAILY_METRICS, parameters={'day': day}).first_row
    metrics = {'dau': float(dau)}
    if avg_view_seconds is not None and not math.isnan(avg_view_seconds):
        metrics['avg_view_seconds'] = round(float(avg_view_seconds), 2)
    if conversion is not None:
        metrics['conversion'] = round(float(conversion), 4)

    top = [tuple(row) for row in client.query(TOP_MOVIES, parameters={'day': day, 'limit': top_limit}).result_rows]
    cohort = [tuple(row) for row in client.query(COHORT, parameters={'day': day}).result_rows]
    if cohort:
        seen = {day_number for day_number, _, _ in cohort}
        cohort += [(day_number, 0, cohort[0][2]) for day_number in range(min(8, (computed_at.date() - day).days)) if day_number not in seen]
    returned = client.query(RETURNED, parameters={'day': day}).result_rows
    retained = {day_number: (users, size) for day_number, users, size in returned}
    for day_number in (1, 7):
        if day_number in retained:
            users, size = retained[day_number]
            metrics[f'retention_d{day_number}'] = round(users / size, 4)
    return DayAggregates(day, computed_at, events, metrics, top, cohort)


def materialize(client: Client, aggregates: DayAggregates) -> None:
    day, computed_at = aggregates.day, aggregates.computed_at
    client.insert(
        'daily_metrics',
        [[day, name, value, computed_at] for name, value in aggregates.metrics.items()],
        column_names=['metric_date', 'metric_name', 'value', 'computed_at'],
    )
    if aggregates.top_movies:
        client.insert(
            'daily_top_movies',
            [[day, rank, movie_id, views, computed_at] for rank, movie_id, views in aggregates.top_movies],
            column_names=['metric_date', 'rank', 'movie_id', 'views', 'computed_at'],
        )
    if aggregates.cohort:
        client.insert(
            'retention_cohorts',
            [[day, day_number, size, users, users / size, computed_at] for day_number, users, size in aggregates.cohort],
            column_names=['cohort_date', 'day_number', 'cohort_size', 'retained_users', 'retention', 'computed_at'],
        )
