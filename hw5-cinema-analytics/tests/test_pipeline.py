import os
import time
import uuid

import clickhouse_connect
import httpx
import pytest

PRODUCER_URL = os.environ['PRODUCER_URL']


@pytest.fixture
def clickhouse():
    client = clickhouse_connect.get_client(
        host=os.environ['CLICKHOUSE_HOST'],
        username=os.environ['CLICKHOUSE_USER'],
        password=os.environ['CLICKHOUSE_PASSWORD'],
        database='cinema',
    )
    yield client
    client.close()


@pytest.fixture
def user_id(clickhouse):
    user = f'it-{uuid.uuid4()}'
    yield user
    clickhouse.command('DELETE FROM movie_events WHERE user_id = {user:String}', parameters={'user': user})


def wait_for_event(clickhouse, event_id: str, timeout: float = 60):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        rows = clickhouse.query(
            '''SELECT toString(event_id), user_id, movie_id, toString(event_type), toString(timestamp),
                      toString(device_type), session_id, progress_seconds
               FROM movie_events FINAL WHERE event_id = {id:UUID}''',
            parameters={'id': event_id},
        ).result_rows
        if rows:
            return rows
        time.sleep(1)
    return []


def test_event_reaches_clickhouse(clickhouse, user_id):
    event = {
        'user_id': user_id,
        'movie_id': 'movie-007',
        'event_type': 'VIEW_FINISHED',
        'timestamp': '2026-12-01T10:15:30.250Z',
        'device_type': 'TV',
        'session_id': f'session-{uuid.uuid4()}',
        'progress_seconds': 5400,
    }
    response = httpx.post(f'{PRODUCER_URL}/events', json=event, timeout=30)
    assert response.status_code == 201, response.text
    event_id = response.json()['event_id']

    rows = wait_for_event(clickhouse, event_id)

    assert len(rows) == 1
    assert rows[0] == (
        event_id,
        user_id,
        'movie-007',
        'VIEW_FINISHED',
        '2026-12-01 10:15:30.250',
        'TV',
        event['session_id'],
        5400,
    )


def test_invalid_event_is_rejected():
    event = {
        'user_id': 'it-invalid',
        'movie_id': 'movie-007',
        'event_type': 'VIEW_REWOUND',
        'device_type': 'TV',
        'session_id': 'session-invalid',
    }
    response = httpx.post(f'{PRODUCER_URL}/events', json=event, timeout=30)

    assert response.status_code == 400
    assert response.json()['error_code'] == 'VALIDATION_ERROR'
