import random
import uuid
from datetime import date, datetime, time, timedelta, timezone

MOVIES = [(f'movie-{number:03d}', random.Random(number).randint(80, 150) * 60) for number in range(1, 61)]
MOVIE_WEIGHTS = [1 / rank ** 0.8 for rank in range(1, len(MOVIES) + 1)]
DEVICES = ['MOBILE', 'DESKTOP', 'TV', 'TABLET']
DEVICE_WEIGHTS = [45, 25, 20, 10]


def return_probability(days_since_first: int) -> float:
    return max(0.08, 0.45 * 0.85 ** (days_since_first - 1))


class SessionFactory:
    def __init__(self, rng: random.Random, namespace: str):
        self.rng = rng
        self.namespace = namespace
        self.counter = 0

    def next_id(self) -> uuid.UUID:
        self.counter += 1
        return uuid.uuid5(uuid.NAMESPACE_URL, f'{self.namespace}/{self.counter}')

    def session(self, user_id: str, started_at: datetime) -> list[dict]:
        movie_id, duration = self.rng.choices(MOVIES, weights=MOVIE_WEIGHTS)[0]
        device = self.rng.choices(DEVICES, weights=DEVICE_WEIGHTS)[0]
        session_id = str(self.next_id())
        moment = started_at
        events = []

        def emit(event_type: str, progress: int | None) -> None:
            events.append({
                'event_id': str(self.next_id()),
                'user_id': user_id,
                'movie_id': movie_id,
                'event_type': event_type,
                'timestamp': moment,
                'device_type': device,
                'session_id': session_id,
                'progress_seconds': progress,
            })

        if self.rng.random() < 0.5:
            emit('SEARCHED', None)
            moment += timedelta(seconds=self.rng.randint(5, 60))
        emit('VIEW_STARTED', 0)
        progress = 0
        finishes = self.rng.random() < 0.65
        target = duration if finishes else self.rng.randint(60, duration - 60)
        for _ in range(self.rng.choice([0, 0, 1, 2])):
            step = self.rng.randint(60, max(61, (target - progress) // 2))
            if progress + step >= target:
                break
            progress += step
            moment += timedelta(seconds=step)
            emit('VIEW_PAUSED', progress)
            moment += timedelta(seconds=self.rng.randint(30, 900))
            emit('VIEW_RESUMED', progress)
        if finishes:
            moment += timedelta(seconds=target - progress)
            emit('VIEW_FINISHED', target)
            if self.rng.random() < 0.3:
                moment += timedelta(seconds=self.rng.randint(5, 120))
                emit('LIKED', None)
        else:
            moment += timedelta(seconds=target - progress)
            emit('VIEW_PAUSED', target)
        return events


def history(days: int, users_per_day: int, today: date) -> list[dict]:
    rng = random.Random(f'{today.isoformat()}/{days}/{users_per_day}')
    sessions = SessionFactory(rng, f'backfill/{today.isoformat()}')
    first_seen: dict[str, date] = {}
    events = []
    for offset in range(days, 0, -1):
        day = today - timedelta(days=offset)
        for number in range(users_per_day):
            first_seen[f'user-{day.isoformat()}-{number:03d}'] = day
        for user_id, first_day in first_seen.items():
            age = (day - first_day).days
            if age > 0 and rng.random() >= return_probability(age):
                continue
            for _ in range(rng.choice([1, 1, 2, 3])):
                started_at = datetime.combine(day, time(), tzinfo=timezone.utc) + timedelta(seconds=rng.randint(0, 20 * 3600))
                events.extend(sessions.session(user_id, started_at))
    events.sort(key=lambda event: event['timestamp'])
    return events


class LiveUsers:
    def __init__(self, rng: random.Random, first_seen: dict[str, date]):
        self.rng = rng
        self.first_seen = first_seen
        self.day: date | None = None
        self.active: list[str] = []

    def pick(self) -> str:
        today = datetime.now(timezone.utc).date()
        if today != self.day:
            self.day = today
            self.active = [
                user_id for user_id, first_day in self.first_seen.items()
                if first_day < today and self.rng.random() < return_probability((today - first_day).days)
            ]
        if not self.active or self.rng.random() < 0.3:
            user_id = f'user-live-{uuid.uuid4().hex[:8]}'
            self.first_seen[user_id] = today
            self.active.append(user_id)
        return self.rng.choice(self.active)


def live_session(rng: random.Random, sessions: SessionFactory, users: LiveUsers) -> list[dict]:
    user_id = users.pick()
    started_at = datetime.now(timezone.utc) - timedelta(minutes=1)
    events = sessions.session(user_id, started_at)
    span = events[-1]['timestamp'] - started_at
    scale = timedelta(minutes=1) / span if span else 0
    for event in events:
        event['timestamp'] = started_at + (event['timestamp'] - started_at) * scale
    return events
