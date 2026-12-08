import os
from dataclasses import dataclass


@dataclass(frozen=True)
class Settings:
    kafka_bootstrap_servers: str
    schema_registry_url: str
    topic: str
    publish_attempts: int
    publish_base_delay_ms: int
    generator_enabled: bool
    generator_backfill_days: int
    generator_users_per_day: int
    generator_live_sessions_per_minute: int


settings = Settings(
    kafka_bootstrap_servers=os.environ['KAFKA_BOOTSTRAP_SERVERS'],
    schema_registry_url=os.environ['SCHEMA_REGISTRY_URL'],
    topic=os.environ.get('KAFKA_TOPIC', 'movie-events'),
    publish_attempts=int(os.environ.get('PUBLISH_ATTEMPTS', '5')),
    publish_base_delay_ms=int(os.environ.get('PUBLISH_BASE_DELAY_MS', '100')),
    generator_enabled=os.environ.get('GENERATOR_ENABLED', 'true') == 'true',
    generator_backfill_days=int(os.environ.get('GENERATOR_BACKFILL_DAYS', '10')),
    generator_users_per_day=int(os.environ.get('GENERATOR_USERS_PER_DAY', '40')),
    generator_live_sessions_per_minute=int(os.environ.get('GENERATOR_LIVE_SESSIONS_PER_MINUTE', '20')),
)
