import os
from dataclasses import dataclass


@dataclass(frozen=True)
class Settings:
    database_url: str
    api_key: str
    redis_sentinels: list[tuple[str, int]]
    redis_master_name: str
    cache_ttl_seconds: int
    port: int


def parse_sentinels(value: str) -> list[tuple[str, int]]:
    hosts = []
    for item in value.split(','):
        host, port = item.strip().rsplit(':', 1)
        hosts.append((host, int(port)))
    return hosts


def required(name: str) -> str:
    value = os.environ.get(name, '')
    if not value:
        raise RuntimeError(f'{name} must be set')
    return value


settings = Settings(
    database_url=os.environ['DATABASE_URL'],
    api_key=required('FLIGHT_SERVICE_API_KEY'),
    redis_sentinels=parse_sentinels(os.environ['REDIS_SENTINELS']),
    redis_master_name=os.environ.get('REDIS_MASTER_NAME', 'flights-cache'),
    cache_ttl_seconds=int(os.environ.get('CACHE_TTL_SECONDS', '300')),
    port=int(os.environ.get('GRPC_PORT', '50051')),
)
