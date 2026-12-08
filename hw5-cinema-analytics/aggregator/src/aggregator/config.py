import os
from dataclasses import dataclass


@dataclass(frozen=True)
class Settings:
    clickhouse_host: str
    clickhouse_user: str
    clickhouse_password: str
    clickhouse_database: str
    database_url: str
    s3_endpoint: str
    s3_access_key: str
    s3_secret_key: str
    s3_bucket: str
    interval_seconds: int
    window_days: int
    top_movies: int
    write_attempts: int


settings = Settings(
    clickhouse_host=os.environ['CLICKHOUSE_HOST'],
    clickhouse_user=os.environ['CLICKHOUSE_USER'],
    clickhouse_password=os.environ['CLICKHOUSE_PASSWORD'],
    clickhouse_database=os.environ.get('CLICKHOUSE_DATABASE', 'cinema'),
    database_url=os.environ['DATABASE_URL'],
    s3_endpoint=os.environ['S3_ENDPOINT'],
    s3_access_key=os.environ['S3_ACCESS_KEY'],
    s3_secret_key=os.environ['S3_SECRET_KEY'],
    s3_bucket=os.environ.get('S3_BUCKET', 'movie-analytics'),
    interval_seconds=int(os.environ.get('AGGREGATION_INTERVAL_SECONDS', '60')),
    window_days=int(os.environ.get('AGGREGATION_WINDOW_DAYS', '14')),
    top_movies=int(os.environ.get('TOP_MOVIES', '10')),
    write_attempts=int(os.environ.get('WRITE_ATTEMPTS', '3')),
)
