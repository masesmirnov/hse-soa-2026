import os
from dataclasses import dataclass


@dataclass(frozen=True)
class Settings:
    database_url: str
    jwt_secret: str
    access_token_ttl_minutes: int
    refresh_token_ttl_days: int
    order_rate_limit_minutes: int
    admin_email: str | None
    admin_password: str | None


settings = Settings(
    database_url=os.environ['DATABASE_URL'],
    jwt_secret=os.environ['JWT_SECRET'],
    access_token_ttl_minutes=int(os.environ.get('ACCESS_TOKEN_TTL_MINUTES', '15')),
    refresh_token_ttl_days=int(os.environ.get('REFRESH_TOKEN_TTL_DAYS', '7')),
    order_rate_limit_minutes=int(os.environ.get('ORDER_RATE_LIMIT_MINUTES', '1')),
    admin_email=os.environ.get('ADMIN_EMAIL'),
    admin_password=os.environ.get('ADMIN_PASSWORD'),
)
