import os
from dataclasses import dataclass


@dataclass(frozen=True)
class Settings:
    database_url: str
    flight_service_address: str
    flight_service_api_key: str
    grpc_timeout_seconds: float
    grpc_deadline_seconds: float
    retry_attempts: int
    retry_base_delay_ms: int
    breaker_failure_threshold: int
    breaker_window_seconds: float
    breaker_open_timeout_seconds: float


settings = Settings(
    database_url=os.environ['DATABASE_URL'],
    flight_service_address=os.environ['FLIGHT_SERVICE_ADDRESS'],
    flight_service_api_key=os.environ['FLIGHT_SERVICE_API_KEY'],
    grpc_timeout_seconds=float(os.environ.get('GRPC_TIMEOUT_SECONDS', '2')),
    grpc_deadline_seconds=float(os.environ.get('GRPC_DEADLINE_SECONDS', '5')),
    retry_attempts=int(os.environ.get('GRPC_RETRY_ATTEMPTS', '3')),
    retry_base_delay_ms=int(os.environ.get('GRPC_RETRY_BASE_DELAY_MS', '100')),
    breaker_failure_threshold=int(os.environ.get('CIRCUIT_BREAKER_FAILURE_THRESHOLD', '5')),
    breaker_window_seconds=float(os.environ.get('CIRCUIT_BREAKER_WINDOW_SECONDS', '30')),
    breaker_open_timeout_seconds=float(os.environ.get('CIRCUIT_BREAKER_OPEN_TIMEOUT_SECONDS', '15')),
)
