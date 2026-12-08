import uuid
from datetime import date, datetime, time, timezone

import grpc

from flight.v1 import flight_service_pb2 as pb
from flight.v1 import flight_service_pb2_grpc as pb_grpc

from .config import Settings
from .interceptors import ApiKeyInterceptor, CircuitBreakerInterceptor, RetryInterceptor


class FlightClient:
    def __init__(self, settings: Settings):
        self.timeout = settings.grpc_timeout_seconds
        self.channel = grpc.aio.insecure_channel(
            settings.flight_service_address,
            options=[
                ('grpc.initial_reconnect_backoff_ms', 500),
                ('grpc.min_reconnect_backoff_ms', 500),
                ('grpc.max_reconnect_backoff_ms', 2000),
                ('grpc.dns_min_time_between_resolutions_ms', 1000),
            ],
            interceptors=[
                CircuitBreakerInterceptor(
                    settings.breaker_failure_threshold,
                    settings.breaker_window_seconds,
                    settings.breaker_open_timeout_seconds,
                ),
                RetryInterceptor(settings.retry_attempts, settings.retry_base_delay_ms, settings.grpc_deadline_seconds),
                ApiKeyInterceptor(settings.flight_service_api_key),
            ],
        )
        self.stub = pb_grpc.FlightServiceStub(self.channel)

    async def search_flights(self, origin: str, destination: str, day: date | None) -> list[pb.Flight]:
        request = pb.SearchFlightsRequest(origin=origin, destination=destination)
        if day is not None:
            request.departure_date.FromDatetime(datetime.combine(day, time(), tzinfo=timezone.utc))
        response = await self.stub.SearchFlights(request, timeout=self.timeout)
        return list(response.flights)

    async def get_flight(self, flight_id: uuid.UUID) -> pb.Flight:
        return await self.stub.GetFlight(pb.GetFlightRequest(id=str(flight_id)), timeout=self.timeout)

    async def reserve_seats(self, flight_id: uuid.UUID, seat_count: int, booking_id: uuid.UUID) -> pb.SeatReservation:
        request = pb.ReserveSeatsRequest(flight_id=str(flight_id), seat_count=seat_count, booking_id=str(booking_id))
        return await self.stub.ReserveSeats(request, timeout=self.timeout)

    async def release_reservation(self, booking_id: uuid.UUID) -> pb.SeatReservation:
        return await self.stub.ReleaseReservation(pb.ReleaseReservationRequest(booking_id=str(booking_id)), timeout=self.timeout)

    async def close(self) -> None:
        await self.channel.close()
