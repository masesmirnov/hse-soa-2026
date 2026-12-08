import logging
import time
import uuid
from contextlib import asynccontextmanager
from datetime import date, datetime, timezone
from decimal import Decimal
from typing import Annotated, Literal

import asyncpg
import grpc
from fastapi import FastAPI, Query, Request
from fastapi.exceptions import RequestValidationError
from starlette.exceptions import HTTPException
from pydantic import BaseModel, Field

from flight.v1 import flight_service_pb2 as pb

from .bookings import Bookings
from .config import settings
from .errors import (
    ApiError,
    handle_api_error,
    handle_circuit_open,
    handle_grpc_error,
    handle_http_error,
    handle_unexpected_error,
    handle_validation_error,
)
from .flight_client import FlightClient
from .interceptors import CircuitOpenError, request_deadline

logging.basicConfig(level=logging.INFO, format='%(asctime)s %(levelname)s %(name)s %(message)s')

IataCode = Annotated[str, Field(pattern=r'^[A-Z]{3}$', examples=['SVO'])]


class FlightOut(BaseModel):
    id: uuid.UUID
    flight_number: str
    airline_code: str
    airline_name: str
    origin: str
    destination: str
    departure_time: datetime
    arrival_time: datetime
    total_seats: int
    available_seats: int
    price: Decimal
    status: Literal['SCHEDULED', 'DEPARTED', 'CANCELLED', 'COMPLETED']


class BookingCreate(BaseModel):
    user_id: str = Field(min_length=1, max_length=64)
    flight_id: uuid.UUID
    passenger_name: str = Field(min_length=1, max_length=200)
    passenger_email: str = Field(max_length=255, pattern=r'^[^@\s]+@[^@\s]+\.[^@\s]+$')
    seat_count: int = Field(ge=1, le=9)


class BookingOut(BaseModel):
    id: uuid.UUID
    user_id: str
    flight_id: uuid.UUID
    passenger_name: str
    passenger_email: str
    seat_count: int
    total_price: Decimal
    status: Literal['CONFIRMED', 'CANCELLED']
    created_at: datetime
    updated_at: datetime


def to_flight(flight: pb.Flight) -> FlightOut:
    return FlightOut(
        id=flight.id,
        flight_number=flight.flight_number,
        airline_code=flight.airline_code,
        airline_name=flight.airline_name,
        origin=flight.origin,
        destination=flight.destination,
        departure_time=flight.departure_time.ToDatetime(tzinfo=timezone.utc),
        arrival_time=flight.arrival_time.ToDatetime(tzinfo=timezone.utc),
        total_seats=flight.total_seats,
        available_seats=flight.available_seats,
        price=Decimal(flight.price_kopecks).scaleb(-2),
        status=pb.FlightStatus.Name(flight.status).removeprefix('FLIGHT_STATUS_'),
    )


@asynccontextmanager
async def lifespan(app: FastAPI):
    pool = await asyncpg.create_pool(settings.database_url)
    flights = FlightClient(settings)
    app.state.flights = flights
    app.state.bookings = Bookings(pool, flights)
    yield
    await flights.close()
    await pool.close()


app = FastAPI(title='Booking Service', lifespan=lifespan)
app.add_exception_handler(ApiError, handle_api_error)
app.add_exception_handler(grpc.aio.AioRpcError, handle_grpc_error)
app.add_exception_handler(CircuitOpenError, handle_circuit_open)
app.add_exception_handler(RequestValidationError, handle_validation_error)
app.add_exception_handler(HTTPException, handle_http_error)
app.add_exception_handler(Exception, handle_unexpected_error)


@app.middleware('http')
async def set_request_deadline(request: Request, call_next):
    request_deadline.set(time.monotonic() + settings.grpc_deadline_seconds)
    return await call_next(request)


@app.get('/flights')
async def search_flights(request: Request, origin: IataCode, destination: IataCode, date: date | None = None) -> list[FlightOut]:
    return [to_flight(flight) for flight in await request.app.state.flights.search_flights(origin, destination, date)]


@app.get('/flights/{flight_id}')
async def get_flight(request: Request, flight_id: uuid.UUID) -> FlightOut:
    return to_flight(await request.app.state.flights.get_flight(flight_id))


@app.post('/bookings', status_code=201)
async def create_booking(request: Request, body: BookingCreate) -> BookingOut:
    booking = await request.app.state.bookings.create(
        body.user_id, body.flight_id, body.passenger_name, body.passenger_email, body.seat_count
    )
    return BookingOut(**booking)


@app.get('/bookings/{booking_id}')
async def get_booking(request: Request, booking_id: uuid.UUID) -> BookingOut:
    return BookingOut(**await request.app.state.bookings.get(booking_id))


@app.post('/bookings/{booking_id}/cancel')
async def cancel_booking(request: Request, booking_id: uuid.UUID) -> BookingOut:
    return BookingOut(**await request.app.state.bookings.cancel(booking_id))


@app.get('/bookings')
async def list_bookings(request: Request, user_id: Annotated[str, Query(min_length=1, max_length=64)]) -> list[BookingOut]:
    return [BookingOut(**booking) for booking in await request.app.state.bookings.list_for_user(user_id)]
