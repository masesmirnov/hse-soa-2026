import asyncio
import logging
import random
import uuid
from contextvars import Context
from decimal import Decimal

import asyncpg
import grpc

from .errors import ApiError
from .flight_client import FlightClient
from .interceptors import TRANSIENT_CODES

logger = logging.getLogger('booking_service')

RELEASE_BASE_DELAY_SECONDS = 1
RELEASE_MAX_DELAY_SECONDS = 30
RELEASE_ATTEMPTS = 12


class Bookings:
    def __init__(self, pool: asyncpg.Pool, flights: FlightClient):
        self.pool = pool
        self.flights = flights
        self.pending = set()

    async def create(self, user_id: str, flight_id: uuid.UUID, passenger_name: str, passenger_email: str, seat_count: int):
        booking_id = uuid.uuid4()
        flight = await self.flights.get_flight(flight_id)
        try:
            await self.flights.reserve_seats(flight_id, seat_count, booking_id)
        except grpc.aio.AioRpcError as error:
            if error.code() in TRANSIENT_CODES:
                self._release_later(booking_id)
            raise
        total_price = Decimal(flight.price_kopecks).scaleb(-2) * seat_count
        try:
            booking = await self.pool.fetchrow(
                '''INSERT INTO bookings (id, user_id, flight_id, passenger_name, passenger_email, seat_count, total_price, status)
                   VALUES ($1, $2, $3, $4, $5, $6, $7, 'CONFIRMED') RETURNING *''',
                booking_id, user_id, flight_id, passenger_name, passenger_email, seat_count, total_price,
            )
        except Exception:
            logger.exception('booking %s was not saved, releasing its seats', booking_id)
            self._release_later(booking_id)
            raise
        logger.info('booking %s confirmed: %d seats on flight %s', booking_id, seat_count, flight_id)
        return booking

    def _release_later(self, booking_id: uuid.UUID, attempt: int = 1, delay: float = 0) -> None:
        task = asyncio.create_task(self._release_quietly(booking_id, attempt, delay), context=Context())
        self.pending.add(task)
        task.add_done_callback(self.pending.discard)

    async def _release_quietly(self, booking_id: uuid.UUID, attempt: int, delay: float) -> None:
        await asyncio.sleep(delay)
        try:
            await self.flights.release_reservation(booking_id)
        except Exception as error:
            if isinstance(error, grpc.aio.AioRpcError) and error.code() == grpc.StatusCode.NOT_FOUND:
                return
            if attempt == RELEASE_ATTEMPTS:
                logger.error('gave up releasing seats of booking %s after %d attempts: %s', booking_id, attempt, error)
                return
            delay = random.uniform(0, min(RELEASE_MAX_DELAY_SECONDS, RELEASE_BASE_DELAY_SECONDS * 2 ** (attempt - 1)))
            logger.error('could not release seats of booking %s, attempt %d of %d, retrying in %.1f s: %s',
                         booking_id, attempt, RELEASE_ATTEMPTS, delay, error)
            self._release_later(booking_id, attempt + 1, delay)

    async def get(self, booking_id: uuid.UUID):
        booking = await self.pool.fetchrow('SELECT * FROM bookings WHERE id = $1', booking_id)
        if booking is None:
            raise ApiError(404, 'BOOKING_NOT_FOUND', f'Booking {booking_id} not found')
        return booking

    async def list_for_user(self, user_id: str):
        return await self.pool.fetch('SELECT * FROM bookings WHERE user_id = $1 ORDER BY created_at DESC', user_id)

    async def cancel(self, booking_id: uuid.UUID):
        booking = await self.get(booking_id)
        if booking['status'] != 'CONFIRMED':
            raise ApiError(409, 'BOOKING_NOT_CONFIRMED', f'Booking {booking_id} is {booking["status"]}')
        await self.flights.release_reservation(booking_id)
        booking = await self.pool.fetchrow(
            "UPDATE bookings SET status = 'CANCELLED' WHERE id = $1 RETURNING *", booking_id
        )
        logger.info('booking %s cancelled', booking_id)
        return booking
