import logging
import re
import uuid
from datetime import timezone
from decimal import Decimal

import asyncpg
import grpc
from google.protobuf.timestamp_pb2 import Timestamp

from flight.v1 import flight_service_pb2 as pb
from flight.v1 import flight_service_pb2_grpc as pb_grpc

from .cache import Cache, flight_key, search_key

logger = logging.getLogger('flight_service')

FLIGHT_STATUSES = {
    'SCHEDULED': pb.FLIGHT_STATUS_SCHEDULED,
    'DEPARTED': pb.FLIGHT_STATUS_DEPARTED,
    'CANCELLED': pb.FLIGHT_STATUS_CANCELLED,
    'COMPLETED': pb.FLIGHT_STATUS_COMPLETED,
}
FLIGHT_STATUS_NAMES = {value: name for name, value in FLIGHT_STATUSES.items()}
RESERVATION_STATUSES = {
    'ACTIVE': pb.RESERVATION_STATUS_ACTIVE,
    'RELEASED': pb.RESERVATION_STATUS_RELEASED,
    'EXPIRED': pb.RESERVATION_STATUS_EXPIRED,
}
IATA_CODE = re.compile(r'^[A-Z]{3}$')
MAX_PRICE_KOPECKS = 999_999_999_999

SELECT_FLIGHT = '''
    SELECT f.id, f.airline_code || f.flight_number AS flight_number, f.airline_code, a.name AS airline_name, f.origin, f.destination,
           f.departure_time, f.arrival_time, f.total_seats, f.available_seats, f.price, f.status
    FROM flights f JOIN airlines a ON a.code = f.airline_code
'''


def timestamp(value) -> Timestamp:
    result = Timestamp()
    result.FromDatetime(value)
    return result


def to_flight(row) -> pb.Flight:
    return pb.Flight(
        id=str(row['id']),
        flight_number=row['flight_number'],
        airline_code=row['airline_code'],
        airline_name=row['airline_name'],
        origin=row['origin'],
        destination=row['destination'],
        departure_time=timestamp(row['departure_time']),
        arrival_time=timestamp(row['arrival_time']),
        total_seats=row['total_seats'],
        available_seats=row['available_seats'],
        price_kopecks=int(row['price'] * 100),
        status=FLIGHT_STATUSES[row['status']],
    )


def to_reservation(row) -> pb.SeatReservation:
    return pb.SeatReservation(
        id=str(row['id']),
        flight_id=str(row['flight_id']),
        booking_id=str(row['booking_id']),
        seat_count=row['seat_count'],
        status=RESERVATION_STATUSES[row['status']],
        created_at=timestamp(row['created_at']),
    )


def cache_keys(flight) -> list[str]:
    day = flight['departure_time'].astimezone(timezone.utc).date()
    return [
        flight_key(flight['id']),
        search_key(flight['origin'], flight['destination'], day),
        search_key(flight['origin'], flight['destination'], None),
    ]


async def parse_uuid(value: str, field: str, context) -> uuid.UUID:
    try:
        return uuid.UUID(value)
    except ValueError:
        await context.abort(grpc.StatusCode.INVALID_ARGUMENT, f'{field} must be a UUID')


class FlightService(pb_grpc.FlightServiceServicer):
    def __init__(self, pool: asyncpg.Pool, cache: Cache):
        self.pool = pool
        self.cache = cache

    async def SearchFlights(self, request, context):
        if not IATA_CODE.match(request.origin) or not IATA_CODE.match(request.destination):
            await context.abort(grpc.StatusCode.INVALID_ARGUMENT, 'origin and destination must be IATA codes like SVO')
        day = request.departure_date.ToDatetime(tzinfo=timezone.utc).date() if request.HasField('departure_date') else None

        key = search_key(request.origin, request.destination, day)
        cached = await self.cache.get(key)
        if cached is not None:
            return pb.SearchFlightsResponse.FromString(cached)

        query = SELECT_FLIGHT + " WHERE f.origin = $1 AND f.destination = $2 AND f.status = 'SCHEDULED'"
        arguments = [request.origin, request.destination]
        if day is not None:
            query += " AND (f.departure_time AT TIME ZONE 'UTC')::date = $3"
            arguments.append(day)
        rows = await self.pool.fetch(query + ' ORDER BY f.departure_time', *arguments)
        response = pb.SearchFlightsResponse(flights=[to_flight(row) for row in rows])
        await self.cache.set(key, response.SerializeToString())
        return response

    async def GetFlight(self, request, context):
        flight_id = await parse_uuid(request.id, 'id', context)
        key = flight_key(flight_id)
        cached = await self.cache.get(key)
        if cached is not None:
            return pb.Flight.FromString(cached)

        row = await self.pool.fetchrow(SELECT_FLIGHT + ' WHERE f.id = $1', flight_id)
        if row is None:
            await context.abort(grpc.StatusCode.NOT_FOUND, f'flight {flight_id} not found')
        flight = to_flight(row)
        await self.cache.set(key, flight.SerializeToString())
        return flight

    async def ReserveSeats(self, request, context):
        if request.seat_count <= 0:
            await context.abort(grpc.StatusCode.INVALID_ARGUMENT, 'seat_count must be positive')
        flight_id = await parse_uuid(request.flight_id, 'flight_id', context)
        booking_id = await parse_uuid(request.booking_id, 'booking_id', context)

        async with self.pool.acquire() as connection, connection.transaction():
            flight = await connection.fetchrow(
                'SELECT id, origin, destination, departure_time, available_seats, status FROM flights WHERE id = $1 FOR UPDATE',
                flight_id,
            )
            if flight is None:
                await context.abort(grpc.StatusCode.NOT_FOUND, f'flight {flight_id} not found')

            existing = await connection.fetchrow('SELECT * FROM seat_reservations WHERE booking_id = $1', booking_id)
            if existing is not None:
                if existing['flight_id'] != flight_id or existing['seat_count'] != request.seat_count:
                    await context.abort(grpc.StatusCode.ALREADY_EXISTS, f'booking {booking_id} is reserved with another flight or seat count')
                logger.info('reservation for booking %s already exists, returning it', booking_id)
                return to_reservation(existing)

            if flight['status'] != 'SCHEDULED':
                await context.abort(grpc.StatusCode.FAILED_PRECONDITION, f'flight {flight_id} is {flight["status"]}')
            if flight['available_seats'] < request.seat_count:
                await context.abort(
                    grpc.StatusCode.RESOURCE_EXHAUSTED,
                    f'only {flight["available_seats"]} seats left, requested {request.seat_count}',
                )

            await connection.execute(
                'UPDATE flights SET available_seats = available_seats - $2 WHERE id = $1', flight_id, request.seat_count
            )
            reservation = await connection.fetchrow(
                'INSERT INTO seat_reservations (flight_id, booking_id, seat_count) VALUES ($1, $2, $3) RETURNING *',
                flight_id, booking_id, request.seat_count,
            )

        logger.info('reserved %d seats on flight %s for booking %s', request.seat_count, flight_id, booking_id)
        await self.cache.invalidate(*cache_keys(flight))
        return to_reservation(reservation)

    async def ReleaseReservation(self, request, context):
        booking_id = await parse_uuid(request.booking_id, 'booking_id', context)

        async with self.pool.acquire() as connection, connection.transaction():
            reservation = await connection.fetchrow('SELECT flight_id FROM seat_reservations WHERE booking_id = $1', booking_id)
            if reservation is None:
                await context.abort(grpc.StatusCode.NOT_FOUND, f'reservation for booking {booking_id} not found')
            flight = await connection.fetchrow(
                'SELECT id, origin, destination, departure_time FROM flights WHERE id = $1 FOR UPDATE', reservation['flight_id']
            )
            reservation = await connection.fetchrow('SELECT * FROM seat_reservations WHERE booking_id = $1 FOR UPDATE', booking_id)
            if reservation['status'] != 'ACTIVE':
                return to_reservation(reservation)

            await connection.execute(
                'UPDATE flights SET available_seats = available_seats + $2 WHERE id = $1', flight['id'], reservation['seat_count']
            )
            reservation = await connection.fetchrow(
                "UPDATE seat_reservations SET status = 'RELEASED' WHERE id = $1 RETURNING *", reservation['id']
            )

        logger.info('released %d seats on flight %s for booking %s', reservation['seat_count'], flight['id'], booking_id)
        await self.cache.invalidate(*cache_keys(flight))
        return to_reservation(reservation)

    async def UpdateFlight(self, request, context):
        flight_id = await parse_uuid(request.id, 'id', context)
        changes = {}
        if request.HasField('price_kopecks'):
            if not 0 < request.price_kopecks <= MAX_PRICE_KOPECKS:
                await context.abort(grpc.StatusCode.INVALID_ARGUMENT, f'price_kopecks must be in 1..{MAX_PRICE_KOPECKS}')
            changes['price'] = Decimal(request.price_kopecks) / 100
        if request.HasField('status'):
            if request.status not in FLIGHT_STATUS_NAMES:
                await context.abort(grpc.StatusCode.INVALID_ARGUMENT, 'status must be set')
            changes['status'] = FLIGHT_STATUS_NAMES[request.status]

        async with self.pool.acquire() as connection, connection.transaction():
            if await connection.fetchval('SELECT id FROM flights WHERE id = $1 FOR UPDATE', flight_id) is None:
                await context.abort(grpc.StatusCode.NOT_FOUND, f'flight {flight_id} not found')
            if changes:
                assignments = ', '.join(f'{column} = ${index}' for index, column in enumerate(changes, start=2))
                await connection.execute(f'UPDATE flights SET {assignments} WHERE id = $1', flight_id, *changes.values())
            flight = await connection.fetchrow(SELECT_FLIGHT + ' WHERE f.id = $1', flight_id)

        logger.info('updated flight %s: %s', flight_id, ', '.join(changes) or 'nothing')
        await self.cache.invalidate(*cache_keys(flight))
        return to_flight(flight)
