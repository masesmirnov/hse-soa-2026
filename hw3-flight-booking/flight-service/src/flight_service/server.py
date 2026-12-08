import asyncio
import logging

import asyncpg
import grpc
from redis.asyncio.sentinel import Sentinel

from flight.v1 import flight_service_pb2_grpc as pb_grpc

from .auth import ApiKeyInterceptor
from .cache import Cache
from .config import settings
from .service import FlightService


async def main() -> None:
    logging.basicConfig(level=logging.INFO, format='%(asctime)s %(levelname)s %(name)s %(message)s')
    pool = await asyncpg.create_pool(settings.database_url)
    sentinel = Sentinel(settings.redis_sentinels, socket_timeout=0.5, socket_connect_timeout=0.5)
    redis = sentinel.master_for(settings.redis_master_name, socket_timeout=0.5, socket_connect_timeout=0.5)

    server = grpc.aio.server(interceptors=[ApiKeyInterceptor(settings.api_key)])
    pb_grpc.add_FlightServiceServicer_to_server(FlightService(pool, Cache(redis, settings.cache_ttl_seconds)), server)
    server.add_insecure_port(f'[::]:{settings.port}')
    await server.start()
    logging.getLogger('flight_service').info('gRPC server listening on %d', settings.port)
    await server.wait_for_termination()


if __name__ == '__main__':
    asyncio.run(main())
