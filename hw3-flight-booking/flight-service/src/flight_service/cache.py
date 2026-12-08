import asyncio
import logging

from redis.asyncio import Redis
from redis.exceptions import RedisError

logger = logging.getLogger('flight_service.cache')

REPEAT_INVALIDATION_SECONDS = 1.0


def flight_key(flight_id) -> str:
    return f'flight:{flight_id}'


def search_key(origin: str, destination: str, day) -> str:
    return f'search:{origin}:{destination}:{day.isoformat() if day else "any"}'


class Cache:
    def __init__(self, redis: Redis, ttl_seconds: int):
        self.redis = redis
        self.ttl_seconds = ttl_seconds
        self.pending = set()

    async def get(self, key: str) -> bytes | None:
        try:
            value = await self.redis.get(key)
        except RedisError as error:
            logger.warning('cache unavailable, reading from database: %s', error)
            return None
        logger.info('cache %s %s', 'hit' if value is not None else 'miss', key)
        return value

    async def set(self, key: str, value: bytes) -> None:
        try:
            await self.redis.set(key, value, ex=self.ttl_seconds)
        except RedisError as error:
            logger.warning('cache unavailable, %s not stored: %s', key, error)

    async def invalidate(self, *keys: str) -> None:
        await self._delete(keys)
        task = asyncio.create_task(self._delete_later(keys))
        self.pending.add(task)
        task.add_done_callback(self.pending.discard)

    async def _delete_later(self, keys) -> None:
        delay, waited = REPEAT_INVALIDATION_SECONDS, 0.0
        while waited + delay <= self.ttl_seconds:
            await asyncio.sleep(delay)
            waited += delay
            if await self._delete(keys):
                return
            delay *= 2

    async def _delete(self, keys) -> bool:
        try:
            await self.redis.delete(*keys)
        except RedisError as error:
            logger.error('cache unavailable, %s not invalidated: %s', ', '.join(keys), error)
            return False
        logger.info('cache invalidated %s', ', '.join(keys))
        return True
