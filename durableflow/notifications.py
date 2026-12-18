import asyncio
import os

from redis.asyncio import Redis
from redis.exceptions import RedisError

QUEUE = "durableflow:wake"


async def notify():
    url = os.getenv("REDIS_URL")
    if not url:
        return
    try:
        async with asyncio.timeout(0.3), Redis.from_url(url) as client:
            async with client.pipeline() as pipe:
                pipe.lpush(QUEUE, "ready")
                pipe.ltrim(QUEUE, 0, 99)
                await pipe.execute()
    except (RedisError, OSError):
        # The transaction is committed. Workers also poll PostgreSQL.
        return


async def wait_for_work():
    url = os.getenv("REDIS_URL")
    if url:
        try:
            async with asyncio.timeout(1.5), Redis.from_url(url) as client:
                await client.blpop(QUEUE, timeout=1)
                return
        except (RedisError, OSError):
            pass
    await asyncio.sleep(1)
