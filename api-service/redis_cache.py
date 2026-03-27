import redis.asyncio as redis
import json

redis_client = redis.Redis(
    host="redis",
    port=6379,
    decode_responses=True
)

async def get_cache(key: str):
    data = await redis_client.get(key)
    if data:
        return json.loads(data)
    return None

async def set_cache(key: str, value: dict, ttl: int = 60):
    await redis_client.set(
        key,
        json.dumps(value),
        ex=ttl
    )