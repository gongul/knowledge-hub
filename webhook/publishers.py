import json

from redis.asyncio import Redis

STREAM_NAME = "knowledge_hub_events"


async def publish_event(redis: Redis, event: dict) -> None:
    """이벤트를 Redis Streams에 발행한다."""
    await redis.xadd(
        STREAM_NAME,
        {"data": json.dumps(event, ensure_ascii=False)},
    )
