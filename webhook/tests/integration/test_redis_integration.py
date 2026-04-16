import pytest

@pytest.mark.asyncio
async def test_redis_connection(redis_client):
    """실제 Redis에 연결 및 기본 동작 확인"""
    await redis_client.set("test_key", "test_value")
    result = await redis_client.get("test_key")
    assert result == "test_value"
    await redis_client.delete("test_key")

@pytest.mark.asyncio
async def test_redis_stream_publish(redis_client):
    """Redis Streams xadd 동작 확인"""
    stream_name = "knowledge_hub_events_test"
    data = {"source": "test", "event_type": "test"}

    # xadd로 데이터 발행
    result_id = await redis_client.xadd(
        stream_name,
        {"data": '{"test": "data"}'}
    )
    assert result_id is not None

    # 데이터 정리
    await redis_client.delete(stream_name)
