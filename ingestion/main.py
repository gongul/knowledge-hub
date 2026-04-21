# ingestion/main.py
from __future__ import annotations

import asyncio
import logging
import signal
import time

import httpx
from redis.asyncio import Redis
from redis.exceptions import ResponseError

import chunker
import embedder
import store
import tagger
from config import settings
from constants import CONSUMER_GROUP, DEFAULT_HTTP_TIMEOUT, DLQ_STREAM
from database import async_session_factory
from pipeline import Pipeline
from utils.batch_log_writer import BatchLogWriter
from worker import STREAM_NAME, Worker

logger = logging.getLogger(__name__)
logging.basicConfig(level=logging.INFO)

MAX_RETRIES = 3
DLQ_CHECK_INTERVAL = 60  # OPT-03: check DLQ every 60s, not every poll


async def _ensure_consumer_group(redis: Redis) -> None:
    try:
        await redis.xgroup_create(STREAM_NAME, CONSUMER_GROUP, "$", mkstream=True)
        logger.info("Consumer group created: %s", CONSUMER_GROUP)
    except ResponseError as e:
        if "BUSYGROUP" not in str(e):
            raise


async def _reclaim_stuck(redis: Redis) -> None:
    """DE-08: XAUTOCLAIM to reclaim messages idle > 5 minutes."""
    min_idle_ms = 5 * 60 * 1000  # 5 minutes
    try:
        result = await redis.xautoclaim(
            STREAM_NAME,
            CONSUMER_GROUP,
            settings.consumer_name,
            min_idle_time=min_idle_ms,
            start_id="0-0",
            count=10,
        )
        # result is (next_start_id, [(msg_id, fields), ...], [deleted_ids])
        claimed = result[1] if isinstance(result, (list, tuple)) and len(result) > 1 else []
        if claimed:
            logger.info("XAUTOCLAIM: reclaimed %d stuck messages", len(claimed))
    except ResponseError as e:
        logger.warning("XAUTOCLAIM failed (Redis < 6.2?): %s", e)


async def _move_dlq(redis: Redis) -> None:
    """Move messages that exceeded MAX_RETRIES to the DLQ."""
    pending = await redis.xpending_range(
        STREAM_NAME, CONSUMER_GROUP, min="-", max="+", count=100
    )
    for entry in pending:
        if entry["times_delivered"] >= MAX_RETRIES:
            msgs = await redis.xrange(
                STREAM_NAME,
                min=entry["message_id"],
                max=entry["message_id"],
            )
            if msgs:
                _, fields = msgs[0]
                await redis.xadd(DLQ_STREAM, {**fields, b"failed_at": str(time.time()).encode()})
                await redis.xack(STREAM_NAME, CONSUMER_GROUP, entry["message_id"])
                logger.warning("Moved to DLQ: msg_id=%s", entry["message_id"])


async def polling_loop(redis: Redis, worker: Worker, stop_event: asyncio.Event) -> None:
    sem = asyncio.Semaphore(settings.process_concurrency)
    last_dlq_check = 0.0

    async def process_with_sem(msg_id: bytes, fields: dict) -> None:
        async with sem:
            try:
                await worker.process(msg_id, fields, CONSUMER_GROUP)
                # DE-01: xack here after worker returns (not inside worker for normal processing)
                await redis.xack(STREAM_NAME, CONSUMER_GROUP, msg_id)
            except Exception:
                logger.exception("Worker error for msg_id=%s", msg_id)

    while not stop_event.is_set():
        now = time.monotonic()
        # OPT-03: DLQ check every 60s only
        if now - last_dlq_check >= DLQ_CHECK_INTERVAL:
            await _move_dlq(redis)
            await _reclaim_stuck(redis)
            last_dlq_check = now

        messages = await redis.xreadgroup(
            CONSUMER_GROUP,
            settings.consumer_name,
            {STREAM_NAME: ">"},
            count=10,
            block=5000,
        )
        if not messages:
            continue

        _, batch = messages[0]
        await asyncio.gather(*[process_with_sem(msg_id, fields) for msg_id, fields in batch])


async def main() -> None:
    stop_event = asyncio.Event()

    def _handle_signal(*_: object) -> None:
        logger.info("Shutdown signal received")
        stop_event.set()

    loop = asyncio.get_running_loop()
    for sig in (signal.SIGTERM, signal.SIGINT):
        loop.add_signal_handler(sig, _handle_signal)

    redis = Redis.from_url(settings.redis_url, decode_responses=False)
    await _ensure_consumer_group(redis)

    log_writer = BatchLogWriter(
        session_factory=async_session_factory,
        batch_size=100,
        flush_interval=5.0,
    )

    async with httpx.AsyncClient(timeout=DEFAULT_HTTP_TIMEOUT) as http_client:
        pipeline = Pipeline(
            chunk_fn=chunker.chunk,
            embed_fn=embedder.embed,
            tag_fn=tagger.tag,
            store_fn=store.upsert,
            session_factory=async_session_factory,
            log_writer=log_writer,
        )
        worker = Worker(redis=redis, pipeline=pipeline, http_client=http_client)
        logger.info("Ingestion worker started: consumer=%s", settings.consumer_name)
        await polling_loop(redis, worker, stop_event)

    await redis.aclose()
    logger.info("Ingestion worker stopped")


if __name__ == "__main__":
    asyncio.run(main())
