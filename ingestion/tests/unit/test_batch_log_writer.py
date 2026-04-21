# ingestion/tests/unit/test_batch_log_writer.py
import pytest
from unittest.mock import AsyncMock, MagicMock


@pytest.mark.asyncio
async def test_batch_log_writer_flushes_on_size():
    """배치 크기 도달 시 자동 flush."""
    from utils.batch_log_writer import BatchLogWriter

    mock_session = MagicMock()
    mock_session.begin = MagicMock()
    mock_session.begin.return_value.__aenter__.return_value = None
    mock_session.begin.return_value.__aexit__.return_value = None
    mock_session.execute = AsyncMock()
    mock_session.__aenter__ = AsyncMock(return_value=mock_session)
    mock_session.__aexit__ = AsyncMock(return_value=None)

    mock_session_factory = MagicMock()
    mock_session_factory.return_value = mock_session

    writer = BatchLogWriter(
        session_factory=mock_session_factory,
        batch_size=3,
        flush_interval=999.0,
    )

    for i in range(3):
        await writer.add_log(
            doc_id=f"doc-{i}",
            event_type="update",
            source_event={},
            processing_ms=100,
            status="processed",
        )

    mock_session.execute.assert_called_once()


@pytest.mark.asyncio
async def test_batch_log_writer_does_not_flush_below_threshold():
    """배치 크기 미달 시 flush 없음."""
    from utils.batch_log_writer import BatchLogWriter

    mock_session = MagicMock()
    mock_session.begin = MagicMock()
    mock_session.begin.return_value.__aenter__.return_value = None
    mock_session.begin.return_value.__aexit__.return_value = None
    mock_session.execute = AsyncMock()
    mock_session.__aenter__ = AsyncMock(return_value=mock_session)
    mock_session.__aexit__ = AsyncMock(return_value=None)

    mock_session_factory = MagicMock()
    mock_session_factory.return_value = mock_session

    writer = BatchLogWriter(
        session_factory=mock_session_factory,
        batch_size=10,
        flush_interval=999.0,
    )

    await writer.add_log(
        doc_id="doc-1",
        event_type="update",
        source_event={},
        processing_ms=100,
        status="processed",
    )

    mock_session.execute.assert_not_called()


@pytest.mark.asyncio
async def test_batch_log_writer_force_flush():
    """force_flush() 호출 시 즉시 flush."""
    from utils.batch_log_writer import BatchLogWriter

    mock_session = MagicMock()
    mock_session.begin = MagicMock()
    mock_session.begin.return_value.__aenter__.return_value = None
    mock_session.begin.return_value.__aexit__.return_value = None
    mock_session.execute = AsyncMock()
    mock_session.__aenter__ = AsyncMock(return_value=mock_session)
    mock_session.__aexit__ = AsyncMock(return_value=None)

    mock_session_factory = MagicMock()
    mock_session_factory.return_value = mock_session

    writer = BatchLogWriter(
        session_factory=mock_session_factory,
        batch_size=100,
        flush_interval=999.0,
    )

    await writer.add_log(
        doc_id="doc-1",
        event_type="update",
        source_event={},
        processing_ms=50,
        status="skipped",
    )

    await writer.force_flush()

    mock_session.execute.assert_called_once()
