"""Unit tests for SQLAlchemy models."""
import sys
import pytest
from unittest.mock import Mock


@pytest.fixture(autouse=True)
def mock_config():
    """모델 로드를 위한 config 모킹"""
    mock_settings = Mock()
    mock_settings.embedding_dimension = 1536

    # 모듈 임포트 전에 모킹 적용
    sys.modules['config'] = Mock()
    sys.modules['config'].settings = mock_settings

    yield

    # cleanup
    if 'config' in sys.modules:
        del sys.modules['config']
    if 'models' in sys.modules:
        del sys.modules['models']


@pytest.mark.unit
def test_document_metadata_default_is_mutable(mock_config):
    """Document.metadata_의 default가 callable이 아니면 mutable default 취약점이 있다."""
    from models import Document

    metadata_column = Document.__table__.columns['metadata']
    metadata_default = metadata_column.default.arg

    # default가 callable이어야 한다 (lambda: {})
    # callable이 아니면 모든 인스턴스가 같은 dict 객체를 공유한다
    assert callable(metadata_default), (
        f"Document.metadata_ default는 callable이어야 합니다. "
        f"현재 값: {metadata_default} (type: {type(metadata_default).__name__}). "
        f"mutable default dict를 사용하면 모든 Document 인스턴스가 동일한 dict를 공유하여 "
        f"데이터 오염이 발생할 수 있는 CRITICAL 보안 취약점입니다. "
        f"수정: default={{}} 를 default=lambda: {{}} 으로 변경하세요."
    )


@pytest.mark.unit
def test_document_tags_default_is_mutable(mock_config):
    """Document.tags의 default가 callable이 아니면 mutable default 취약점이 있다."""
    from models import Document

    tags_column = Document.__table__.columns['tags']
    tags_default = tags_column.default.arg

    # default가 callable이어야 한다 (lambda: [])
    # callable이 아니면 모든 인스턴스가 같은 list 객체를 공유한다
    assert callable(tags_default), (
        f"Document.tags default는 callable이어야 합니다. "
        f"현재 값: {tags_default} (type: {type(tags_default).__name__}). "
        f"mutable default list를 사용하면 모든 Document 인스턴스가 동일한 list를 공유하여 "
        f"데이터 오염이 발생할 수 있는 CRITICAL 보안 취약점입니다. "
        f"수정: default=[] 를 default=lambda: [] 으로 변경하세요."
    )


@pytest.mark.unit
def test_document_tags_not_shared(mock_config):
    """두 Document 인스턴스가 tags list를 공유하지 않는다."""
    from models import Document

    doc1 = Document()
    doc2 = Document()

    # tags가 None이 아닌 경우에만 검사
    if doc1.tags is not None:
        assert doc1.tags is not doc2.tags, (
            "두 Document 인스턴스가 동일한 tags list를 공유하고 있습니다. "
            "이는 데이터 오염을 일으킬 수 있는 보안 취약점입니다."
        )
