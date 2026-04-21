def test_chunk_has_content_hash_column():
    """Chunk 모델에 content_hash 컬럼이 존재한다."""
    from models import Chunk

    assert hasattr(Chunk, "content_hash")
    col = Chunk.__table__.c.get("content_hash")
    assert col is not None
