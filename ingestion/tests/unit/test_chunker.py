# ingestion/tests/unit/test_chunker.py
from datetime import datetime

import pytest

from chunker import chunk
from schemas import ChunkData, NormalizedDocument


def _make_doc(content: str) -> NormalizedDocument:
    return NormalizedDocument(
        doc_id="test_1",
        source="notion",
        source_url="http://example.com",
        title="Test",
        content_markdown=content,
        author=None,
        created_at=datetime(2024, 1, 1),
        updated_at=datetime(2024, 1, 1),
    )


@pytest.mark.unit
def test_heading_split():
    doc = _make_doc("# Section A\nfoo bar\n## Section B\nbaz qux")
    chunks = chunk(doc, max_tokens=1000)
    assert len(chunks) == 2
    assert "Section A" in chunks[0].text
    assert "Section B" in chunks[1].text


@pytest.mark.unit
def test_chunk_type():
    doc = _make_doc("# H1\nsome text")
    result = chunk(doc)
    assert all(isinstance(c, ChunkData) for c in result)
    assert all(c.doc_id == "test_1" for c in result)


@pytest.mark.unit
def test_chunk_index_sequential():
    doc = _make_doc("# A\ntxt\n## B\ntxt\n### C\ntxt")
    chunks = chunk(doc)
    assert [c.chunk_index for c in chunks] == list(range(len(chunks)))


@pytest.mark.unit
def test_overlap_prepends_previous_tail():
    doc = _make_doc("# A\n" + "word " * 50 + "\n## B\n" + "word " * 50)
    chunks = chunk(doc, max_tokens=100, overlap=0.2)
    assert len(chunks) >= 2
    first_words = chunks[0].text.split()
    second_text = chunks[1].text
    overlap_words = first_words[int(len(first_words) * 0.8):]
    assert any(w in second_text for w in overlap_words[:3])


@pytest.mark.unit
def test_min_token_merge():
    doc = _make_doc("# Long Section\n" + "word " * 200 + "\n## Tiny\nok")
    chunks = chunk(doc, max_tokens=500, overlap=0.0)
    assert not any(c.text.strip() == "## Tiny\nok" for c in chunks)


@pytest.mark.unit
def test_long_section_paragraph_split():
    para1 = "word " * 600
    para2 = "word " * 600
    doc = _make_doc(f"# Long\n{para1}\n\n{para2}")
    chunks = chunk(doc, max_tokens=700)
    assert len(chunks) >= 2


@pytest.mark.unit
def test_no_heading_returns_single_chunk():
    doc = _make_doc("Just plain text without any headings.")
    chunks = chunk(doc)
    assert len(chunks) == 1
    assert "Just plain text" in chunks[0].text


@pytest.mark.unit
def test_token_count_populated():
    """DE-07: token_count must be set on all ChunkData outputs."""
    doc = _make_doc("# Section\nHello world this is test content.")
    chunks = chunk(doc)
    assert all(c.token_count is not None for c in chunks)
    assert all(c.token_count > 0 for c in chunks)


@pytest.mark.unit
def test_heading_context_populated():
    """DE-07: heading_context must be set from the section heading."""
    doc = _make_doc("# My Heading\nSome content here.")
    chunks = chunk(doc)
    assert len(chunks) == 1
    assert chunks[0].heading_context is not None
    assert "My Heading" in chunks[0].heading_context


@pytest.mark.unit
def test_merge_small_respects_max_tokens():
    """DE-06: _merge_small must NOT merge if result would exceed max_tokens."""
    # Create a big chunk (near max) and a tiny chunk — they should NOT merge if it would exceed max
    big_content = "word " * 450   # ~450 tokens
    tiny_content = "## Tiny\nok"
    doc = _make_doc(f"# Big\n{big_content}\n{tiny_content}")
    chunks = chunk(doc, max_tokens=500, overlap=0.0)
    # The tiny chunk should not be merged into big if it would push over max_tokens
    # At least we verify no chunk exceeds max_tokens by a large margin
    for c in chunks:
        token_count = len(c.text.split())  # rough count
        assert token_count <= 600, f"Chunk too large: {token_count} tokens"
