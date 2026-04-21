# ingestion/chunker.py
from __future__ import annotations

import re
import uuid

from constants import DEFAULT_MAX_TOKENS, DEFAULT_OVERLAP_RATIO, MIN_CHUNK_TOKENS
from schemas import ChunkData, NormalizedDocument

try:
    import tiktoken
    # NOTE (OPT-05): cl100k_base is used for OpenAI-compatible token counting.
    # Claude uses its own tokenizer, so token counts may differ by ±20%.
    # This is acceptable for chunking heuristics.
    _enc = tiktoken.get_encoding("cl100k_base")

    def _count_tokens(text: str) -> int:
        return len(_enc.encode(text))

except ImportError:
    def _count_tokens(text: str) -> int:
        return len(text.split())


_HEADING_RE = re.compile(r"^(#{1,3} .+)", re.MULTILINE)


def chunk(
    doc: NormalizedDocument,
    max_tokens: int = DEFAULT_MAX_TOKENS,
    overlap: float = DEFAULT_OVERLAP_RATIO,
) -> list[ChunkData]:
    sections = _split_by_heading(doc.content_markdown)
    raw_chunks: list[tuple[str, str | None]] = []  # (text, heading_context)

    for text, heading in sections:
        if _count_tokens(text) > max_tokens:
            for sub in _split_by_paragraph(text, max_tokens):
                raw_chunks.append((sub, heading))
        else:
            raw_chunks.append((text, heading))

    raw_chunks = _merge_small(raw_chunks, max_tokens)
    return _apply_overlap_and_build(raw_chunks, doc.doc_id, overlap)


def _split_by_heading(text: str) -> list[tuple[str, str | None]]:
    """Split markdown by headings. Returns list of (section_text, heading_line)."""
    positions = [(m.start(), m.group(1)) for m in _HEADING_RE.finditer(text)]
    if not positions:
        stripped = text.strip()
        return [(stripped, None)] if stripped else []

    sections: list[tuple[str, str | None]] = []

    # Text before first heading
    if positions[0][0] > 0:
        prefix = text[: positions[0][0]].strip()
        if prefix:
            sections.append((prefix, None))

    for i, (pos, heading) in enumerate(positions):
        end = positions[i + 1][0] if i + 1 < len(positions) else len(text)
        section = text[pos:end].strip()
        if section:
            sections.append((section, heading))

    return sections


def _split_by_paragraph(text: str, max_tokens: int) -> list[str]:
    paragraphs = [p.strip() for p in text.split("\n\n") if p.strip()]
    chunks: list[str] = []
    current = ""

    for para in paragraphs:
        candidate = (current + "\n\n" + para).strip() if current else para
        if _count_tokens(candidate) <= max_tokens:
            current = candidate
        else:
            if current:
                chunks.append(current)
            current = para

    if current:
        chunks.append(current)

    return chunks if chunks else [text]


def _merge_small(
    chunks: list[tuple[str, str | None]],
    max_tokens: int,
) -> list[tuple[str, str | None]]:
    """Merge chunks under MIN_CHUNK_TOKENS into the previous chunk when appropriate.

    Rules:
    - A headingless chunk (paragraph sub-split) is always a merge candidate.
    - A headed section is only merged when the previous chunk is "substantial"
      (>= MIN_CHUNK_TOKENS tokens), indicating it is a genuine continuation rather
      than two equally small peer sections.
    - DE-06 fix: Only merge if the combined result does NOT exceed max_tokens.
    """
    if not chunks:
        return []

    result = [chunks[0]]
    for text, heading in chunks[1:]:
        current_tokens = _count_tokens(text)
        if current_tokens >= MIN_CHUNK_TOKENS:
            result.append((text, heading))
            continue

        prev_text, prev_heading = result[-1]
        prev_tokens = _count_tokens(prev_text)

        # Headingless sub-chunks (from paragraph splitting) always merge up.
        # Headed tiny sections only merge when prev is substantial (>= MIN_CHUNK_TOKENS),
        # so that two small peer sections are kept separate (e.g. test_heading_split).
        is_own_section = heading is not None
        prev_is_substantial = prev_tokens >= MIN_CHUNK_TOKENS

        should_merge = (not is_own_section) or prev_is_substantial

        if should_merge:
            merged = prev_text + "\n\n" + text
            # DE-06: only merge if it stays within max_tokens
            if _count_tokens(merged) <= max_tokens:
                result[-1] = (merged, prev_heading)
            else:
                result.append((text, heading))
        else:
            result.append((text, heading))

    return result


def _apply_overlap_and_build(
    raw: list[tuple[str, str | None]],
    doc_id: str,
    overlap: float,
) -> list[ChunkData]:
    result: list[ChunkData] = []

    for i, (text, heading) in enumerate(raw):
        if i > 0 and overlap > 0:
            prev_words = raw[i - 1][0].split()
            tail_count = max(1, int(len(prev_words) * overlap))
            tail = " ".join(prev_words[-tail_count:])
            text = tail + "\n" + text

        result.append(
            ChunkData(
                id=str(uuid.uuid4()),
                doc_id=doc_id,
                chunk_index=i,
                text=text,
                token_count=_count_tokens(text),  # DE-07
                heading_context=heading,           # DE-07
            )
        )

    return result
