# ingestion/tagger.py
from __future__ import annotations

import json
import logging

import tiktoken
from anthropic import AsyncAnthropic
from tenacity import retry, stop_after_attempt, wait_exponential

from config import settings
from exceptions import TaggingError
from schemas import NormalizedDocument, TagResult

logger = logging.getLogger(__name__)

# CQ-03: Lazy initialization — no module-level AsyncAnthropic() call
_client: AsyncAnthropic | None = None

# NOTE (OPT-05): cl100k_base approximates Claude tokens (±20% error acceptable for truncation)
_enc = tiktoken.get_encoding("cl100k_base")

_SYSTEM_PROMPT = (
    "You are a technical content tagger. "
    "Given a document title and content, extract up to 5 keywords and one category. "
    'Respond ONLY with valid JSON: {"tags": ["kw1", ...], "category": "cat_or_null"}'
)


def _get_client() -> AsyncAnthropic:
    global _client
    if _client is None:
        _client = AsyncAnthropic(api_key=settings.anthropic_api_key)
    return _client


async def tag(doc: NormalizedDocument) -> TagResult:
    tokens = _enc.encode(doc.content_markdown)
    truncated = _enc.decode(tokens[: settings.tagger_max_tokens])
    prompt = f"Title: {doc.title}\n\n{truncated}"
    return await _call_claude(prompt)


@retry(
    stop=stop_after_attempt(3),
    wait=wait_exponential(multiplier=1, min=1, max=10),
    reraise=True,
)
async def _call_claude(prompt: str) -> TagResult:
    response = await _get_client().messages.create(
        model=settings.anthropic_model,
        max_tokens=256,
        system=_SYSTEM_PROMPT,
        messages=[{"role": "user", "content": prompt}],
    )
    raw = response.content[0].text
    try:
        data = json.loads(raw)
        return TagResult(
            tags=data.get("tags", [])[:5],
            category=data.get("category") or None,
        )
    except (json.JSONDecodeError, KeyError) as exc:
        logger.warning("Tagger JSON parse failed, raising TaggingError. raw=%r", raw)
        raise TaggingError(f"Failed to parse tagging response: {raw[:100]}") from exc
