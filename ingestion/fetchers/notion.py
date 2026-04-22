# ingestion/fetchers/notion.py
from __future__ import annotations

import asyncio

from tenacity import retry, stop_after_attempt, wait_exponential

from constants import NOTION_MAX_CONCURRENT
from fetchers._utils import parse_iso_dt
from fetchers.base import BaseFetcher
from schemas import NormalizedDocument

# OPT-01: Notion rate limit is 3 req/s — cap parallel requests
_NOTION_SEMAPHORE = asyncio.Semaphore(NOTION_MAX_CONCURRENT)


class NotionFetcher(BaseFetcher):
    def get_doc_id(self, event_payload: dict) -> str:
        """Extract doc_id from Notion event payload.

        Args:
            event_payload: Notion webhook event payload

        Returns:
            Document ID in format "notion_{page_id}"

        Raises:
            ValueError: If payload.data.id is missing
        """
        payload = event_payload.get("payload", {})
        data = payload.get("data", {})
        page_id = data.get("id")
        if not page_id:
            raise ValueError("Notion payload missing 'data.id'")
        return f"notion_{page_id}"

    def validate_event(self, event_payload: dict) -> bool:
        """Validate Notion event payload structure.

        Args:
            event_payload: Notion webhook event payload

        Returns:
            True if event is valid, False otherwise

        Notes:
            Rejects events with missing payload or data.id fields.
        """
        payload = event_payload.get("payload")
        if not isinstance(payload, dict):
            return False
        data = payload.get("data")
        if not isinstance(data, dict):
            return False
        page_id = data.get("id")
        return bool(page_id)

    async def fetch(self, event_payload: dict) -> NormalizedDocument:
        payload = event_payload["payload"]
        page_id: str = payload["data"]["id"]

        page = await self._fetch_page(page_id)
        content_md = await self._fetch_recursive(page_id)

        title = _extract_title(page)
        author = page.get("created_by", {}).get("id")
        source_url = page.get("url", payload["data"].get("url", ""))
        created_at = parse_iso_dt(page.get("created_time", ""))
        updated_at = parse_iso_dt(page.get("last_edited_time", ""))

        return NormalizedDocument(
            doc_id=f"notion_{page_id}",
            source="notion",
            source_url=source_url,
            title=title,
            content_markdown=content_md,
            author=author,
            created_at=created_at,
            updated_at=updated_at,
        )

    @retry(stop=stop_after_attempt(3), wait=wait_exponential(multiplier=1, min=2, max=30))
    async def _fetch_page(self, page_id: str) -> dict:
        async with _NOTION_SEMAPHORE:
            resp = await self._client.get(f"/pages/{page_id}")
            resp.raise_for_status()
            return resp.json()

    async def _fetch_block_children(self, block_id: str) -> list[dict]:
        """DE-04: Loop through has_more pagination to fetch all block children."""
        all_results: list[dict] = []
        params: dict = {"page_size": 100}

        while True:
            async with _NOTION_SEMAPHORE:
                resp = await self._client.get(
                    f"/blocks/{block_id}/children", params=params
                )
                resp.raise_for_status()
            data = resp.json()
            all_results.extend(data.get("results", []))
            if data.get("has_more") and data.get("next_cursor"):
                params = {"page_size": 100, "start_cursor": data["next_cursor"]}
            else:
                break

        return all_results

    async def _fetch_recursive(self, block_id: str) -> str:
        children = await self._fetch_block_children(block_id)
        # OPT-01: gather is already rate-limited by _NOTION_SEMAPHORE inside each call
        markdowns = await asyncio.gather(*[self._block_to_markdown(c) for c in children])
        return "\n".join(m for m in markdowns if m)

    async def _block_to_markdown(self, block: dict) -> str:
        md = _block_to_text(block)
        if block.get("has_children"):
            children_md = await self._fetch_recursive(block["id"])
            if children_md:
                md = md + "\n" + children_md
        return md


def _rich_text_to_str(rich_texts: list[dict]) -> str:
    return "".join(rt["plain_text"] for rt in rich_texts)


def _block_to_text(block: dict) -> str:
    t = block["type"]
    if t == "paragraph":
        return _rich_text_to_str(block["paragraph"]["rich_text"])
    if t == "heading_1":
        return "# " + _rich_text_to_str(block["heading_1"]["rich_text"])
    if t == "heading_2":
        return "## " + _rich_text_to_str(block["heading_2"]["rich_text"])
    if t == "heading_3":
        return "### " + _rich_text_to_str(block["heading_3"]["rich_text"])
    if t == "bulleted_list_item":
        return "- " + _rich_text_to_str(block["bulleted_list_item"]["rich_text"])
    if t == "numbered_list_item":
        return "1. " + _rich_text_to_str(block["numbered_list_item"]["rich_text"])
    if t == "code":
        lang = block["code"].get("language", "")
        text = _rich_text_to_str(block["code"]["rich_text"])
        return f"```{lang}\n{text}\n```"
    if t == "quote":
        return "> " + _rich_text_to_str(block["quote"]["rich_text"])
    return ""


def _extract_title(page: dict) -> str:
    props = page.get("properties", {})
    title_prop = props.get("title") or props.get("Name") or props.get("Title")
    if title_prop and title_prop.get("title"):
        return _rich_text_to_str(title_prop["title"])
    return "(Untitled)"
