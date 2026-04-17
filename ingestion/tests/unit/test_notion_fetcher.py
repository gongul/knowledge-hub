# ingestion/tests/unit/test_notion_fetcher.py
import httpx
import pytest

from fetchers.notion import NotionFetcher
from schemas import NormalizedDocument


def _make_page_response(page_id: str) -> dict:
    return {
        "object": "page",
        "id": page_id,
        "url": f"https://www.notion.so/{page_id}",
        "properties": {
            "title": {"title": [{"plain_text": "My Notion Page"}]}
        },
        "created_time": "2024-01-01T00:00:00.000Z",
        "last_edited_time": "2024-01-02T00:00:00.000Z",
        "created_by": {"object": "user", "id": "user1"},
    }


def _make_blocks_response(blocks: list[dict], has_more: bool = False, next_cursor: str | None = None) -> dict:
    resp = {"results": blocks, "has_more": has_more}
    if next_cursor:
        resp["next_cursor"] = next_cursor
    return resp


def _notion_handler(request: httpx.Request) -> httpx.Response:
    path = request.url.path
    if "/pages/" in path:
        page_id = path.split("/pages/")[1].strip("/")
        return httpx.Response(200, json=_make_page_response(page_id))
    if "/blocks/" in path and "/children" in path:
        return httpx.Response(
            200,
            json=_make_blocks_response([
                {
                    "object": "block",
                    "type": "paragraph",
                    "paragraph": {"rich_text": [{"plain_text": "Hello Notion"}]},
                    "has_children": False,
                }
            ]),
        )
    return httpx.Response(404)


def _paginated_notion_handler(request: httpx.Request) -> httpx.Response:
    """Handler that returns 2 pages of blocks."""
    path = request.url.path
    if "/pages/" in path:
        page_id = path.split("/pages/")[1].strip("/")
        return httpx.Response(200, json=_make_page_response(page_id))
    if "/blocks/" in path and "/children" in path:
        cursor = request.url.params.get("start_cursor")
        if cursor == "page2":
            return httpx.Response(200, json=_make_blocks_response([
                {"object": "block", "type": "paragraph",
                 "paragraph": {"rich_text": [{"plain_text": "Page 2 content"}]},
                 "has_children": False}
            ], has_more=False))
        else:
            return httpx.Response(200, json=_make_blocks_response([
                {"object": "block", "type": "paragraph",
                 "paragraph": {"rich_text": [{"plain_text": "Page 1 content"}]},
                 "has_children": False}
            ], has_more=True, next_cursor="page2"))
    return httpx.Response(404)


@pytest.mark.unit
async def test_notion_fetch_returns_normalized_doc():
    transport = httpx.MockTransport(_notion_handler)
    async with httpx.AsyncClient(
        transport=transport, base_url="https://api.notion.com/v1"
    ) as client:
        fetcher = NotionFetcher(client)
        event = {
            "source": "notion",
            "event_type": "page.updated",
            "payload": {"data": {"id": "abc123", "url": "https://notion.so/abc123"}},
        }
        doc = await fetcher.fetch(event)

    assert isinstance(doc, NormalizedDocument)
    assert doc.doc_id == "notion_abc123"
    assert doc.source == "notion"
    assert doc.title == "My Notion Page"
    assert "Hello Notion" in doc.content_markdown


@pytest.mark.unit
async def test_notion_fetch_doc_id_format():
    transport = httpx.MockTransport(_notion_handler)
    async with httpx.AsyncClient(
        transport=transport, base_url="https://api.notion.com/v1"
    ) as client:
        fetcher = NotionFetcher(client)
        event = {
            "source": "notion",
            "event_type": "page.updated",
            "payload": {"data": {"id": "xyz999"}},
        }
        doc = await fetcher.fetch(event)

    assert doc.doc_id == "notion_xyz999"


@pytest.mark.unit
async def test_notion_pagination_fetches_all_blocks():
    """DE-04: Notion block fetch must loop through has_more pagination."""
    transport = httpx.MockTransport(_paginated_notion_handler)
    async with httpx.AsyncClient(
        transport=transport, base_url="https://api.notion.com/v1"
    ) as client:
        fetcher = NotionFetcher(client)
        event = {
            "source": "notion",
            "event_type": "page.updated",
            "payload": {"data": {"id": "pageX"}},
        }
        doc = await fetcher.fetch(event)

    assert "Page 1 content" in doc.content_markdown
    assert "Page 2 content" in doc.content_markdown
