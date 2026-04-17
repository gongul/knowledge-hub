# ingestion/tests/unit/test_github_fetcher.py
import httpx
import pytest

from fetchers.github import GitHubFetcher
from schemas import NormalizedDocument


def _github_handler(request: httpx.Request) -> httpx.Response:
    if "/comments" in request.url.path:
        return httpx.Response(200, json=[
            {"body": "First comment", "user": {"login": "commenter1"}},
        ])
    return httpx.Response(404)


def _paginated_github_handler(request: httpx.Request) -> httpx.Response:
    """Handler that returns 2 pages of comments via Link header."""
    if "/comments" in request.url.path:
        page = request.url.params.get("page", "1")
        if page == "2":
            return httpx.Response(200, json=[
                {"body": "Comment page 2", "user": {"login": "user2"}}
            ])
        else:
            base_url = str(request.url).split("?")[0]
            link_header = f'<{base_url}?page=2&per_page=100>; rel="next"'
            return httpx.Response(200, json=[
                {"body": "Comment page 1", "user": {"login": "user1"}}
            ], headers={"Link": link_header})
    return httpx.Response(404)


@pytest.mark.unit
async def test_github_fetch_combines_body_and_comments():
    transport = httpx.MockTransport(_github_handler)
    async with httpx.AsyncClient(
        transport=transport, base_url="https://api.github.com"
    ) as client:
        fetcher = GitHubFetcher(client)
        event = {
            "source": "github",
            "event_type": "issues.opened",
            "payload": {
                "issue": {
                    "id": 456,
                    "number": 42,
                    "title": "Bug report",
                    "body": "This is a bug",
                    "html_url": "https://github.com/org/repo/issues/42",
                    "user": {"login": "reporter"},
                    "created_at": "2024-01-01T00:00:00Z",
                    "updated_at": "2024-01-02T00:00:00Z",
                },
                "repository": {"full_name": "org/repo"},
            },
        }
        doc = await fetcher.fetch(event)

    assert doc.doc_id == "github_issue_456"
    assert doc.source == "github"
    assert doc.title == "Bug report"
    assert "This is a bug" in doc.content_markdown
    assert "First comment" in doc.content_markdown


@pytest.mark.unit
async def test_github_fetch_no_comments():
    def no_comments_handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(200, json=[])

    transport = httpx.MockTransport(no_comments_handler)
    async with httpx.AsyncClient(
        transport=transport, base_url="https://api.github.com"
    ) as client:
        fetcher = GitHubFetcher(client)
        event = {
            "source": "github",
            "event_type": "issues.opened",
            "payload": {
                "issue": {
                    "id": 789,
                    "number": 10,
                    "title": "Feature request",
                    "body": "Please add X",
                    "html_url": "https://github.com/org/repo/issues/10",
                    "user": {"login": "user1"},
                    "created_at": "2024-01-01T00:00:00Z",
                    "updated_at": "2024-01-01T00:00:00Z",
                },
                "repository": {"full_name": "org/repo"},
            },
        }
        doc = await fetcher.fetch(event)

    assert "Please add X" in doc.content_markdown


@pytest.mark.unit
async def test_github_pagination_fetches_all_comments():
    """DE-05: GitHub comment fetch must follow Link rel=next pagination."""
    transport = httpx.MockTransport(_paginated_github_handler)
    async with httpx.AsyncClient(
        transport=transport, base_url="https://api.github.com"
    ) as client:
        fetcher = GitHubFetcher(client)
        event = {
            "source": "github",
            "event_type": "issues.opened",
            "payload": {
                "issue": {
                    "id": 100,
                    "number": 5,
                    "title": "Test",
                    "body": "body",
                    "html_url": "https://github.com/org/repo/issues/5",
                    "user": {"login": "tester"},
                    "created_at": "2024-01-01T00:00:00Z",
                    "updated_at": "2024-01-01T00:00:00Z",
                },
                "repository": {"full_name": "org/repo"},
            },
        }
        doc = await fetcher.fetch(event)

    assert "Comment page 1" in doc.content_markdown
    assert "Comment page 2" in doc.content_markdown
