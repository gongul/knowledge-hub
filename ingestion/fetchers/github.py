# ingestion/fetchers/github.py
from __future__ import annotations

import re
from urllib.parse import parse_qsl, urlparse

from tenacity import retry, stop_after_attempt, wait_exponential

from fetchers._utils import parse_iso_dt
from fetchers.base import BaseFetcher
from schemas import NormalizedDocument

_LINK_NEXT_RE = re.compile(r'<([^>]+)>;\s*rel="next"')


class GitHubFetcher(BaseFetcher):
    def get_doc_id(self, event_payload: dict) -> str:
        """Extract doc_id from GitHub event payload.

        Args:
            event_payload: GitHub webhook event payload

        Returns:
            Document ID in format "github_issue_{issue_id}"

        Raises:
            ValueError: If payload.issue.id is missing
        """
        payload = event_payload.get("payload", {})
        issue = payload.get("issue", {})
        issue_id = issue.get("id")
        if not issue_id:
            raise ValueError("GitHub payload missing 'issue.id'")
        return f"github_issue_{issue_id}"

    def validate_event(self, event_payload: dict) -> bool:
        """Validate GitHub event payload structure.

        Args:
            event_payload: GitHub webhook event payload

        Returns:
            True if event is valid, False otherwise

        Notes:
            Rejects events with missing payload or issue.id fields.
        """
        payload = event_payload.get("payload")
        if not isinstance(payload, dict):
            return False
        issue = payload.get("issue")
        if not isinstance(issue, dict):
            return False
        issue_id = issue.get("id")
        return bool(issue_id)

    async def fetch(self, event_payload: dict) -> NormalizedDocument:
        payload = event_payload["payload"]
        issue = payload["issue"]
        repo_name: str = payload["repository"]["full_name"]

        issue_id = issue["id"]
        issue_number = issue["number"]
        title = issue["title"]
        body = issue.get("body") or ""
        html_url = issue["html_url"]
        author = issue.get("user", {}).get("login")
        created_at = parse_iso_dt(issue.get("created_at", ""))
        updated_at = parse_iso_dt(issue.get("updated_at", ""))

        comments = await self._fetch_comments(repo_name, issue_number)
        content_md = _build_markdown(title, body, comments)

        return NormalizedDocument(
            doc_id=f"github_issue_{issue_id}",
            source="github",
            source_url=html_url,
            title=title,
            content_markdown=content_md,
            author=author,
            created_at=created_at,
            updated_at=updated_at,
        )

    async def _fetch_comments(self, repo_name: str, issue_number: int) -> list[dict]:
        """DE-05: Follow Link rel=next pagination to fetch all comments."""
        all_comments: list[dict] = []
        url = f"/repos/{repo_name}/issues/{issue_number}/comments"
        params: dict = {"per_page": 100}

        while url:
            resp = await self._client.get(url, params=params)
            resp.raise_for_status()
            all_comments.extend(resp.json())

            link_header = resp.headers.get("Link", "")
            match = _LINK_NEXT_RE.search(link_header)
            if match:
                parsed = urlparse(match.group(1))
                url = parsed.path
                params = dict(parse_qsl(parsed.query))
            else:
                url = ""

        return all_comments


def _build_markdown(title: str, body: str, comments: list[dict]) -> str:
    parts = [f"# {title}", "", body]
    for comment in comments:
        author = comment.get("user", {}).get("login", "unknown")
        parts.append(f"\n---\n**{author}:**\n{comment['body']}")
    return "\n".join(parts)
