import hashlib
import hmac
import json
from unittest.mock import AsyncMock

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient


GITHUB_SECRET = "test-github-secret"
NOTION_SECRET = "test-notion-secret"


def _github_sig(body: bytes) -> str:
    digest = hmac.new(GITHUB_SECRET.encode(), body, hashlib.sha256).hexdigest()
    return f"sha256={digest}"


def _notion_sig(body: bytes) -> str:
    return hmac.new(NOTION_SECRET.encode(), body, hashlib.sha256).hexdigest()


@pytest.fixture
def client(mock_redis):
    from router import router as webhook_router

    app = FastAPI()
    app.state.redis = mock_redis
    app.include_router(webhook_router)
    return TestClient(app)


class TestNotionWebhook:
    def test_valid_webhook_returns_queued(self, client, mock_redis):
        body = json.dumps({"type": "page.updated", "data": {}}).encode()
        resp = client.post(
            "/webhooks/notion",
            content=body,
            headers={"X-Notion-Signature": _notion_sig(body), "Content-Type": "application/json"},
        )
        assert resp.status_code == 200
        assert resp.json() == {"status": "queued"}
        mock_redis.xadd.assert_called_once()

    def test_invalid_signature_returns_401(self, client):
        body = json.dumps({"type": "page.updated", "data": {}}).encode()
        resp = client.post(
            "/webhooks/notion",
            content=body,
            headers={"X-Notion-Signature": "bad-sig", "Content-Type": "application/json"},
        )
        assert resp.status_code == 401

    def test_url_verification_returns_challenge(self, client):
        body = json.dumps({"type": "url_verification", "challenge": "abc123"}).encode()
        resp = client.post(
            "/webhooks/notion",
            content=body,
            headers={"X-Notion-Signature": _notion_sig(body), "Content-Type": "application/json"},
        )
        assert resp.status_code == 200
        assert resp.json() == {"challenge": "abc123"}

    def test_property_only_update_returns_ignored(self, client, mock_redis):
        body = json.dumps({"type": "page.updated", "data": {"updated_properties": ["status"]}}).encode()
        resp = client.post(
            "/webhooks/notion",
            content=body,
            headers={"X-Notion-Signature": _notion_sig(body), "Content-Type": "application/json"},
        )
        assert resp.status_code == 200
        assert resp.json() == {"status": "ignored"}
        mock_redis.xadd.assert_not_called()

    def test_redis_failure_returns_500(self, client, mock_redis):
        mock_redis.xadd.side_effect = Exception("Redis unavailable")
        body = json.dumps({"type": "page.updated", "data": {}}).encode()
        resp = client.post(
            "/webhooks/notion",
            content=body,
            headers={"X-Notion-Signature": _notion_sig(body), "Content-Type": "application/json"},
        )
        assert resp.status_code == 500


class TestGitHubWebhook:
    def test_valid_issues_opened_returns_queued(self, client, mock_redis):
        body = json.dumps({"action": "opened", "issue": {"number": 1}}).encode()
        resp = client.post(
            "/webhooks/github",
            content=body,
            headers={
                "X-Hub-Signature-256": _github_sig(body),
                "X-GitHub-Event": "issues",
                "Content-Type": "application/json",
            },
        )
        assert resp.status_code == 200
        assert resp.json() == {"status": "queued"}
        mock_redis.xadd.assert_called_once()

    def test_invalid_signature_returns_401(self, client):
        body = json.dumps({"action": "opened"}).encode()
        resp = client.post(
            "/webhooks/github",
            content=body,
            headers={
                "X-Hub-Signature-256": "sha256=bad",
                "X-GitHub-Event": "issues",
                "Content-Type": "application/json",
            },
        )
        assert resp.status_code == 401

    def test_unlisted_action_returns_ignored(self, client, mock_redis):
        body = json.dumps({"action": "labeled"}).encode()
        resp = client.post(
            "/webhooks/github",
            content=body,
            headers={
                "X-Hub-Signature-256": _github_sig(body),
                "X-GitHub-Event": "issues",
                "Content-Type": "application/json",
            },
        )
        assert resp.status_code == 200
        assert resp.json() == {"status": "ignored"}
        mock_redis.xadd.assert_not_called()

    def test_pull_request_event_returns_ignored(self, client, mock_redis):
        body = json.dumps({"action": "opened"}).encode()
        resp = client.post(
            "/webhooks/github",
            content=body,
            headers={
                "X-Hub-Signature-256": _github_sig(body),
                "X-GitHub-Event": "pull_request",
                "Content-Type": "application/json",
            },
        )
        assert resp.status_code == 200
        assert resp.json() == {"status": "ignored"}

    def test_redis_failure_returns_500(self, client, mock_redis):
        mock_redis.xadd.side_effect = Exception("Redis unavailable")
        body = json.dumps({"action": "opened"}).encode()
        resp = client.post(
            "/webhooks/github",
            content=body,
            headers={
                "X-Hub-Signature-256": _github_sig(body),
                "X-GitHub-Event": "issues",
                "Content-Type": "application/json",
            },
        )
        assert resp.status_code == 500
