import hashlib
import hmac


GITHUB_SECRET = "test-github-secret"
NOTION_SECRET = "test-notion-secret"


def _github_sig(body: bytes) -> str:
    digest = hmac.new(GITHUB_SECRET.encode(), body, hashlib.sha256).hexdigest()
    return f"sha256={digest}"


def _notion_sig(body: bytes) -> str:
    return hmac.new(NOTION_SECRET.encode(), body, hashlib.sha256).hexdigest()


class TestGitHubSignature:
    def test_valid_signature_passes(self):
        from validators import verify_github_signature
        body = b'{"action":"opened"}'
        assert verify_github_signature(body, _github_sig(body)) is True

    def test_wrong_signature_rejected(self):
        from validators import verify_github_signature
        assert verify_github_signature(b'{"action":"opened"}', "sha256=deadbeef") is False

    def test_missing_sha256_prefix_rejected(self):
        from validators import verify_github_signature
        body = b'{"action":"opened"}'
        raw = _github_sig(body).replace("sha256=", "")
        assert verify_github_signature(body, raw) is False

    def test_empty_signature_rejected(self):
        from validators import verify_github_signature
        assert verify_github_signature(b"body", "") is False

    def test_tampered_body_rejected(self):
        from validators import verify_github_signature
        body = b'{"action":"opened"}'
        sig = _github_sig(body)
        assert verify_github_signature(b'{"action":"closed"}', sig) is False


class TestNotionSignature:
    def test_valid_signature_passes(self):
        from validators import verify_notion_signature
        body = b'{"type":"page.updated"}'
        assert verify_notion_signature(body, _notion_sig(body)) is True

    def test_wrong_signature_rejected(self):
        from validators import verify_notion_signature
        assert verify_notion_signature(b"body", "deadbeef") is False

    def test_empty_signature_rejected(self):
        from validators import verify_notion_signature
        assert verify_notion_signature(b"body", "") is False

    def test_tampered_body_rejected(self):
        from validators import verify_notion_signature
        body = b'{"type":"page.updated"}'
        sig = _notion_sig(body)
        assert verify_notion_signature(b'{"type":"page.created"}', sig) is False
