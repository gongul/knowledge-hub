import hashlib
import hmac

from config import settings


def verify_github_signature(body: bytes, signature: str) -> bool:
    """X-Hub-Signature-256 헤더의 HMAC-SHA256 서명을 검증한다."""
    if not signature.startswith("sha256="):
        return False
    expected = hmac.new(
        settings.github_webhook_secret.encode(),
        body,
        hashlib.sha256,
    ).hexdigest()
    return hmac.compare_digest(f"sha256={expected}", signature)


def verify_notion_signature(body: bytes, signature: str) -> bool:
    """X-Notion-Signature 헤더의 HMAC-SHA256 서명을 검증한다."""
    if not signature:
        return False
    expected = hmac.new(
        settings.notion_webhook_secret.encode(),
        body,
        hashlib.sha256,
    ).hexdigest()
    return hmac.compare_digest(expected, signature)
