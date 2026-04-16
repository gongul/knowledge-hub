NOTION_CONTENT_EVENTS = {"page.created", "page.updated", "page.deleted"}
NOTION_CONTENT_PROPERTY_KEYS = {"title", "content", "rich_text"}

GITHUB_ALLOWED: dict[str, set[str]] = {
    "issues": {"opened", "edited", "closed", "reopened"},
    "issue_comment": {"created", "edited"},
}


def should_enqueue_notion(payload: dict) -> bool:
    """Notion 이벤트를 큐에 넣을지 판단한다.

    page.updated에서 property-only 변경이 감지되면 False를 반환한다.
    판단 정보가 없으면 True로 fallback한다 (ingestion의 content_hash에 위임).
    """
    event_type = payload.get("type", "")

    if event_type not in NOTION_CONTENT_EVENTS:
        return False

    if event_type in ("page.created", "page.deleted"):
        return True

    # page.updated: 콘텐츠 변경 여부 판단
    data = payload.get("data", {})

    if data.get("updated_blocks") or data.get("has_content_changes"):
        return True

    updated_properties = data.get("updated_properties")
    if updated_properties is not None:
        if isinstance(updated_properties, list):
            changed_keys: set[str] = set(updated_properties)
        else:
            changed_keys = set(updated_properties.keys())
        if not changed_keys & NOTION_CONTENT_PROPERTY_KEYS:
            return False  # property-only 변경

    return True  # fallback


def should_enqueue_github(event_type: str, payload: dict) -> bool:
    """GitHub 이벤트를 큐에 넣을지 판단한다."""
    if event_type not in GITHUB_ALLOWED:
        return False
    return payload.get("action", "") in GITHUB_ALLOWED[event_type]
