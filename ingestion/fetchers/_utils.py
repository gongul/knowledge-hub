# ingestion/fetchers/_utils.py
# CQ-09: Shared datetime parsing to avoid duplication in notion.py and github.py
from datetime import datetime, timezone


def parse_iso_dt(iso: str) -> datetime:
    if not iso:
        return datetime.now(timezone.utc).replace(tzinfo=None)
    dt = datetime.fromisoformat(iso.replace("Z", "+00:00"))
    return dt.astimezone(timezone.utc).replace(tzinfo=None)
