import json
from datetime import datetime, timezone

from fastapi import APIRouter, HTTPException, Request

from filters import should_enqueue_github, should_enqueue_notion
from publishers import publish_event
from validators import verify_github_signature, verify_notion_signature

router = APIRouter(prefix="/webhooks")


@router.post("/notion")
async def notion_webhook(request: Request):
    body = await request.body()
    signature = request.headers.get("X-Notion-Signature", "")

    if not verify_notion_signature(body, signature):
        raise HTTPException(status_code=401, detail="Invalid signature")

    try:
        payload = json.loads(body)
    except json.JSONDecodeError:
        raise HTTPException(status_code=400, detail="Invalid JSON")

    if payload.get("type") == "url_verification":
        return {"challenge": payload.get("challenge")}

    if not should_enqueue_notion(payload):
        return {"status": "ignored"}

    event = {
        "source": "notion",
        "event_type": payload.get("type"),
        "payload": payload,
        "received_at": datetime.now(timezone.utc).isoformat(),
    }

    try:
        await publish_event(request.app.state.redis, event)
    except Exception:
        raise HTTPException(status_code=500, detail="Failed to publish event")

    return {"status": "queued"}


@router.post("/github")
async def github_webhook(request: Request):
    body = await request.body()
    signature = request.headers.get("X-Hub-Signature-256", "")

    if not verify_github_signature(body, signature):
        raise HTTPException(status_code=401, detail="Invalid signature")

    event_type = request.headers.get("X-GitHub-Event", "")

    try:
        payload = json.loads(body)
    except json.JSONDecodeError:
        raise HTTPException(status_code=400, detail="Invalid JSON")

    if not should_enqueue_github(event_type, payload):
        return {"status": "ignored"}

    event = {
        "source": "github",
        "event_type": f"{event_type}.{payload.get('action', '')}",
        "payload": payload,
        "received_at": datetime.now(timezone.utc).isoformat(),
    }

    try:
        await publish_event(request.app.state.redis, event)
    except Exception:
        raise HTTPException(status_code=500, detail="Failed to publish event")

    return {"status": "queued"}
