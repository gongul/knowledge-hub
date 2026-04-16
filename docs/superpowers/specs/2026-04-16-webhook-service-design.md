# Webhook 서비스 설계 스펙

**날짜**: 2026-04-16  
**범위**: `webhook/` 서비스 — EventSource 수신, 서명 검증, 이벤트 필터링, Redis Streams 발행

---

## 1. 개요

Notion/GitHub Webhook 이벤트를 수신하여 서명 검증 및 이벤트 필터링 후 Redis Streams에 발행하는 FastAPI 서비스.

- **포트**: 8001
- **DB 접근 없음** — models.py, database.py 불필요
- **책임 범위**: 수신 → 검증 → 필터 → 발행. Consumer group 초기화는 ingestion 서비스 책임.
- **응답 시간**: 반드시 3초 이내 200 응답

---

## 2. 파일 구조

```
webhook/
├── Dockerfile
├── requirements.txt
├── main.py          # FastAPI 앱, lifespan(Redis 연결), router 등록
├── config.py        # pydantic-settings v2, 환경변수 관리
├── router.py        # POST /webhooks/notion, /webhooks/github
├── validators.py    # HMAC-SHA256 서명 검증
├── filters.py       # 이벤트 필터링 (Notion property-only 판단 포함)
└── publishers.py    # Redis Streams xadd 발행
```

---

## 3. 요청 처리 흐름

### Notion

```
POST /webhooks/notion
  1. body = await request.body()            # raw bytes (서명 검증용)
  2. verify_notion_signature(body, header)  # 실패 → 401
  3. payload = json.loads(body)
  4. type == "url_verification" → {"challenge": ...} 즉시 반환
  5. should_enqueue_notion(payload) → False → {"status": "ignored"}
  6. publish_event(redis, {...})
  7. → {"status": "queued"}
```

### GitHub

```
POST /webhooks/github
  1. body = await request.body()
  2. verify_github_signature(body, header)  # 실패 → 401
  3. event_type = X-GitHub-Event 헤더
  4. payload = json.loads(body)
  5. should_enqueue_github(event_type, payload) → False → {"status": "ignored"}
  6. publish_event(redis, {...})
  7. → {"status": "queued"}
```

**body를 먼저 raw bytes로 읽는 이유**: `request.json()`을 먼저 호출하면 body 스트림이 소비되어 서명 검증에 필요한 raw bytes를 얻을 수 없다.

---

## 4. 서명 검증 (validators.py)

### GitHub

```python
def verify_github_signature(body: bytes, signature: str) -> bool:
    # X-Hub-Signature-256 헤더: "sha256=<hex>"
    if not signature.startswith("sha256="):
        return False
    expected = hmac.new(
        settings.github_webhook_secret.encode(),
        body, hashlib.sha256
    ).hexdigest()
    return hmac.compare_digest(f"sha256={expected}", signature)
```

### Notion

```python
def verify_notion_signature(body: bytes, signature: str) -> bool:
    # X-Notion-Signature 헤더: "<hex>" (접두사 없음)
    if not signature:
        return False
    expected = hmac.new(
        settings.notion_webhook_secret.encode(),
        body, hashlib.sha256
    ).hexdigest()
    return hmac.compare_digest(expected, signature)
```

**`hmac.compare_digest` 사용 이유**: 일반 `==`은 타이밍 공격에 취약하다. `compare_digest`는 항상 전체 길이를 비교하여 공격자가 유효 서명을 추론하지 못하게 한다.

---

## 5. 이벤트 필터링 (filters.py)

### 상수

```python
NOTION_CONTENT_EVENTS = {"page.created", "page.updated", "page.deleted"}
NOTION_CONTENT_PROPERTY_KEYS = {"title", "content", "rich_text"}

GITHUB_ALLOWED = {
    "issues":        {"opened", "edited", "closed", "reopened"},
    "issue_comment": {"created", "edited"},
}
```

### Notion 필터 로직 (`should_enqueue_notion`)

```
1. event_type이 NOTION_CONTENT_EVENTS 밖 → False
2. page.created / page.deleted → True (무조건)
3. page.updated:
   a. payload에 콘텐츠 변경 신호("updated_blocks", "has_content_changes") 있음 → True
   b. payload에 "updated_properties" 목록만 있고
      NOTION_CONTENT_PROPERTY_KEYS와 교집합 없음 → False (property-only)
   c. 판단 정보 없음 → True (fallback: ingestion content_hash에 위임)
```

**Fallback을 True로 설정하는 이유**: 잘못된 차단(false negative)이 잘못된 통과(false positive)보다 위험하다. content_hash 비교가 ingestion 레이어에서 중복 처리를 막는 이중 방어선 역할을 한다.

### GitHub 필터 로직 (`should_enqueue_github`)

```
event_type not in GITHUB_ALLOWED → False
action not in GITHUB_ALLOWED[event_type] → False
→ True
```

---

## 6. Redis 발행 (publishers.py)

```python
STREAM_NAME = "knowledge_hub_events"

async def publish_event(redis: Redis, event: dict) -> None:
    await redis.xadd(
        STREAM_NAME,
        {"data": json.dumps(event, ensure_ascii=False)},
    )
```

**발행 이벤트 구조**:
```json
{
  "source":     "notion",
  "event_type": "page.updated",
  "payload":    { /* 원본 webhook payload 전체 */ },
  "received_at": "2026-04-16T08:00:00"
}
```

- `{"data": json_string}` 단일 키: Redis Streams는 중첩 dict를 지원하지 않아 직렬화 후 단일 값으로 저장
- `ensure_ascii=False`: 한국어 콘텐츠를 escape 없이 저장
- Redis 인스턴스는 `main.py` lifespan에서 생성, `request.app.state.redis`로 주입

---

## 7. 설정 (config.py)

```python
class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_file=".env")

    redis_url: str = "redis://localhost:6379"
    github_webhook_secret: str
    notion_webhook_secret: str

settings = Settings()
```

pydantic-settings v2 패턴 준수 (`class Config` 사용 금지).

---

## 8. 에러 처리

| 상황 | HTTP 응답 | 이유 |
|------|----------|------|
| 서명 검증 실패 | 401 | 위조 이벤트 차단 |
| 허용되지 않은 이벤트 | 200 `{"status": "ignored"}` | 재시도 방지 |
| JSON 파싱 실패 | 400 | 잘못된 요청 |
| Redis 발행 실패 | 500 | Notion/GitHub 재시도 정책으로 메시지 유실 방지 |

**Redis 실패 시 500을 반환하는 이유**: 200 반환 시 소스에서 재시도 없이 이벤트가 영구 유실된다. 5xx는 소스의 자동 재시도를 유도한다.

---

## 9. 테스트 전략

```
tests/test_webhook/
├── test_validators.py   # HMAC 검증 유닛 테스트
├── test_filters.py      # 이벤트 필터링 유닛 테스트
└── test_router.py       # 엔드포인트 통합 테스트 (Redis mock)
```

### 핵심 테스트 케이스

**test_validators.py**
- 유효한 GitHub 서명 → True
- 잘못된 서명 → False
- `sha256=` 접두사 없는 서명 → False
- 빈 Notion 서명 → False

**test_filters.py**
- Notion `page.updated` + property-only payload → False
- Notion `page.updated` + 콘텐츠 변경 신호 있음 → True
- Notion `page.updated` + 판단 정보 없음(fallback) → True
- Notion `page.created` → True
- GitHub `issues` + `opened` → True
- GitHub `issues` + `labeled` (미허용 action) → False
- GitHub `pull_request` (미허용 event) → False

**test_router.py**
- 정상 Notion webhook → 200 `{"status": "queued"}`
- 서명 실패 → 401
- `url_verification` → `{"challenge": "..."}`
- Redis 실패 → 500
- 미허용 이벤트 타입 → 200 `{"status": "ignored"}`

---

## 10. 의존성 (requirements.txt)

```
fastapi
uvicorn[standard]
redis[hiredis]
pydantic-settings
```
