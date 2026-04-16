# Ingestion 구현 계획 — 3차 검토: 최적화

**날짜**: 2026-04-16  
**검토 대상**: `docs/superpowers/plans/2026-04-16-ingestion.md`  
**검토 회차**: 3차 — 최적화 (처리량, 자원 효율, 비용, 안정성)

---

## 요약

| 심각도 | 건수 |
|--------|------|
| HIGH | 3 |
| MEDIUM | 4 |
| LOW | 3 |

---

## 이슈 목록

---

### OPT-01 [HIGH] Notion 블록 fetch — 레벨당 무제한 병렬 HTTP 요청

**위치**: `ingestion/fetchers/notion.py`

```python
async def _fetch_recursive(self, block_id: str) -> str:
    children = await self._fetch_block_children(block_id)
    # 형제 블록 수에 비례한 무제한 동시 요청
    markdowns = await asyncio.gather(*[self._block_to_markdown(c) for c in children])
    return "\n".join(m for m in markdowns if m)
```

Notion 페이지에 최상위 블록이 50개이고, 각각이 자식 블록을 50개씩 가지면 재귀적으로 수백 개의 동시 HTTP 요청이 발생한다. Notion API Rate Limit(3 req/s per integration)에 걸려 `429 Too Many Requests`가 즉시 발생.

**Notion API 제한**: Integration당 3 req/sec, 페이지당 최대 100 req

**수정** — 레벨당 세마포어 제한:
```python
_NOTION_CONCURRENCY = 3  # Notion API rate limit에 맞게 보수적 설정

class NotionFetcher(BaseFetcher):
    def __init__(self, client: httpx.AsyncClient) -> None:
        super().__init__(client)
        self._sem = asyncio.Semaphore(_NOTION_CONCURRENCY)

    async def _fetch_block_children(self, block_id: str) -> list[dict]:
        async with self._sem:  # 세마포어로 동시 요청 제한
            # ... 기존 구현 ...
```

또는 `asyncio.gather(*coros, limit=N)` 패턴:
```python
from asyncio import Semaphore

async def _gather_limited(coros, limit: int = 3):
    sem = Semaphore(limit)
    async def with_sem(coro):
        async with sem:
            return await coro
    return await asyncio.gather(*[with_sem(c) for c in coros])
```

---

### OPT-02 [HIGH] 임베딩 배치 병렬 — OpenAI Rate Limit 미고려

**위치**: `ingestion/embedder.py`

```python
async def embed(chunks: list[ChunkData]) -> list[EmbeddedChunk]:
    batches = [chunks[i : i + EMBED_BATCH_SIZE] for i in range(0, len(chunks), EMBED_BATCH_SIZE)]
    results = await asyncio.gather(*[_embed_batch(b) for b in batches])  # 전체 배치 동시 전송
```

`EMBED_BATCH_SIZE=100`이고 문서에 청크가 500개이면 5개 배치가 동시 전송된다. OpenAI Embeddings API의 TPM(tokens per minute) 제한(Tier 1: 1M TPM)과 RPM 제한(Tier 1: 3,000 RPM)을 고려하면 단일 대형 문서에서는 문제가 없지만, 여러 문서가 동시에 처리되는 상황(세마포어 5개)에서는 한계에 도달할 수 있다.

현재 설계의 `tenacity` retry(3회, 최대 10초)는 `429` 응답에 대한 최소 보호이지만, retry 간격이 너무 짧아 `429` 폭풍(retry storm)이 생길 수 있다.

**수정** — `429` 응답의 `Retry-After` 헤더를 존중하는 retry 전략:
```python
from tenacity import retry, stop_after_attempt, wait_exponential, retry_if_exception_type
from openai import RateLimitError

@retry(
    retry=retry_if_exception_type(RateLimitError),
    stop=stop_after_attempt(5),
    wait=wait_exponential(multiplier=2, min=4, max=60),  # 더 긴 대기
)
async def _embed_batch(chunks: list[ChunkData]) -> list[EmbeddedChunk]:
    ...
```

고처리량 환경에서는 배치 간 `asyncio.sleep(0.1)` 또는 세마포어(최대 2-3 동시 배치)를 추가.

---

### OPT-03 [HIGH] DLQ 체크를 매 폴링 반복마다 수행

**위치**: `ingestion/main.py`

```python
while not stop_event.is_set():
    await _move_dlq(redis)  # 매 5초마다 xpending_range 호출
    messages = await redis.xreadgroup(..., block=5000)
    ...
```

`_move_dlq`는 `XPENDING RANGE` 명령으로 모든 pending 메시지를 스캔한다. pending 메시지가 많아질수록 O(N) 비용 증가. 평상시 pending이 없어도 매 5초마다 Redis에 불필요한 조회를 수행.

**수정** — 주기적 DLQ 체크 (60초마다):
```python
_last_dlq_check = 0.0
_DLQ_CHECK_INTERVAL = 60.0  # 60초마다 DLQ 체크

async def polling_loop(redis: Redis, worker: Worker, stop_event: asyncio.Event) -> None:
    nonlocal _last_dlq_check
    sem = asyncio.Semaphore(settings.process_concurrency)

    while not stop_event.is_set():
        now = time.monotonic()
        if now - _last_dlq_check >= _DLQ_CHECK_INTERVAL:
            await _move_dlq(redis)
            _last_dlq_check = now

        messages = await redis.xreadgroup(...)
        ...
```

또는 `asyncio.create_task`로 백그라운드 DLQ 체커를 별도 태스크로 분리.

---

### OPT-04 [MEDIUM] `pipeline.py` — `asyncio.gather(embed, tag)` 실패 전파 전략

**위치**: `ingestion/pipeline.py`

```python
embedded_chunks, tags = await asyncio.gather(
    self._embed_fn(chunks),
    self._tag_fn(doc),
)
```

`asyncio.gather` 기본 동작: 하나가 예외를 발생시키면 다른 코루틴도 즉시 취소(cancel). tag가 실패해도 embed 결과를 얻을 수 없고, 그 반대도 마찬가지.

태그는 선택적 메타데이터이므로 embed 성공 시 태그 없이 저장할 수 있는 설계가 더 내결함성이 높다.

**수정** — `return_exceptions=True`로 부분 실패 허용:
```python
embed_result, tag_result = await asyncio.gather(
    self._embed_fn(chunks),
    self._tag_fn(doc),
    return_exceptions=True,
)

if isinstance(embed_result, Exception):
    raise embed_result  # 임베딩 실패는 치명적 — 파이프라인 중단

if isinstance(tag_result, Exception):
    logger.warning("Tagging failed, using empty tags: %s", tag_result)
    tags = TagResult(tags=[], category=None)
else:
    tags = tag_result
```

---

### OPT-05 [MEDIUM] `tagger.py` — tiktoken cl100k_base는 Claude 모델과 불일치

**위치**: `ingestion/tagger.py`

```python
_enc = tiktoken.get_encoding("cl100k_base")  # OpenAI GPT-4 기반 인코딩
tokens = _enc.encode(doc.content_markdown)
truncated = _enc.decode(tokens[:settings.tagger_max_tokens])
```

Claude 모델(Anthropic)은 tiktoken의 `cl100k_base`와 다른 토크나이저를 사용한다. 2000 "토큰" 제한이 실제 Claude 토큰 수와 다를 수 있어:
- tiktoken 기준 2000 토큰 = Claude 기준 약 1800~2200 토큰 (언어에 따라 편차)
- 한국어 텍스트의 경우 편차가 더 클 수 있음

실용적으로는 2000토큰 근처에서 ±20% 오차는 허용 범위 내이므로 운영 영향은 낮다.

**주석 추가 권장** (코드 변경 불필요):
```python
# Claude API는 Anthropic tokenizer를 사용하지만 tiktoken cl100k_base로 근사.
# 실제 토큰 수는 최대 ±20% 편차 가능. tagger_max_tokens를 여유 있게 설정 권장.
_enc = tiktoken.get_encoding("cl100k_base")
```

---

### OPT-06 [MEDIUM] `main.py` — httpx 클라이언트 헤더 미설정

**위치**: `ingestion/main.py`

```python
async with httpx.AsyncClient(timeout=30.0) as http_client:
```

Notion API와 GitHub API 모두 인증 헤더(`Authorization`)가 필요한데, 단일 `http_client`를 두 API에 공유하면서 헤더가 설정되지 않았다.

현재 구현에서는 각 Fetcher의 내부에서 헤더를 설정해야 하는데, `BaseFetcher`도 `NotionFetcher`도 `GitHubFetcher`도 `_client`에 헤더를 추가하지 않는다. Notion API 호출 시 `401 Unauthorized` 발생.

**수정** — Fetcher별로 전용 클라이언트 또는 헤더 설정:

```python
# fetchers/notion.py
class NotionFetcher(BaseFetcher):
    def __init__(self, client: httpx.AsyncClient) -> None:
        super().__init__(client)
        # 헤더는 요청 시 명시적으로 추가
    
    async def _fetch_page(self, page_id: str) -> dict:
        resp = await self._client.get(
            f"/pages/{page_id}",
            headers={
                "Authorization": f"Bearer {settings.notion_api_key}",
                "Notion-Version": "2022-06-28",
            }
        )
        resp.raise_for_status()
        return resp.json()
```

또는 `main.py`에서 소스별 전용 클라이언트 생성:
```python
notion_client = httpx.AsyncClient(
    base_url=settings.notion_api_base,
    headers={
        "Authorization": f"Bearer {settings.notion_api_key}",
        "Notion-Version": "2022-06-28",
    },
    timeout=30.0,
)
github_client = httpx.AsyncClient(
    base_url=settings.github_api_base,
    headers={"Authorization": f"Bearer {settings.github_token}"},
    timeout=30.0,
)
```

이 경우 `_select_fetcher`가 소스별로 다른 클라이언트를 받아야 함.

---

### OPT-07 [LOW] `embedder.py` — `EMBED_BATCH_SIZE` 모듈 임포트 시 settings 평가

**위치**: `ingestion/embedder.py`

```python
EMBED_BATCH_SIZE = settings.embed_batch_size  # 모듈 임포트 시 결정
```

테스트에서 `settings.embed_batch_size`를 변경해도 이미 계산된 `EMBED_BATCH_SIZE`에는 반영되지 않는다. `test_embedder.py`가 `EMBED_BATCH_SIZE`를 직접 참조하는 어설션이 있어 테스트가 settings 변경에 민감.

**수정**:
```python
# 직접 함수에서 settings 참조
async def embed(chunks: list[ChunkData]) -> list[EmbeddedChunk]:
    batch_size = settings.embed_batch_size  # 매 호출마다 읽음
    batches = [chunks[i : i + batch_size] for i in range(0, len(chunks), batch_size)]
    ...
```

`EMBED_BATCH_SIZE` 상수는 테스트 호환성을 위해 유지하되 deprecated 표시.

---

### OPT-08 [LOW] `chunker.py` — `tiktoken` 인코딩을 매 청크마다 호출

**위치**: `ingestion/chunker.py`

```python
def _count_tokens(text: str) -> int:
    return len(_enc.encode(text))
```

`_enc.encode()`는 전체 텍스트를 토크나이즈하므로 청크 분할 중 반복 호출 시 일부 텍스트가 중복으로 토크나이즈된다. 특히 `_split_by_paragraph`에서 candidate를 매번 새로 계산하는 것은 비효율.

예: 10개 문단의 섹션에서 `_count_tokens(candidate)`가 최대 55회 호출 (누적).

**수정** — 각 문단의 토큰 수를 사전 계산:
```python
def _split_by_paragraph(text: str, max_tokens: int) -> list[str]:
    paragraphs = [p.strip() for p in text.split("\n\n") if p.strip()]
    para_tokens = [_count_tokens(p) for p in paragraphs]  # 사전 계산
    chunks: list[str] = []
    current = ""
    current_tokens = 0

    for para, tokens in zip(paragraphs, para_tokens):
        sep_tokens = 2  # "\n\n"의 근사 토큰 수
        if current_tokens + sep_tokens + tokens <= max_tokens:
            current = (current + "\n\n" + para).strip() if current else para
            current_tokens += sep_tokens + tokens if current else tokens
        else:
            if current:
                chunks.append(current)
            current = para
            current_tokens = tokens

    if current:
        chunks.append(current)
    return chunks if chunks else [text]
```

---

### OPT-09 [LOW] `main.py` — 폴링 루프에서 `asyncio.gather` 태스크 취소 미처리

**위치**: `ingestion/main.py`

```python
await asyncio.gather(*[process_with_sem(msg_id, fields) for msg_id, fields in batch])
```

`stop_event`가 설정되어 종료 시그널을 받아도, 현재 실행 중인 `gather`의 태스크들은 완료될 때까지 기다린다. 이는 의도된 "graceful shutdown"이지만, 처리 중인 태스크가 많으면 종료가 느려진다.

또한 `gather`가 반환된 후 루프 조건 `while not stop_event.is_set()`를 확인하므로, 최대 한 배치(10개 메시지 × 처리 시간)만큼 종료 지연 발생.

**수정** — 태스크 생성 후 `stop_event` 와 race:
```python
batch_task = asyncio.create_task(
    asyncio.gather(*[process_with_sem(msg_id, fields) for msg_id, fields in batch])
)
stop_task = asyncio.create_task(stop_event.wait())
done, pending = await asyncio.wait(
    {batch_task, stop_task},
    return_when=asyncio.FIRST_COMPLETED,
)
for t in pending:
    t.cancel()
if stop_event.is_set():
    break
```

---

## 최적화 적용 우선순위

| 우선순위 | 이슈 | 비용 대비 효과 |
|---------|------|--------------|
| **즉시** | OPT-06 | 인증 헤더 없으면 운영 불가 (사실상 버그) |
| **즉시** | OPT-01 | Notion API Rate Limit으로 fetch 실패 |
| **다음** | OPT-02 | OpenAI Rate Limit retry storm 방지 |
| **다음** | OPT-03 | 매 폴링마다 불필요한 Redis 조회 제거 |
| **계획 시** | OPT-04 | 태그 실패가 전체 파이프라인 중단 방지 |
| **여유 시** | OPT-05, OPT-07, OPT-08, OPT-09 | 세부 최적화 |

---

## 전체 검토 종합

3차 검토 완료. 구현 계획에서 발견된 **즉시 수정 필요 항목** 정리:

| # | 이슈 | 검토 | 심각도 |
|---|------|------|--------|
| 1 | `sa_text` 미임포트 | 1차 CQ-01 | CRITICAL |
| 2 | Debounce XACK 이중 호출 | 2차 DE-01 | CRITICAL |
| 3 | Pipeline finally 세션 무결성 | 2차 DE-02 | CRITICAL |
| 4 | httpx 인증 헤더 미설정 | 3차 OPT-06 | HIGH (사실상 버그) |
| 5 | Notion 블록 fetch 무제한 병렬 | 3차 OPT-01 | HIGH |
| 6 | 모듈 임포트 시 API 클라이언트 초기화 | 1차 CQ-03 | HIGH |
| 7 | `datetime.utcnow` deprecated | 1차 CQ-02 | HIGH |
| 8 | Notion/GitHub 페이지네이션 누락 | 2차 DE-04/DE-05 | HIGH |
| 9 | `_merge_small` max_tokens 초과 가능 | 2차 DE-06 | HIGH |
