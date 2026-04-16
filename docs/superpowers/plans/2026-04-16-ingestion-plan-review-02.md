# Ingestion 구현 계획 — 2차 검토: 설계 오류

**날짜**: 2026-04-16  
**검토 대상**: `docs/superpowers/plans/2026-04-16-ingestion.md`  
**검토 회차**: 2차 — 설계 오류 (로직 버그, 아키텍처 결함, 기능 누락)

---

## 요약

| 심각도 | 건수 |
|--------|------|
| CRITICAL | 2 |
| HIGH | 4 |
| MEDIUM | 3 |
| LOW | 2 |

---

## 이슈 목록

---

### DE-01 [CRITICAL] Debounce 경로에서 XACK 이중 호출

**위치**: `ingestion/worker.py` + `ingestion/main.py`

**버그 재현 경로**:

1. `main.py`의 `process_with_sem`가 `worker.process()`를 호출
2. debounce 조건(`acquired is None`) 충족 시 `worker.py` 내에서 `xack` 호출
3. `worker.process()` 정상 반환 (예외 없음)
4. `process_with_sem`에서 `xack` **다시 호출**

```python
# main.py
async def process_with_sem(msg_id: bytes, fields: dict) -> None:
    async with sem:
        try:
            await worker.process(msg_id, fields, CONSUMER_GROUP)
            await redis.xack(STREAM_NAME, CONSUMER_GROUP, msg_id)  # ← 항상 호출
        except Exception:
            ...

# worker.py (debounce 경로)
if acquired is None:
    logger.info("Debounce skip: doc_id=%s", doc_id)
    await self._redis.xack(STREAM_NAME, consumer_group, msg_id)  # ← 이미 호출
    return
```

Redis `XACK`의 중복 호출은 에러는 아니지만 (이미 ack된 메시지는 무시), 설계 의도와 맞지 않는 책임 분리.

**수정** — `xack` 책임을 `main.py`로 일원화:
```python
# worker.py — xack 제거, 처리 여부 반환
async def process(self, msg_id: bytes, fields: dict, consumer_group: str) -> bool:
    """True: 처리 완료 (xack 필요), False: debounce skip (xack 여부는 호출자 결정)"""
    ...
    if acquired is None:
        logger.info("Debounce skip: doc_id=%s", doc_id)
        return True  # debounce도 ack — 재처리 불필요

    fetcher = _select_fetcher(source, self._http_client)
    await self._pipeline.run(fetcher, event)
    return True

# main.py — xack를 항상 process_with_sem에서 처리
async def process_with_sem(msg_id: bytes, fields: dict) -> None:
    async with sem:
        try:
            await worker.process(msg_id, fields, CONSUMER_GROUP)
            await redis.xack(STREAM_NAME, CONSUMER_GROUP, msg_id)
        except Exception:
            logger.exception("Worker error for msg_id=%s", msg_id)
            # xack 안 함 → DLQ 이동 대상이 됨
```

---

### DE-02 [CRITICAL] `pipeline.py` — finally 블록에서 세션 무결성 보장 없음

**위치**: `ingestion/pipeline.py`

```python
async with self._session_factory() as db:
    try:
        ...
        await self._store_fn(doc, embedded_chunks, tags, db)  # store.upsert()
        # store.upsert 내부: async with db.begin(): ... (트랜잭션 A)
    except Exception:
        ...
    finally:
        # 트랜잭션 A가 실패로 롤백된 후 같은 세션에서 새 트랜잭션 시작
        async with db.begin():  # ← 세션 상태 불명확
            db.add(IngestionLog(...))
```

`store.upsert()`의 `async with db.begin()` 내부에서 DB 연결 오류(예: `asyncpg.TooManyConnectionsError`)가 발생하면 SQLAlchemy 세션이 무효화(`closed` 상태)될 수 있다. 이 경우 `finally`의 `async with db.begin()`도 `InvalidRequestError`로 실패하고 IngestionLog가 기록되지 않는다.

**수정** — IngestionLog는 독립 세션 사용:
```python
async def run(self, fetcher: BaseFetcher, event: dict) -> PipelineResult:
    started_at = time.monotonic()
    result = PipelineResult(doc_id=event.get("doc_id", "unknown"), status="error")
    error_msg: str | None = None

    try:
        async with self._session_factory() as db:
            doc = await fetcher.fetch(event)
            # ... pipeline steps ...
            result = PipelineResult(doc_id=doc.doc_id, status="processed", ...)
    except Exception as exc:
        error_msg = str(exc)
        logger.exception("Pipeline error for doc_id=%s", result.doc_id)
        result = PipelineResult(doc_id=result.doc_id, status="error", error=error_msg)
    finally:
        # 독립 세션으로 로그 기록 — 원래 세션 상태와 무관
        elapsed_ms = int((time.monotonic() - started_at) * 1000)
        async with self._session_factory() as log_db:
            async with log_db.begin():
                log_db.add(IngestionLog(
                    doc_id=result.doc_id,
                    event_type=event.get("event_type", "unknown"),
                    source_event=event,
                    processing_ms=elapsed_ms,
                    status=result.status,
                    error=error_msg,
                ))

    return result
```

---

### DE-03 [HIGH] `pipeline.py` — "skipped" 상태가 IngestionLog에 "success"로 기록됨

**위치**: `ingestion/pipeline.py`

```python
finally:
    async with db.begin():
        db.add(IngestionLog(
            ...
            status="error" if error_msg else "success",  # skipped도 "success"로 기록
        ))
```

`content_hash` 동일로 스킵된 문서가 "success"로 기록되어 모니터링에서 실제 처리된 문서와 구분 불가.

**수정**:
```python
status=result.status,  # "processed" | "skipped" | "error"
```

`IngestionLog.status` 컬럼이 VARCHAR이므로 별도 마이그레이션 불필요.

---

### DE-04 [HIGH] Notion Fetcher — 블록 자식 100개 초과 시 페이지네이션 누락

**위치**: `ingestion/fetchers/notion.py`

```python
async def _fetch_block_children(self, block_id: str) -> list[dict]:
    resp = await self._client.get(
        f"/blocks/{block_id}/children", params={"page_size": 100}
    )
    return resp.json()["results"]  # has_more: True인 경우 나머지 블록 무시
```

Notion API는 한 번에 최대 100개 블록을 반환하고, `has_more: True` + `next_cursor`가 있으면 계속 호출해야 한다. 대형 페이지(표, 데이터베이스)에서 데이터 유실 발생.

**수정**:
```python
async def _fetch_block_children(self, block_id: str) -> list[dict]:
    results: list[dict] = []
    cursor: str | None = None
    while True:
        params: dict = {"page_size": 100}
        if cursor:
            params["start_cursor"] = cursor
        resp = await self._client.get(f"/blocks/{block_id}/children", params=params)
        resp.raise_for_status()
        data = resp.json()
        results.extend(data["results"])
        if not data.get("has_more"):
            break
        cursor = data.get("next_cursor")
    return results
```

---

### DE-05 [HIGH] GitHub Fetcher — 댓글 100개 초과 시 페이지네이션 누락

**위치**: `ingestion/fetchers/github.py`

```python
async def _fetch_comments(self, repo_name: str, issue_number: int) -> list[dict]:
    resp = await self._client.get(
        f"/repos/{repo_name}/issues/{issue_number}/comments",
        params={"per_page": 100},
    )
    return resp.json()  # Link 헤더 무시, 100개 초과 댓글 유실
```

GitHub API는 페이지네이션을 `Link` 헤더로 전달한다. 댓글이 100개 초과인 이슈에서 데이터 유실.

**수정**:
```python
async def _fetch_comments(self, repo_name: str, issue_number: int) -> list[dict]:
    results: list[dict] = []
    page = 1
    while True:
        resp = await self._client.get(
            f"/repos/{repo_name}/issues/{issue_number}/comments",
            params={"per_page": 100, "page": page},
        )
        resp.raise_for_status()
        batch = resp.json()
        if not batch:
            break
        results.extend(batch)
        # Link: <...>; rel="next" 없으면 마지막 페이지
        if 'rel="next"' not in resp.headers.get("Link", ""):
            break
        page += 1
    return results
```

---

### DE-06 [HIGH] `chunker.py` — `_merge_small`이 max_tokens 초과 청크 생성 가능

**위치**: `ingestion/chunker.py`

```python
def _merge_small(chunks: list[str]) -> list[str]:
    result = [chunks[0]]
    for c in chunks[1:]:
        if _count_tokens(c) < _MIN_TOKENS:
            result[-1] = result[-1] + "\n\n" + c  # ← 크기 검사 없이 병합
        else:
            result.append(c)
    return result
```

이전 청크가 이미 `max_tokens`에 가깝고, 병합할 청크가 `_MIN_TOKENS`(100) 미만인 경우, 병합 결과가 `max_tokens`를 초과한다. 임베딩 API 입력 제한(`text-embedding-3-small`: 8191토큰) 초과 시 API 오류 발생.

**수정**:
```python
def _merge_small(chunks: list[str], max_tokens: int) -> list[str]:
    if not chunks:
        return []
    result = [chunks[0]]
    for c in chunks[1:]:
        if _count_tokens(c) < _MIN_TOKENS:
            candidate = result[-1] + "\n\n" + c
            if _count_tokens(candidate) <= max_tokens:
                result[-1] = candidate
                continue
        result.append(c)
    return result
```

`chunk()` 함수에서 `max_tokens`를 `_merge_small(raw_chunks, max_tokens)` 형태로 전달.

---

### DE-07 [MEDIUM] `store.py` — `token_count`와 `heading_context`가 항상 `None`

**위치**: `ingestion/store.py`

```python
{
    "id": c.id,
    "doc_id": c.doc_id,
    "chunk_index": c.chunk_index,
    "text": c.text,
    "heading_context": None,  # ← 항상 None
    "token_count": None,      # ← 항상 None
    "embedding": c.vector,
}
```

`chunker.py`에서 계산한 토큰 수와 헤딩 컨텍스트가 스키마(`ChunkData`)에 없어서 DB에 저장되지 않는다. `query/`에서 하이브리드 검색 시 `token_count`를 활용하거나 청크 출처 헤딩을 표시하려면 이 데이터가 필요하다.

**수정** — `schemas.py`의 `ChunkData`에 필드 추가:
```python
@dataclass(frozen=True)
class ChunkData:
    id: str
    doc_id: str
    chunk_index: int
    text: str
    token_count: int = 0
    heading_context: str | None = None
```

`chunker.py`의 `_apply_overlap_and_build`에서 `token_count=_count_tokens(text)` 채우기.

---

### DE-08 [MEDIUM] `main.py` — XAUTOCLAIM 미구현 (스펙 vs 구현 불일치)

**위치**: `ingestion/main.py`

스펙(`2026-04-16-ingestion-design-03.md`)에 명시:
> `XAUTOCLAIM min-idle-time=600000` — 죽은 컨슈머의 메시지 재할당

구현 계획에는 `XAUTOCLAIM` 없음. `xpending_range` + 수동 DLQ 이동만 구현됨.

죽은 컨슈머의 메시지가 600초(10분) 후 자동으로 현재 컨슈머에게 재할당되지 않는다. 컨슈머 장애 시 해당 메시지들이 pending 상태로 방치됨.

**수정** — 폴링 루프에 XAUTOCLAIM 추가:
```python
# polling_loop 내, DLQ 이동 후
claimed = await redis.xautoclaim(
    STREAM_NAME,
    CONSUMER_GROUP,
    settings.consumer_name,
    min_idle_time=600_000,  # 10분
    start_id="0-0",
    count=10,
)
if claimed[1]:  # 재할당된 메시지
    await asyncio.gather(*[process_with_sem(msg_id, fields) for msg_id, fields in claimed[1]])
```

---

### DE-09 [MEDIUM] `models.py` — `Chunk.doc_id` 외래키 미설정

**위치**: `ingestion/models.py`, `alembic/versions/001_initial.py`

`Chunk.doc_id`가 `documents.doc_id`를 참조하지만 외래키 제약이 없다. `store.upsert()`에서 먼저 청크를 삭제하고 document를 업서트하므로 현재는 정합성이 유지되지만, 향후 직접 DB 조작이나 버그 발생 시 고아 청크(orphan chunks)가 생길 수 있다.

**수정** — 마이그레이션에 FK 추가:
```sql
ALTER TABLE chunks
    ADD CONSTRAINT fk_chunks_doc_id
    FOREIGN KEY (doc_id) REFERENCES documents(doc_id)
    ON DELETE CASCADE;
```

`ON DELETE CASCADE`를 사용하면 문서 삭제 시 청크가 자동 삭제됨. `store.upsert()`의 수동 `DELETE` 로직은 UPSERT 패턴 특성상 유지.

---

### DE-10 [LOW] `test_pipeline.py` — `test_pipeline_embed_and_tag_called_in_parallel` 불안정

**위치**: `ingestion/tests/unit/test_pipeline.py`

```python
# pipeline._embed_fn, pipeline._tag_fn를 직접 교체 후 patch.object 사용
pipeline._embed_fn = slow_embed
pipeline._tag_fn = slow_tag
...
with patch.object(pipeline, "_embed_fn", slow_embed), patch.object(pipeline, "_tag_fn", slow_tag):
    await pipeline.run(fetcher, event)
```

`pipeline._embed_fn`을 직접 교체하고 다시 `patch.object`로 교체하는 중복 조작. 또한 `asyncio.sleep(0.01)`로 병렬성을 검증하는 방식은 CI 환경의 부하에 따라 순서가 달라질 수 있어 불안정.

**수정** — 호출 순서 대신 gather 사용 여부를 직접 검증:
```python
async def test_pipeline_embed_and_tag_called_in_parallel():
    gather_calls: list[list] = []
    original_gather = asyncio.gather

    async def mock_gather(*coros, **kwargs):
        gather_calls.append(list(coros))
        return await original_gather(*coros, **kwargs)

    with patch("pipeline.asyncio.gather", side_effect=mock_gather):
        await pipeline.run(fetcher, event)

    assert any(len(call) == 2 for call in gather_calls), "embed과 tag가 gather로 병렬 호출되어야 함"
```

---

## 수정 우선순위

| 우선순위 | 이슈 | 영향 |
|---------|------|------|
| 즉시 수정 | DE-01 | 운영 환경 xack 낭비 / 테스트 혼선 |
| 즉시 수정 | DE-02 | IngestionLog 유실 위험 |
| 다음 스프린트 | DE-04, DE-05 | 데이터 유실 (Notion 대형 페이지, GitHub 다량 댓글) |
| 다음 스프린트 | DE-06 | 임베딩 API 오류 가능성 |
| 계획 시 반영 | DE-03, DE-07, DE-08 | 모니터링 오류, 검색 품질, 장애 내성 |
| 여유 시 | DE-09, DE-10 | 데이터 정합성, 테스트 안정성 |
