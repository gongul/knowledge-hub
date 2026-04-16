# Operations Reference

## 로컬 개발 환경 설정

### 최초 설정

```bash
# 1. 의존성 설치 (각 서비스 디렉토리에서)
cd webhook && pip install -r requirements.txt && cd ..
cd ingestion && pip install -r requirements.txt && cd ..
cd query && pip install -r requirements.txt && cd ..

# 2. 환경 변수 설정
cp .env.example .env
# .env 파일에 실제 API 키 입력

# 3. Docker 인프라 시작 (PostgreSQL + Redis)
docker compose up -d postgres redis

# 4. DB 마이그레이션 (ingestion/models.py 기준, 루트에서 실행)
DATABASE_URL=postgresql+asyncpg://khub:khub_local@localhost:5432/knowledge_hub \
  alembic upgrade head

# 5. 각 서비스를 별도 터미널에서 실행
# 터미널 1 — webhook 서비스
cd webhook && uvicorn main:app --reload --port 8001

# 터미널 2 — ingestion 서비스
cd ingestion && python -m main

# 터미널 3 — query 서비스
cd query && uvicorn main:app --reload --port 8002
```

**주의**: 각 서비스 디렉토리(`cd webhook` 등)에서 실행하므로 PYTHONPATH 설정이 불필요하다.

### Webhook 로컬 테스트

로컬 환경에서 Webhook을 받으려면 터널링이 필요하다. Webhook 서비스는 포트 8001에서 실행된다.

```bash
# ngrok 사용
ngrok http 8001

# ngrok이 제공하는 URL을 Notion/GitHub Webhook URL로 등록
# 예: https://abc123.ngrok.io/webhooks/notion
```

ngrok 대안: cloudflared tunnel, localtunnel

### 기존 문서 일괄 수집 (Backfill)

처음 시스템을 세팅하면 기존 Notion 페이지와 GitHub 이슈를 모두 인덱싱해야 한다.

```bash
# Notion: 특정 데이터베이스의 모든 페이지
python scripts/backfill.py --source notion --database-id <db_id>

# GitHub: 특정 레포의 모든 이슈
python scripts/backfill.py --source github --repo owner/repo

# 전체 (설정된 모든 소스)
python scripts/backfill.py --all
```

backfill.py 구현 시 주의:
- rate limit 존중 (Notion: 3 req/s, GitHub: 5000 req/hr)
- 배치 처리 + 진행 상황 로깅
- 중단 시 이어서 처리할 수 있도록 마지막 처리 ID 기록

### Docker 배포 설정

각 서비스는 독립적인 Docker 이미지로 빌드된다:

```dockerfile
# webhook/Dockerfile
FROM python:3.13-slim
WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY . .
CMD ["uvicorn", "main:app", "--host", "0.0.0.0", "--port", "8001"]
```

```dockerfile
# ingestion/Dockerfile
FROM python:3.13-slim
WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY . .
CMD ["python", "-m", "main"]
```

```dockerfile
# query/Dockerfile
FROM python:3.13-slim
WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY . .
CMD ["uvicorn", "main:app", "--host", "0.0.0.0", "--port", "8002"]
```

**주의**: 빌드 컨텍스트가 각 서비스 디렉토리(`context: webhook/` 등)이므로 `COPY . .`는 해당 서비스 파일만 복사한다.

docker-compose.yml 예시:

```yaml
version: '3.9'

services:
  postgres:
    image: pgvector/pgvector:pg16
    environment:
      POSTGRES_DB: knowledge_hub
      POSTGRES_USER: khub
      POSTGRES_PASSWORD: khub_local
    ports:
      - "5432:5432"
    volumes:
      - postgres_data:/var/lib/postgresql/data

  redis:
    image: redis:7-alpine
    ports:
      - "6379:6379"

  webhook:
    build:
      context: webhook/
      dockerfile: Dockerfile
    ports:
      - "8001:8001"
    environment:
      REDIS_URL: redis://redis:6379
    depends_on:
      - redis

  ingestion:
    build:
      context: ingestion/
      dockerfile: Dockerfile
    environment:
      DATABASE_URL: postgresql+asyncpg://khub:khub_local@postgres:5432/knowledge_hub
      REDIS_URL: redis://redis:6379
    depends_on:
      - postgres
      - redis

  query:
    build:
      context: query/
      dockerfile: Dockerfile
    ports:
      - "8002:8002"
    environment:
      DATABASE_URL: postgresql+asyncpg://khub:khub_local@postgres:5432/knowledge_hub
      REDIS_URL: redis://redis:6379
    depends_on:
      - postgres
      - redis

volumes:
  postgres_data:
```

---

## 테스트 전략

### 유닛 테스트

```bash
pytest tests/ -v
```

핵심 테스트 대상:

```python
# tests/test_ingestion/test_chunker.py

class TestSemanticChunker:
    def test_splits_by_heading(self):
        """헤딩 기준으로 올바르게 분리되는지"""
        md = "## 섹션1\n내용1\n## 섹션2\n내용2"
        chunks = SemanticChunker().chunk(md, title="테스트")
        assert len(chunks) == 2
        assert "섹션1" in chunks[0].heading_context
    
    def test_long_section_splits_further(self):
        """max_tokens 초과 시 문단 단위로 추가 분할"""
        md = "## 긴 섹션\n" + "\n\n".join(["문단" * 200] * 10)
        chunks = SemanticChunker(max_tokens=500).chunk(md, title="테스트")
        assert len(chunks) > 1
    
    def test_short_chunks_merged(self):
        """100토큰 미만 청크는 이전 청크에 병합"""
        md = "## A\n짧은\n## B\n이것도짧은"
        chunks = SemanticChunker(max_tokens=1000).chunk(md, title="테스트")
        # 두 짧은 섹션이 하나로 병합되어야 함
    
    def test_overlap_applied(self):
        """청크 간 20% overlap이 적용되는지"""
        md = "## A\n" + "내용A " * 200 + "\n## B\n" + "내용B " * 200
        chunks = SemanticChunker(max_tokens=300).chunk(md, title="테스트")
        if len(chunks) > 1:
            assert chunks[1].text.startswith("...")

    def test_korean_token_estimation(self):
        """한국어 토큰 추정이 합리적인지"""
        chunker = SemanticChunker()
        korean = "대한민국" * 50  # 200자 → ~400토큰
        assert 300 < chunker._estimate_tokens(korean) < 500


# tests/test_ingestion/test_normalizer.py

class TestNormalizer:
    def test_notion_event_normalized(self):
        """Notion 이벤트가 NormalizedDocument로 올바르게 변환되는지"""
    
    def test_github_event_normalized(self):
        """GitHub 이벤트가 NormalizedDocument로 올바르게 변환되는지"""
    
    def test_doc_id_format(self):
        """doc_id가 source_resourceId 형태인지"""


# tests/test_webhook/test_validators.py

class TestSignatureValidation:
    def test_valid_github_signature(self):
        """올바른 서명이 통과하는지"""
    
    def test_invalid_github_signature_rejected(self):
        """위조 서명이 거부되는지"""
    
    def test_empty_signature_rejected(self):
        """빈 서명이 거부되는지"""
```

### 검색 품질 테스트 (Golden Queries)

검색 품질을 정량적으로 측정하기 위한 테스트셋이다. 실제 서비스 운영 전에 반드시 만든다.

```json
// tests/golden_queries/queries.json
[
  {
    "query": "연체 프로세스가 어떻게 되지?",
    "expected_doc_ids": ["notion_abc123", "github_issue_repo_234"],
    "expected_keywords_in_answer": ["연체", "상환", "이자율"],
    "min_confidence": 0.7
  },
  {
    "query": "연체 이자율은 어떻게 계산해?",
    "expected_doc_ids": ["github_issue_repo_234"],
    "expected_keywords_in_answer": ["약정이율", "3%"],
    "min_confidence": 0.7
  },
  {
    "query": "비밀번호 변경 방법",
    "expected_doc_ids": [],
    "expect_no_result": true,
    "description": "인덱싱된 문서에 없는 주제 → 검색 결과 없음이 정상"
  }
]
```

평가 스크립트:

```bash
python scripts/eval_search.py --queries tests/golden_queries/queries.json

# 출력 예:
# Query 1: ✅ Hit@5=2/2, Confidence=0.85
# Query 2: ✅ Hit@5=1/1, Confidence=0.78
# Query 3: ✅ No results (expected)
# Overall: Recall@5=100%, Avg Confidence=0.81
```

### 통합 테스트

```bash
# Docker 환경에서 E2E 테스트
docker compose -f docker-compose.test.yml up --build --abort-on-container-exit
```

테스트 시나리오:
1. 테스트용 Notion 페이지 생성 → Webhook 발송 → 인덱싱 확인
2. 테스트용 GitHub 이슈 생성 → Webhook 발송 → 인덱싱 확인
3. 질의 → 해당 문서가 검색되는지 확인
4. 문서 업데이트 → 재인덱싱 → 질의 결과 반영 확인

---

## 모니터링

### 핵심 메트릭

```python
# 수집 메트릭
ingestion_events_total        # 소스별 수신 이벤트 수
ingestion_processing_seconds  # 이벤트 처리 시간
ingestion_errors_total        # 처리 실패 수
queue_depth                   # 큐에 대기 중인 이벤트 수

# 검색 메트릭
query_latency_seconds         # 질의 응답 시간 (목표: p95 < 5초)
query_confidence_score        # 평균 신뢰도 점수
query_no_results_ratio        # 검색 결과 없는 질의 비율
query_feedback_helpful_ratio  # 긍정 피드백 비율

# 비용 메트릭
embedding_api_calls_total     # 임베딩 API 호출 수
llm_api_tokens_total          # LLM 토큰 사용량
```

### 알람 기준

| 메트릭 | 임계값 | 심각도 |
|--------|--------|--------|
| queue_depth > 1000 | 처리 지연 | Warning |
| ingestion_errors_total 급증 | API 장애 가능 | Critical |
| query_latency p95 > 10s | 사용자 체감 저하 | Warning |
| query_no_results_ratio > 30% | 인덱싱 누락 또는 검색 품질 문제 | Warning |

### 로깅 구조

```python
import structlog

logger = structlog.get_logger()

# 수집 파이프라인
logger.info("ingestion.started", doc_id=doc_id, source=source)
logger.info("ingestion.completed", doc_id=doc_id, chunks=len(chunks), ms=elapsed)
logger.error("ingestion.failed", doc_id=doc_id, error=str(e))

# 질의 파이프라인
logger.info("query.received", query=question[:100])
logger.info("query.retrieved", query=question[:50], chunks=len(results), ms=retrieval_ms)
logger.info("query.completed", query=question[:50], confidence=conf, ms=total_ms)
```

---

## 장애 대응

### Webhook 유실 대응

Webhook은 본질적으로 at-most-once이다. 네트워크 장애나 서버 다운타임에 이벤트가 유실될 수 있다.

대응 방안: Fallback 폴링

```bash
# cron: 매시간 실행
0 * * * * python scripts/fallback_poll.py
```

```python
# scripts/fallback_poll.py
# 1. Notion: 최근 1시간 변경 페이지 조회 (database.query, filter: last_edited_time)
# 2. GitHub: 최근 1시간 변경 이슈 조회 (issues?since=)
# 3. 각 문서의 content_hash를 DB와 비교
# 4. 변경된 문서만 Ingestion 파이프라인에 전달
```

### 임베딩 API 장애

```python
from tenacity import retry, stop_after_attempt, wait_exponential, retry_if_exception_type

# 재시도 전략
@retry(
    stop=stop_after_attempt(3),
    wait=wait_exponential(multiplier=1, min=2, max=30),
    retry=retry_if_exception_type((APIError, TimeoutError)),
)
async def embed_with_retry(texts: list[str]) -> list[list[float]]:
    return await embedding_client.embed_texts(texts)

# 3회 실패 시 Dead Letter Queue에 보관
# DLQ의 이벤트는 API 복구 후 수동 또는 자동으로 재처리
```

### LLM API 장애

검색은 가능하지만 LLM 합성이 불가능한 상황.

```python
async def generate_with_fallback(question, chunks):
    try:
        return await synthesizer.generate(question, chunks)
    except (APIError, TimeoutError):
        # Fallback: 검색 결과만 반환
        return QueryResponse(
            answer="⚠️ AI 요약이 일시적으로 불가합니다. 아래 관련 문서를 직접 확인해 주세요.",
            confidence=0.0,
            sources=[...],  # 검색 결과는 그대로 제공
            metadata={"fallback": True}
        )
```

---

## 배포

### CI/CD 파이프라인

```yaml
# .github/workflows/deploy.yml

name: Deploy
on:
  push:
    branches: [main]

jobs:
  test:
    runs-on: ubuntu-latest
    services:
      postgres:
        image: pgvector/pgvector:pg16
        env:
          POSTGRES_DB: test_db
          POSTGRES_USER: test
          POSTGRES_PASSWORD: test
    steps:
      - uses: actions/checkout@v4
      - uses: actions/setup-python@v5
        with: { python-version: "3.13" }
      - run: pip install -e ".[dev]"
      - run: pytest tests/ -v --cov

  deploy:
    needs: test
    runs-on: ubuntu-latest
    steps:
      - uses: actions/checkout@v4
      # Docker build → ECR push → ECS deploy
      # 또는 Cloud Run deploy
```

### pyproject.toml

```toml
[project]
name = "knowledge-hub"
version = "0.1.0"
requires-python = ">=3.11"
dependencies = [
    "fastapi>=0.110",
    "uvicorn[standard]>=0.27",
    "sqlalchemy[asyncio]>=2.0",
    "asyncpg>=0.29",
    "pgvector>=0.3",
    "alembic>=1.13",
    "redis>=5.0",
    "openai>=1.0",
    "anthropic>=0.30",
    "httpx>=0.27",
    "pydantic-settings>=2.0",
    "structlog>=24.0",
]

[project.optional-dependencies]
dev = [
    "pytest>=8.0",
    "pytest-asyncio>=0.23",
    "pytest-cov>=4.0",
    "ruff>=0.3",
    "mypy>=1.8",
]

[tool.ruff]
target-version = "py311"
line-length = 100

[tool.pytest.ini_options]
asyncio_mode = "auto"
```

---

## 비용 관리

### 비용 절감 전략

1. **Debounce**: Notion 연속 이벤트 5분 윈도우로 임베딩 호출 90% 이상 감소
2. **Hash 비교**: 내용 변경 없는 업데이트 스킵
3. **응답 캐싱**: 동일/유사 질의의 응답을 Redis에 캐시 (TTL 1시간)
4. **배치 임베딩**: 단건 호출 대신 배치 처리로 API 오버헤드 감소
5. **토큰 예산**: LLM 프롬프트의 컨텍스트 크기 상한 설정

### 응답 캐싱 구현

```python
import hashlib
import json

async def cached_query(question: str, redis_client) -> QueryResponse | None:
    cache_key = f"query:{hashlib.md5(question.encode()).hexdigest()}"
    cached = await redis_client.get(cache_key)
    if cached:
        return QueryResponse(**json.loads(cached))
    return None

async def cache_response(question: str, response: QueryResponse, redis_client):
    cache_key = f"query:{hashlib.md5(question.encode()).hexdigest()}"
    await redis_client.setex(
        cache_key,
        3600,  # 1시간 TTL
        response.model_dump_json()
    )
```

주의: 문서가 업데이트되면 관련 캐시를 무효화해야 한다. 단순하게는 문서 업데이트 시 전체 캐시를 flush하고, 정교하게는 업데이트된 doc_id가 포함된 캐시만 무효화한다.
