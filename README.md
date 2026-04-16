# Knowledge Hub

Notion 글과 GitHub 이슈를 실시간으로 수집하고, LLM 기반 RAG(Retrieval-Augmented Generation) 파이프라인으로 팀 지식을 자연어 질의응답하는 시스템.

## 핵심 시나리오

```
사용자: "연체 프로세스가 어떻게 되지?"

시스템:
  1. 질문을 임베딩으로 변환
  2. 벡터 DB에서 유사도 높은 청크 검색 (하이브리드: 벡터 0.7 + 키워드 FTS 0.3)
  3. Re-ranking으로 상위 5개 압축
  4. LLM이 답변 생성 + 출처 링크 첨부
```

## 아키텍처

```
Notion/GitHub Webhooks
        │
        ▼
  ┌──────────┐     ┌──────────────┐     ┌──────────────────────┐
  │ webhook  │ ──▶ │ Redis Streams│ ──▶ │ ingestion (Worker)   │
  │ (8001)   │     └──────────────┘     │ fetch→chunk→embed    │
  └──────────┘                          └──────────┬───────────┘
                                                   │
                                                   ▼
                                        ┌──────────────────────┐
                                        │ PostgreSQL + pgvector │
                                        └──────────┬───────────┘
                                                   │
                                                   ▼
                                        ┌──────────────────────┐
                                        │ query (8002)         │
                                        │ search→rerank→LLM   │
                                        └──────────────────────┘
```

세 서비스(`webhook/`, `ingestion/`, `query/`)는 완전히 독립적이며, 서비스 간 Python 임포트는 없다.

## 기술 스택

| 레이어 | 기술 |
|--------|------|
| API 프레임워크 | FastAPI |
| 언어 | Python 3.13+ |
| DB | PostgreSQL 16 + pgvector |
| Queue | Redis Streams |
| 임베딩 | OpenAI text-embedding-3-small (1536d) |
| LLM | Claude Sonnet |
| ORM | SQLAlchemy 2.0 (async) + Alembic |

## 프로젝트 구조

```
knowledge-hub/
├── webhook/          # Webhook 수신 서비스 (Port 8001) — DB 접근 없음
├── ingestion/        # 수집·전처리 Worker — Alembic 마이그레이션 소스
├── query/            # 질의 처리 API (Port 8002)
├── alembic/          # DB 마이그레이션
├── tests/            # pytest 테스트
├── scripts/          # 유틸리티 스크립트
└── docs/             # 설계 문서
```

## 빠른 시작

### 사전 요구사항

- Python 3.13+
- Docker & Docker Compose
- Notion API key, GitHub token, OpenAI API key, Anthropic API key

### 인프라 실행

```bash
cp .env.example .env
# .env 파일에 API 키 설정

docker compose up -d postgres redis
```

### 서비스 실행 (로컬)

각 서비스 디렉토리에서 독립적으로 실행한다:

```bash
# Webhook 서비스
cd webhook && pip install -r requirements.txt
uvicorn main:app --reload --port 8001

# Ingestion Worker
cd ingestion && pip install -r requirements.txt
python -m main

# Query API
cd query && pip install -r requirements.txt
uvicorn main:app --reload --port 8002
```

### Docker Compose (전체)

```bash
docker compose up -d
```

### DB 마이그레이션

```bash
alembic upgrade head
```

## 테스트

```bash
# 의존성 설치
uv sync --extra dev

# 테스트용 인프라 시작 (로컬)
docker-compose -f docker-compose.test.yml up -d

# 단위 테스트
pytest webhook/tests/unit -v

# 통합 테스트
pytest webhook/tests/integration -v

# E2E 테스트
pytest tests/e2e -v
```

**테스트 상세**: [테스트 구조 설계](docs/superpowers/specs/2026-04-16-test-structure-design.md) 참조

## 개발 순서 (권장)

1. 프로젝트 초기화 — pyproject.toml, docker-compose.yml, .env.example
2. 데이터 모델 + DB — SQLAlchemy 모델, Alembic 마이그레이션, pgvector
3. Ingestion 파이프라인 — Fetcher → Normalizer → Chunker → Embedder
4. Query API — 벡터 검색 → LLM 합성 → 응답 포맷팅
5. Webhook 수신 + 큐 — 서명 검증, Redis Streams 연동
6. Web UI — Next.js 채팅 인터페이스

## 설계 문서

- [시스템 설계 문서](docs/design.md) — 전체 아키텍처, 설계 근거, 상세 스키마

## 라이선스

Private
