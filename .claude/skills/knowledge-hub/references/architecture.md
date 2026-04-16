# Architecture Reference

## 시스템 전체 흐름

```
Event Sources (Notion, GitHub)
    │
    ▼
Webhook Gateway ── 서명 검증 ── 이벤트 필터링
    │
    ▼
Event Queue (Redis Streams)
    │
    ▼
Ingestion Worker ── Fetch ── Normalize ── Chunk ── Embed ── Store
    │
    ▼
Storage (PostgreSQL + pgvector)
    │
    ▼
Query API ── Retrieve ── Rerank ── LLM Synthesize ── Respond
    │
    ▼
Presentation (Web UI, Slack Bot, REST API)
```

## 아키텍처 결정 기록 (ADR)

### ADR-001: 이벤트 기반 수집 vs 폴링

**결정**: Webhook 기반 이벤트 수집 + Fallback 폴링

**근거**:
- Notion/GitHub 모두 Webhook 공식 지원
- 폴링 대비 지연이 짧고 불필요한 API 호출이 없음
- 단, Webhook은 유실 가능하므로 1시간 주기 폴링을 Fallback으로 운영

**Fallback 폴링 구현**:
```python
# scripts/fallback_poll.py — cron 또는 스케줄러로 1시간마다 실행
# Notion: database.query API로 최근 1시간 변경 문서 조회
# GitHub: issues?since= 파라미터로 최근 변경 이슈 조회
# 이미 처리된 문서는 content_hash 비교로 스킵
```

### ADR-002: 큐 도입

**결정**: Redis Streams

**근거**:
- Webhook은 3초 이내 응답 필요 → 처리를 분리해야 함
- Redis Streams는 consumer group, 메시지 ACK, 재처리를 지원
- 로컬 개발에서 Docker 한 줄로 실행 가능
- 규모가 커지면 SQS로 교체 — QueuePublisher 인터페이스만 구현하면 됨

**Consumer Group 설정**:
```python
# Stream: knowledge_hub_events
# Consumer Group: ingestion_workers
# 각 워커가 XREADGROUP으로 메시지를 가져감
# 처리 완료 시 XACK
# 5분 이상 ACK 안 된 메시지는 다른 워커가 XCLAIM으로 인수
```

### ADR-003: Vector DB 선택

**결정**: Phase 1은 pgvector, 규모 증가 시 Qdrant 전환

**근거**:
- pgvector는 별도 인프라 불필요 (PostgreSQL 확장)
- 10만 문서 이하에서 충분한 성능
- HNSW 인덱스로 ANN 검색 지원
- Qdrant 전환 시점: 벡터 검색 지연 > 100ms 또는 문서 수 > 10만

**pgvector 설정**:
```sql
CREATE EXTENSION IF NOT EXISTS vector;

-- HNSW 인덱스 (IVFFlat보다 검색 품질 우수, 빌드 느림)
CREATE INDEX ON chunks USING hnsw (embedding vector_cosine_ops)
WITH (m = 16, ef_construction = 200);
```

### ADR-004: 임베딩 모델 선택

**결정**: OpenAI text-embedding-3-small (1536차원)

**근거**:
- 비용 효율적 ($0.02 / 1M tokens)
- MTEB 벤치마크에서 한국어 성능 양호
- 차원 축소 옵션으로 저장 공간 최적화 가능
- 향후 multilingual-e5-large(self-host)로 교체 가능

**주의**: 모델을 변경하면 차원이 달라지므로 전체 re-embed 필요. 모델 변경은 마이그레이션 계획과 함께 진행한다.

### ADR-005: LLM 선택

**결정**: Claude Sonnet (Anthropic API)

**근거**:
- 한국어 이해·생성 품질 우수
- 200K 토큰 컨텍스트 윈도우 — 다수 청크 삽입 가능
- API 비용이 GPT-4o 대비 합리적
- Structured output 지원으로 응답 포맷 제어 용이

### ADR-006: 하이브리드 검색

**결정**: 벡터 검색(0.7) + 키워드 FTS(0.3) 가중 합산

**근거**:
- 벡터만: "연체율 14.9%" 같은 정확한 수치 검색에 약함
- 키워드만: "미납 처리 절차" ↔ "연체 프로세스" 동의어 매칭 불가
- 하이브리드가 두 약점을 상호 보완

**구현 방식**:
```python
# 1) 벡터 검색: pgvector cosine similarity → top-20
# 2) 키워드 검색: PostgreSQL ts_rank → top-20
# 3) RRF(Reciprocal Rank Fusion) 또는 가중 합산으로 통합
# 4) 통합 결과 top-20 → Re-ranker → top-5
```

## 배포 구성

### 로컬 개발 (docker-compose)

```yaml
services:
  postgres:
    image: pgvector/pgvector:pg16
    environment:
      POSTGRES_DB: knowledge_hub
      POSTGRES_USER: ${POSTGRES_USER:-khub}
      POSTGRES_PASSWORD: ${POSTGRES_PASSWORD:-khub_local}
    ports: ["5432:5432"]
    volumes: ["pgdata:/var/lib/postgresql/data"]

  redis:
    image: redis:7-alpine
    ports: ["6379:6379"]

  webhook:
    build: { context: webhook/ }
    command: uvicorn main:app --reload --host 0.0.0.0 --port 8001
    ports: ["8001:8001"]
    env_file: .env
    depends_on: [postgres, redis]

  ingestion:
    build: { context: ingestion/ }
    command: python -m main
    env_file: .env
    depends_on: [postgres, redis]

  query:
    build: { context: query/ }
    command: uvicorn main:app --reload --host 0.0.0.0 --port 8002
    ports: ["8002:8002"]
    env_file: .env
    depends_on: [postgres, redis]

volumes:
  pgdata:
```

### 프로덕션 (AWS 기준)

```
Event Sources (Notion, GitHub)
    │
    ▼
Webhook Service (ECS Fargate Task, Port 8001)
  → 서명 검증 → Event Queue (Redis Streams 또는 SQS)
    │
    ▼
Ingestion Service (ECS Fargate Task, Worker)
  → Event 소비 → Fetch → Normalize → Chunk → Embed → Store
    │
    ▼
Query Service (ECS Fargate Task, Port 8002 → ALB)
  → Vector 검색 → Re-rank → LLM Synthesize → Respond
    │
    ▼
Shared Infrastructure
  → RDS PostgreSQL 16 (pgvector 확장)
  → ElastiCache Redis (Cache, Queue)
  → S3 (Raw Content, Webhook payload)
  → CloudFront (정적 호스팅)
  → CloudWatch (메트릭, 로그, 알람)
```

#### 서비스별 독립 배포 단위

| 서비스 | 배포 방식 | 역할 |
|--------|---------|------|
| **webhook** | ECS Fargate Task (Port 8001) 또는 Lambda Function URL | Webhook 수신 → 서명 검증 → 이벤트 발행 |
| **ingestion** | ECS Fargate Task (Worker, 큐 소비) | 큐 이벤트 소비 → 데이터 처리 및 저장 (스케일 아웃 독립 가능) |
| **query** | ECS Fargate Task (Port 8002) → ALB | 검색 요청 처리 → 벡터 검색 → Re-rank → LLM Synthesize |
| **공유 인프라** | RDS PostgreSQL 16, ElastiCache Redis | 데이터 저장 및 캐싱 |
