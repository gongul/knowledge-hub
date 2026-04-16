# Knowledge Hub — 시스템 설계 문서

> Notion 글·GitHub 이슈를 실시간으로 수집하고, LLM 기반 질의응답으로 팀 지식을 즉시 검색·참조할 수 있는 시스템

---

## 1. 프로젝트 개요

### 1.1 해결하려는 문제

팀 지식이 Notion과 GitHub에 분산되어 있어, "연체 계산율이 어떻게 되더라?" 같은 질문에 답하려면 여러 도구를 직접 뒤져야 한다. 이 시스템은 해당 소스들의 변경 이벤트를 실시간으로 수집·색인하고, 자연어 질의만으로 관련 컨텍스트와 원본 링크를 즉시 제공한다.

### 1.2 핵심 시나리오

```
사용자: "연체 프로세스가 어떻게 되지?"

시스템:
  1. 질문을 임베딩으로 변환
  2. 벡터 DB에서 유사도 높은 청크 검색
  3. 검색된 청크 + 질문을 LLM에 전달
  4. LLM이 답변 생성 + 출처 링크 첨부
```

---

## 2. 전체 아키텍처

### 2.1 아키텍처 개요도 (텍스트)

```
┌─────────────────────────────────────────────────────────────────────┐
│                        Event Sources                                │
│   ┌──────────┐          ┌──────────┐          ┌──────────────┐      │
│   │  Notion  │          │  GitHub  │          │  (확장 소스)  │      │
│   │ Webhook  │          │ Webhook  │          │  Slack 등    │      │
│   └────┬─────┘          └────┬─────┘          └──────┬───────┘      │
└────────┼─────────────────────┼───────────────────────┼──────────────┘
         │                     │                       │
         ▼                     ▼                       ▼
┌─────────────────────────────────────────────────────────────────────┐
│                      Ingestion Layer                                │
│  ┌──────────────┐  ┌──────────────┐  ┌────────────────────────┐     │
│  │ Webhook API  │→ │ Event Queue  │→ │ Ingestion Worker       │     │
│  │ (수신·검증)  │  │ (SQS/Redis)  │  │ (fetch → chunk → embed)│     │
│  └──────────────┘  └──────────────┘  └────────────────────────┘     │
└─────────────────────────────────────────────────────────────────────┘
         │
         ▼
┌─────────────────────────────────────────────────────────────────────┐
│                       Storage Layer                                 │
│  ┌────────────────┐  ┌────────────────┐  ┌──────────────────┐       │
│  │  Vector DB     │  │  Metadata DB   │  │  Raw Store       │       │
│  │ (Qdrant /      │  │ (PostgreSQL)   │  │ (S3 / 로컬)     │       │
│  │  Pinecone)     │  │                │  │                  │       │
│  └────────────────┘  └────────────────┘  └──────────────────┘       │
└─────────────────────────────────────────────────────────────────────┘
         │
         ▼
┌─────────────────────────────────────────────────────────────────────┐
│                        Query Layer                                  │
│  ┌──────────────┐  ┌──────────────┐  ┌──────────────────────┐       │
│  │ Query API    │→ │ Retriever    │→ │ LLM Synthesizer      │       │
│  │ (사용자 질의)│  │ (검색·리랭킹)│  │ (답변 생성 + 출처)   │       │
│  └──────────────┘  └──────────────┘  └──────────────────────┘       │
└─────────────────────────────────────────────────────────────────────┘
         │
         ▼
┌─────────────────────────────────────────────────────────────────────┐
│                      Presentation Layer                             │
│  ┌──────────────┐  ┌──────────────┐  ┌──────────────────────┐       │
│  │ Web UI       │  │ Slack Bot    │  │ API (외부 연동)      │       │
│  └──────────────┘  └──────────────┘  └──────────────────────┘       │
└─────────────────────────────────────────────────────────────────────┘
```

### 2.2 아키텍처 결정 근거

**이벤트 기반(Event-Driven) 선택 이유**: Notion/GitHub 모두 Webhook을 공식 지원하므로 폴링 대비 지연이 짧고 불필요한 API 호출이 없다. 소스가 추가되어도 Webhook 수신부만 붙이면 되어 확장이 쉽다.

**큐(Queue) 도입 이유**: Webhook은 재시도 제한이 있고 트래픽이 갑자기 몰릴 수 있다. 큐를 두면 수신과 처리를 분리하여 Webhook에 즉시 200 응답을 보내면서 뒤에서 천천히 처리할 수 있다. 장애 시 메시지가 보존되어 데이터 유실을 방지한다.

**검색 전략 — Hybrid(벡터 + 키워드)**: 벡터 검색만으로는 정확한 용어("연체율 14.9%")를 놓칠 수 있고, 키워드 검색만으로는 의미적 유사성("연체 프로세스" ↔ "미납 처리 절차")을 잡지 못한다. 둘을 조합하면 재현율과 정밀도를 동시에 확보한다.

---

## 3. 전처리 설계

### 3.1 이벤트 수신

```
Notion Webhook ─→ POST /webhooks/notion ─→ 서명 검증 ─→ Event Queue
GitHub Webhook ─→ POST /webhooks/github ─→ 서명 검증 ─→ Event Queue
```

**서명 검증**: 반드시 수행한다. GitHub은 `X-Hub-Signature-256` 헤더의 HMAC-SHA256을, Notion은 요청 body의 서명을 검증한다. 이를 생략하면 외부에서 위조 이벤트를 주입할 수 있다.

**이벤트 필터링**: 모든 이벤트를 처리하면 낭비이므로, 의미 있는 이벤트만 큐에 넣는다.

| 소스 | 수신 이벤트 | 비고 |
|------|-----------|------|
| Notion | page.created, page.updated, page.deleted | 댓글은 선택적 |
| GitHub | issues.opened, issues.edited, issues.closed, issue_comment.created | PR은 향후 확장 |

### 3.2 원본 콘텐츠 Fetching

Webhook payload에는 보통 콘텐츠 전문이 없다(특히 Notion). 따라서 이벤트 수신 후 각 소스의 API를 호출해 전문을 가져와야 한다.

**Notion**: Notion API의 `blocks.children.list`를 재귀 호출하여 모든 블록을 가져온 뒤 Markdown으로 변환한다. Notion 블록 구조는 중첩될 수 있으므로(토글, 컬럼 등) 재귀 처리가 필수이다.

**GitHub**: REST API로 이슈 본문(`body`)과 댓글(`comments`)을 가져온다. 이슈 본문은 이미 Markdown이므로 변환이 불필요하다.

### 3.3 콘텐츠 정규화

서로 다른 소스의 콘텐츠를 하나의 표준 포맷으로 변환한다. 이렇게 해야 이후 청킹·임베딩 파이프라인이 소스를 몰라도 동작한다.

```json
{
  "doc_id": "notion_page_abc123",
  "source": "notion",
  "source_url": "https://notion.so/...",
  "title": "연체 프로세스 정의",
  "content_markdown": "## 연체란?\n연체란 대출 상환일로부터...",
  "author": "홍길동",
  "tags": ["연체", "대출", "프로세스"],
  "created_at": "2026-01-15T09:00:00Z",
  "updated_at": "2026-04-10T14:30:00Z",
  "metadata": {
    "notion_page_id": "abc123",
    "notion_database_id": "db456",
    "status": "published"
  }
}
```

**정규화 이유**: 소스별 데이터 구조가 완전히 다르다. Notion은 블록 트리, GitHub은 Markdown + 라벨/마일스톤 등. 정규화하지 않으면 이후 모든 처리 단계에서 소스별 분기가 필요해져 유지보수가 기하급수적으로 복잡해진다.

### 3.4 청킹(Chunking) 전략

임베딩 모델의 토큰 제한(보통 512~8192 토큰)과 검색 정밀도를 위해 문서를 적절한 크기로 분할한다.

**전략: Semantic Chunking (의미 단위 분할)**

1. Markdown 헤딩(`##`, `###`)을 기준으로 1차 분할 — 자연스러운 주제 경계
2. 1차 분할 결과가 너무 길면(> 1000 토큰) 문단 단위로 2차 분할
3. 각 청크에 20% overlap을 적용 — 경계에 걸친 정보 유실 방지
4. 청크가 너무 짧으면(< 100 토큰) 이전 청크에 병합 — 의미 없는 파편 방지

**고정 크기(Fixed-size) 대신 의미 단위를 선택한 이유**: 고정 크기 분할은 "연체율은"에서 잘리고 다음 청크에 "14.9%이다"가 오는 식으로 정보가 파괴된다. 헤딩 기준 분할은 하나의 주제가 하나의 청크에 온전히 담길 가능성이 높다.

**Overlap을 두는 이유**: 청크 경계에서 앞 청크의 결론과 뒷 청크의 전제가 함께 있어야 의미가 통하는 경우가 많다. 20% overlap은 실험적으로 검색 품질과 저장 비용 사이 균형점으로 알려져 있다.

### 3.5 임베딩 생성

각 청크를 벡터로 변환한다.

**모델 선택**: OpenAI `text-embedding-3-small` (1536차원) 또는 `text-embedding-3-large` (3072차원)

| 고려사항 | text-embedding-3-small | text-embedding-3-large |
|---------|----------------------|----------------------|
| 비용 | 저렴 | 약 6배 비쌈 |
| 성능 | 대부분 충분 | 미세하게 우수 |
| 차원 | 1536 | 3072 |
| 권장 | MVP·비용 민감 | 높은 정밀도 필요 |

**한국어 특성 고려**: 한국어 콘텐츠가 주라면 `multilingual-e5-large`나 `bge-m3` 같은 다국어 모델도 검토한다. OpenAI 모델은 한국어도 잘 처리하지만, 오픈소스 다국어 모델은 비용 없이 self-host 가능하다는 장점이 있다.

### 3.6 태그·메타데이터 자동 추출

LLM을 활용하여 문서에서 키워드와 카테고리를 자동 추출한다.

```
Input:  정규화된 문서
Prompt: "다음 문서에서 핵심 키워드 5개와 카테고리를 추출해주세요."
Output: { "keywords": ["연체", "이자율", "상환"], "category": "금융/대출" }
```

**자동 추출 이유**: 수동 태깅은 빠르게 무너진다. 아무도 안 하거나 기준이 달라진다. LLM 기반 추출은 일관성을 보장하고, 이후 필터링 검색에 활용된다. 비용이 부담되면 규칙 기반(정규식 + TF-IDF) 추출로 대체할 수 있다.

### 3.7 변경 감지 및 중복 처리

같은 문서의 업데이트 이벤트가 반복적으로 들어온다. 매번 전체를 재처리하면 낭비이므로:

1. **콘텐츠 해시 비교**: 기존 저장된 해시와 비교하여 실제 내용 변경이 있을 때만 재처리
2. **Debounce**: 짧은 시간 내 연속 업데이트는 마지막 이벤트만 처리 (5분 윈도우)
3. **업데이트 시**: 해당 doc_id의 기존 청크·벡터를 모두 삭제 후 재생성 (upsert 패턴)

**이유**: Notion 자동저장 특성상 한 번 편집에 수십 건의 이벤트가 발생한다. Debounce 없이 모두 처리하면 API 비용(임베딩)과 DB 부하가 불필요하게 증가한다.

---

## 4. 저장 설계

### 4.1 저장소 구성

세 가지 저장소를 두는 이유는 각각의 역할이 다르기 때문이다.

```
┌───────────────────────────────────────────────────────────────┐
│                     Storage Layer                             │
│                                                               │
│  ┌─────────────┐  ┌──────────────┐  ┌──────────────────┐      │
│  │ Vector DB   │  │ Metadata DB  │  │ Raw Content      │      │
│  │             │  │              │  │ Store             │      │
│  │ "의미 검색" │  │ "필터·관리"  │  │ "원본 보존"      │      │
│  │             │  │              │  │                   │      │
│  │ - 청크 벡터 │  │ - 문서 정보  │  │ - 원본 Markdown  │      │
│  │ - 청크 텍스트│  │ - 소스 링크  │  │ - Webhook 원본   │      │
│  │ - doc_id ref│  │ - 태그/상태  │  │ - 처리 이력      │      │
│  │             │  │ - 처리 이력  │  │                   │      │
│  └─────────────┘  └──────────────┘  └──────────────────┘      │
│                                                               │
│  Qdrant / Pinecone  PostgreSQL       S3 / 로컬 파일          │
└───────────────────────────────────────────────────────────────┘
```

### 4.2 Vector DB 스키마

```
Collection: knowledge_chunks

Fields:
  - id:          UUID (청크 고유 ID)
  - vector:      float[1536] (임베딩 벡터)
  - doc_id:      string (원본 문서 참조 ID)
  - chunk_index: integer (문서 내 청크 순서)
  - text:        string (청크 원문 — 검색 결과 표시용)
  - source:      string ("notion" | "github")
  - title:       string (문서 제목 — 필터링용)
  - tags:        string[] (키워드 태그 — 필터링용)
  - updated_at:  datetime
```

**Vector DB 선택 기준**:

| DB | 장점 | 단점 | 추천 상황 |
|-----|------|------|----------|
| Qdrant | 오픈소스, self-host 가능, 필터링 강력, 한국어 커뮤니티 | 직접 운영 부담 | 비용 최적화, 데이터 주권 중요 |
| Pinecone | 완전관리형, 운영 부담 없음 | 비용 높음, 벤더 종속 | 빠른 MVP, 운영 인력 부족 |
| pgvector | PostgreSQL 확장, 별도 DB 불필요 | 대규모 시 성능 한계 | 문서 수 10만 이하, 인프라 단순화 |

**권장**: 초기에는 **pgvector**(PostgreSQL 확장)로 시작하여 인프라를 단순화하고, 문서 수가 10만을 넘거나 검색 지연이 100ms를 초과하면 Qdrant로 마이그레이션한다.

### 4.3 Metadata DB 스키마 (PostgreSQL)

```sql
-- 정규화된 문서 메타데이터
CREATE TABLE documents (
    doc_id          TEXT PRIMARY KEY,          -- "notion_abc123" 또는 "github_issue_456"
    source          TEXT NOT NULL,             -- "notion" | "github"
    source_url      TEXT NOT NULL,             -- 원본 링크 (사용자에게 제공)
    title           TEXT NOT NULL,
    author          TEXT,
    tags            TEXT[],                    -- 자동 추출 키워드
    category        TEXT,                      -- 자동 분류 카테고리
    content_hash    TEXT NOT NULL,             -- 변경 감지용 SHA-256
    status          TEXT DEFAULT 'active',     -- active | archived | deleted
    created_at      TIMESTAMPTZ NOT NULL,
    updated_at      TIMESTAMPTZ NOT NULL,
    indexed_at      TIMESTAMPTZ NOT NULL,      -- 마지막 인덱싱 시점
    chunk_count     INTEGER NOT NULL DEFAULT 0
);

-- 처리 이력 (디버깅·감사 목적)
CREATE TABLE ingestion_logs (
    id              BIGSERIAL PRIMARY KEY,
    doc_id          TEXT REFERENCES documents(doc_id),
    event_type      TEXT NOT NULL,             -- "created" | "updated" | "deleted"
    source_event    JSONB NOT NULL,            -- 원본 Webhook payload
    processing_ms   INTEGER,                   -- 처리 소요 시간
    error           TEXT,                       -- 에러 발생 시 메시지
    created_at      TIMESTAMPTZ DEFAULT NOW()
);

-- 질의 이력 (품질 개선 피드백 루프)
CREATE TABLE query_logs (
    id              BIGSERIAL PRIMARY KEY,
    query_text      TEXT NOT NULL,
    retrieved_doc_ids TEXT[],                   -- 검색된 문서 목록
    answer_text     TEXT,
    feedback        TEXT,                       -- "helpful" | "not_helpful" | null
    latency_ms      INTEGER,
    created_at      TIMESTAMPTZ DEFAULT NOW()
);
```

**query_logs를 두는 이유**: 어떤 질문에 어떤 문서가 검색되었는지 추적하면, 검색 품질이 낮은 케이스를 발견하고 청킹 전략이나 임베딩 모델을 개선할 수 있다. 사용자 피드백("도움이 되었나요?")을 수집하면 자동화된 품질 지표를 만들 수 있다.

### 4.4 인덱스 전략

```sql
-- 메타데이터 기반 필터링 (소스, 태그 등)
CREATE INDEX idx_documents_source ON documents(source);
CREATE INDEX idx_documents_tags ON documents USING GIN(tags);
CREATE INDEX idx_documents_updated ON documents(updated_at DESC);
CREATE INDEX idx_documents_status ON documents(status);

-- Full-text search (하이브리드 검색의 키워드 부분)
ALTER TABLE documents ADD COLUMN content_tsv TSVECTOR;
CREATE INDEX idx_documents_fts ON documents USING GIN(content_tsv);
```

### 4.5 데이터 생명주기

| 상태 | 설명 | 보존 기간 |
|------|------|----------|
| active | 검색 대상 | 무기한 |
| archived | 소스에서 삭제됨, 검색 제외 | 90일 후 삭제 |
| deleted | 사용자 요청 삭제 | 즉시 벡터 삭제, 메타 30일 보존 |

**Soft Delete를 사용하는 이유**: Notion 페이지가 삭제되었다가 복원되는 경우가 있다. Hard Delete하면 복원 시 처음부터 재처리해야 한다.

---

## 5. 질의 처리

### 5.1 질의 처리 파이프라인

```
사용자 질문
    │
    ▼
[1] Query Understanding (질의 이해)
    │  - 의도 분류: 사실 질문 / 프로세스 질문 / 비교 질문
    │  - 키워드 추출
    │  - 필터 조건 파싱 ("지난달 Notion 글 중에서...")
    │
    ▼
[2] Query Expansion (질의 확장)
    │  - 동의어 추가: "연체" → ["연체", "미납", "overdue", "delinquency"]
    │  - HyDE: 가상 답변을 먼저 생성하여 임베딩 → 더 정확한 벡터 검색
    │
    ▼
[3] Hybrid Retrieval (하이브리드 검색)
    │  - 벡터 검색: 질의 임베딩 ↔ 청크 임베딩 코사인 유사도 (top-20)
    │  - 키워드 검색: PostgreSQL FTS로 정확한 용어 매칭 (top-20)
    │  - 메타데이터 필터: source, tags, date range 등 조건 적용
    │
    ▼
[4] Re-ranking (재순위화)
    │  - Cross-encoder 또는 Cohere Rerank로 top-20 → top-5 압축
    │  - 이유: 벡터 검색은 빠르지만 정밀도가 낮다.
    │          Re-ranker는 느리지만 query-document 쌍을 정밀 비교.
    │
    ▼
[5] Context Assembly (컨텍스트 조합)
    │  - 상위 5개 청크를 LLM 프롬프트에 삽입
    │  - 각 청크에 출처 정보(제목, URL) 태그 부착
    │  - 토큰 예산 내에서 최대한 많은 컨텍스트 포함
    │
    ▼
[6] LLM Synthesis (답변 생성)
    │  - Claude / GPT-4o 등에 프롬프트 전송
    │  - 지시: "제공된 컨텍스트만 사용하여 답변하고, 각 주장에 출처 번호 표기"
    │
    ▼
[7] Post-processing (후처리)
       - 출처 번호 → 실제 링크로 변환
       - 신뢰도 점수 부여 (검색 유사도 기반)
       - 응답 포맷팅
```

### 5.2 각 단계의 설계 근거

**[2] Query Expansion — HyDE(Hypothetical Document Embeddings)를 사용하는 이유**:
사용자 질문("연체 프로세스가 뭐야?")은 짧고 추상적이다. 이를 그대로 임베딩하면 문서 청크 벡터와의 유사도가 낮을 수 있다. HyDE는 LLM에게 "가상의 답변"을 먼저 생성하게 하고, 그 답변을 임베딩하여 검색한다. 가상 답변은 실제 문서와 어휘·구조가 유사하므로 검색 품질이 향상된다.

```
질문: "연체 프로세스가 뭐야?"
HyDE 가상답변: "연체 프로세스란 대출금 상환이 기한 내에 이루어지지 않았을 때 
               시스템이 연체 상태를 판정하고, 연체 이자를 부과하며..."
→ 이 가상답변의 임베딩으로 검색 → 실제 연체 관련 문서와 높은 유사도
```

단, HyDE는 LLM 호출이 추가되므로 지연 시간이 늘어난다. MVP에서는 생략하고, 검색 품질이 부족할 때 도입한다.

**[4] Re-ranking을 별도로 두는 이유**:
벡터 검색(Bi-encoder)은 질의와 문서를 각각 독립적으로 임베딩하여 비교한다. 빠르지만 미묘한 의미 차이를 놓친다. Cross-encoder 방식의 Re-ranker는 질의와 문서를 하나의 입력으로 함께 넣어 정밀하게 관련성을 판단한다. 느리지만 정확하다. 따라서 벡터 검색으로 후보를 넓게 잡고(Recall 확보), Re-ranker로 좁히는(Precision 확보) 2단계 전략이 최적이다.

### 5.3 프롬프트 설계

```
System Prompt:
당신은 팀의 내부 지식 도우미입니다.
아래 [컨텍스트]에 제공된 문서 청크들만을 근거로 질문에 답변하세요.

규칙:
1. 컨텍스트에 없는 내용은 "관련 문서를 찾지 못했습니다"라고 답하세요.
2. 각 주장의 출처를 [1], [2] 형태로 표기하세요.
3. 여러 문서에 걸친 내용이면 종합하여 답변하세요.
4. 답변 마지막에 "참고 문서" 섹션을 추가하세요.

[컨텍스트]
[1] (Notion: "연체 프로세스 정의", 2026-01-15)
연체란 대출금 상환기일이 경과한 후에도 원리금을 상환하지 않은 상태를 말한다...

[2] (GitHub Issue #234: "연체 이자 계산 로직 수정", 2026-03-20)
연체 이자율은 약정이율 + 3%p로 적용하며...

[질문]
{사용자 질문}
```

**"컨텍스트에 없는 내용은 답하지 마라"를 명시하는 이유**: 이를 생략하면 LLM이 훈련 데이터에서 일반적인 지식을 끌어와 "그럴듯하지만 우리 팀 기준과 다른" 답변을 생성할 수 있다. 이른바 Hallucination을 구조적으로 방지하는 가장 중요한 장치이다.

### 5.4 검색 파라미터 튜닝

| 파라미터 | 기본값 | 근거 |
|---------|--------|------|
| 벡터 검색 top-k | 20 | Re-ranker 입력으로 충분한 후보 확보 |
| Re-rank 후 top-k | 5 | LLM 컨텍스트 윈도우 내에서 최대 정보 |
| 유사도 임계값 | 0.7 | 이하는 노이즈로 판단하여 제외 |
| 키워드 검색 가중치 | 0.3 | 하이브리드 점수 = 0.7 × 벡터 + 0.3 × 키워드 |

이 값들은 초기값이며, query_logs의 피드백 데이터를 기반으로 지속 조정한다.

---

## 6. 응답 형태

### 6.1 응답 구조

```json
{
  "answer": "연체 프로세스는 다음과 같이 진행됩니다...",
  "confidence": 0.87,
  "sources": [
    {
      "title": "연체 프로세스 정의",
      "source": "notion",
      "url": "https://notion.so/연체-프로세스-abc123",
      "relevance_score": 0.92,
      "snippet": "연체란 대출금 상환기일이 경과한 후에도...",
      "updated_at": "2026-01-15T09:00:00Z"
    },
    {
      "title": "#234 연체 이자 계산 로직 수정",
      "source": "github",
      "url": "https://github.com/org/repo/issues/234",
      "relevance_score": 0.85,
      "snippet": "연체 이자율은 약정이율 + 3%p로...",
      "updated_at": "2026-03-20T14:00:00Z"
    }
  ],
  "metadata": {
    "total_docs_searched": 1523,
    "retrieval_time_ms": 120,
    "generation_time_ms": 1800,
    "model_used": "claude-sonnet-4-20250514"
  }
}
```

### 6.2 응답 포맷 설계 근거

**confidence 점수를 포함하는 이유**: 사용자가 답변의 신뢰도를 판단할 수 있어야 한다. 검색된 청크의 유사도 점수 평균으로 산출한다. 0.7 미만이면 "관련 문서가 적어 정확도가 낮을 수 있습니다"라는 경고를 함께 표시한다.

**snippet을 포함하는 이유**: 사용자가 링크를 클릭하기 전에 해당 문서가 자신이 원하는 내용인지 빠르게 판단할 수 있다.

**metadata를 포함하는 이유**: 개발 및 운영 단계에서 성능 모니터링에 필수적이다. 프로덕션에서는 사용자에게 숨기되 로그로 기록한다.

### 6.3 응답 표시 예시 (사용자 UI)

```
💬 질문: 연체 프로세스가 어떻게 되지?

📝 답변:
연체 프로세스는 크게 3단계로 구성됩니다.

1단계 — 연체 판정: 상환기일 익일 00시에 시스템이 자동으로 연체 상태를 
부여합니다. [1]

2단계 — 연체 이자 부과: 약정이율에 3%p를 가산한 연체이율이 적용됩니다. [2]

3단계 — 독촉 프로세스: 연체 7일 차에 1차 안내, 30일 차에 2차 안내가 
발송됩니다. [1]

─────────────────────────────────
📎 참고 문서:
  [1] 연체 프로세스 정의 — Notion (2026.01.15)
      https://notion.so/연체-프로세스-abc123
  [2] #234 연체 이자 계산 로직 수정 — GitHub (2026.03.20)
      https://github.com/org/repo/issues/234

신뢰도: ●●●●○ 높음
```

### 6.4 Edge Case 응답 패턴

| 상황 | 응답 전략 |
|------|----------|
| 검색 결과 없음 | "관련 문서를 찾지 못했습니다. 다른 키워드로 시도하거나 Notion/GitHub에서 직접 검색해 보세요." |
| 검색 결과는 있지만 관련성 낮음 | "직접적으로 관련된 문서는 없지만, 유사한 주제의 문서를 찾았습니다:" + 낮은 신뢰도 표시 |
| 여러 문서가 상충 | "문서 간 내용 차이가 있습니다. [1]에서는 A라고 하고, [2]에서는 B라고 합니다. 최신 문서인 [2]를 우선 참고하세요." |
| 문서가 오래됨 | "참고: 이 문서는 6개월 이상 전에 작성되었습니다. 최신 정보를 확인해 주세요." |

---

## 7. 시스템 구성도

### 7.1 컴포넌트별 기술 스택

```
┌─ Webhook Gateway ─────────────────────────────────────┐
│  Runtime:  Node.js (Express) 또는 Python (FastAPI)     │
│  역할:     서명 검증, 이벤트 필터링, 큐 발행           │
│  배포:     Cloud Run / Lambda (이벤트성이므로 서버리스) │
└───────────────────────────────────────────────────────┘
        │
        ▼
┌─ Event Queue ─────────────────────────────────────────┐
│  선택지:  Redis Streams (단순) / SQS (관리형)          │
│  역할:    이벤트 버퍼링, 재처리 보장                   │
│  근거:    서버리스 환경에서도 안정적 전달 보장          │
└───────────────────────────────────────────────────────┘
        │
        ▼
┌─ Ingestion Worker ────────────────────────────────────┐
│  Runtime:  Python                                      │
│  역할:     콘텐츠 fetch → 정규화 → 청킹 → 임베딩      │
│  배포:     Cloud Run Jobs / ECS Task / K8s Job         │
│  의존성:   Notion SDK, GitHub API, 임베딩 API          │
└───────────────────────────────────────────────────────┘
        │
        ▼
┌─ Storage ─────────────────────────────────────────────┐
│  PostgreSQL + pgvector (통합) 또는                      │
│  PostgreSQL (메타) + Qdrant (벡터) 분리 구성           │
│  S3: 원본 콘텐츠·Webhook payload 보관                  │
└───────────────────────────────────────────────────────┘
        │
        ▼
┌─ Query API ───────────────────────────────────────────┐
│  Runtime:  Python (FastAPI)                            │
│  역할:    질의 접수 → 검색 → LLM 호출 → 응답 반환     │
│  배포:    Cloud Run / ECS Service (상시 가동)           │
│  의존성:  임베딩 API, LLM API, Vector DB               │
└───────────────────────────────────────────────────────┘
        │
        ▼
┌─ Presentation ────────────────────────────────────────┐
│  Web UI:   React / Next.js (채팅 인터페이스)           │
│  Slack Bot: Bolt SDK (팀 채널 연동)                    │
│  API:      REST / GraphQL (외부 시스템 연동)           │
└───────────────────────────────────────────────────────┘
```

### 7.2 기술 스택 선택 근거

| 결정 | 선택 | 근거 |
|------|------|------|
| 언어 | Python | LangChain/LlamaIndex 등 RAG 생태계가 가장 풍부. 임베딩·LLM SDK 지원 최고 |
| Webhook 서버 | FastAPI | 비동기 지원, 자동 문서화, 타입 검증. Express도 가능하나 Python 통일 |
| Vector DB | pgvector → Qdrant | 초기 인프라 단순화. 규모 커지면 전용 DB로 전환 |
| Metadata DB | PostgreSQL | 안정성, 확장성, pgvector 통합 가능 |
| Queue | Redis Streams | 단일 프로세스로도 운영 가능, SQS로 전환 용이 |
| LLM | Claude Sonnet | 한국어 성능 우수, 긴 컨텍스트 지원, API 비용 합리적 |
| 임베딩 | OpenAI text-embedding-3-small | 비용 효율적, 한국어 성능 양호. 필요시 다국어 모델로 교체 |
| 프레임워크 | LangChain 또는 직접 구현 | MVP는 LangChain으로 빠르게. 커스텀 필요 시 직접 구현 |

### 7.3 배포 아키텍처

```
[개발/MVP]
  로컬 Docker Compose
    ├── webhook-api (FastAPI)
    ├── worker (Python)
    ├── query-api (FastAPI)
    ├── postgres (+ pgvector)
    ├── redis
    └── web-ui (Next.js)

[프로덕션]
  Cloud Provider (AWS 기준)
    ├── API Gateway → Lambda (Webhook 수신)
    ├── SQS (이벤트 큐)
    ├── ECS Fargate (Ingestion Worker)
    ├── ECS Fargate (Query API)
    ├── RDS PostgreSQL (+ pgvector)
    ├── S3 (Raw Content Store)
    ├── CloudFront → S3 (Web UI)
    └── CloudWatch (모니터링)
```

---

## 8. 추가 고려사항

### 8.1 보안

| 항목 | 설계 |
|------|------|
| Webhook 인증 | 소스별 서명 검증 필수 |
| API 인증 | JWT 또는 API Key 기반 |
| 데이터 접근 제어 | Notion/GitHub의 권한 모델을 동기화하여 사용자가 볼 수 없는 문서는 검색 결과에서 제외 |
| 민감 정보 | PII 탐지 후 마스킹 처리, 또는 특정 태그("confidential") 문서는 인덱싱 제외 |
| LLM 데이터 | 외부 LLM API 사용 시 Zero Data Retention 정책 확인 |

**접근 제어가 중요한 이유**: Notion에 경영진만 볼 수 있는 페이지가 있는데 이것이 모든 직원에게 검색되면 정보 유출이다. 소스의 권한 체계를 존중해야 한다.

### 8.2 모니터링 및 관찰가능성(Observability)

```
[헬스체크]
  - Webhook 수신 성공률
  - Queue depth (처리 지연 감지)
  - 임베딩 API 응답 시간
  - LLM API 응답 시간 및 에러율

[품질 지표]
  - 검색 적중률 (질의 대비 관련 문서 비율)
  - 사용자 피드백 (helpful / not_helpful)
  - 평균 응답 시간 (목표: < 5초)
  - Hallucination 의심 비율 (출처 없는 답변 비율)

[비용 추적]
  - 임베딩 API 호출 횟수 / 비용
  - LLM API 토큰 사용량 / 비용
  - 인프라 비용 (DB, 컴퓨팅)
```

### 8.3 확장성 로드맵

```
Phase 1 (MVP, 2~3주):
  - Notion + GitHub 수집
  - 기본 벡터 검색 (pgvector)
  - 단일 LLM 질의응답
  - 간단한 Web UI

Phase 2 (개선, 1~2개월):
  - 하이브리드 검색 (벡터 + 키워드)
  - Re-ranking 도입
  - Slack Bot 연동
  - 사용자 피드백 루프

Phase 3 (고도화, 3~6개월):
  - 추가 소스 (Slack, Confluence, Google Docs)
  - 대화형 질의 (멀티턴: 후속 질문 처리)
  - 자동 요약 리포트 (주간 변경사항 정리)
  - 접근 제어 동기화
  - 전용 Vector DB(Qdrant) 전환
```

### 8.4 비용 예측 (월간, 문서 5,000건 기준)

| 항목 | 예상 비용 | 비고 |
|------|----------|------|
| 임베딩 (초기 인덱싱) | ~$5 | text-embedding-3-small, 1회성 |
| 임베딩 (일일 업데이트) | ~$0.5/월 | 하루 평균 50건 변경 가정 |
| LLM (질의응답) | ~$30/월 | 하루 100건 질의 × Sonnet 기준 |
| PostgreSQL (RDS) | ~$30/월 | db.t3.medium |
| 컴퓨팅 (Fargate) | ~$20/월 | Worker + Query API |
| 합계 | **~$85/월** | |

비용의 대부분은 LLM 질의응답이다. 캐싱(동일/유사 질의 결과 캐시)으로 30~50% 절감 가능하다.

### 8.5 테스트 전략

| 레벨 | 대상 | 방법 |
|------|------|------|
| Unit | 청킹 로직, 정규화 변환 | 다양한 Notion 블록 구조/GitHub 이슈 형태로 테스트 |
| Integration | Webhook → Queue → Worker | 실제 Notion/GitHub 테스트 페이지/이슈 생성 후 E2E |
| 검색 품질 | 검색 결과 관련성 | Golden set 질의 50개에 대한 기대 문서 매칭률 측정 |
| 부하 | 동시 Webhook/질의 처리 | k6/locust로 시뮬레이션 |

### 8.6 장애 대응

| 장애 유형 | 대응 |
|----------|------|
| Webhook 수신 실패 | Queue가 버퍼 역할. 일정 주기(1시간)로 최근 변경사항 폴링하는 Fallback Cron 운영 |
| 임베딩 API 장애 | 재시도 큐(DLQ)에 보관. API 복구 후 재처리 |
| LLM API 장애 | 검색 결과만 반환하는 Fallback 모드 ("LLM 요약은 일시적으로 불가합니다. 관련 문서:") |
| DB 장애 | 읽기 Replica 분리. 벡터 DB 장애 시 키워드 검색만으로 Fallback |

---

## 9. 디렉토리 구조 (참고)

세 서비스는 완전히 독립적으로 배포된다. 서비스 간 Python 임포트는 없다. `shared/` 패키지도 없다.

```
knowledge-hub/
├── docker-compose.yml
├── .env.example
├── pyproject.toml                # 루트: 개발 의존성(pytest, ruff, mypy)만
├── alembic/                      # DB 마이그레이션 (ingestion/models.py 기준)
│   └── versions/
│
├── webhook/                      # 독립 서비스 — Webhook 수신 (Port 8001)
│   ├── Dockerfile
│   ├── requirements.txt
│   ├── main.py                   # FastAPI 앱 + 라우터 등록
│   ├── config.py                 # webhook 전용 설정 (Redis URL, 시크릿)
│   ├── router.py                 # POST /webhooks/notion, /webhooks/github
│   ├── validators.py             # HMAC 서명 검증
│   └── publishers.py             # Redis Streams 발행
│                                 # ※ DB 접근 없음 — models.py 불필요
│
├── ingestion/                    # 독립 서비스 — 수집·전처리 Worker
│   ├── Dockerfile
│   ├── requirements.txt
│   ├── main.py                   # Worker 엔트리포인트
│   ├── config.py                 # ingestion 전용 설정
│   ├── models.py                 # SQLAlchemy ORM (Document, Chunk, IngestionLog)
│   ├── database.py               # 비동기 DB 세션
│   ├── schemas.py                # Pydantic 스키마 (NormalizedDocument)
│   ├── worker.py                 # 큐 소비 + 오케스트레이션
│   ├── fetchers/
│   │   ├── __init__.py
│   │   ├── base.py               # BaseFetcher ABC
│   │   ├── notion.py
│   │   └── github.py
│   ├── normalizer.py             # 정규화
│   ├── chunker.py                # 청킹
│   ├── embedder.py               # 임베딩
│   └── tagger.py                 # 태그 자동 추출
│
├── query/                        # 독립 서비스 — 질의 처리 API (Port 8002)
│   ├── Dockerfile
│   ├── requirements.txt
│   ├── main.py                   # FastAPI 앱 + 라우터 등록
│   ├── config.py                 # query 전용 설정
│   ├── models.py                 # SQLAlchemy ORM (동일 테이블, 독립 복사본)
│   ├── database.py               # 비동기 DB 세션
│   ├── router.py
│   ├── retriever.py              # 하이브리드 검색
│   ├── reranker.py               # 재순위화
│   ├── synthesizer.py            # LLM 답변 생성
│   ├── embedder.py               # 쿼리 임베딩
│   └── prompts/                  # 프롬프트 템플릿
│       ├── system.txt
│       └── query.txt
│
├── tests/
│   ├── conftest.py
│   ├── test_webhook/
│   ├── test_ingestion/
│   └── test_query/
│       └── golden_queries/       # 검색 품질 테스트셋
│
└── scripts/
    ├── init_db.py                # DB 초기화
    ├── backfill.py               # 기존 문서 일괄 수집
    └── eval_search.py            # 검색 품질 평가
```

**서비스 실행 방법 (로컬)**

```bash
# 각 서비스 디렉토리에서 실행 — PYTHONPATH 설정 불필요
cd webhook  && uvicorn main:app --reload --port 8001
cd ingestion && python -m main
cd query    && uvicorn main:app --reload --port 8002
```

**코드 중복 허용 원칙**: `models.py`, `database.py`가 `ingestion/`과 `query/`에 각각 존재한다. 두 서비스가 같은 DB 테이블을 보지만 각자의 관점(쓰기 vs 읽기)에서 정의하며, 의존성 없는 독립 배포가 더 중요하므로 이는 의도적 선택이다.

---

## 10. 핵심 설계 원칙 요약

1. **소스 무관 파이프라인**: 정규화 이후의 모든 처리(청킹, 임베딩, 검색)는 소스를 모른다. 새 소스 추가 시 fetcher + normalizer만 구현하면 된다.

2. **점진적 고도화**: pgvector → Qdrant, 단순 검색 → HyDE + Re-ranking. MVP로 빠르게 가치 검증 후 개선한다.

3. **관찰 가능성 우선**: query_logs와 피드백 루프를 Day 1부터 구축한다. 측정하지 않으면 개선할 수 없다.

4. **Hallucination 구조적 방지**: 프롬프트에서 "컨텍스트 밖 답변 금지"를 명시하고, 출처가 없는 답변은 자동 경고를 붙인다.

5. **비용 의식 설계**: 임베딩 debounce, 응답 캐싱, 모델 선택을 통해 비용을 통제한다.