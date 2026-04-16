# Query Pipeline Reference

## 질의 처리 전체 흐름

```
사용자 질문 → Query API
  │
  ├─ [1] Query Understanding ─ 의도 분류, 키워드 추출, 필터 파싱
  ├─ [2] Hybrid Retrieval ─ 벡터 검색 + 키워드 FTS → top-20
  ├─ [3] Re-ranking ─ Cross-encoder로 top-20 → top-5
  ├─ [4] Context Assembly ─ 청크 + 출처 정보 조합
  ├─ [5] LLM Synthesis ─ 프롬프트 전송 → 답변 생성
  ├─ [6] Post-processing ─ 출처 번호 → URL 변환, 신뢰도 산출
  └─ [7] Logging ─ query_logs에 기록
```

## Query API 라우터

```python
# query/router.py

from fastapi import APIRouter
from pydantic import BaseModel
from retriever import HybridRetriever
from reranker import Reranker
from synthesizer import LLMSynthesizer
from config import settings

router = APIRouter()

class QueryRequest(BaseModel):
    question: str
    filters: dict | None = None   # {"source": "notion", "tags": ["연체"]}
    top_k: int = 5

class SourceInfo(BaseModel):
    title: str
    source: str
    url: str
    relevance_score: float
    snippet: str
    updated_at: str

class QueryResponse(BaseModel):
    answer: str
    confidence: float
    sources: list[SourceInfo]
    metadata: dict

@router.post("/query", response_model=QueryResponse)
async def query(req: QueryRequest):
    # 1. 하이브리드 검색
    retriever = HybridRetriever()
    candidates = await retriever.search(
        query=req.question,
        filters=req.filters,
        top_k=20,
    )
    
    # 2. Re-ranking (Phase 2에서 도입, Phase 1에서는 스킵)
    reranker = Reranker()
    ranked = await reranker.rerank(req.question, candidates, top_k=req.top_k)
    
    # 3. LLM 합성
    synthesizer = LLMSynthesizer()
    result = await synthesizer.generate(req.question, ranked)
    
    # 4. 로깅
    await log_query(req.question, ranked, result)
    
    return result
```

## 하이브리드 검색 (Retriever)

```python
# query/retriever.py

from sqlalchemy import text
from database import get_session    # query 서비스 내부
from config import settings
from embedder import EmbeddingClient

class HybridRetriever:
    def __init__(self):
        self.embedder = EmbeddingClient()
        self.vector_weight = 0.7
        self.keyword_weight = 0.3
        self.similarity_threshold = 0.7
    
    async def search(
        self,
        query: str,
        filters: dict | None = None,
        top_k: int = 20,
    ) -> list[dict]:
        query_embedding = await self.embedder.embed_query(query)
        
        async with get_session() as session:
            # 벡터 검색
            vector_results = await self._vector_search(
                session, query_embedding, filters, top_k
            )
            
            # 키워드 검색
            keyword_results = await self._keyword_search(
                session, query, filters, top_k
            )
        
        # RRF(Reciprocal Rank Fusion)로 통합
        fused = self._reciprocal_rank_fusion(
            vector_results, keyword_results
        )
        
        return fused[:top_k]
    
    async def _vector_search(
        self, session, embedding: list[float], filters: dict | None, top_k: int
    ) -> list[dict]:
        """pgvector cosine similarity 검색"""
        
        filter_clause, filter_params = self._build_filter_clause(filters)
        
        query = text(f"""
            SELECT 
                c.id,
                c.text,
                c.doc_id,
                c.chunk_index,
                d.title,
                d.source,
                d.source_url,
                d.tags,
                d.updated_at,
                1 - (c.embedding <=> :embedding::vector) AS similarity
            FROM chunks c
            JOIN documents d ON c.doc_id = d.doc_id
            WHERE d.status = 'active'
              AND 1 - (c.embedding <=> :embedding::vector) > :threshold
              {filter_clause}
            ORDER BY c.embedding <=> :embedding::vector
            LIMIT :top_k
        """)
        
        params = {
            "embedding": str(embedding),
            "threshold": self.similarity_threshold,
            "top_k": top_k,
            **filter_params,
        }
        result = await session.execute(query, params)
        
        return [dict(row._mapping) for row in result]
    
    async def _keyword_search(
        self, session, query_text: str, filters: dict | None, top_k: int
    ) -> list[dict]:
        """PostgreSQL Full-Text Search"""
        
        filter_clause, filter_params = self._build_filter_clause(filters)
        
        # 한국어 검색을 위해 simple 설정 사용
        # 향후 mecab 기반 한국어 FTS 설정으로 교체 가능
        query = text(f"""
            SELECT 
                c.id,
                c.text,
                c.doc_id,
                c.chunk_index,
                d.title,
                d.source,
                d.source_url,
                d.tags,
                d.updated_at,
                ts_rank(
                    to_tsvector('simple', c.text),
                    plainto_tsquery('simple', :query)
                ) AS rank
            FROM chunks c
            JOIN documents d ON c.doc_id = d.doc_id
            WHERE d.status = 'active'
              AND to_tsvector('simple', c.text) @@ plainto_tsquery('simple', :query)
              {filter_clause}
            ORDER BY rank DESC
            LIMIT :top_k
        """)
        
        params = {
            "query": query_text,
            "top_k": top_k,
            **filter_params,
        }
        result = await session.execute(query, params)
        
        return [dict(row._mapping) for row in result]
    
    def _reciprocal_rank_fusion(
        self, 
        vector_results: list[dict],
        keyword_results: list[dict],
        k: int = 60,
    ) -> list[dict]:
        """
        RRF: 각 결과의 순위를 기반으로 점수를 합산한다.
        score = Σ 1/(k + rank_i)
        k=60이 일반적으로 사용되는 값이다.
        """
        scores: dict[str, float] = {}
        result_map: dict[str, dict] = {}
        
        for rank, item in enumerate(vector_results):
            chunk_id = item["id"]
            scores[chunk_id] = scores.get(chunk_id, 0) + self.vector_weight / (k + rank)
            result_map[chunk_id] = item
        
        for rank, item in enumerate(keyword_results):
            chunk_id = item["id"]
            scores[chunk_id] = scores.get(chunk_id, 0) + self.keyword_weight / (k + rank)
            if chunk_id not in result_map:
                result_map[chunk_id] = item
        
        sorted_ids = sorted(scores.keys(), key=lambda x: scores[x], reverse=True)
        
        results = []
        for chunk_id in sorted_ids:
            item = result_map[chunk_id]
            item["rrf_score"] = scores[chunk_id]
            results.append(item)
        
        return results
    
    def _build_filter_clause(self, filters: dict | None) -> tuple[str, dict]:
        """Returns (SQL clause string, params dict) for use with sqlalchemy text()."""
        if not filters:
            return "", {}
        clauses = []
        params = {}
        if source := filters.get("source"):
            clauses.append("AND d.source = :filter_source")
            params["filter_source"] = source
        if "tags" in filters:
            tags = filters["tags"]
            clauses.append("AND d.tags && :filter_tags")
            params["filter_tags"] = tags
        if after := filters.get("after"):
            clauses.append("AND d.updated_at >= :filter_after")
            params["filter_after"] = after
        return " ".join(clauses), params
```

왜 RRF를 사용하는가: 단순 가중 합산(0.7 * vector_score + 0.3 * keyword_rank)은 두 점수의 스케일이 다르면 한쪽이 지배한다. RRF는 순위만 사용하므로 스케일 무관하게 안정적으로 동작한다.

## 임베딩 클라이언트 (Embedder)

```python
# query/embedder.py

from openai import AsyncOpenAI
from config import settings

class EmbeddingClient:
    def __init__(self):
        self.client = AsyncOpenAI(api_key=settings.openai_api_key)
        self.model = settings.embedding_model

    async def embed_query(self, query: str) -> list[float]:
        response = await self.client.embeddings.create(
            model=self.model,
            input=[query],
        )
        return response.data[0].embedding
```

## Re-ranker

```python
# query/reranker.py

class Reranker:
    """
    Phase 1: 패스스루 (re-ranking 없이 기존 순위 유지)
    Phase 2: Cohere Rerank API 또는 cross-encoder 모델 사용
    """
    
    async def rerank(
        self, 
        query: str, 
        candidates: list[dict], 
        top_k: int = 5,
    ) -> list[dict]:
        # Phase 1: 단순 상위 k개 반환
        return candidates[:top_k]
        
        # Phase 2 (주석 해제하여 활성화):
        # return await self._cohere_rerank(query, candidates, top_k)
    
    async def _cohere_rerank(
        self, query: str, candidates: list[dict], top_k: int
    ) -> list[dict]:
        """Cohere Rerank API를 사용한 재순위화"""
        import cohere
        co = cohere.AsyncClient()
        
        documents = [c["text"] for c in candidates]
        response = await co.rerank(
            model="rerank-multilingual-v3.0",  # 한국어 지원
            query=query,
            documents=documents,
            top_n=top_k,
        )
        
        reranked = []
        for item in response.results:
            candidate = candidates[item.index]
            candidate["rerank_score"] = item.relevance_score
            reranked.append(candidate)
        
        return reranked
```

Re-ranker를 인터페이스로 분리하는 이유: Phase 1에서는 비용을 아끼기 위해 생략하지만, Phase 2에서 품질이 필요할 때 코드 변경 없이 구현체만 교체할 수 있다.

## LLM 합성 (Synthesizer)

```python
# query/synthesizer.py

from pathlib import Path
import anthropic
from config import settings
from router import QueryResponse, SourceInfo

class LLMSynthesizer:
    def __init__(self):
        self.client = anthropic.AsyncAnthropic(api_key=settings.anthropic_api_key)
    
    async def generate(
        self, 
        question: str, 
        context_chunks: list[dict],
    ) -> QueryResponse:
        # 컨텍스트 조합
        context_text = self._build_context(context_chunks)
        
        # 시스템 프롬프트
        system_prompt = self._load_prompt("system.txt")
        
        # 질의 프롬프트
        user_prompt = self._load_prompt("query.txt").format(
            context=context_text,
            question=question,
        )
        
        # LLM 호출
        response = await self.client.messages.create(
            model=settings.llm_model,
            max_tokens=2000,
            system=system_prompt,
            messages=[{"role": "user", "content": user_prompt}],
        )
        
        answer_text = response.content[0].text
        
        # 출처 번호 → URL 변환
        answer_with_links = self._resolve_source_refs(answer_text, context_chunks)
        
        # 신뢰도 산출
        confidence = self._calculate_confidence(context_chunks)
        
        # 소스 정보 구성
        sources = [
            SourceInfo(
                title=chunk["title"],
                source=chunk["source"],
                url=chunk["source_url"],
                relevance_score=chunk.get("rrf_score", 0),
                snippet=chunk["text"][:200],
                updated_at=str(chunk["updated_at"]),
            )
            for chunk in context_chunks
        ]
        
        return QueryResponse(
            answer=answer_with_links,
            confidence=confidence,
            sources=sources,
            metadata={
                "model_used": settings.llm_model,
                "chunks_used": len(context_chunks),
            }
        )
    
    def _build_context(self, chunks: list[dict]) -> str:
        """검색된 청크를 LLM 프롬프트용 컨텍스트로 조합"""
        parts = []
        for i, chunk in enumerate(chunks, 1):
            source_label = "Notion" if chunk["source"] == "notion" else "GitHub"
            parts.append(
                f'[{i}] ({source_label}: "{chunk["title"]}", {chunk["updated_at"]:%Y-%m-%d})\n'
                f'{chunk["text"]}'
            )
        return "\n\n---\n\n".join(parts)
    
    def _calculate_confidence(self, chunks: list[dict]) -> float:
        """검색 결과의 유사도 점수 기반 신뢰도"""
        if not chunks:
            return 0.0
        scores = [c.get("similarity", c.get("rrf_score", 0)) for c in chunks]
        avg = sum(scores) / len(scores)
        return round(min(avg, 1.0), 2)
    
    def _resolve_source_refs(self, text: str, chunks: list[dict]) -> str:
        """[1], [2] 등의 출처 번호는 유지 — 프론트엔드에서 링크로 변환"""
        return text
    
    def _load_prompt(self, filename: str) -> str:
        prompt_dir = Path(__file__).parent / "prompts"
        return (prompt_dir / filename).read_text()
```

## 프롬프트 템플릿

### system.txt

```
당신은 팀의 내부 지식 도우미입니다.
아래 [컨텍스트]에 제공된 문서 청크들만을 근거로 질문에 답변하세요.

규칙:
1. 컨텍스트에 없는 내용은 절대 생성하지 마세요. "관련 문서를 찾지 못했습니다"라고 답하세요.
2. 각 주장의 출처를 [1], [2] 형태로 표기하세요. 여러 출처에서 나온 내용은 [1][3]처럼 병기하세요.
3. 여러 문서에 걸친 내용이면 종합하여 답변하되, 각 부분의 출처를 명확히 하세요.
4. 문서 간 내용이 상충하면 "문서 간 차이가 있습니다"라고 명시하고, 최신 문서를 우선 참고하도록 안내하세요.
5. 답변 마지막에 "📎 참고 문서" 섹션을 추가하세요.
6. 한국어로 답변하세요.
```

### query.txt

```
[컨텍스트]
{context}

[질문]
{question}
```

프롬프트 설계 의도:
- "컨텍스트에 없는 내용은 절대 생성하지 마세요"가 hallucination 방지의 핵심이다
- 출처 번호 표기를 강제하여 답변의 근거를 추적 가능하게 한다
- 상충 처리 규칙을 명시하여 모순된 정보에 대한 혼란을 방지한다
- 프롬프트를 파일로 분리하여 코드 배포 없이 프롬프트 실험이 가능하다

## Edge Case 처리

### 검색 결과 없음

```python
if not context_chunks:
    return QueryResponse(
        answer="관련 문서를 찾지 못했습니다. 다른 키워드로 시도하거나 Notion/GitHub에서 직접 검색해 보세요.",
        confidence=0.0,
        sources=[],
        metadata={"model_used": "none", "chunks_used": 0}
    )
```

### 낮은 신뢰도 경고

```python
if confidence < 0.5:
    answer = f"⚠️ 관련성이 높은 문서를 충분히 찾지 못했습니다. 아래 내용은 참고용으로만 활용하세요.\n\n{answer}"
```

### 오래된 문서 경고

```python
from datetime import datetime, timedelta

for chunk in context_chunks:
    if chunk["updated_at"] < datetime.utcnow() - timedelta(days=180):
        answer += f"\n\n⚠️ 참고: [{chunk['title']}]은 6개월 이상 전에 작성되었습니다."
```

## 질의 로깅

```python
from database import get_session
from models import QueryLog

async def log_query(question: str, chunks: list[dict], response: QueryResponse):
    async with get_session() as session:
        log = QueryLog(
            query_text=question,
            retrieved_doc_ids=[c["doc_id"] for c in chunks],
            answer_text=response.answer,
            latency_ms=...,  # 요청 시작~완료 시간 측정
        )
        session.add(log)
        await session.commit()
```

Day 1부터 로깅해야 하는 이유: 실제 사용자가 어떤 질문을 하는지, 어떤 문서가 검색되는지, 검색 결과가 만족스러운지 모르면 개선 방향을 잡을 수 없다. query_logs는 검색 품질 평가와 시스템 개선의 원천 데이터이다.

## Phase 2: HyDE (Hypothetical Document Embeddings)

검색 품질이 부족할 때 도입한다. MVP에서는 구현하지 않는다.

```python
async def hyde_search(self, query: str) -> list[float]:
    """
    질의를 가상 답변으로 확장한 뒤, 가상 답변의 임베딩으로 검색한다.
    가상 답변은 실제 문서와 어휘·구조가 유사하므로 검색 품질이 향상된다.
    """
    # LLM에게 가상 답변 생성 요청
    hypothetical = await self.llm.generate(
        "다음 질문에 대한 상세한 답변을 작성하세요 (실제 정보가 아니어도 됩니다):\n"
        f"질문: {query}"
    )
    
    # 가상 답변의 임베딩으로 검색
    hyde_embedding = await self.embedder.embed_query(hypothetical)
    return hyde_embedding
```
