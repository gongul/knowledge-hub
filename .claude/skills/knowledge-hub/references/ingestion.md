# Ingestion Pipeline Reference

## Webhook 수신

### 엔드포인트 설계

```python
# webhook/router.py

from datetime import datetime
from fastapi import APIRouter, Request, HTTPException, BackgroundTasks
from validators import verify_notion_signature, verify_github_signature
from publishers import publish_event
from config import settings

router = APIRouter(prefix="/webhooks")

@router.post("/notion")
async def notion_webhook(request: Request):
    body = await request.body()
    signature = request.headers.get("X-Notion-Signature", "")
    
    if not verify_notion_signature(body, signature):
        raise HTTPException(status_code=401, detail="Invalid signature")
    
    payload = await request.json()
    
    # Notion verification challenge 처리
    if payload.get("type") == "url_verification":
        return {"challenge": payload["challenge"]}
    
    event_type = payload.get("type")
    if event_type not in ("page.created", "page.updated", "page.deleted"):
        return {"status": "ignored"}
    
    await publish_event({
        "source": "notion",
        "event_type": event_type,
        "payload": payload,
        "received_at": datetime.utcnow().isoformat()
    })
    
    return {"status": "queued"}


@router.post("/github")
async def github_webhook(request: Request):
    body = await request.body()
    signature = request.headers.get("X-Hub-Signature-256", "")
    
    if not verify_github_signature(body, signature):
        raise HTTPException(status_code=401, detail="Invalid signature")
    
    event_type = request.headers.get("X-GitHub-Event")
    payload = await request.json()
    action = payload.get("action", "")
    
    allowed = {
        "issues": ["opened", "edited", "closed", "reopened"],
        "issue_comment": ["created", "edited"],
    }
    
    if event_type not in allowed or action not in allowed[event_type]:
        return {"status": "ignored"}
    
    await publish_event({
        "source": "github",
        "event_type": f"{event_type}.{action}",
        "payload": payload,
        "received_at": datetime.utcnow().isoformat()
    })
    
    return {"status": "queued"}
```

### 서명 검증

```python
# webhook/validators.py

import hmac
import hashlib
from config import settings

def verify_github_signature(body: bytes, signature: str) -> bool:
    if not signature.startswith("sha256="):
        return False
    expected = hmac.new(
        settings.github_webhook_secret.encode(),
        body,
        hashlib.sha256
    ).hexdigest()
    return hmac.compare_digest(f"sha256={expected}", signature)

def verify_notion_signature(body: bytes, signature: str) -> bool:
    expected = hmac.new(
        settings.notion_webhook_secret.encode(),
        body,
        hashlib.sha256
    ).hexdigest()
    return hmac.compare_digest(expected, signature)
```

서명 검증을 생략하면 외부에서 위조 이벤트를 주입하여 악의적인 콘텐츠를 인덱싱시킬 수 있다. 반드시 검증한다.

---

## 전처리 파이프라인

### 파이프라인 흐름

```
Event (from Queue)
  │
  ├─ [Debounce 체크] ─ 5분 내 동일 doc_id 이벤트 있으면 스킵
  │
  ├─ [Fetch] ─ 소스 API로 전문 가져오기
  │
  ├─ [Normalize] ─ NormalizedDocument로 변환
  │
  ├─ [Hash 비교] ─ content_hash 동일하면 스킵
  │
  ├─ [Chunk] ─ 의미 단위 분할 (헤딩 기반 + overlap)
  │
  ├─ [Embed] ─ 각 청크 임베딩 벡터 생성
  │
  ├─ [Tag] ─ 키워드·카테고리 자동 추출 (선택적)
  │
  └─ [Store] ─ 기존 청크 삭제 → 새 청크 upsert
```

### Notion Fetcher 구현 가이드

Notion API의 블록 구조는 중첩되므로 재귀 처리가 필요하다.

```python
# ingestion/fetchers/notion.py

from fetchers.base import BaseFetcher
from schemas import NormalizedDocument

class NotionFetcher(BaseFetcher):
    
    async def fetch(self, event_payload: dict) -> NormalizedDocument:
        page_id = event_payload["payload"]["data"]["id"]
        return await self.fetch_by_id(page_id)
    
    async def fetch_by_id(self, page_id: str) -> NormalizedDocument:
        # 1) 페이지 메타데이터 조회
        page = await self.client.pages.retrieve(page_id)
        
        # 2) 모든 블록을 재귀적으로 가져오기
        blocks = await self._fetch_all_blocks(page_id)
        
        # 3) 블록 → Markdown 변환
        markdown = self._blocks_to_markdown(blocks)
        
        # 4) 정규화 문서 생성
        return NormalizedDocument(
            doc_id=f"notion_{page_id}",
            source="notion",
            source_url=f"https://notion.so/{page_id.replace('-', '')}",
            title=self._extract_title(page),
            content_markdown=markdown,
            author=page.get("created_by", {}).get("name"),
            created_at=page["created_time"],
            updated_at=page["last_edited_time"],
            metadata={
                "notion_page_id": page_id,
                "parent_type": page["parent"]["type"],
            }
        )
    
    async def _fetch_all_blocks(self, block_id: str) -> list:
        """블록과 하위 블록을 재귀적으로 모두 가져온다."""
        blocks = []
        cursor = None
        while True:
            response = await self.client.blocks.children.list(
                block_id=block_id, start_cursor=cursor
            )
            for block in response["results"]:
                blocks.append(block)
                if block.get("has_children"):
                    children = await self._fetch_all_blocks(block["id"])
                    block["children"] = children
            if not response.get("has_more"):
                break
            cursor = response["next_cursor"]
        return blocks
    
    def _blocks_to_markdown(self, blocks: list, depth: int = 0) -> str:
        """Notion 블록 트리를 Markdown 문자열로 변환한다."""
        lines = []
        for block in blocks:
            block_type = block["type"]
            
            if block_type == "heading_1":
                text = self._rich_text_to_str(block["heading_1"]["rich_text"])
                lines.append(f"# {text}")
            elif block_type == "heading_2":
                text = self._rich_text_to_str(block["heading_2"]["rich_text"])
                lines.append(f"## {text}")
            elif block_type == "heading_3":
                text = self._rich_text_to_str(block["heading_3"]["rich_text"])
                lines.append(f"### {text}")
            elif block_type == "paragraph":
                text = self._rich_text_to_str(block["paragraph"]["rich_text"])
                lines.append(text)
            elif block_type == "bulleted_list_item":
                text = self._rich_text_to_str(block["bulleted_list_item"]["rich_text"])
                indent = "  " * depth
                lines.append(f"{indent}- {text}")
            elif block_type == "numbered_list_item":
                text = self._rich_text_to_str(block["numbered_list_item"]["rich_text"])
                indent = "  " * depth
                lines.append(f"{indent}1. {text}")
            elif block_type == "code":
                text = self._rich_text_to_str(block["code"]["rich_text"])
                lang = block["code"].get("language", "")
                lines.append(f"```{lang}\n{text}\n```")
            elif block_type == "toggle":
                text = self._rich_text_to_str(block["toggle"]["rich_text"])
                lines.append(f"<details><summary>{text}</summary>")
            elif block_type == "callout":
                text = self._rich_text_to_str(block["callout"]["rich_text"])
                lines.append(f"> {text}")
            elif block_type == "table":
                lines.append(self._table_to_markdown(block))
            # ... 기타 블록 타입 처리
            
            # 하위 블록 재귀 처리
            if "children" in block:
                child_md = self._blocks_to_markdown(block["children"], depth + 1)
                lines.append(child_md)
                if block_type == "toggle":
                    lines.append("</details>")
        
        return "\n\n".join(filter(None, lines))
```

### GitHub Fetcher 구현 가이드

GitHub 이슈는 본문이 이미 Markdown이므로 변환 불필요. 댓글도 함께 수집한다.

```python
# ingestion/fetchers/github.py

from fetchers.base import BaseFetcher
from schemas import NormalizedDocument

class GitHubFetcher(BaseFetcher):
    
    async def fetch(self, event_payload: dict) -> NormalizedDocument:
        issue = event_payload["payload"]["issue"]
        repo_full_name = event_payload["payload"]["repository"]["full_name"]
        return await self._build_document(issue, repo_full_name)
    
    async def fetch_by_id(self, resource_id: str) -> NormalizedDocument:
        # resource_id 형식: "owner/repo#123"
        repo, number = resource_id.rsplit("#", 1)
        issue = await self.client.rest.issues.get(
            owner=repo.split("/")[0],
            repo=repo.split("/")[1],
            issue_number=int(number)
        )
        return await self._build_document(issue, repo)
    
    async def _build_document(self, issue: dict, repo: str) -> NormalizedDocument:
        # 댓글도 함께 수집
        comments = await self._fetch_comments(repo, issue["number"])
        
        # 본문 + 댓글을 하나의 Markdown으로 결합
        parts = [
            f"# {issue['title']}",
            f"\n**Labels**: {', '.join(l['name'] for l in issue.get('labels', []))}",
            f"**State**: {issue['state']}",
            f"\n{issue.get('body', '')}",
        ]
        
        for comment in comments:
            parts.append(f"\n---\n**{comment['user']['login']}** ({comment['created_at']}):")
            parts.append(comment["body"])
        
        content = "\n\n".join(parts)
        
        return NormalizedDocument(
            doc_id=f"github_issue_{repo.replace('/', '_')}_{issue['number']}",
            source="github",
            source_url=issue["html_url"],
            title=f"#{issue['number']} {issue['title']}",
            content_markdown=content,
            author=issue["user"]["login"],
            tags=[l["name"] for l in issue.get("labels", [])],
            created_at=issue["created_at"],
            updated_at=issue["updated_at"],
            metadata={
                "repo": repo,
                "issue_number": issue["number"],
                "state": issue["state"],
                "labels": [l["name"] for l in issue.get("labels", [])],
                "milestone": issue.get("milestone", {}).get("title"),
            }
        )
```

### 청킹 (Chunker) 구현 가이드

```python
# ingestion/chunker.py

import re
from dataclasses import dataclass

@dataclass
class Chunk:
    text: str
    chunk_index: int
    heading_context: str     # 이 청크가 속한 섹션의 헤딩 경로 (예: "연체 > 이자 계산")

class SemanticChunker:
    def __init__(self, max_tokens: int = 1000, overlap_ratio: float = 0.2):
        self.max_tokens = max_tokens
        self.overlap_ratio = overlap_ratio
    
    def chunk(self, markdown: str, title: str = "") -> list[Chunk]:
        """Markdown을 의미 단위로 분할한다."""
        
        # 1단계: 헤딩 기준으로 섹션 분리
        sections = self._split_by_headings(markdown)
        
        chunks = []
        for heading_context, section_text in sections:
            # 제목 컨텍스트를 청크 앞에 추가 (검색 시 맥락 제공)
            context_prefix = f"[{title}] {heading_context}\n\n" if heading_context else f"[{title}]\n\n"
            
            # 2단계: 섹션이 max_tokens 초과하면 문단 단위 분할
            if self._estimate_tokens(section_text) > self.max_tokens:
                sub_chunks = self._split_by_paragraphs(section_text)
            else:
                sub_chunks = [section_text]
            
            # 3단계: 너무 짧은 청크는 이전 청크에 병합
            merged = self._merge_short_chunks(sub_chunks, min_tokens=100)
            
            # 4단계: overlap 적용
            for text in merged:
                full_text = context_prefix + text.strip()
                chunks.append(Chunk(
                    text=full_text,
                    chunk_index=len(chunks),
                    heading_context=heading_context,
                ))
        
        # 5단계: 청크 간 overlap 텍스트 추가
        chunks = self._apply_overlap(chunks)
        
        return chunks
    
    def _split_by_headings(self, markdown: str) -> list[tuple[str, str]]:
        """헤딩(##, ###)을 기준으로 분리. 각 튜플은 (헤딩 경로, 본문)."""
        pattern = r'^(#{1,3})\s+(.+)$'
        sections = []
        current_headings = []
        current_text_lines = []
        
        for line in markdown.split('\n'):
            match = re.match(pattern, line)
            if match:
                # 이전 섹션 저장
                if current_text_lines:
                    heading_path = " > ".join(current_headings) if current_headings else ""
                    sections.append((heading_path, '\n'.join(current_text_lines)))
                    current_text_lines = []
                
                level = len(match.group(1))
                heading_text = match.group(2)
                
                # 헤딩 스택 갱신
                current_headings = current_headings[:level - 1]
                current_headings.append(heading_text)
            else:
                current_text_lines.append(line)
        
        # 마지막 섹션
        if current_text_lines:
            heading_path = " > ".join(current_headings) if current_headings else ""
            sections.append((heading_path, '\n'.join(current_text_lines)))
        
        return sections
    
    def _estimate_tokens(self, text: str) -> int:
        """대략적인 토큰 수 추정. 한국어는 글자당 ~2토큰, 영어는 단어당 ~1.3토큰."""
        korean_chars = len(re.findall(r'[가-힣]', text))
        other_words = len(re.findall(r'[a-zA-Z]+', text))
        return korean_chars * 2 + int(other_words * 1.3)
    
    def _apply_overlap(self, chunks: list[Chunk]) -> list[Chunk]:
        """인접 청크 간 overlap 텍스트를 추가한다."""
        if len(chunks) <= 1:
            return chunks
        
        result = [chunks[0]]
        for i in range(1, len(chunks)):
            prev_text = chunks[i - 1].text
            overlap_size = int(len(prev_text) * self.overlap_ratio)
            overlap_text = prev_text[-overlap_size:]
            
            chunks[i].text = f"...{overlap_text}\n\n{chunks[i].text}"
            result.append(chunks[i])
        
        return result
```

왜 헤딩 기준 분할인가: "## 연체란?" 이라는 헤딩 아래의 내용은 하나의 의미 단위다. 고정 크기(예: 500자)로 자르면 "연체율은"에서 잘리고 다음 청크에 "14.9%이다"가 오는 식으로 정보가 파괴된다.

왜 heading_context를 청크에 포함하는가: 벡터 검색 시 "이자 계산"이라는 청크만으로는 이것이 연체 이자인지 정기예금 이자인지 알 수 없다. "연체 > 이자 계산"이라는 컨텍스트가 있으면 검색 정밀도가 향상된다.

### Debounce 구현

```python
# ingestion/worker.py

import asyncio
from datetime import datetime, timedelta
from models import Document, Chunk, IngestionLog
from database import get_session
from schemas import NormalizedDocument
from config import settings

class IngestionWorker:
    def __init__(self):
        self.debounce_window = timedelta(minutes=5)
        self._pending: dict[str, datetime] = {}  # doc_id → 마지막 이벤트 시각
    
    async def handle_event(self, event: dict):
        doc_id = self._extract_doc_id(event)
        now = datetime.utcnow()
        
        # debounce: 이전 이벤트로부터 5분 미만이면 타이머 리셋
        if doc_id in self._pending:
            self._pending[doc_id] = now
            return  # 기존 타이머가 처리할 것
        
        self._pending[doc_id] = now
        
        # 5분 후에 실제 처리 실행
        await asyncio.sleep(self.debounce_window.total_seconds())
        
        # 5분 동안 추가 이벤트가 없었으면 처리
        if self._pending.get(doc_id) == now:
            del self._pending[doc_id]
            await self._process(event)
```

Notion은 사용자가 타이핑할 때마다 자동저장되므로 한 번 편집에 수십 건의 webhook이 발생한다. debounce 없이 모두 처리하면 임베딩 API 비용과 DB 부하가 불필요하게 증가한다.

### 임베딩 생성

```python
# ingestion/embedder.py

from openai import AsyncOpenAI
from config import settings

class EmbeddingClient:
    def __init__(self):
        self.client = AsyncOpenAI(api_key=settings.openai_api_key)
        self.model = settings.embedding_model

    async def embed_texts(self, texts: list[str]) -> list[list[float]]:
        response = await self.client.embeddings.create(
            model=self.model,
            input=texts,
        )
        return [item.embedding for item in response.data]

    async def embed_query(self, query: str) -> list[float]:
        result = await self.embed_texts([query])
        return result[0]
```

배치 처리하는 이유: 임베딩 API는 요청당 최대 2048개 텍스트를 한 번에 처리할 수 있다. 청크를 하나씩 보내면 네트워크 오버헤드가 크고 rate limit에 빨리 도달한다.
