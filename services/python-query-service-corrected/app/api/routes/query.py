import asyncio
import logging
from urllib.parse import urlsplit, urlunsplit

import httpx
from fastapi import APIRouter, HTTPException
from pydantic import BaseModel, Field, field_validator

from app.schemas.query import QueryRequest
from app.services.go_forwarder import GO_SEARCH_URL
from app.services.query_understanding import SECTOR_BY_ID, SECTOR_CATALOG, understand_query
from app.services.go_forwarder import forward_analysis_to_go, forward_crawl_job_status
from app.services.ai_answer import create_ai_answer

router = APIRouter()
logger = logging.getLogger(__name__)
GO_BASE_URL = GO_SEARCH_URL.removesuffix("/api/v1/search")


class ExtractActionRequest(BaseModel):
    url: str = Field(min_length=8, max_length=2048)
    topic_id: str = Field(min_length=1, max_length=100)

    @field_validator("topic_id")
    @classmethod
    def topic_must_exist(cls, value: str) -> str:
        value = value.strip().lower()
        if value not in SECTOR_BY_ID:
            raise ValueError("Choose a destination topic from the topic list")
        return value


class CrawlActionRequest(BaseModel):
    url: str = Field(min_length=4, max_length=2048)
    topic_id: str = Field(min_length=1, max_length=100)

    @field_validator("topic_id")
    @classmethod
    def topic_must_exist(cls, value: str) -> str:
        value = value.strip().lower()
        if value not in SECTOR_BY_ID:
            raise ValueError("Choose a destination topic from the topic list")
        return value


@router.get("/topics")
async def list_topics():
    return [
        {
            "id": sector["id"],
            "name": sector["name"],
            "family": sector["family"],
            "database_name": sector["database_name"],
        }
        for sector in SECTOR_CATALOG
    ]


@router.post("/analyze")
async def analyze_query(request: QueryRequest):
    if not request.query.strip():
        raise HTTPException(status_code=422, detail="provide a query")
    try:
        analysis = await asyncio.to_thread(
            understand_query, request.query, request.sector, request.keywords
        )
    except ValueError as exc:
        raise HTTPException(status_code=422, detail=str(exc)) from exc

    go_result = await forward_analysis_to_go(analysis)
    if go_result is None:
        raise HTTPException(status_code=502, detail="Go orchestrator or crawler service is unavailable")
    # Keep the vector in the internal Python-to-Go request for pgvector search,
    # but do not expose this implementation detail in the user-facing response.
    public_analysis = {key: value for key, value in analysis.items() if key != "query_embedding"}
    return {
        "analysis": public_analysis,
        "discovery": go_result.get("discovery"),
        "results": go_result.get("search", {}),
    }


@router.post("/ai-answer")
async def ai_answer(request: QueryRequest):
    """Classify with BGE, then let Gemini use Search, Crawl, and Extract tools."""
    if not request.query.strip():
        raise HTTPException(status_code=422, detail="provide a query")
    try:
        return await asyncio.wait_for(
            create_ai_answer(request.query, request.sector),
            timeout=120.0,
        )
    except asyncio.TimeoutError as exc:
        raise HTTPException(
            status_code=504,
            detail="AI Answer timed out after 2 minutes. Search and crawl data remain saved; retry or use Search for the indexed results.",
        ) from exc


@router.post("/pages/extract")
async def extract_page_action(request: ExtractActionRequest):
    try:
        topic = SECTOR_BY_ID[request.topic_id]
        sector_group = "health" if topic["family_id"] in {"health_medicine", "biology"} else "technology"
        payload = {
            "url": request.url.strip(),
            "sector": sector_group,
            "sector_id": topic["id"],
            "database_name": topic["database_name"],
        }
        async with httpx.AsyncClient(timeout=45.0) as client:
            response = await client.post(f"{GO_BASE_URL}/api/v1/pages/extract", json=payload)
        if not response.is_success:
            detail = response.text[:1000] or "Rust could not extract this page"
            raise HTTPException(status_code=response.status_code, detail=detail)
        return response.json()
    except HTTPException:
        raise
    except (httpx.HTTPError, ValueError) as exc:
        logger.exception("Page extraction action failed")
        raise HTTPException(status_code=502, detail="Go or Rust page extraction service is unavailable") from exc


@router.post("/crawl")
async def crawl_domains_action(request: CrawlActionRequest):
    try:
        sector = SECTOR_BY_ID[request.topic_id]
        parsed = urlsplit(request.url.strip() if "://" in request.url else f"https://{request.url.strip()}")
        if not parsed.hostname:
            raise HTTPException(status_code=422, detail=f"Invalid seed URL: {request.url}")
        if parsed.scheme.lower() not in {"http", "https"} or parsed.username or parsed.password:
            raise HTTPException(status_code=422, detail="Seed URL must use HTTP or HTTPS and cannot contain credentials")
        domain = parsed.hostname.lower().rstrip(".")
        seed_url = urlunsplit((parsed.scheme.lower(), parsed.netloc, parsed.path or "/", parsed.query, ""))
        sector_group = "health" if sector["family_id"] in {"health_medicine", "biology"} else "technology"
        analysis = {
            "original_query": f"Crawl {domain} into {sector['name']}",
            "normalized_query": sector["id"],
            "intent": "crawl",
            "topic": sector["name"],
            "sector": sector["id"],
            "sector_id": sector["id"],
            "sector_family": sector["family_id"],
            "sector_group": sector_group,
            "category": sector["family"],
            "topic_similarity": 1.0,
            "top_matches": [{
                "sector_id": sector["id"],
                "name": sector["name"],
                "category": sector["family"],
                "family_id": sector["family_id"],
                "database_name": sector["database_name"],
                "sector_group": sector_group,
                "similarity": 1.0,
            }],
            "database_name": sector["database_name"],
            "keywords": [],
        }
        candidate_urls = [{
            "url": seed_url,
            "domain": domain,
            "match_score": 1000,
            "discovery_source": "user_seed",
        }]
        payload = {**analysis, "domains": [domain], "candidate_urls": candidate_urls}
        async with httpx.AsyncClient(timeout=30.0) as client:
            response = await client.post(f"{GO_BASE_URL}/api/v1/crawl", json=payload)
        if not response.is_success:
            detail = response.text[:1000] or "Go could not queue this domain crawl"
            raise HTTPException(status_code=response.status_code, detail=detail)
        public_analysis = analysis
        return {
            "analysis": public_analysis,
            "job": response.json(),
            "seed_urls": [seed_url],
            "candidate_domains": [{"domain": domain, "discovery_source": "user_seed"}],
            "candidate_urls": candidate_urls,
        }
    except HTTPException:
        raise
    except (httpx.HTTPError, ValueError) as exc:
        logger.exception("Explicit domain crawl could not be queued")
        raise HTTPException(status_code=502, detail="Go or Rust crawl service is unavailable") from exc


@router.get("/crawl-jobs/{job_id}")
async def crawl_job_status(job_id: int, database_name: str, sector_group: str = "technology"):
    result = await forward_crawl_job_status(job_id, database_name, sector_group)
    if result is None:
        raise HTTPException(status_code=502, detail="Could not check the background crawl status")
    return result
