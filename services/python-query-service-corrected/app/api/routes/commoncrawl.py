import asyncio
import logging
from urllib.parse import urlsplit

from fastapi import APIRouter, HTTPException
from pydantic import BaseModel, Field

from app.services.commoncrawl_discovery import discover_domains, get_discovery_job, start_discovery_job
from app.services.query_understanding import embed_texts

router = APIRouter()
logger = logging.getLogger(__name__)


class DiscoveryRequest(BaseModel):
    normalized_query: str = Field(default="", max_length=2000)
    keywords: list[str] = Field(default_factory=list, max_length=20)
    sector: str | None = None
    sector_id: str | None = None
    sector_group: str | None = None
    database_name: str | None = None
    topic: str | None = None
    limit: int = Field(default=5, ge=1, le=5)


class EmbedURLsRequest(BaseModel):
    urls: list[str] = Field(min_length=1, max_length=100)


class EmbedTextsRequest(BaseModel):
    texts: list[str] = Field(min_length=1, max_length=64)


@router.post("/discover")
async def discover(request: DiscoveryRequest):
    try:
        return await discover_domains(request.model_dump(), request.limit)
    except Exception as exc:
        logger.exception("Common Crawl Parquet URL-index discovery failed")
        detail = f"{type(exc).__name__}: {exc}"[:500]
        raise HTTPException(status_code=502, detail=f"Common Crawl URL-index discovery failed ({detail})") from exc


@router.post("/discover/jobs", status_code=202)
async def start_discovery(request: DiscoveryRequest):
    try:
        return await start_discovery_job(request.model_dump())
    except Exception as exc:
        logger.exception("Could not start Common Crawl discovery job")
        raise HTTPException(status_code=502, detail=f"Could not start Common Crawl discovery ({type(exc).__name__}: {exc})") from exc


@router.get("/discover/jobs/{job_id}")
async def discovery_status(job_id: str):
    result = get_discovery_job(job_id)
    if result is None:
        raise HTTPException(status_code=404, detail="Discovery job was not found; it may have expired after a service restart")
    return result


@router.post("/embed-urls")
async def embed_urls(request: EmbedURLsRequest):
    urls = list(dict.fromkeys(value.strip() for value in request.urls if value.strip()))
    if not urls:
        raise HTTPException(status_code=400, detail="At least one URL is required")
    if len(urls) > 100:
        raise HTTPException(status_code=400, detail="At most 100 URLs can be embedded per request")
    for value in urls:
        parsed = urlsplit(value)
        if parsed.scheme not in {"http", "https"} or not parsed.netloc:
            raise HTTPException(status_code=400, detail=f"Invalid HTTP URL: {value}")
    try:
        vectors = await asyncio.to_thread(embed_texts, urls, 64)
    except Exception as exc:
        logger.exception("Could not create candidate URL embeddings")
        raise HTTPException(status_code=500, detail="URL embedding failed") from exc
    return {"embeddings": [{"url": url, "embedding": vector} for url, vector in zip(urls, vectors)]}


@router.post("/embed-texts")
async def embed_page_texts(request: EmbedTextsRequest):
    texts = [value.strip() for value in request.texts]
    if any(not value for value in texts):
        raise HTTPException(status_code=400, detail="Texts cannot be empty")
    if any(len(value) > 12000 for value in texts):
        raise HTTPException(status_code=400, detail="Each text must be at most 12000 characters")
    try:
        vectors = await asyncio.to_thread(embed_texts, texts, 32)
    except Exception as exc:
        logger.exception("Could not create page chunk embeddings")
        raise HTTPException(status_code=500, detail="Page text embedding failed") from exc
    return {"embeddings": vectors}
