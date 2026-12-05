"""Gemini tool orchestration for grounded AI answers."""

from __future__ import annotations

import asyncio
import ipaddress
import json
import logging
import os
import re
from functools import lru_cache
from typing import Any
from urllib.parse import urlsplit

from fastapi import HTTPException

from app.services.go_forwarder import forward_analysis_to_go, forward_crawl_job_status
from app.services.query_understanding import SECTOR_BY_ID, understand_query

logger = logging.getLogger(__name__)
MAX_TOOL_ROUNDS = 4
MAX_TOOL_CALLS = 3
MAX_PAGE_TEXT = 9000
MAX_TOOL_RESPONSE = 26000


@lru_cache(maxsize=2)
def _client(api_key: str):
    from google import genai
    from google.genai import types

    return genai.Client(
        api_key=api_key,
        http_options=types.HttpOptions(
            timeout=45_000,
            retry_options=types.HttpRetryOptions(
                attempts=3,
                initial_delay=1.0,
                max_delay=4.0,
                exp_base=2.0,
            )
        ),
    )


def _host_from_url(value: str) -> str | None:
    try:
        parsed = urlsplit(value if "://" in value else f"https://{value}")
        host = (parsed.hostname or "").lower().rstrip(".")
        if parsed.scheme.lower() not in {"http", "https"} or not host:
            return None
        if host == "localhost" or host.endswith(".localhost"):
            return None
        try:
            if ipaddress.ip_address(host).is_private:
                return None
        except ValueError:
            pass
        return host
    except ValueError:
        return None


def _is_allowed_host(host: str, allowed_hosts: set[str]) -> bool:
    return any(host == allowed or host.endswith("." + allowed) for allowed in allowed_hosts)


def _safe_text(value: Any, limit: int = MAX_PAGE_TEXT) -> str:
    text = str(value or "").strip()
    return text[:limit]


def _jsonable(value: Any) -> Any:
    try:
        return json.loads(json.dumps(value, ensure_ascii=False, default=str))
    except (TypeError, ValueError):
        return str(value)


def _is_temporary_overload(error: Exception) -> bool:
    code = getattr(error, "code", None)
    if callable(code):
        try:
            code = code()
        except Exception:
            code = None
    return code == 503 or "503 UNAVAILABLE" in str(error).upper()


async def create_ai_answer(query: str, requested_sector: str | None = None) -> dict[str, Any]:
    from app.api.routes.query import (
        CrawlActionRequest,
        ExtractActionRequest,
        crawl_domains_action,
        extract_page_action,
    )

    api_key = os.getenv("GEMINI_API_KEY", "").strip()
    if not api_key:
        raise HTTPException(
            status_code=503,
            detail="AI Answer is not configured yet. Add GEMINI_API_KEY to the Python service .env file, then restart it.",
        )
    try:
        from google.genai import types
    except ImportError as exc:
        raise HTTPException(
            status_code=503,
            detail="AI Answer needs the Gemini SDK. In the Python service virtual environment run: python -m pip install -r requirements.txt",
        ) from exc

    try:
        analysis = await asyncio.to_thread(understand_query, query, requested_sector, [])
    except (ValueError, RuntimeError) as exc:
        logger.exception("BGE could not classify the AI Answer query")
        raise HTTPException(status_code=500, detail="Could not classify this query with BGE") from exc

    sector_id = str(analysis.get("sector_id") or analysis.get("sector") or "")
    topic = SECTOR_BY_ID.get(sector_id)
    if not topic:
        raise HTTPException(status_code=500, detail="BGE did not return a valid topic database")

    context: dict[str, Any] = {
        "sources": [],
        "source_by_url": {},
        "allowed_hosts": set(),
        "allowed_urls": set(),
        "tools_used": [],
        "search_result": None,
    }

    def add_source(url: str, title: str = "", content: str = "", source_type: str = "page") -> dict[str, Any] | None:
        host = _host_from_url(url)
        if not host:
            return None
        context["allowed_hosts"].add(host)
        context["allowed_urls"].add(url)
        existing = context["source_by_url"].get(url)
        if existing:
            if content and len(content) > len(existing.get("content", "")):
                existing["content"] = _safe_text(content)
            if title and not existing.get("title"):
                existing["title"] = _safe_text(title, 300)
            return existing
        source = {
            "source_id": f"S{len(context['sources']) + 1}",
            "url": url,
            "domain": host,
            "title": _safe_text(title or host, 300),
            "content": _safe_text(content),
            "source_type": source_type,
        }
        context["sources"].append(source)
        context["source_by_url"][url] = source
        return source

    async def search_index() -> dict[str, Any]:
        """Search the selected BGE topic database and return indexed evidence."""
        analysis_for_search = dict(analysis)
        # AI Answer prefers local topic data and live site crawling. Avoid
        # starting a slow Common Crawl Parquet discovery job for this request.
        analysis_for_search["skip_common_crawl_discovery"] = True
        go_result = await forward_analysis_to_go(analysis_for_search, timeout=30.0)
        if go_result is None:
            raise HTTPException(status_code=502, detail="Search service is unavailable")
        results = go_result.get("search") or {}
        discovery = go_result.get("discovery") or {}
        context["search_result"] = go_result
        context["tools_used"].append("search_index")

        compact_websites = []
        for page in (results.get("websites") or [])[:5]:
            if not isinstance(page, dict):
                continue
            url = _safe_text(page.get("url"), 2048)
            body = _safe_text(page.get("snippet") or page.get("description") or "")
            source = add_source(url, page.get("title") or page.get("domain") or "", body, "indexed_page") if url else None
            if source:
                compact_websites.append({key: source[key] for key in ("source_id", "url", "domain", "title", "content", "source_type")})

        candidate_urls: list[dict[str, Any]] = []
        seen_urls: set[str] = set()
        for raw in (results.get("candidate_urls") or []) + (discovery.get("candidate_urls") or []):
            item = raw if isinstance(raw, dict) else {"url": raw}
            url = _safe_text(item.get("url"), 2048)
            if not url or url in seen_urls or not _host_from_url(url):
                continue
            seen_urls.add(url)
            source = add_source(url, item.get("title") or item.get("domain") or "", item.get("snippet") or "", "indexed_url")
            candidate_urls.append({
                "source_id": source["source_id"] if source else "",
                "url": url,
                "domain": _safe_text(item.get("domain") or _host_from_url(url), 300),
                "discovery_source": _safe_text(item.get("discovery_source") or "Common Crawl URL index", 100),
            })

        candidate_domains: list[dict[str, str]] = []
        seen_domains: set[str] = set()
        for raw in (results.get("candidate_domains") or []) + (discovery.get("domains") or []):
            item = raw if isinstance(raw, dict) else {"domain": raw}
            domain = _safe_text(item.get("domain"), 300).lower().rstrip(".")
            host = _host_from_url(domain) if domain else None
            if not host or host in seen_domains:
                continue
            seen_domains.add(host)
            context["allowed_hosts"].add(host)
            candidate_domains.append({
                "domain": host,
                "discovery_source": _safe_text(item.get("discovery_source") or "search index", 100),
            })

        clean_analysis = {
            key: value for key, value in analysis_for_search.items()
            if key not in {"query_embedding", "skip_common_crawl_discovery"}
        }
        return {
            "analysis": clean_analysis,
            "database": topic["database_name"],
            "websites": compact_websites,
            "candidate_urls": candidate_urls[:10],
            "candidate_domains": candidate_domains[:5],
            "message": _safe_text(results.get("message") or discovery.get("message") or "Search completed.", 1000),
        }

    async def extract_page(url: str) -> dict[str, Any]:
        """Extract a discovered page and persist it into the selected topic database."""
        host = _host_from_url(url)
        if not host or not _is_allowed_host(host, context["allowed_hosts"]):
            return {"error": "URL is not from a domain returned by this query's search. Search first and use one of its candidate URLs or domains."}
        if url not in context["allowed_urls"]:
            return {"error": "Only an exact page URL returned by the search or crawl tools can be extracted."}
        try:
            extracted = await extract_page_action(ExtractActionRequest(url=url, topic_id=sector_id))
        except HTTPException as exc:
            return {"error": _safe_text(exc.detail, 1000), "url": url}
        context["tools_used"].append("extract_page")
        content = "\n".join(extracted.get("top_lines") or [])
        content = _safe_text(extracted.get("content") or content)
        source = add_source(
            _safe_text(extracted.get("url") or url, 2048),
            extracted.get("title") or "",
            content,
            "extracted_page",
        )
        return {
            "source": source,
            "headings": (extracted.get("headings") or [])[:30],
            "top_lines": (extracted.get("top_lines") or [])[:30],
            "stored_in_database": topic["database_name"],
        }

    async def crawl_site(url: str) -> dict[str, Any]:
        """Crawl up to 15 live pages on a domain returned by this query's search."""
        host = _host_from_url(url)
        if not host or not _is_allowed_host(host, context["allowed_hosts"]):
            return {"error": "Domain is not among this query's search candidates. Search first and crawl only a returned candidate domain."}
        seed_url = url if "://" in url else f"https://{host}"
        try:
            queued = await crawl_domains_action(CrawlActionRequest(url=seed_url, topic_id=sector_id))
        except HTTPException as exc:
            return {"error": _safe_text(exc.detail, 1000), "url": seed_url}
        job = queued.get("job") or {}
        job_id = job.get("job_id")
        if not job_id:
            return {"error": "Crawler did not return a job id", "url": seed_url}
        context["tools_used"].append("crawl_site")
        initial_urls = queued.get("candidate_urls") or []
        for candidate in initial_urls:
            if isinstance(candidate, dict) and candidate.get("url"):
                add_source(candidate["url"], host, "", "crawl_seed")

        deadline = asyncio.get_running_loop().time() + float(os.getenv("AI_ANSWER_CRAWL_TIMEOUT", "35"))
        state: dict[str, Any] | None = None
        while asyncio.get_running_loop().time() < deadline:
            state = await forward_crawl_job_status(
                int(job_id), topic["database_name"], str(analysis.get("sector_group") or "technology")
            )
            if not state:
                await asyncio.sleep(1)
                continue
            current_result = state.get("result") or {}
            if state.get("status") in {"completed", "failed"} or current_result.get("websites"):
                break
            await asyncio.sleep(1)

        result = (state or {}).get("result") or {}
        pages = result.get("websites") or []
        discovered_urls = result.get("candidate_urls") or []
        for page in pages[:15]:
            if isinstance(page, dict) and page.get("url"):
                source = add_source(
                    page["url"], page.get("title") or host,
                    page.get("snippet") or page.get("description") or "", "crawled_page",
                )
                if source:
                    context["allowed_urls"].add(source["url"])
        for raw in discovered_urls[:15]:
            item = raw if isinstance(raw, dict) else {"url": raw}
            if item.get("url") and _host_from_url(item["url"]):
                add_source(item["url"], item.get("domain") or host, "", "crawl_discovered_url")

        return {
            "status": (state or {}).get("status", "running"),
            "job_id": job_id,
            "domain": host,
            "database": topic["database_name"],
            "pages_saved": result.get("crawled_pages", result.get("matched_count", 0)),
            "websites": [
                {"source_id": context["source_by_url"].get(page.get("url"), {}).get("source_id"),
                 "url": page.get("url"), "title": page.get("title"),
                 "content": _safe_text(page.get("snippet") or page.get("description") or "", 1500)}
                for page in pages[:10] if isinstance(page, dict) and page.get("url")
            ],
            "candidate_urls": [
                {"url": (raw.get("url") if isinstance(raw, dict) else raw)}
                for raw in discovered_urls[:15]
            ],
            "message": _safe_text(result.get("message") or "Crawl is still running.", 600),
        }

    research_functions = types.Tool(function_declarations=[
        types.FunctionDeclaration(
            name="extract_page",
            description="Fetch, extract headings and useful text from one exact page URL returned by search or crawl, then save it in the selected topic database.",
            parameters_json_schema={
                "type": "object", "properties": {"url": {"type": "string", "description": "Exact page URL returned by search or crawl"}}, "required": ["url"], "additionalProperties": False,
            },
        ),
        types.FunctionDeclaration(
            name="crawl_site",
            description="Crawl a discovered candidate website live, up to 15 same-site pages, and save their useful page text to the selected topic database. Use only a domain returned by search.",
            parameters_json_schema={
                "type": "object", "properties": {"url": {"type": "string", "description": "A candidate domain or URL returned by search"}}, "required": ["url"], "additionalProperties": False,
            },
        ),
    ])
    client = _client(api_key)
    model_name = os.getenv("GEMINI_CHAT_MODEL", "gemini-3.6-flash").strip()
    fallback_model = os.getenv("GEMINI_CHAT_FALLBACK_MODEL", "gemini-4-hydrogen").strip()
    system_instruction = (
        "You are SearchEngine AI Answer, a retrieval-grounded assistant. The BGE embedding classifier has already selected the topic and database. "
        "Search has already checked the selected topic database and returned indexed page text and candidate URLs/domains. "
        "If indexed page text is enough, answer from it without another tool call. If not, choose the fastest relevant action: call extract_page for an exact candidate URL, or crawl_site for a candidate domain. "
        "Crawl is live, saves up to 15 same-site pages, and may return as soon as its first useful page is ready while remaining pages continue in the background. "
        "If the live crawl snippet is insufficient, extract one returned page URL. "
        "Use no more than three extract/crawl calls total. Never invent URLs or domains; the tools enforce the search candidate list. "
        "Answer using the retrieved evidence. Cite factual claims using source IDs exactly as [S1], [S2] from tool output. "
        "If no page text can be retrieved, say that clearly and do not present unsupported specifics. Be concise and give a useful explanation."
    )
    contents: list[Any] = []

    async def generate(config: types.GenerateContentConfig):
        models_to_try = [model_name]
        if fallback_model and fallback_model != model_name:
            models_to_try.append(fallback_model)
        last_error: Exception | None = None
        for model_index, model in enumerate(models_to_try):
            try:
                return await asyncio.to_thread(
                    client.models.generate_content,
                    model=model,
                    contents=contents,
                    config=config,
                )
            except Exception as exc:
                if not _is_temporary_overload(exc) or model_index + 1 == len(models_to_try):
                    raise
                last_error = exc
            if model_index + 1 < len(models_to_try):
                logger.warning(
                    "Gemini model %s is overloaded; retrying AI Answer with fallback model %s",
                    model,
                    fallback_model,
                )
        if last_error:
            raise last_error
        raise RuntimeError("Gemini did not return a response")

    try:
        # BGE and the local topic search are deterministic and faster than a
        # Gemini call whose only job is asking it to invoke Search.
        search_evidence = await search_index()
        contents.append(types.Content(role="user", parts=[types.Part.from_text(
            text=(
                f"User question: {query}\n\n"
                "Search results from the BGE-selected database (JSON):\n"
                + json.dumps(_jsonable(search_evidence), ensure_ascii=False)
            )
        )]))
        answer = ""
        tool_call_count = 0
        for _ in range(MAX_TOOL_ROUNDS):
            response = await generate(types.GenerateContentConfig(
                system_instruction=system_instruction,
                temperature=0.2,
                tools=[research_functions],
            ))
            calls = response.function_calls or []
            if not calls:
                answer = (response.text or "").strip()
                break
            contents.append(response.candidates[0].content)
            function_response_parts = []
            for call in calls:
                if tool_call_count >= MAX_TOOL_CALLS:
                    function_response_parts.append(types.Part.from_function_response(
                        name=call.name,
                        response={"result": {"error": "AI Answer reached its live tool limit; answer using evidence already retrieved."}},
                    ))
                    continue
                tool_call_count += 1
                args = dict(call.args or {})
                try:
                    if call.name == "extract_page":
                        tool_result = await extract_page(str(args.get("url", "")))
                    elif call.name == "crawl_site":
                        tool_result = await crawl_site(str(args.get("url", "")))
                    else:
                        tool_result = {"error": "Unknown tool"}
                except Exception as exc:  # Return tool errors to Gemini for a grounded recovery.
                    logger.exception("AI Answer tool %s failed", call.name)
                    tool_result = {"error": _safe_text(exc, 1000)}
                function_response_parts.append(types.Part.from_function_response(
                    name=call.name, response={"result": _jsonable(tool_result)}
                ))
            # This Gemini endpoint accepts only `user` and `model` roles. Send
            # all responses to this model turn together in one user message.
            contents.append(types.Content(role="user", parts=function_response_parts))
        if not answer:
            answer = "I searched the selected topic database, but could not complete a grounded answer. Please try again."
    except HTTPException:
        raise
    except Exception as exc:
        logger.exception("Gemini AI Answer failed")
        if _is_temporary_overload(exc):
            raise HTTPException(
                status_code=503,
                detail="Gemini is temporarily overloaded on the primary and fallback models. Your search and crawl data are unchanged; please retry shortly.",
            ) from exc
        raise HTTPException(
            status_code=502,
            detail=f"Gemini AI Answer failed: {_safe_text(exc, 500)}",
        ) from exc

    public_analysis = {key: value for key, value in analysis.items() if key != "query_embedding"}
    sources = [
        {key: value for key, value in source.items() if key != "content"}
        | {"excerpt": _safe_text(source.get("content"), 1200)}
        for source in context["sources"]
        if source.get("content")
    ]
    return {
        "answer": answer,
        "analysis": _jsonable(public_analysis),
        "sources": sources[:8],
        "tools_used": list(dict.fromkeys(context["tools_used"])),
        "database": topic["database_name"],
    }
