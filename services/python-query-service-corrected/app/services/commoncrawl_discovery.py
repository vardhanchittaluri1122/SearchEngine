"""Queue restartable per-sector Common Crawl Parquet metadata indexing.

This indexes domains and archived URL metadata, not page content. Rust lazily
creates the sector database schema and persists rows plus completed shard IDs.
"""

from __future__ import annotations

import asyncio
import logging
import gzip
import os
import re
import time
from pathlib import Path
from typing import Any
from uuid import uuid4

from app.services.commoncrawl_indexer import SECTOR_BY_ID, parse_args as parse_indexer_args, run as run_indexer

import duckdb # type: ignore
import httpx # type: ignore

COLLINFO_URL = "https://index.commoncrawl.org/collinfo.json"
FALLBACK_COLLECTIONS = tuple(
    item.strip()
    for item in os.getenv("CC_FALLBACK_COLLECTIONS", "CC-MAIN-2026-47,CC-MAIN-2026-43").split(",")
    if item.strip()
)
MAX_INDEX_CANDIDATES = 5
MAX_CANDIDATE_URLS = 30
# Query-time discovery samples the snapshot instead of scanning every shard.
# Set CC_QUERY_MAX_SHARDS=0 to scan the whole snapshot when completeness matters.
QUERY_MAX_SHARDS = max(0, int(os.getenv("CC_QUERY_MAX_SHARDS", "30")))
CACHE_SECONDS = 1800
_RESULT_CACHE: dict[tuple[str, ...], tuple[float, dict[str, Any]]] = {}
_DISCOVERY_JOBS: dict[str, dict[str, Any]] = {}
_ACTIVE_DISCOVERY_JOBS: dict[tuple[str, ...], str] = {}
_DISCOVERY_JOB_SEMAPHORE = asyncio.Semaphore(1)
logger = logging.getLogger(__name__)


def _diverse_domains(items: list[dict[str, Any]], limit: int) -> list[dict[str, Any]]:
    """Avoid filling all domain slots with sub-sites on one hosting platform."""
    ranked = sorted(
        items,
        key=lambda item: (-int(item.get("score", 0)), -int(item.get("captures", 0)), str(item.get("domain", ""))),
    )
    selected: list[dict[str, Any]] = []
    providers: set[str] = set()
    selected_names: set[str] = set()
    for item in ranked:
        provider = str(item.get("registered_domain") or item.get("domain", "")).lower()
        name = str(item.get("domain", "")).lower()
        if name and name not in selected_names and provider not in providers:
            selected.append(item)
            selected_names.add(name)
            providers.add(provider)
            if len(selected) >= limit:
                return selected
    for item in ranked:
        name = str(item.get("domain", "")).lower()
        if name and name not in selected_names:
            selected.append(item)
            selected_names.add(name)
            if len(selected) >= limit:
                break
    return selected


def _index_cache_key(analysis: dict[str, Any]) -> tuple[str, ...] | None:
    sector_id = str(analysis.get("sector_id") or analysis.get("sector") or "").strip()
    if sector_id not in SECTOR_BY_ID:
        return None
    return ("persistent-sector-index", sector_id)


def _update_index_job(job: dict[str, Any], event: dict[str, Any], completed_base: int, total_shards: int) -> None:
    """Apply indexer progress on the asyncio event loop; indexer runs in a thread."""
    kind = event.get("kind")
    if kind == "snapshot":
        total = int(event.get("total_shards", 0))
        completed = int(event.get("completed_shards", 0))
        job.update({
            "crawl_id": event.get("collection"),
            "total_shards": total,
            "completed_shards": completed,
            "status": "running",
            "message": f"Common Crawl {event.get('collection')} selected: {completed}/{total} shards already indexed; continuing in the background.",
        })
        return
    if kind == "domains":
        for indexed in event.get("domains", []):
            domain = str(indexed.get("domain", "")).lower()
            if not domain:
                continue
            item = {
                "domain": domain,
                "captures": len(indexed.get("sample_urls", [])),
                "discovery_source": "commoncrawl_parquet_embedding",
                "category": str(event.get("sector", "")),
                "sector_similarity": round(float(indexed.get("sector_score", 0.0)), 4),
            }
            job["_domains"][domain] = item
            job["indexed_domain_count"] = int(job.get("indexed_domain_count", 0)) + 1
            for sample in indexed.get("sample_urls", []):
                url = str(sample.get("url", ""))
                if url:
                    job["_urls"][url] = {
                        "url": url,
                        "domain": domain,
                        "discovery_source": "commoncrawl_parquet",
                    }
        ranked = sorted(job["_domains"].values(), key=lambda item: (-item["sector_similarity"], -item["captures"], item["domain"]))[:MAX_INDEX_CANDIDATES]
        job["_domains"] = {item["domain"]: item for item in ranked}
        keep = {item["domain"] for item in ranked}
        urls = [item for item in job["_urls"].values() if item["domain"] in keep]
        job["domains"] = ranked
        job["candidate_urls"] = sorted(urls, key=lambda item: (item["domain"], item["url"]))[:MAX_CANDIDATE_URLS]
        job["_urls"] = {item["url"]: item for item in job["candidate_urls"]}
        job["message"] = f"Indexed {job['indexed_domain_count']} relevant domain records and saved their URL metadata. Continuing Common Crawl shard scan; page extraction is not started."
        return
    if kind == "shard":
        done = completed_base + int(event.get("completed_shards", 0))
        job.update({
            "completed_shards": min(done, total_shards),
            "total_shards": total_shards,
            "status": "running",
            "message": f"Indexed {len(job['_domains'])} relevant domains; completed {min(done, total_shards)} of {total_shards} Common Crawl shards. URLs are saved; page extraction is not started.",
        })


async def _run_sector_index_job(job_id: str, analysis: dict[str, Any]) -> None:
    job = _DISCOVERY_JOBS[job_id]
    cache_key = _index_cache_key(analysis)
    assert cache_key is not None
    try:
        job.update({"status": "queued", "message": "Waiting for the Common Crawl index worker; this sector’s tables are initialized by Rust on first use."})
        async with _DISCOVERY_JOB_SEMAPHORE:
            job.update({"status": "running", "message": "Loading the Common Crawl snapshot manifest. No page content is being downloaded."})
            loop = asyncio.get_running_loop()
            progress = {"completed_base": 0, "total_shards": 0}

            def callback(event: dict[str, Any]) -> None:
                if event.get("kind") == "snapshot":
                    progress["completed_base"] = int(event.get("completed_shards", 0))
                    progress["total_shards"] = int(event.get("total_shards", 0))
                loop.call_soon_threadsafe(
                    _update_index_job,
                    job,
                    event,
                    progress["completed_base"],
                    progress["total_shards"],
                )

            sector_id = cache_key[1]
            args = parse_indexer_args(["--sector", sector_id])
            await asyncio.to_thread(run_indexer, args, callback)
            # Flush callbacks queued by the worker before marking the job complete.
            await asyncio.sleep(0)
            final = {
                "crawl_id": job.get("crawl_id"),
                "domains": job.get("domains", []),
                "candidate_urls": job.get("candidate_urls", []),
                "terms": job.get("terms", []),
                "method": "persistent-commoncrawl-parquet-sector-index",
            }
            job.update({
                **final,
                "status": "completed",
                "completed_shards": job.get("total_shards", 0),
                "message": f"Sector index complete. {int(job.get('indexed_domain_count', 0))} relevant domain records and their Common Crawl URLs are stored in the sector database; page extraction is not started.",
            })
            _RESULT_CACHE[cache_key] = (time.monotonic(), final)
            logger.info("Sector Common Crawl index complete: sector=%s domains=%d", sector_id, int(job.get("indexed_domain_count", 0)))
    except Exception as exc:
        logger.exception("Common Crawl sector-index job %s failed", job_id)
        error = f"{type(exc).__name__}: {exc}"[:1000]
        if "out of memory" in str(exc).lower():
            message = "DuckDB ran out of memory. The failed shard was not checkpointed; completed shards remain in PostgreSQL and a retry will resume with the configured memory limit."
        else:
            message = "Common Crawl sector index failed. Completed shard checkpoints remain in PostgreSQL and a retry will resume."
        job.update({"status": "failed", "error": error, "message": message})
    finally:
        job.pop("_domains", None)
        job.pop("_urls", None)
        if _ACTIVE_DISCOVERY_JOBS.get(cache_key) == job_id:
            _ACTIVE_DISCOVERY_JOBS.pop(cache_key, None)


async def _get_with_retry(client: httpx.AsyncClient, url: str, attempts: int = 3) -> httpx.Response:
    """Retry transient connection drops and Common Crawl server errors."""
    for attempt in range(attempts):
        try:
            response = await client.get(url)
            if response.status_code == 429 or response.status_code >= 500:
                response.raise_for_status()
            response.raise_for_status()
            return response
        except httpx.HTTPStatusError as exc:
            retryable = exc.response.status_code == 429 or exc.response.status_code >= 500
            if not retryable or attempt + 1 >= attempts:
                raise
        except httpx.RequestError:
            if attempt + 1 >= attempts:
                raise
        await asyncio.sleep(1 + attempt)
    raise RuntimeError(f"Could not fetch Common Crawl URL: {url}")


def _terms(analysis: dict[str, Any]) -> list[str]:
    raw = analysis.get("keywords") or []
    terms = [str(term).strip().lower() for term in raw if str(term).strip()]
    if not terms:
        terms = re.findall(r"[\w+#.-]{2,}", str(analysis.get("normalized_query", "")).lower())
    topic = str(
        analysis.get("sector_id") or analysis.get("sector") or analysis.get("topic", "")
    ).strip().lower().replace("_", " ")
    topic_terms = [topic, *re.findall(r"[\w+#.-]{2,}", topic)] if topic else []
    unique = list(dict.fromkeys(
        term for term in terms + topic_terms
        if term and term not in {"what", "about", "tell", "me"}
    ))
    return unique[:8]


def _cache_key(analysis: dict[str, Any], terms: list[str]) -> tuple[str, ...]:
    return tuple([
        str(analysis.get("sector_group", analysis.get("sector", ""))),
        str(analysis.get("sector_id", "")),
        *terms,
    ])


async def _load_snapshot_shards() -> tuple[str, list[str]]:
    timeout = httpx.Timeout(30.0, connect=10.0)
    headers = {
        "User-Agent": "SearchEngine/1.0 (Common Crawl metadata discovery)",
        "Accept": "application/json, application/gzip, */*",
    }
    async with httpx.AsyncClient(timeout=timeout, follow_redirects=True, headers=headers) as client:
        collection_ids: list[str] = []
        try:
            response = await _get_with_retry(client, COLLINFO_URL, attempts=2)
            collections = response.json()
            collection_ids.extend(str(item["id"]) for item in collections if item.get("id"))
        except (httpx.HTTPError, ValueError) as exc:
            logger.warning(
                "Common Crawl collection list unavailable; trying snapshots %s: %s",
                FALLBACK_COLLECTIONS,
                exc,
            )
        collection_ids.extend(FALLBACK_COLLECTIONS)
        collection_ids = list(dict.fromkeys(collection_ids))
        if not collection_ids:
            raise RuntimeError("Common Crawl returned no collections and no fallback snapshot is configured")

        last_error: Exception | None = None
        for collection_id in collection_ids:
            manifest_url = f"https://data.commoncrawl.org/crawl-data/{collection_id}/cc-index-table.paths.gz"
            try:
                response = await _get_with_retry(client, manifest_url)
                manifest_text = gzip.decompress(response.content).decode("utf-8")
                prefix = f"crawl={collection_id}/subset=warc/"
                shards = [
                    "https://data.commoncrawl.org/" + path
                    for item in manifest_text.splitlines()
                    if (path := item.strip().lstrip("/"))
                    and path.endswith(".parquet")
                    and prefix in path
                ]
                if not shards:
                    raise RuntimeError(f"No Parquet shards found in {collection_id} manifest")
                return collection_id, shards
            except (httpx.HTTPError, OSError, UnicodeDecodeError, RuntimeError) as exc:
                last_error = exc
                logger.warning("Common Crawl manifest unavailable for %s: %s", collection_id, exc)
        raise RuntimeError(f"Could not load a Common Crawl Parquet manifest: {last_error}")


def _select_query_shards(shards: list[str]) -> list[str]:
    """Choose a spread of shards so a bounded query is not biased to one URL range."""
    if not QUERY_MAX_SHARDS or len(shards) <= QUERY_MAX_SHARDS:
        return shards
    if QUERY_MAX_SHARDS == 1:
        return [shards[len(shards) // 2]]
    last = len(shards) - 1
    indices = [round(i * last / (QUERY_MAX_SHARDS - 1)) for i in range(QUERY_MAX_SHARDS)]
    return [shards[index] for index in indices]


def _discover_sync(parquet_urls: list[str], terms: list[str], limit: int) -> dict[str, list[dict[str, Any]]]:
    """Query remote Parquet files in place; no local corpus is made."""
    if not terms:
        return {"domains": [], "candidate_urls": []}
    conn = duckdb.connect(database=":memory:")
    try:
        conn.execute("INSTALL httpfs")
        conn.execute("LOAD httpfs")
        memory_limit = os.getenv("CC_DUCKDB_MEMORY_LIMIT", "1GB").strip().upper()
        if not re.fullmatch(r"\d+(KB|MB|GB|TB)", memory_limit):
            memory_limit = "1GB"
        threads = max(1, min(2, int(os.getenv("CC_DUCKDB_THREADS", "1"))))
        temp_directory = Path(os.getenv("CC_DUCKDB_TEMP_DIR", str(Path.cwd() / ".cc-duckdb-tmp"))).resolve()
        temp_directory.mkdir(parents=True, exist_ok=True)
        temp_path = str(temp_directory).replace("'", "''")
        conn.execute(f"SET memory_limit='{memory_limit}'")
        conn.execute(f"SET temp_directory='{temp_path}'")
        conn.execute(f"SET threads={threads}")
        conn.execute("SET preserve_insertion_order=false")
        schema_rows = conn.execute(
            "DESCRIBE SELECT * FROM read_parquet(?, hive_partitioning=true, union_by_name=true)",
            [parquet_urls],
        ).fetchall()
        columns = {str(row[0]).lower() for row in schema_rows}

        def col(options: tuple[str, ...], alias: str, cast: str) -> str:
            name = next((option for option in options if option in columns), None)
            if name is None:
                return f"NULL::{cast} AS {alias}"
            escaped = '"' + name.replace('"', '""') + '"'
            return f"TRY_CAST({escaped} AS {cast}) AS {alias}"

        def source(options: tuple[str, ...], cast: str = "VARCHAR") -> str:
            name = next((option for option in options if option in columns), None)
            if name is None:
                return f"NULL::{cast}"
            escaped = '"' + name.replace('"', '""') + '"'
            return f"TRY_CAST({escaped} AS {cast})"

        # The registered-domain field collapses hosted sites such as
        # myaccountingblog.blogspot.com into blogspot.com. Prefer Common Crawl's
        # private-domain field, which treats public hosting suffixes separately.
        domain_field = next(
            (name for name in ("url_host_private_domain", "url_host_registered_domain", "url_host_name") if name in columns),
            None,
        )
        if domain_field is None:
            raise RuntimeError("Common Crawl Parquet schema has no usable host/domain field")
        host_col = '"' + domain_field.replace('"', '""') + '"'
        registered_field = "url_host_registered_domain" if "url_host_registered_domain" in columns else domain_field
        registered_col = '"' + registered_field.replace('"', '""') + '"'
        path_col = '"url_path"' if "url_path" in columns else "''"
        query_col = '"url_query"' if "url_query" in columns else "''"
        mime_col = next((name for name in ("content_mime_type", "mime") if name in columns), None)
        status_col = next((name for name in ("fetch_status", "status") if name in columns), None)
        if mime_col is None or status_col is None:
            raise RuntimeError("Common Crawl Parquet schema has no HTTP status or MIME columns")
        mime_expr = '"' + mime_col.replace('"', '""') + '"'
        status_expr = '"' + status_col.replace('"', '""') + '"'
        predicates = []
        where_params: list[Any] = []
        score_terms = []
        score_params: list[Any] = []
        for term in terms:
            like = f"%{term}%"
            predicates.append(
                f"(lower({host_col}) LIKE ? "
                f"OR lower(url) LIKE ? OR lower({path_col}) LIKE ? OR lower({query_col}) LIKE ?)"
            )
            where_params.extend([like, like, like, like])
            score_terms.append(
                f"(CASE WHEN lower({path_col}) LIKE ? THEN 4 "
                f"WHEN lower(url) LIKE ? THEN 2 "
                f"WHEN lower({host_col}) LIKE ? THEN 1 ELSE 0 END)"
            )
            score_params.extend([like, like, like])
        sql = f"""
            SELECT lower({host_col}) AS domain, lower({registered_col}) AS registered_domain, url,
                   ({' + '.join(score_terms)}) AS relevance,
                   {col(('fetch_status','status'), 'http_status', 'INTEGER')},
                   {col(('content_mime_type','mime'), 'mime_type', 'VARCHAR')},
                   {col(('warc_filename','content_filename'), 'warc_filename', 'VARCHAR')},
                   {col(('warc_record_offset','warc_offset','content_offset'), 'warc_offset', 'BIGINT')},
                   {col(('warc_record_length','warc_length','content_length'), 'warc_length', 'BIGINT')},
                   {col(('fetch_time','timestamp'), 'fetch_time', 'VARCHAR')},
                   {col(('url_content_digest','content_digest','digest'), 'digest', 'VARCHAR')}
            FROM read_parquet(?, hive_partitioning=true, union_by_name=true)
            WHERE TRY_CAST({status_expr} AS INTEGER) = 200
              AND lower(CAST({mime_expr} AS VARCHAR)) = 'text/html'
              AND {host_col} IS NOT NULL
              AND ({' OR '.join(predicates)})
            ORDER BY relevance DESC, domain ASC, url ASC LIMIT 2000
        """
        rows = conn.execute(sql, [*score_params, parquet_urls, *where_params]).fetchall()
        candidate_urls: list[dict[str, Any]] = []
        domains: dict[str, dict[str, Any]] = {}
        seen_urls: set[str] = set()
        for (
            domain,
            registered_domain,
            url,
            relevance,
            status,
            mime_type,
            warc_filename,
            warc_offset,
            warc_length,
            fetch_time,
            digest,
        ) in rows:
            domain = str(domain or "").lower()
            url = str(url or "")
            if not domain or not url:
                continue
            score = int(relevance or 0)
            stats = domains.setdefault(domain, {"domain": domain, "registered_domain": str(registered_domain or domain), "captures": 0, "score": 0, "example_url": url})
            stats["captures"] += 1
            stats["score"] = max(stats["score"], score)
            if url not in seen_urls:
                seen_urls.add(url)
                candidate_urls.append({
                    "url": url,
                    "domain": domain,
                    "match_score": score,
                    "discovery_source": "commoncrawl_parquet",
                    "http_status": int(status or 200),
                    "mime_type": str(mime_type or "text/html"),
                    "warc_filename": str(warc_filename) if warc_filename else None,
                    "warc_offset": int(warc_offset) if warc_offset is not None else None,
                    "warc_length": int(warc_length) if warc_length is not None else None,
                    "fetch_time": str(fetch_time) if fetch_time is not None else None,
                    "digest": str(digest) if digest else None,
                })
        ranked_domains = _diverse_domains(list(domains.values()), limit)
        for item in ranked_domains:
            item.pop("score", None)
        selected = {item["domain"] for item in ranked_domains}
        candidate_urls = [item for item in candidate_urls if item["domain"] in selected]
        candidate_urls.sort(key=lambda item: (-int(item["match_score"]), str(item["url"])))
        return {"domains": ranked_domains, "candidate_urls": candidate_urls[:MAX_CANDIDATE_URLS]}
    finally:
        conn.close()


async def discover_domains(analysis: dict[str, Any], limit: int = MAX_INDEX_CANDIDATES) -> dict[str, Any]:
    terms = _terms(analysis)
    if not terms:
        return {"crawl_id": None, "domains": [], "candidate_urls": [], "terms": [], "method": "commoncrawl-parquet-url-index"}
    cache_key = _cache_key(analysis, terms)
    cached = _RESULT_CACHE.get(cache_key)
    if cached and time.monotonic() - cached[0] < CACHE_SECONDS:
        return cached[1]

    crawl_id, all_shards = await _load_snapshot_shards()
    parquet_urls = _select_query_shards(all_shards)
    logger.info("Searching snapshot %s across %d of %d sampled Parquet shards for terms=%s", crawl_id, len(parquet_urls), len(all_shards), terms)
    indexed = await asyncio.to_thread(
        _discover_sync, parquet_urls, terms, min(max(limit, 1), MAX_INDEX_CANDIDATES)
    )
    result = {
        "crawl_id": crawl_id,
        "domains": indexed["domains"],
        "candidate_urls": indexed["candidate_urls"],
        "terms": terms,
        "method": "commoncrawl-parquet-url-index",
        "completed_shards": len(parquet_urls),
        "total_shards": len(parquet_urls),
        "snapshot_shards": len(all_shards),
        "partial_coverage": len(parquet_urls) < len(all_shards),
    }
    logger.info(
        "Common Crawl discovery complete snapshot=%s matched_domains=%d candidate_urls=%d",
        crawl_id,
        len(result["domains"]),
        len(result["candidate_urls"]),
    )
    _RESULT_CACHE[cache_key] = (time.monotonic(), result)
    return result


def _merge_partial_results(
    current_domains: dict[str, dict[str, Any]],
    current_urls: dict[str, dict[str, Any]],
    batch: dict[str, list[dict[str, Any]]],
) -> None:
    for domain in batch.get("domains", []):
        key = str(domain.get("domain", "")).lower()
        if key:
            previous = current_domains.get(key, {})
            current_domains[key] = {
                **previous,
                **domain,
                "captures": int(previous.get("captures", 0)) + int(domain.get("captures", 0)),
            }
    for item in batch.get("candidate_urls", []):
        key = str(item.get("url", ""))
        if key:
            current_urls[key] = item


async def _persist_query_matches(
    analysis: dict[str, Any],
    collection: str,
    batch: dict[str, list[dict[str, Any]]],
) -> dict[str, Any]:
    urls = batch.get("candidate_urls", [])
    domains = batch.get("domains", [])
    if not urls and not domains:
        return {"domains_saved": 0, "urls_saved": 0}
    sector_id = str(analysis.get("sector_id") or "").strip()
    sector_group = str(analysis.get("sector_group") or analysis.get("sector") or "technology").strip().lower()
    database_name = str(analysis.get("database_name") or "").strip()
    if not sector_id or not database_name:
        raise RuntimeError("Query analysis did not provide a sector_id and database_name for persistence")
    rust_base = os.getenv("RUST_SERVICE_URL", "http://localhost:8081").rstrip("/")
    payload = {
        "collection": collection,
        "sector_id": sector_id,
        "sector_group": sector_group,
        "database_name": database_name,
        "domains": [str(item.get("domain", "")) for item in domains if item.get("domain")],
        "urls": urls,
    }
    async with httpx.AsyncClient(timeout=httpx.Timeout(90.0, connect=10.0)) as client:
        response = await client.post(f"{rust_base}/internal/v1/discovery/batch", json=payload)
    if response.is_error:
        detail = response.text.strip().replace("\n", " ")[:1000]
        raise RuntimeError(f"Rust could not persist query-matched Common Crawl URLs: HTTP {response.status_code}: {detail}")
    return response.json()


async def _queue_and_wait_for_page_index(
    job: dict[str, Any], analysis: dict[str, Any], collection: str
) -> None:
    """Fetch only the archived pages found for this query and index them in Rust."""
    candidate_urls = job.get("candidate_urls", [])
    candidate_domains = job.get("domains", [])
    if not candidate_urls or not candidate_domains:
        return
    database_name = str(analysis.get("database_name") or "").strip()
    sector_group = str(analysis.get("sector_group") or analysis.get("sector") or "technology").strip().lower()
    if not database_name:
        raise RuntimeError("Query analysis did not provide database_name for page indexing")

    rust_base = os.getenv("RUST_SERVICE_URL", "http://localhost:8081").rstrip("/")
    payload = {
        "original_query": str(analysis.get("original_query") or analysis.get("normalized_query") or ""),
        "normalized_query": str(analysis.get("normalized_query") or ""),
        "keywords": list(analysis.get("keywords") or job.get("terms") or []),
        "sector": sector_group,
        "sector_group": sector_group,
        "sector_id": str(analysis.get("sector_id") or ""),
        "database_name": database_name,
        "index_collection": collection,
        "candidate_domains": [item["domain"] for item in candidate_domains if item.get("domain")],
        "candidate_urls": candidate_urls[:MAX_CANDIDATE_URLS],
        "metadata_only": False,
        "defer_crawl": False,
        "force_crawl": True,
    }
    timeout = httpx.Timeout(30.0, connect=10.0)
    async with httpx.AsyncClient(timeout=timeout) as client:
        response = await client.post(f"{rust_base}/api/v1/crawl-jobs", json=payload)
        if response.is_error:
            detail = response.text.strip().replace("\n", " ")[:500]
            raise RuntimeError(f"Rust could not queue archived page indexing: HTTP {response.status_code}: {detail}")
        crawl_job = response.json()
        crawl_job_id = crawl_job.get("job_id")
        if not crawl_job_id:
            raise RuntimeError("Rust did not return a crawl job ID")

        job.update({
            "extraction_status": "queued",
            "crawl_job_id": crawl_job_id,
            "message": f"Found {len(candidate_urls)} query-matched URLs. Rust is extracting and indexing their archived page content in {database_name}.",
        })
        deadline = time.monotonic() + max(60, int(os.getenv("CC_PAGE_INDEX_WAIT_SECONDS", "900")))
        status_url = f"{rust_base}/api/v1/crawl-jobs/{crawl_job_id}"
        params = {"database_name": database_name, "sector_group": sector_group}
        while time.monotonic() < deadline:
            await asyncio.sleep(3)
            status_response = await client.get(status_url, params=params)
            if status_response.is_error:
                detail = status_response.text.strip().replace("\n", " ")[:500]
                raise RuntimeError(f"Could not read Rust page-index job status: HTTP {status_response.status_code}: {detail}")
            status = status_response.json()
            if status.get("status") == "failed":
                raise RuntimeError(str(status.get("error") or "Rust archived page indexing failed"))
            if status.get("status") != "completed":
                job["extraction_status"] = str(status.get("status") or "running")
                job["message"] = f"Common Crawl found {len(candidate_urls)} matching URLs. Rust is extracting and indexing archived pages in {database_name}."
                continue
            result = status.get("result") or {}
            job["websites"] = result.get("websites", [])
            job["extraction_status"] = "completed"
            job["indexed_page_count"] = int(result.get("crawled_pages") or result.get("matched_count") or len(job["websites"]))
            job["message"] = f"Indexed {job['indexed_page_count']} archived page(s) from this query in {database_name}. Matching URLs and page text are saved for later searches."
            return
    job["extraction_status"] = "timed_out"
    job["message"] = f"Matching URLs are saved in {database_name}. Archived page extraction is still running in Rust; its result may appear after this discovery status stops updating."


async def _run_discovery_job(job_id: str, analysis: dict[str, Any]) -> None:
    job = _DISCOVERY_JOBS[job_id]
    terms = job["terms"]
    cache_key = _cache_key(analysis, terms)
    cached = _RESULT_CACHE.get(cache_key)
    if cached and time.monotonic() - cached[0] < CACHE_SECONDS:
        job.update({**cached[1], "status": "completed", "completed_shards": 0, "total_shards": 0})
        return
    try:
        async with _DISCOVERY_JOB_SEMAPHORE:
            crawl_id, all_shards = await _load_snapshot_shards()
            shards = _select_query_shards(all_shards)
            job.update({"crawl_id": crawl_id, "total_shards": len(shards), "snapshot_shards": len(all_shards), "partial_coverage": len(shards) < len(all_shards), "status": "running"})
            logger.info("Discovery job %s scanning %d sampled shards of %d from %s", job_id, len(shards), len(all_shards), crawl_id)
            domains: dict[str, dict[str, Any]] = {}
            urls: dict[str, dict[str, Any]] = {}
            # Search remote Parquet shards one at a time by default. Combining
            # several large shards into one DuckDB query caused 1 GB local
            # setups to exhaust memory before returning the first candidates.
            # Operators with more RAM can raise CC_QUERY_BATCH_SIZE explicitly.
            batch_size = max(1, min(int(os.getenv("CC_QUERY_BATCH_SIZE", "1")), 50))
            completed_shards = 0
            early_domain_target = max(1, int(os.getenv("CC_QUERY_EARLY_STOP_DOMAINS", "5")))
            early_url_target = max(1, int(os.getenv("CC_QUERY_EARLY_STOP_URLS", "15")))
            for offset in range(0, len(shards), batch_size):
                shard_batch = shards[offset:offset + batch_size]
                batch_result = await asyncio.to_thread(
                    _discover_sync, shard_batch, terms, MAX_INDEX_CANDIDATES
                )
                await _persist_query_matches(analysis, crawl_id, batch_result)
                _merge_partial_results(domains, urls, batch_result)
                ranked_domains = _diverse_domains(list(domains.values()), MAX_INDEX_CANDIDATES)
                selected_domains = {str(item["domain"]) for item in ranked_domains}
                ranked_urls = sorted(
                    (item for item in urls.values() if item.get("domain") in selected_domains),
                    key=lambda item: (-int(item.get("match_score", 0)), str(item.get("url", ""))),
                )[:MAX_CANDIDATE_URLS]
                completed_shards = min(offset + len(shard_batch), len(shards))
                job.update({
                    "domains": ranked_domains,
                    "candidate_urls": ranked_urls,
                    "completed_shards": completed_shards,
                    "status": "running",
                    "message": f"Found {len(ranked_domains)} query-matched domains and saved {len(ranked_urls)} matching URLs; scanned {completed_shards} of {len(shards)} sampled shards ({len(shards)} of {len(all_shards)} snapshot shards selected).",
                })
                await asyncio.sleep(0)
                if len(ranked_domains) >= early_domain_target and len(ranked_urls) >= early_url_target:
                    logger.info(
                        "Discovery job %s has enough query matches after %d/%d shards; ending early",
                        job_id,
                        completed_shards,
                        len(shards),
                    )
                    break
            if job.get("candidate_urls"):
                try:
                    job["message"] = "Common Crawl URL discovery finished. Queueing archived page extraction and local indexing."
                    await _queue_and_wait_for_page_index(job, analysis, crawl_id)
                except Exception as exc:
                    logger.exception("Archived page indexing failed for discovery job %s", job_id)
                    job["extraction_status"] = "failed"
                    job["extraction_error"] = f"{type(exc).__name__}: {exc}"[:500]
            final = {
                "crawl_id": crawl_id,
                "domains": job.get("domains", []),
                "candidate_urls": job.get("candidate_urls", []),
                "terms": terms,
                "method": "commoncrawl-parquet-url-index",
                "completed_shards": completed_shards,
                "total_shards": len(shards),
                "snapshot_shards": len(all_shards),
                "partial_coverage": len(shards) < len(all_shards),
                "websites": job.get("websites", []),
                "extraction_status": job.get("extraction_status"),
                "crawl_job_id": job.get("crawl_job_id"),
                "indexed_page_count": job.get("indexed_page_count", 0),
            }
            if completed_shards < len(shards):
                coverage = f"URL discovery stopped early after {completed_shards} of {len(shards)} sampled shards ({len(shards)} of {len(all_shards)} snapshot shards selected)."
            elif final["candidate_urls"]:
                coverage = f"Scanned {len(shards)} sampled shards of {len(all_shards)}; more matches may exist." if len(shards) < len(all_shards) else f"Scanned all {len(all_shards)} snapshot shards."
            else:
                if len(shards) < len(all_shards):
                    coverage = f"No matching URLs were found in the {len(shards)} sampled shards of {len(all_shards)}. More matches may exist in unscanned shards."
                else:
                    coverage = f"Scanned all {len(all_shards)} shards; no Common Crawl URLs matched this query."
            if job.get("extraction_status") == "completed":
                message = f"{coverage} {job.get('message', '')}"
            elif job.get("extraction_status") == "failed":
                message = f"{coverage} Matching URL metadata is saved, but page extraction failed: {job.get('extraction_error', 'unknown error')}"
            elif job.get("extraction_status") == "timed_out":
                message = f"{coverage} {job.get('message', '')}"
            elif final["candidate_urls"]:
                message = f"{coverage} Matching URL metadata is saved in {analysis.get('database_name')}."
            else:
                message = coverage
            final["message"] = message
            _RESULT_CACHE[cache_key] = (time.monotonic(), final)
            job.update({**final, "status": "completed"})
    except Exception as exc:
        logger.exception("Common Crawl discovery job %s failed", job_id)
        job.update({"status": "failed", "error": f"{type(exc).__name__}: {exc}"[:500], "message": "Common Crawl discovery failed."})
    finally:
        if _ACTIVE_DISCOVERY_JOBS.get(cache_key) == job_id:
            _ACTIVE_DISCOVERY_JOBS.pop(cache_key, None)


async def start_discovery_job(analysis: dict[str, Any]) -> dict[str, Any]:
    terms = _terms(analysis)
    if not terms:
        return {
            "status": "completed",
            "crawl_id": None,
            "terms": [],
            "domains": [],
            "candidate_urls": [],
            "completed_shards": 0,
            "total_shards": 0,
            "message": "No searchable query keywords were produced.",
        }
    # Search-triggered discovery is query-specific. The full snapshot sector
    # indexer remains an explicit offline task and is never launched by a chat query.
    cache_key = _cache_key(analysis, terms)
    cached = _RESULT_CACHE.get(cache_key)
    if cached and time.monotonic() - cached[0] < CACHE_SECONDS:
        return {**cached[1], "status": "completed", "cached": True}
    active_job_id = _ACTIVE_DISCOVERY_JOBS.get(cache_key)
    if active_job_id and active_job_id in _DISCOVERY_JOBS:
        return _public_job(_DISCOVERY_JOBS[active_job_id])
    job_id = uuid4().hex
    while len(_DISCOVERY_JOBS) >= 100:
        oldest_id = next(iter(_DISCOVERY_JOBS))
        _DISCOVERY_JOBS.pop(oldest_id, None)
    _DISCOVERY_JOBS[job_id] = {
        "job_id": job_id,
        "status": "queued",
        "crawl_id": None,
        "terms": terms,
        "domains": [],
        "candidate_urls": [],
        "completed_shards": 0,
        "total_shards": 0,
        "message": "Query classified. Searching Common Crawl for URL records that match this query; only matching domains and URLs will be stored in the selected topic database.",
    }
    _ACTIVE_DISCOVERY_JOBS[cache_key] = job_id
    asyncio.create_task(_run_discovery_job(job_id, dict(analysis)))
    return _public_job(_DISCOVERY_JOBS[job_id])


def get_discovery_job(job_id: str) -> dict[str, Any] | None:
    job = _DISCOVERY_JOBS.get(job_id)
    return _public_job(job) if job else None


def _public_job(job: dict[str, Any]) -> dict[str, Any]:
    return {key: value for key, value in job.items() if not key.startswith("_")}
