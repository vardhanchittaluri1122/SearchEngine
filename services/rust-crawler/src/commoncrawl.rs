//! Common Crawl CDX/WARC access, page extraction, and crawl workflows.
use super::database::*;
use super::models::*;
use super::page_indexing::*;
use super::state::AppState;
use super::utils::*;
use anyhow::{anyhow, bail, Context, Result};
use axum::http::StatusCode;
use flate2::read::GzDecoder;
use reqwest::{header::RANGE, Client, Url};
use scraper::{Html, Selector};
use std::{
    collections::{HashMap, HashSet, VecDeque},
    io::{Cursor, Read},
    sync::Arc,
    time::Duration,
};
use tokio::sync::Mutex;

pub(crate) async fn selected_index(
    state: &AppState,
    requested_collection: Option<&str>,
) -> Result<(String, String)> {
    if let Some(url) = state.configured_index.as_ref() {
        return Ok((index_id_from_url(url), url.clone()));
    }
    let response = state
        .http
        .get(COLLINFO_URL)
        .send()
        .await?
        .error_for_status()
        .context("Common Crawl collection list request failed")?;
    let collections: Vec<CrawlInfo> = response
        .json()
        .await
        .context("invalid Common Crawl collection JSON")?;
    let selected = if let Some(id) = requested_collection {
        collections
            .iter()
            .find(|collection| collection.id == id)
            .ok_or_else(|| anyhow!("requested Common Crawl collection {id} is unavailable"))?
    } else {
        collections
            .first()
            .ok_or_else(|| anyhow!("Common Crawl returned no collections"))?
    };
    Ok((selected.id.clone(), selected.cdx_api.clone()))
}

pub(crate) async fn crawl_domain(
    state: &AppState,
    domain: &str,
    sector: Option<&str>,
    crawl_id: &str,
    index_url: &str,
    keywords: &[String],
    candidate_urls: &[CandidateURL],
    source_id: i64,
    page_budget: usize,
    metadata_only: bool,
    progress_job_id: Option<i64>,
    progress_tracker: Option<Arc<Mutex<serde_json::Value>>>,
) -> Result<(usize, usize)> {
    let domain_id = ensure_domain(&state.db, domain, sector).await?;
    let job_id: i64 = state.db.query_one(
        "INSERT INTO public.crawl_jobs (seed_url, collection_name, status, pages_processed, pages_failed, started_at, created_at) VALUES ($1, $2, 'running', 0, 0, NOW(), NOW()) RETURNING id",
        &[&format!("https://{domain}/"), &crawl_id],
    ).await.context("could not create crawl job")?.get(0);

    let result = crawl_domain_records(
        state,
        domain,
        sector,
        domain_id,
        source_id,
        crawl_id,
        index_url,
        keywords,
        candidate_urls,
        page_budget,
        metadata_only,
        progress_job_id,
        progress_tracker,
    )
    .await;
    match result {
        Ok((saved, failed)) => {
            state.db.execute("UPDATE public.crawl_jobs SET status='completed', pages_processed=$1, pages_failed=$2, completed_at=NOW() WHERE id=$3", &[&(saved as i32), &(failed as i32), &job_id]).await?;
            Ok((saved, failed))
        }
        Err(error) => {
            let _ = state
                .db
                .execute(
                    "UPDATE public.crawl_jobs SET status='failed', completed_at=NOW() WHERE id=$1",
                    &[&job_id],
                )
                .await;
            Err(error)
        }
    }
}

pub(crate) async fn crawl_domain_records(
    state: &AppState,
    domain: &str,
    _sector: Option<&str>,
    domain_id: i64,
    source_id: i64,
    crawl_id: &str,
    index_url: &str,
    _keywords: &[String],
    candidate_urls: &[CandidateURL],
    page_budget: usize,
    metadata_only: bool,
    progress_job_id: Option<i64>,
    progress_tracker: Option<Arc<Mutex<serde_json::Value>>>,
) -> Result<(usize, usize)> {
    let mut records =
        query_index(&state.http, index_url, domain, "domain", state.record_limit).await?;
    for candidate in candidate_urls.iter().take(10) {
        let parsed = match Url::parse(&candidate.url) {
            Ok(url) if matches!(url.scheme(), "http" | "https") => url,
            _ => continue,
        };
        let host = parsed.host_str().unwrap_or_default().to_ascii_lowercase();
        if candidate.domain != domain || !(host == domain || host.ends_with(&format!(".{domain}")))
        {
            continue;
        }
        match query_index(&state.http, index_url, &candidate.url, "exact", 10).await {
            Ok(mut exact_records) => records.append(&mut exact_records),
            Err(error) => eprintln!(
                "Common Crawl exact URL lookup failed for {}: {error:#}",
                candidate.url
            ),
        }
    }
    let mut latest_by_url: HashMap<String, CdxRecord> = HashMap::new();
    for record in records {
        match latest_by_url.get(&record.url) {
            Some(existing) if existing.timestamp >= record.timestamp => {}
            _ => {
                latest_by_url.insert(record.url.clone(), record);
            }
        }
    }
    let mut records: Vec<CdxRecord> = latest_by_url.into_values().collect();
    persist_crawl_progress(
        state,
        progress_job_id,
        progress_tracker.as_ref(),
        domain,
        &records[..records.len().min(page_budget)],
        0,
        0,
        0,
    )
    .await;
    if metadata_only {
        let mut stored = 0usize;
        let mut failed = 0usize;
        let mut ranked_records: Vec<(usize, &CdxRecord)> = records
            .iter()
            .map(|record| {
                let exact_score = candidate_urls
                    .iter()
                    .find(|candidate| candidate.url == record.url)
                    .map(|candidate| candidate.match_score.max(0) as usize + 1)
                    .unwrap_or(0);
                (
                    exact_score + url_keyword_score(&record.url, _keywords),
                    record,
                )
            })
            .collect();
        ranked_records.sort_by(|left, right| {
            right
                .0
                .cmp(&left.0)
                .then_with(|| right.1.timestamp.cmp(&left.1.timestamp))
        });
        let has_path_matches = ranked_records.first().is_some_and(|(score, _)| *score > 0);
        let selected_records: Vec<&CdxRecord> = ranked_records
            .into_iter()
            .filter(|(score, _)| !has_path_matches || *score > 0)
            .take(page_budget)
            .map(|(_, record)| record)
            .collect();
        for record in selected_records {
            match store_url_metadata(&state.db, domain, _sector, crawl_id, record).await {
                Ok(()) => stored += 1,
                Err(error) => {
                    failed += 1;
                    eprintln!("Could not store Common Crawl URL {}: {error:#}", record.url);
                }
            }
        }
        return Ok((stored, failed));
    }
    // Prefer page URLs that match the query before using a recent unrelated page.
    records.sort_by(|left, right| {
        let candidate_score = |url: &str| {
            candidate_urls
                .iter()
                .find(|candidate| candidate.url == url)
                .map(|candidate| candidate.match_score.max(0))
                .unwrap_or(0)
        };
        candidate_score(&right.url)
            .cmp(&candidate_score(&left.url))
            .then_with(|| {
                url_keyword_score(&right.url, _keywords)
                    .cmp(&url_keyword_score(&left.url, _keywords))
            })
            .then_with(|| right.timestamp.cmp(&left.timestamp))
    });
    let mut saved = 0usize;
    let mut failed = 0usize;
    let mut fetched = 0usize;
    let mut seen_urls = HashSet::new();
    let mut processed_urls = HashSet::new();
    let mut link_queue = VecDeque::new();

    if let Some(seed) = records.first() {
        seen_urls.insert(seed.url.clone());
        processed_urls.insert(seed.url.clone());
        let already_stored = page_capture_exists(&state.db, &seed.url, &seed.timestamp).await?;
        if !already_stored {
            fetched += 1;
            let saved_before = saved;
            let failed_before = failed;
            match fetch_and_store_page(state, domain_id, source_id, seed).await {
                Ok((true, links)) => {
                    saved += 1;
                    enqueue_same_domain_links(domain, links, &mut link_queue, &mut seen_urls);
                }
                Ok((false, _)) => {}
                Err(error) => {
                    failed += 1;
                    eprintln!("Could not archive page {}: {error:#}", seed.url);
                }
            }
            persist_crawl_progress(
                state,
                progress_job_id,
                progress_tracker.as_ref(),
                domain,
                std::slice::from_ref(seed),
                1,
                saved - saved_before,
                failed - failed_before,
            )
            .await;
        }
    }

    // Prefer archived URLs found in same-domain href links from the seed page.
    while fetched < page_budget {
        let Some(linked_url) = link_queue.pop_front() else {
            break;
        };
        let Some(record) = records
            .iter()
            .find(|record| strip_url_fragment(&record.url) == linked_url)
        else {
            continue;
        };
        if !processed_urls.insert(record.url.clone()) {
            continue;
        }
        if page_capture_exists(&state.db, &record.url, &record.timestamp).await? {
            continue;
        }
        fetched += 1;
        let saved_before = saved;
        let failed_before = failed;
        match fetch_and_store_page(state, domain_id, source_id, record).await {
            Ok((true, links)) => {
                saved += 1;
                enqueue_same_domain_links(domain, links, &mut link_queue, &mut seen_urls);
            }
            Ok((false, _)) => {}
            Err(error) => {
                failed += 1;
                eprintln!("Could not archive linked page {}: {error:#}", record.url);
            }
        }
        persist_crawl_progress(
            state,
            progress_job_id,
            progress_tracker.as_ref(),
            domain,
            std::slice::from_ref(record),
            1,
            saved - saved_before,
            failed - failed_before,
        )
        .await;
        tokio::time::sleep(Duration::from_millis(100)).await;
    }

    // Fill any remaining page budget with recent URLs from the same CDX domain search.
    for record in &records {
        if fetched >= page_budget {
            break;
        }
        if !processed_urls.insert(record.url.clone()) {
            continue;
        }
        if page_capture_exists(&state.db, &record.url, &record.timestamp).await? {
            continue;
        }
        seen_urls.insert(record.url.clone());
        fetched += 1;
        let saved_before = saved;
        let failed_before = failed;
        match fetch_and_store_page(state, domain_id, source_id, record).await {
            Ok((true, links)) => {
                saved += 1;
                enqueue_same_domain_links(domain, links, &mut link_queue, &mut seen_urls);
            }
            Ok((false, _)) => {}
            Err(error) => {
                failed += 1;
                eprintln!("Could not archive page {}: {error:#}", record.url);
            }
        }
        persist_crawl_progress(
            state,
            progress_job_id,
            progress_tracker.as_ref(),
            domain,
            std::slice::from_ref(record),
            1,
            saved - saved_before,
            failed - failed_before,
        )
        .await;
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    let _ = crawl_id;
    Ok((saved, failed))
}

async fn persist_crawl_progress(
    state: &AppState,
    job_id: Option<i64>,
    tracker: Option<&Arc<Mutex<serde_json::Value>>>,
    domain: &str,
    records: &[CdxRecord],
    processed_delta: usize,
    saved_delta: usize,
    failed_delta: usize,
) {
    let (Some(job_id), Some(tracker)) = (job_id, tracker) else {
        return;
    };
    let mut progress = tracker.lock().await;
    let domains = progress
        .get_mut("candidate_domains")
        .and_then(serde_json::Value::as_array_mut);
    if let Some(domains) = domains {
        if !domains.iter().any(|item| {
            item.get("domain")
                .and_then(serde_json::Value::as_str)
                .is_some_and(|value| value.eq_ignore_ascii_case(domain))
        }) {
            domains.push(serde_json::json!({
                "domain": domain,
                "discovery_source": "user_seed"
            }));
        }
    }
    let candidate_urls = progress
        .get_mut("candidate_urls")
        .and_then(serde_json::Value::as_array_mut);
    if let Some(candidate_urls) = candidate_urls {
        for record in records {
            if !candidate_urls.iter().any(|item| {
                item.get("url")
                    .and_then(serde_json::Value::as_str)
                    .is_some_and(|value| value == record.url)
            }) {
                candidate_urls.push(serde_json::json!({
                    "url": record.url,
                    "domain": domain,
                    "match_score": 0,
                    "discovery_source": "common_crawl_cdx"
                }));
            }
        }
    }
    for (key, delta) in [
        ("pages_processed", processed_delta),
        ("crawled_pages", saved_delta),
        ("crawl_failures", failed_delta),
    ] {
        let current = progress
            .get(key)
            .and_then(serde_json::Value::as_u64)
            .unwrap_or(0);
        progress[key] = serde_json::json!(current + delta as u64);
    }
    let pages_processed = progress
        .get("pages_processed")
        .and_then(serde_json::Value::as_u64)
        .unwrap_or(0);
    let crawled_pages = progress
        .get("crawled_pages")
        .and_then(serde_json::Value::as_u64)
        .unwrap_or(0);
    let discovered = progress
        .get("candidate_urls")
        .and_then(serde_json::Value::as_array)
        .map_or(0, Vec::len);
    progress["message"] = serde_json::json!(format!(
        "Found {discovered} archived URL(s); saved {crawled_pages} page(s), processed {pages_processed}."
    ));
    let encoded = progress.to_string();
    if let Err(error) = state
        .db
        .execute(
            "UPDATE public.async_crawl_jobs SET result_json=$1,updated_at=NOW() WHERE id=$2",
            &[&encoded, &job_id],
        )
        .await
    {
        eprintln!("Could not update crawl job {job_id} progress: {error}");
    }
}

pub(crate) fn enqueue_same_domain_links(
    domain: &str,
    links: Vec<String>,
    queue: &mut VecDeque<String>,
    seen: &mut HashSet<String>,
) {
    for link in links {
        let link = strip_url_fragment(&link);
        let host = host_from_url(&link);
        if (host == domain || host.ends_with(&format!(".{domain}"))) && seen.insert(link.clone()) {
            queue.push_back(link);
        }
    }
}

pub(crate) async fn query_index(
    http: &Client,
    index_url: &str,
    url_value: &str,
    match_type: &str,
    limit: usize,
) -> Result<Vec<CdxRecord>> {
    let mut url = Url::parse(index_url).context("Common Crawl index URL is invalid")?;
    url.query_pairs_mut()
        .append_pair("url", url_value)
        .append_pair("matchType", match_type)
        .append_pair("output", "json")
        .append_pair("filter", "status:200")
        .append_pair("filter", "mime:text/html")
        .append_pair("limit", &limit.to_string());
    let mut body = None;
    const MAX_INDEX_ATTEMPTS: u32 = 3;
    for attempt in 1..=MAX_INDEX_ATTEMPTS {
        match http
            .get(url.clone())
            .timeout(Duration::from_secs(30))
            .send()
            .await
        {
            Ok(response) if response.status().is_success() => {
                body = Some(
                    response
                        .text()
                        .await
                        .context("could not read Common Crawl index response")?,
                );
                break;
            }
            Ok(response) => {
                let status = response.status();
                let retryable = status == StatusCode::TOO_MANY_REQUESTS || status.is_server_error();
                let retry_after = response
                    .headers()
                    .get(reqwest::header::RETRY_AFTER)
                    .and_then(|value| value.to_str().ok())
                    .and_then(|value| value.parse::<u64>().ok());
                let error_body = response.text().await.unwrap_or_default();
                if status == StatusCode::NOT_FOUND
                    && error_body.to_lowercase().contains("no captures found")
                {
                    eprintln!(
                        "Common Crawl has no captures for {url_value} in the selected snapshot"
                    );
                    return Ok(Vec::new());
                }
                if !retryable || attempt == MAX_INDEX_ATTEMPTS {
                    bail!(
                        "Common Crawl index returned HTTP {status}: {}",
                        error_body.chars().take(250).collect::<String>()
                    );
                }
                let backoff = retry_after
                    .unwrap_or_else(|| 2u64.pow(attempt).min(10))
                    .min(10);
                eprintln!(
                    "Common Crawl index returned HTTP {status}; retry {attempt}/{MAX_INDEX_ATTEMPTS} after {backoff}s"
                );
                tokio::time::sleep(Duration::from_secs(backoff)).await;
            }
            Err(error) => {
                if attempt == MAX_INDEX_ATTEMPTS {
                    return Err(error).context(format!(
                        "Common Crawl index request failed for {url_value} after {MAX_INDEX_ATTEMPTS} attempts"
                    ));
                }
                let backoff = 2u64.pow(attempt).min(10);
                eprintln!("Common Crawl index request failed; retry {attempt}/{MAX_INDEX_ATTEMPTS} after {backoff}s: {error}");
                tokio::time::sleep(Duration::from_secs(backoff)).await;
            }
        }
    }
    let body =
        body.ok_or_else(|| anyhow!("Common Crawl index request returned no response body"))?;
    let records = body
        .lines()
        .filter(|line| !line.trim().is_empty())
        .map(serde_json::from_str::<CdxRecord>)
        .collect::<std::result::Result<Vec<_>, _>>()
        .context("Common Crawl returned invalid CDX JSON")?;

    // Match discover_tech_urls.py: retain the latest capture for each URL.
    let mut latest_by_url: HashMap<String, CdxRecord> = HashMap::new();
    for record in records {
        match latest_by_url.get(&record.url) {
            Some(existing) if existing.timestamp >= record.timestamp => {}
            _ => {
                latest_by_url.insert(record.url.clone(), record);
            }
        }
    }
    let mut unique: Vec<CdxRecord> = latest_by_url.into_values().collect();
    unique.sort_by(|left, right| right.timestamp.cmp(&left.timestamp));
    Ok(unique)
}

pub(crate) async fn fetch_and_store_page(
    state: &AppState,
    domain_id: i64,
    source_id: i64,
    record: &CdxRecord,
) -> Result<(bool, Vec<String>)> {
    let filename = match record.filename.as_deref() {
        Some(v) if !v.is_empty() => v,
        _ => return Ok((false, Vec::new())),
    };
    let offset = match record.offset.as_deref().and_then(|v| v.parse::<u64>().ok()) {
        Some(v) => v,
        None => return Ok((false, Vec::new())),
    };
    let length = match record
        .length
        .as_deref()
        .and_then(|v| v.parse::<usize>().ok())
    {
        Some(v) if v > 0 && v <= MAX_WARC_RECORD_BYTES => v,
        _ => return Ok((false, Vec::new())),
    };
    let end = offset
        .checked_add(length as u64 - 1)
        .ok_or_else(|| anyhow!("WARC byte range overflow"))?;
    let warc_url = format!(
        "https://data.commoncrawl.org/{}",
        filename.trim_start_matches('/')
    );
    let response = state
        .http
        .get(warc_url)
        .header(RANGE, format!("bytes={offset}-{end}"))
        .send()
        .await
        .context("WARC range request failed")?;
    if response.status() != StatusCode::PARTIAL_CONTENT {
        bail!(
            "WARC server did not honor byte range (HTTP {})",
            response.status()
        );
    }
    let compressed = response
        .bytes()
        .await
        .context("could not read WARC bytes")?;
    if compressed.len() > MAX_WARC_RECORD_BYTES {
        bail!("WARC record exceeded safety size limit");
    }
    let decompressed = decompress_warc(&compressed)?;
    let html = extract_http_body(&decompressed);
    if html.is_empty() {
        return Ok((false, Vec::new()));
    }
    let (title, description, content, language, links) = extract_page_metadata(&html, &record.url);
    if content.trim().is_empty() && title.as_deref().unwrap_or("").trim().is_empty() {
        return Ok((false, Vec::new()));
    }

    let id = state
        .db
        .query_opt(
            "SELECT id FROM public.web_pages WHERE url=$1 ORDER BY id LIMIT 1",
            &[&record.url],
        )
        .await?;
    let page_id = if let Some(row) = id {
        let page_id: i64 = row.get(0);
        state.db.execute(
            "UPDATE public.web_pages SET domain_id=$1, crawl_source_id=$2, title=$3, description=$4, content=$5, content_hash=$6, language=$7, crawl_timestamp=$8, warc_filename=$9, warc_offset=$10, warc_length=$11 WHERE id=$12",
            &[&domain_id, &source_id, &title, &description, &content, &record.digest, &language, &record.timestamp, &filename, &(offset as i64), &(length as i64), &page_id],
        ).await?;
        page_id
    } else {
        let row = state.db.query_one(
            "INSERT INTO public.web_pages (domain_id, crawl_source_id, url, title, description, content, content_hash, language, crawl_timestamp, warc_filename, warc_offset, warc_length, created_at) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,NOW()) RETURNING id",
            &[&domain_id, &source_id, &record.url, &title, &description, &content, &record.digest, &language, &record.timestamp, &filename, &(offset as i64), &(length as i64)],
        ).await?;
        let inserted_id: i64 = row.get(0);
        inserted_id
    };
    let discovered_links = links.iter().map(|(url, _)| url.clone()).collect();
    store_links(&state.db, page_id, &links).await?;
    store_page_chunks(
        &state,
        page_id,
        title.as_deref(),
        description.as_deref(),
        &content,
    )
    .await?;
    Ok((true, discovered_links))
}

pub(crate) fn decompress_warc(bytes: &[u8]) -> Result<Vec<u8>> {
    let decoder = GzDecoder::new(Cursor::new(bytes));
    let mut limited = decoder.take(4 * 1024 * 1024);
    let mut output = Vec::new();
    limited
        .read_to_end(&mut output)
        .context("WARC gzip record could not be decompressed")?;
    Ok(output)
}

pub(crate) fn extract_http_body(warc: &[u8]) -> String {
    let text = String::from_utf8_lossy(warc);
    let first = match text.find("\r\n\r\n") {
        Some(pos) => pos + 4,
        None => return String::new(),
    };
    let after_warc_headers = &text[first..];
    let second = match after_warc_headers.find("\r\n\r\n") {
        Some(pos) => pos + 4,
        None => return String::new(),
    };
    after_warc_headers[second..].to_string()
}

pub(crate) fn extract_page_metadata(
    html: &str,
    page_url: &str,
) -> (
    Option<String>,
    Option<String>,
    String,
    Option<String>,
    Vec<(String, Option<String>)>,
) {
    let document = Html::parse_document(html);
    let text_of = |selector: &str| -> Option<String> {
        let selector = Selector::parse(selector).ok()?;
        let element = document.select(&selector).next()?;
        let text = element
            .text()
            .collect::<Vec<_>>()
            .join(" ")
            .split_whitespace()
            .collect::<Vec<_>>()
            .join(" ");
        if text.is_empty() {
            None
        } else {
            Some(text.chars().take(1000).collect())
        }
    };
    let meta_value = |selector: &str| -> Option<String> {
        let selector = Selector::parse(selector).ok()?;
        document
            .select(&selector)
            .next()?
            .value()
            .attr("content")
            .map(str::trim)
            .filter(|v| !v.is_empty())
            .map(|v| v.chars().take(2000).collect())
    };
    let title = text_of("title");
    let description = meta_value("meta[name='description']")
        .or_else(|| meta_value("meta[property='og:description']"));
    // Keep semantic page content instead of menus, scripts, and footer boilerplate.
    // Headings are placed first so the existing PostgreSQL full-text rank naturally
    // gives the page's main subject stronger prominence in its compact snippet.
    let mut useful_parts = Vec::new();
    for (selector_text, minimum_chars) in [
        ("h1", 3),
        ("h2", 3),
        ("h3", 3),
        ("main p", 35),
        ("article p", 35),
        ("main li", 35),
        ("article li", 35),
    ] {
        let Ok(selector) = Selector::parse(selector_text) else {
            continue;
        };
        for element in document.select(&selector) {
            let text = element
                .text()
                .collect::<Vec<_>>()
                .join(" ")
                .split_whitespace()
                .collect::<Vec<_>>()
                .join(" ");
            if text.chars().count() >= minimum_chars && !useful_parts.contains(&text) {
                useful_parts.push(text);
            }
        }
    }
    // Some archived pages don't use <main> or <article>. Fall back to paragraph
    // text, while still excluding navigation and other non-content elements.
    if useful_parts.is_empty() {
        if let Ok(selector) = Selector::parse("p") {
            for element in document.select(&selector) {
                let text = element
                    .text()
                    .collect::<Vec<_>>()
                    .join(" ")
                    .split_whitespace()
                    .collect::<Vec<_>>()
                    .join(" ");
                if text.chars().count() >= 35 && !useful_parts.contains(&text) {
                    useful_parts.push(text);
                }
            }
        }
    }
    let mut content = useful_parts.join("\n");
    if content.chars().count() > MAX_TEXT_CHARS {
        content = content.chars().take(MAX_TEXT_CHARS).collect();
    }
    let lang = Selector::parse("html")
        .ok()
        .and_then(|s| document.select(&s).next())
        .and_then(|html| html.value().attr("lang"))
        .map(|value| value.chars().take(10).collect());
    let mut links = Vec::new();
    let mut seen = HashSet::new();
    if let (Some(base), Ok(selector)) = (Url::parse(page_url).ok(), Selector::parse("a[href]")) {
        for anchor in document.select(&selector) {
            let Some(href) = anchor.value().attr("href") else {
                continue;
            };
            let Ok(target) = base.join(href) else {
                continue;
            };
            if !matches!(target.scheme(), "http" | "https") {
                continue;
            }
            let target_url = target.to_string();
            if !seen.insert(target_url.clone()) {
                continue;
            }
            let text = anchor.text().collect::<Vec<_>>().join(" ");
            let text = text.split_whitespace().collect::<Vec<_>>().join(" ");
            let text = if text.is_empty() {
                None
            } else {
                Some(text.chars().take(1000).collect())
            };
            links.push((target_url, text));
            if links.len() >= 500 {
                break;
            }
        }
    }
    (title, description, content, lang, links)
}
