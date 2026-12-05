//! Direct live-site crawling for the explicit Crawl action.
use super::commoncrawl::extract_page_metadata;
use super::database::{ensure_domain, store_links};
use super::models::{ExtractRequest, SearchRequest};
use super::page_indexing::store_page_chunks;
use super::state::{connect_request_database, AppState};
use anyhow::{anyhow, bail, Context, Result};
use reqwest::{redirect::Policy, Client, StatusCode, Url};
use scraper::{Html, Selector};
use serde_json::{json, Value};
use std::{
    collections::{HashSet, VecDeque},
    net::{IpAddr, Ipv4Addr},
    sync::Arc,
    time::{Duration, SystemTime, UNIX_EPOCH},
};
use tokio::{sync::Mutex, task::JoinSet};

const LIVE_PAGE_LIMIT: usize = 15;
const LIVE_PAGE_CONCURRENCY: usize = 3;
const MAX_HTML_BYTES: usize = 4 * 1024 * 1024;
const MAX_DISCOVERED_URLS: usize = LIVE_PAGE_LIMIT;
const MAX_REDIRECTS: usize = 4;

pub(crate) async fn extract_live_url(state: &AppState, input: &ExtractRequest) -> Result<Value> {
    let url = normalize_http_url(&input.url)?;
    let host = url
        .host_str()
        .ok_or_else(|| anyhow!("URL has no hostname"))?;
    let domain = site_root(host);
    let sector_group = input.sector.as_deref().unwrap_or("technology");
    let (db, permit) =
        connect_request_database(state, Some(sector_group), input.database_name.as_deref()).await?;
    let mut task_state = state.clone();
    task_state.db = Arc::new(db);
    drop(permit);

    let client = Client::builder()
        .timeout(Duration::from_secs(12))
        .connect_timeout(Duration::from_secs(5))
        .redirect(Policy::none())
        .user_agent("SearchEngineWork extractor/1.0 (user-requested page extraction)")
        .build()?;
    let page = fetch_live_page(&client, url, &domain)
        .await?
        .ok_or_else(|| anyhow!("the URL did not return an extractable HTML page"))?;
    let final_url = page.url.to_string();
    let (title, description, content, language, links) =
        extract_page_metadata(&page.html, &final_url);
    if content.trim().is_empty() && title.as_deref().unwrap_or("").trim().is_empty() {
        bail!("the page loaded, but no useful text or title could be extracted");
    }

    let domain_id = ensure_domain(&task_state.db, &domain, Some(sector_group)).await?;
    let page_id = store_live_page(
        &task_state,
        domain_id,
        &final_url,
        title.as_deref(),
        description.as_deref(),
        &content,
        language.as_deref(),
        &links,
    )
    .await?;
    let embedding_error = store_page_chunks(
        &task_state,
        page_id,
        title.as_deref(),
        description.as_deref(),
        &content,
    )
    .await
    .err()
    .map(|error| format!("{error:#}"));

    let document = Html::parse_document(&page.html);
    let heading_selector = Selector::parse("h1,h2,h3").expect("valid heading selector");
    let headings = document
        .select(&heading_selector)
        .map(|element| {
            element
                .text()
                .collect::<Vec<_>>()
                .join(" ")
                .split_whitespace()
                .collect::<Vec<_>>()
                .join(" ")
        })
        .filter(|heading| !heading.is_empty())
        .take(40)
        .collect::<Vec<_>>();
    let top_lines = content
        .lines()
        .map(str::trim)
        .filter(|line| !line.is_empty())
        .take(30)
        .map(str::to_string)
        .collect::<Vec<_>>();
    let related_links = links
        .iter()
        .take(100)
        .map(|(url, anchor)| json!({"url":url,"anchor_text":anchor}))
        .collect::<Vec<_>>();

    Ok(json!({
        "url": final_url,
        "domain": domain,
        "sector": input.sector_id,
        "database_name": input.database_name,
        "title": title,
        "description": description,
        "headings": headings,
        "content": content,
        "top_lines": top_lines,
        "related_links": related_links,
        "cached": false,
        "stored": true,
        "embedding_error": embedding_error,
        "message": "Fetched from the live website, extracted, and saved in the selected topic database."
    }))
}

struct FetchedPage {
    url: Url,
    html: String,
}

pub(crate) async fn crawl_live_seed(
    state: &AppState,
    job_id: i64,
    input: &SearchRequest,
) -> Result<Value> {
    let seed = input
        .candidate_urls
        .first()
        .map(|candidate| candidate.url.as_str())
        .or_else(|| {
            input.candidate_domains.first().map(|domain| match domain {
                super::models::CandidateDomainInput::Name(value) => value.as_str(),
                super::models::CandidateDomainInput::Details(value) => value.domain.as_str(),
            })
        })
        .ok_or_else(|| anyhow!("a seed URL or domain is required"))?;
    let seed = normalize_http_url(seed)?;
    let seed_host = seed
        .host_str()
        .ok_or_else(|| anyhow!("seed URL has no hostname"))?;
    let site_host = site_root(seed_host);
    let sector_group = input.sector_group.as_deref().unwrap_or("technology");
    let category = input.sector_id.as_deref().unwrap_or(sector_group);

    let (db, permit) =
        connect_request_database(state, Some(sector_group), input.database_name.as_deref()).await?;
    let mut task_state = state.clone();
    task_state.db = Arc::new(db);
    drop(permit);

    let domain_id = ensure_domain(&task_state.db, &site_host, Some(sector_group)).await?;
    let live_collection = "LIVE".to_string();
    let crawl_job_id: i64 = task_state
        .db
        .query_one(
            "INSERT INTO public.crawl_jobs (seed_url,collection_name,status,pages_processed,pages_failed,started_at,created_at) VALUES ($1,$2,'running',0,0,NOW(),NOW()) RETURNING id",
            &[&seed.as_str(), &live_collection],
        )
        .await
        .context("could not create live crawl history row")?
        .get(0);

    let tracker = input
        .progress_tracker
        .clone()
        .unwrap_or_else(|| Arc::new(Mutex::new(initial_progress(input, &seed, &site_host))));
    publish_progress(
        &task_state,
        job_id,
        &tracker,
        &site_host,
        category,
        &[seed.to_string()],
        None,
        0,
        0,
        0,
    )
    .await;

    let client = Client::builder()
        .timeout(Duration::from_secs(12))
        .connect_timeout(Duration::from_secs(5))
        .redirect(Policy::none())
        .user_agent("SearchEngineWork crawler/1.0 (respect site limits)")
        .build()
        .context("could not configure live crawler HTTP client")?;
    let mut queue = VecDeque::from([seed.to_string()]);
    let mut seen = HashSet::from([seed.to_string()]);
    let mut pages_processed = 0usize;
    let mut pages_saved = 0usize;
    let mut pages_failed = 0usize;

    while pages_processed < LIVE_PAGE_LIMIT && !queue.is_empty() {
        let mut fetches = JoinSet::new();
        while fetches.len() < LIVE_PAGE_CONCURRENCY
            && pages_processed + fetches.len() < LIVE_PAGE_LIMIT
        {
            let Some(url) = queue.pop_front() else {
                break;
            };
            let request_url = match Url::parse(&url) {
                Ok(url) if belongs_to_site(url.host_str().unwrap_or_default(), &site_host) => url,
                _ => continue,
            };
            let http = client.clone();
            let allowed_site = site_host.clone();
            fetches.spawn(async move { fetch_live_page(&http, request_url, &allowed_site).await });
        }

        while let Some(joined) = fetches.join_next().await {
            let fetched = match joined {
                Ok(Ok(Some(page))) => page,
                Ok(Ok(None)) => {
                    pages_processed += 1;
                    pages_failed += 1;
                    publish_progress(
                        &task_state,
                        job_id,
                        &tracker,
                        &site_host,
                        category,
                        &[],
                        None,
                        1,
                        0,
                        1,
                    )
                    .await;
                    continue;
                }
                Ok(Err(error)) => {
                    pages_processed += 1;
                    pages_failed += 1;
                    eprintln!("Live crawl page failed: {error:#}");
                    publish_progress(
                        &task_state,
                        job_id,
                        &tracker,
                        &site_host,
                        category,
                        &[],
                        None,
                        1,
                        0,
                        1,
                    )
                    .await;
                    continue;
                }
                Err(error) => {
                    pages_processed += 1;
                    pages_failed += 1;
                    eprintln!("Live crawl task failed: {error}");
                    publish_progress(
                        &task_state,
                        job_id,
                        &tracker,
                        &site_host,
                        category,
                        &[],
                        None,
                        1,
                        0,
                        1,
                    )
                    .await;
                    continue;
                }
            };

            pages_processed += 1;
            let final_url = fetched.url.to_string();
            let (title, description, content, language, links) =
                extract_page_metadata(&fetched.html, &final_url);
            let mut discovered = Vec::new();
            for (link, _) in &links {
                let Ok(link_url) = normalize_http_url(link) else {
                    continue;
                };
                if !belongs_to_site(link_url.host_str().unwrap_or_default(), &site_host) {
                    continue;
                }
                let link = link_url.to_string();
                if seen.insert(link.clone()) {
                    if seen.len() <= MAX_DISCOVERED_URLS {
                        queue.push_back(link.clone());
                        discovered.push(link);
                    }
                }
            }

            if title.as_deref().unwrap_or("").trim().is_empty() && content.trim().is_empty() {
                pages_failed += 1;
                publish_progress(
                    &task_state,
                    job_id,
                    &tracker,
                    &site_host,
                    category,
                    &discovered,
                    None,
                    1,
                    0,
                    1,
                )
                .await;
                continue;
            }

            match store_live_page(
                &task_state,
                domain_id,
                &final_url,
                title.as_deref(),
                description.as_deref(),
                &content,
                language.as_deref(),
                &links,
            )
            .await
            {
                Ok(page_id) => {
                    pages_saved += 1;
                    if let Err(error) = store_page_chunks(
                        &task_state,
                        page_id,
                        title.as_deref(),
                        description.as_deref(),
                        &content,
                    )
                    .await
                    {
                        pages_failed += 1;
                        eprintln!("Could not embed live page {final_url}: {error:#}");
                    }
                    let website = json!({
                        "domain": site_host,
                        "category": category,
                        "url": final_url,
                        "title": title,
                        "description": description,
                        "snippet": content.chars().take(500).collect::<String>(),
                        "crawl_timestamp": null,
                        "warc_filename": null,
                        "warc_offset": null,
                        "related_links": links.iter().take(100).map(|(url, anchor)| json!({"url":url,"anchor_text":anchor})).collect::<Vec<_>>(),
                    });
                    publish_progress(
                        &task_state,
                        job_id,
                        &tracker,
                        &site_host,
                        category,
                        &discovered,
                        Some(website),
                        1,
                        1,
                        0,
                    )
                    .await;
                }
                Err(error) => {
                    pages_failed += 1;
                    eprintln!("Could not store live page {final_url}: {error:#}");
                    publish_progress(
                        &task_state,
                        job_id,
                        &tracker,
                        &site_host,
                        category,
                        &discovered,
                        None,
                        1,
                        0,
                        1,
                    )
                    .await;
                }
            }
        }
    }

    let status = if pages_saved > 0 {
        "completed"
    } else {
        "failed"
    };
    task_state
        .db
        .execute(
            "UPDATE public.crawl_jobs SET status=$1,pages_processed=$2,pages_failed=$3,completed_at=NOW() WHERE id=$4",
            &[&status, &(pages_processed as i32), &(pages_failed as i32), &crawl_job_id],
        )
        .await
        .context("could not update live crawl history row")?;
    if pages_saved == 0 {
        bail!("the live seed page could not be fetched or had no extractable content");
    }

    let progress = tracker.lock().await.clone();
    let mut result = progress;
    result["status"] = json!("success");
    result["source"] = json!("live_web");
    result["index_collection"] = Value::Null;
    result["requested_domain"] = json!(seed.to_string());
    result["sector"] = json!(input.sector_id.clone().or_else(|| input.sector.clone()));
    result["keywords"] = json!(input.keywords);
    result["original_query"] = json!(input.original_query);
    result["domains"] = json!([site_host]);
    result["registered_domains"] = json!([]);
    result["matched_count"] = json!(pages_saved);
    result["crawled_pages"] = json!(pages_saved);
    result["crawl_failures"] = json!(pages_failed);
    result["needs_candidates"] = json!(false);
    result["needs_url_embeddings"] = json!(false);
    result["url_embedding_candidates"] = json!([]);
    result["message"] = json!(format!(
        "Live crawl complete. Saved {pages_saved} page(s) and found {} same-site URL(s).",
        result["candidate_urls"].as_array().map_or(0, Vec::len)
    ));
    Ok(result)
}

fn initial_progress(input: &SearchRequest, seed: &Url, site_host: &str) -> Value {
    json!({
        "status":"crawling",
        "source":"live_web",
        "index_collection":null,
        "requested_domain":seed.to_string(),
        "sector":input.sector_id.clone().or_else(|| input.sector.clone()),
        "keywords":input.keywords,
        "original_query":input.original_query,
        "domains":[],
        "registered_domains":[],
        "candidate_domains":[],
        "candidate_urls":input.candidate_urls,
        "websites":[],
        "matched_count":0,
        "crawled_pages":0,
        "pages_processed":0,
        "crawl_failures":0,
        "needs_candidates":false,
        "needs_url_embeddings":false,
        "url_embedding_candidates":[],
        "message":format!("Fetching {site_host} directly from the live website.")
    })
}

async fn fetch_live_page(
    client: &Client,
    start: Url,
    site_host: &str,
) -> Result<Option<FetchedPage>> {
    let mut current = start;
    for redirect_count in 0..=MAX_REDIRECTS {
        validate_public_url(&current, site_host).await?;
        let response = client
            .get(current.clone())
            .header(reqwest::header::ACCEPT, "text/html,application/xhtml+xml")
            .send()
            .await
            .with_context(|| format!("live HTTP request failed for {current}"))?;
        if response.status().is_redirection() {
            if redirect_count == MAX_REDIRECTS {
                bail!("too many redirects for {current}");
            }
            let location = response
                .headers()
                .get(reqwest::header::LOCATION)
                .and_then(|value| value.to_str().ok())
                .ok_or_else(|| anyhow!("redirect from {current} has no valid Location"))?;
            current = current
                .join(location)
                .context("redirect target URL is invalid")?;
            continue;
        }
        if response.status() == StatusCode::NOT_FOUND || response.status().is_client_error() {
            return Ok(None);
        }
        let response = response
            .error_for_status()
            .context("live website returned an error")?;
        let content_type = response
            .headers()
            .get(reqwest::header::CONTENT_TYPE)
            .and_then(|value| value.to_str().ok())
            .unwrap_or("")
            .to_ascii_lowercase();
        if !content_type.contains("text/html") && !content_type.contains("application/xhtml+xml") {
            return Ok(None);
        }
        if response
            .content_length()
            .is_some_and(|length| length as usize > MAX_HTML_BYTES)
        {
            bail!("live page exceeded the {MAX_HTML_BYTES}-byte limit");
        }
        let body = response
            .bytes()
            .await
            .context("could not read live HTML body")?;
        if body.len() > MAX_HTML_BYTES {
            bail!("live page exceeded the {MAX_HTML_BYTES}-byte limit");
        }
        let html = String::from_utf8_lossy(&body).into_owned();
        return Ok(Some(FetchedPage { url: current, html }));
    }
    Ok(None)
}

async fn validate_public_url(url: &Url, site_host: &str) -> Result<()> {
    if !matches!(url.scheme(), "http" | "https")
        || !url.username().is_empty()
        || url.password().is_some()
    {
        bail!("only public HTTP/HTTPS URLs without credentials can be crawled");
    }
    let host = url.host_str().ok_or_else(|| anyhow!("URL has no host"))?;
    if !belongs_to_site(host, site_host) {
        bail!("redirect or page URL left the seed website");
    }
    let port = url.port_or_known_default().unwrap_or(0);
    if port != 80 && port != 443 {
        bail!("only standard public HTTP/HTTPS ports are allowed");
    }
    if let Ok(ip) = host.parse::<IpAddr>() {
        if !is_public_ip(ip) {
            bail!("private or reserved IP addresses cannot be crawled");
        }
        return Ok(());
    }
    let lower_host = host.to_ascii_lowercase();
    if lower_host == "localhost"
        || lower_host.ends_with(".localhost")
        || lower_host.ends_with(".local")
    {
        bail!("local hostnames cannot be crawled");
    }
    let addresses = tokio::net::lookup_host((host, port))
        .await
        .with_context(|| format!("could not resolve public website host {host}"))?;
    let resolved: Vec<_> = addresses.map(|address| address.ip()).collect();
    if resolved.is_empty() || resolved.iter().any(|ip| !is_public_ip(*ip)) {
        bail!("website host resolved to a private or reserved address");
    }
    Ok(())
}

fn is_public_ip(ip: IpAddr) -> bool {
    match ip {
        IpAddr::V4(ip) => is_public_ipv4(ip),
        IpAddr::V6(ip) => {
            if let Some(mapped) = ip.to_ipv4_mapped() {
                return is_public_ipv4(mapped);
            }
            let first = ip.segments()[0];
            let in_global_unicast = (first & 0xe000) == 0x2000;
            in_global_unicast
                && !ip.is_loopback()
                && !ip.is_unspecified()
                && !ip.is_unique_local()
                && !ip.is_unicast_link_local()
                && !ip.is_multicast()
                && !(first == 0x2001 && ip.segments()[1] == 0x0db8)
        }
    }
}

fn is_public_ipv4(ip: Ipv4Addr) -> bool {
    let [a, b, c, _] = ip.octets();
    !ip.is_private()
        && !ip.is_loopback()
        && !ip.is_link_local()
        && !ip.is_broadcast()
        && !ip.is_unspecified()
        && !ip.is_multicast()
        && a != 0
        && !(a == 100 && (64..=127).contains(&b))
        && !(a == 192 && b == 0 && (c == 0 || c == 2))
        && !(a == 198 && (b == 18 || b == 19 || b == 51 && c == 100))
        && !(a == 203 && b == 0 && c == 113)
        && a < 224
}

fn normalize_http_url(value: &str) -> Result<Url> {
    let raw = value.trim();
    let raw = if raw.contains("://") {
        raw.to_string()
    } else {
        format!("https://{raw}")
    };
    let mut url = Url::parse(&raw).context("seed is not a valid website URL")?;
    if !matches!(url.scheme(), "http" | "https") {
        bail!("seed must use HTTP or HTTPS");
    }
    url.set_fragment(None);
    Ok(url)
}

fn site_root(host: &str) -> String {
    host.trim_start_matches("www.")
        .trim_end_matches('.')
        .to_ascii_lowercase()
}

fn belongs_to_site(host: &str, site_host: &str) -> bool {
    let host = site_root(host);
    host == site_host || host.ends_with(&format!(".{site_host}"))
}

async fn store_live_page(
    state: &AppState,
    domain_id: i64,
    url: &str,
    title: Option<&str>,
    description: Option<&str>,
    content: &str,
    language: Option<&str>,
    links: &[(String, Option<String>)],
) -> Result<i64> {
    let timestamp = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs()
        .to_string();
    let existing = state
        .db
        .query_opt(
            "SELECT id FROM public.web_pages WHERE url=$1 ORDER BY id LIMIT 1",
            &[&url],
        )
        .await?;
    let page_id = if let Some(row) = existing {
        let page_id: i64 = row.get(0);
        state.db.execute(
            "UPDATE public.web_pages SET domain_id=$1,crawl_source_id=NULL,title=$2,description=$3,content=$4,content_hash=NULL,language=$5,crawl_timestamp=$6,warc_filename=NULL,warc_offset=NULL,warc_length=NULL WHERE id=$7",
            &[&domain_id,&title,&description,&content,&language,&timestamp,&page_id],
        ).await?;
        page_id
    } else {
        state.db.query_one(
            "INSERT INTO public.web_pages (domain_id,crawl_source_id,url,title,description,content,content_hash,language,crawl_timestamp,warc_filename,warc_offset,warc_length,created_at) VALUES ($1,NULL,$2,$3,$4,$5,NULL,$6,$7,NULL,NULL,NULL,NOW()) RETURNING id",
            &[&domain_id,&url,&title,&description,&content,&language,&timestamp],
        ).await?.get(0)
    };
    store_links(&state.db, page_id, links).await?;
    Ok(page_id)
}

async fn publish_progress(
    state: &AppState,
    job_id: i64,
    tracker: &Arc<Mutex<Value>>,
    site_host: &str,
    category: &str,
    discovered_urls: &[String],
    website: Option<Value>,
    processed_delta: usize,
    saved_delta: usize,
    failed_delta: usize,
) {
    let mut progress = tracker.lock().await;
    if let Some(domains) = progress
        .get_mut("candidate_domains")
        .and_then(Value::as_array_mut)
    {
        if !domains
            .iter()
            .any(|item| item.get("domain").and_then(Value::as_str) == Some(site_host))
        {
            domains.push(
                json!({"domain":site_host,"category":category,"discovery_source":"live_seed"}),
            );
        }
    }
    if let Some(urls) = progress
        .get_mut("candidate_urls")
        .and_then(Value::as_array_mut)
    {
        for url in discovered_urls.iter().take(MAX_DISCOVERED_URLS) {
            if !urls
                .iter()
                .any(|item| item.get("url").and_then(Value::as_str) == Some(url.as_str()))
            {
                urls.push(json!({"url":url,"domain":site_host,"match_score":0,"discovery_source":"live_same_site_link"}));
            }
        }
    }
    if let (Some(website), Some(websites)) = (
        website,
        progress.get_mut("websites").and_then(Value::as_array_mut),
    ) {
        let url = website
            .get("url")
            .and_then(Value::as_str)
            .unwrap_or_default();
        if !websites
            .iter()
            .any(|item| item.get("url").and_then(Value::as_str) == Some(url))
        {
            websites.push(website);
        }
    }
    for (field, delta) in [
        ("pages_processed", processed_delta),
        ("crawled_pages", saved_delta),
        ("crawl_failures", failed_delta),
    ] {
        let current = progress.get(field).and_then(Value::as_u64).unwrap_or(0);
        progress[field] = json!(current + delta as u64);
    }
    let discovered = progress
        .get("candidate_urls")
        .and_then(Value::as_array)
        .map_or(0, Vec::len);
    let saved = progress
        .get("crawled_pages")
        .and_then(Value::as_u64)
        .unwrap_or(0);
    let processed = progress
        .get("pages_processed")
        .and_then(Value::as_u64)
        .unwrap_or(0);
    progress["message"] = json!(format!(
        "Found {discovered} same-site URL(s); saved {saved} live page(s), processed {processed}."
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
        eprintln!("Could not update live crawl job {job_id}: {error}");
    }
}
