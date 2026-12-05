//! HTTP endpoints for search, indexing, page extraction, and crawl jobs.
use super::commoncrawl::*;
use super::database::*;
use super::errors::*;
use super::models::*;
use super::page_indexing::*;
use super::state::*;
use super::utils::*;
use anyhow::{anyhow, Result};
use axum::{
    extract::{Path, Query, State},
    http::StatusCode,
    routing::{get, post},
    Json, Router,
};
use reqwest::Url;
use std::sync::Arc;

pub(crate) fn router(state: AppState) -> Router {
    Router::new()
        .route("/health", get(health))
        .route("/api/v1/search", post(search))
        .route("/api/v1/crawl-jobs", post(create_crawl_job))
        .route("/api/v1/crawl-jobs/:job_id", get(crawl_job_status))
        .route("/api/v1/pages/extract", post(extract_page))
        .route("/api/v1/pages/extract-live", post(extract_live_page))
        .route(
            "/internal/v1/pages/embed-missing",
            post(embed_missing_pages),
        )
        .route("/internal/v1/index/sectors", post(index_sectors))
        .route("/internal/v1/index/batch", post(index_batch))
        .route("/internal/v1/index/complete", post(complete_index_shard))
        .route("/internal/v1/index/progress", get(index_progress))
        .route(
            "/internal/v1/discovery/batch",
            post(store_query_discovery_batch),
        )
        .with_state(state)
}
pub(crate) async fn health() -> Json<serde_json::Value> {
    Json(serde_json::json!({"status":"healthy","service":"rust-crawler"}))
}

pub(crate) async fn create_crawl_job(
    State(state): State<AppState>,
    Json(mut input): Json<SearchRequest>,
) -> Result<Json<serde_json::Value>, ApiError> {
    if input.candidate_domains.is_empty() {
        return Err(ApiError(
            StatusCode::BAD_REQUEST,
            "candidate_domains is required".to_string(),
        ));
    }
    input.defer_crawl = false;
    input.metadata_only = false;
    input.pages_per_domain = Some(input.pages_per_domain.unwrap_or(15).clamp(1, 15));
    let sector = input.sector_group.clone().or_else(|| input.sector.clone());
    let (db, _permit) =
        connect_request_database(&state, sector.as_deref(), input.database_name.as_deref())
            .await
            .map_err(internal_error)?;
    let database_name = input
        .database_name
        .clone()
        .unwrap_or_else(|| state.database_config.default_database.clone());
    let query_key = if input.normalized_query.trim().is_empty() {
        input.original_query.to_lowercase()
    } else {
        input.normalized_query.to_lowercase()
    };
    let domains_json = serde_json::to_string(&input.candidate_domains)
        .map_err(|error| internal_error(error.into()))?;
    let seeds_json = serde_json::to_string(&input.candidate_urls)
        .map_err(|error| internal_error(error.into()))?;
    if let Some(row) = db.query_opt(
        "SELECT id,status FROM public.async_crawl_jobs WHERE payload::jsonb->>'database_name'=$1 AND lower(payload::jsonb->>'normalized_query')=$2 AND payload::jsonb->'candidate_domains'=$3::text::jsonb AND payload::jsonb->'candidate_urls'=$4::text::jsonb AND status IN ('queued','running') AND updated_at > NOW()-INTERVAL '15 minutes' ORDER BY id DESC LIMIT 1",
        &[&database_name, &query_key, &domains_json, &seeds_json],
    ).await.map_err(|error| internal_error(error.into()))? {
        let job_id: i64 = row.get(0);
        let status: String = row.get(1);
        return Ok(Json(serde_json::json!({"job_id":job_id,"status":status})));
    }
    let payload = serde_json::to_string(&input).map_err(|error| internal_error(error.into()))?;
    let row = db.query_one(
        "INSERT INTO public.async_crawl_jobs (status, payload, created_at, updated_at) VALUES ('queued',$1,NOW(),NOW()) RETURNING id",
        &[&payload],
    ).await.map_err(|error| internal_error(error.into()))?;
    let job_id: i64 = row.get(0);
    tokio::spawn(run_crawl_job(state.clone(), job_id, input));
    Ok(Json(serde_json::json!({"job_id":job_id,"status":"queued"})))
}

pub(crate) async fn run_crawl_job(state: AppState, job_id: i64, mut input: SearchRequest) {
    let sector = input.sector_group.clone().or_else(|| input.sector.clone());
    let database_name = input.database_name.clone();
    let (db, permit) =
        match connect_request_database(&state, sector.as_deref(), database_name.as_deref()).await {
            Ok(connection) => connection,
            Err(error) => {
                eprintln!("Could not start Common Crawl job {job_id}: {error:#}");
                return;
            }
        };
    if let Err(error) = db
        .execute(
            "UPDATE public.async_crawl_jobs SET status='running', updated_at=NOW() WHERE id=$1",
            &[&job_id],
        )
        .await
    {
        eprintln!("Could not mark Common Crawl job {job_id} running: {error}");
        return;
    }
    drop(permit);
    drop(db);

    let initial_result = serde_json::json!({
        "status": "crawling",
        "source": if input.live_crawl { "live_web" } else { "common_crawl" },
        "index_collection": input.index_collection.clone(),
        "requested_domain": null,
        "sector": input.sector_id.clone().or_else(|| input.sector.clone()),
        "keywords": input.keywords.clone(),
        "original_query": if input.original_query.trim().is_empty() { input.normalized_query.clone() } else { input.original_query.clone() },
        "domains": [],
        "registered_domains": [],
        "candidate_domains": [],
        "candidate_urls": input.candidate_urls.clone(),
        "websites": [],
        "matched_count": 0,
        "crawled_pages": 0,
        "pages_processed": 0,
        "crawl_failures": 0,
        "needs_candidates": false,
        "needs_url_embeddings": false,
        "url_embedding_candidates": [],
        "message": if input.live_crawl { "Seed URL queued. Fetching the live page and its same-site links." } else { "Seed URL queued. Looking up archived pages in Common Crawl." }
    });
    input.progress_job_id = Some(job_id);
    input.progress_tracker = Some(Arc::new(tokio::sync::Mutex::new(initial_result.clone())));
    if let Ok((db, _permit)) =
        connect_request_database(&state, sector.as_deref(), database_name.as_deref()).await
    {
        let encoded = initial_result.to_string();
        let _ = db
            .execute(
                "UPDATE public.async_crawl_jobs SET result_json=$1,updated_at=NOW() WHERE id=$2",
                &[&encoded, &job_id],
            )
            .await;
    }

    let result = if input.live_crawl {
        crate::livecrawl::crawl_live_seed(&state, job_id, &input).await
    } else {
        match search(State(state.clone()), Json(input)).await {
            Ok(Json(response)) => serde_json::to_value(response).map_err(Into::into),
            Err(error) => Err(anyhow!(error.1)),
        }
    };
    let (status, result_json, last_error) = match result {
        Ok(value) => ("completed", Some(value.to_string()), None),
        Err(error) => ("failed", None, Some(format!("{error:#}"))),
    };
    match connect_request_database(&state, sector.as_deref(), database_name.as_deref()).await {
        Ok((db, _permit)) => {
            if let Err(error) = db.execute(
                "UPDATE public.async_crawl_jobs SET status=$1, result_json=$2, last_error=$3, updated_at=NOW(), completed_at=NOW() WHERE id=$4",
                &[&status, &result_json, &last_error, &job_id],
            ).await {
                eprintln!("Could not save Common Crawl job {job_id} result: {error}");
            }
        }
        Err(error) => eprintln!("Could not save Common Crawl job {job_id} status: {error:#}"),
    }
}

pub(crate) async fn crawl_job_status(
    State(state): State<AppState>,
    Path(job_id): Path<i64>,
    Query(query): Query<CrawlJobDatabaseQuery>,
) -> Result<Json<serde_json::Value>, ApiError> {
    let (db, _permit) = connect_request_database(
        &state,
        query.sector_group.as_deref(),
        Some(&query.database_name),
    )
    .await
    .map_err(internal_error)?;
    let row = db
        .query_opt(
            "SELECT status, result_json, last_error FROM public.async_crawl_jobs WHERE id=$1",
            &[&job_id],
        )
        .await
        .map_err(|error| internal_error(error.into()))?
        .ok_or_else(|| ApiError(StatusCode::NOT_FOUND, "crawl job not found".to_string()))?;
    let status: String = row.get(0);
    let result_json: Option<String> = row.get(1);
    let last_error: Option<String> = row.get(2);
    let result = result_json
        .map(|value| serde_json::from_str::<serde_json::Value>(&value))
        .transpose()
        .map_err(|error| internal_error(error.into()))?;
    Ok(Json(
        serde_json::json!({"job_id":job_id,"status":status,"result":result,"error":last_error}),
    ))
}

pub(crate) async fn index_sectors(
    State(state): State<AppState>,
    Json(input): Json<SectorEmbeddingsRequest>,
) -> Result<Json<serde_json::Value>, ApiError> {
    let mut stored = 0usize;
    for sector in input.sectors {
        validate_index_sector(&sector.sector)?;
        let vector = embedding_literal(&sector.embedding)?;
        let (db, _permit) = connect_request_database(&state, Some(&sector.sector), None)
            .await
            .map_err(internal_error)?;
        db.execute(
            r#"INSERT INTO public.cc_index_sectors (sector, description, embedding, model_name, updated_at)
               VALUES ($1,$2,$3::text::vector,'BAAI/bge-small-en-v1.5',NOW())
               ON CONFLICT (sector) DO UPDATE SET description=EXCLUDED.description,
                 embedding=EXCLUDED.embedding, model_name=EXCLUDED.model_name, updated_at=NOW()"#,
            &[&sector.sector, &sector.description, &vector],
        ).await.map_err(|error| internal_error(error.into()))?;
        stored += 1;
    }
    Ok(Json(serde_json::json!({"stored_sector_vectors": stored})))
}

pub(crate) async fn index_batch(
    State(state): State<AppState>,
    Json(input): Json<IndexBatchRequest>,
) -> Result<Json<serde_json::Value>, ApiError> {
    validate_index_sector(&input.sector)?;
    if input.collection.trim().is_empty() || input.shard_path.trim().is_empty() {
        return Err(ApiError(
            StatusCode::BAD_REQUEST,
            "collection and shard_path are required".to_string(),
        ));
    }
    let (db, _permit) = connect_request_database(&state, Some(&input.sector), None)
        .await
        .map_err(internal_error)?;
    db.execute(
        r#"INSERT INTO public.cc_index_shards
           (collection_name, shard_path, sector, status, started_at, updated_at)
           VALUES ($1,$2,$3,'processing',NOW(),NOW())
           ON CONFLICT (collection_name, shard_path, sector) DO UPDATE SET
             status='processing', last_error=NULL, updated_at=NOW()"#,
        &[&input.collection, &input.shard_path, &input.sector],
    )
    .await
    .map_err(|error| internal_error(error.into()))?;

    let mut wire_domains = Vec::with_capacity(input.domains.len());
    let mut domain_count = 0usize;
    let mut url_count = 0usize;
    for domain in input.domains {
        let normalized_domain = normalize_domain(&domain.domain)
            .map_err(|error| ApiError(StatusCode::BAD_REQUEST, error.to_string()))?;
        if !domain.sector_score.is_finite() || !(0.0..=1.0).contains(&domain.sector_score) {
            return Err(ApiError(
                StatusCode::BAD_REQUEST,
                "sector_score must be a finite number from 0 to 1".to_string(),
            ));
        }
        let embedding = embedding_literal(&domain.embedding)?;
        for sample in &domain.sample_urls {
            let parsed = Url::parse(&sample.url).map_err(|_| {
                ApiError(
                    StatusCode::BAD_REQUEST,
                    format!("invalid sample URL: {}", sample.url),
                )
            })?;
            if !matches!(parsed.scheme(), "http" | "https") {
                return Err(ApiError(
                    StatusCode::BAD_REQUEST,
                    "sample URLs must use HTTP or HTTPS".to_string(),
                ));
            }
        }
        wire_domains.push(serde_json::json!({
            "domain": normalized_domain,
            "sector_score": domain.sector_score,
            "embedding": embedding,
            "sample_urls": domain.sample_urls,
        }));
        domain_count += 1;
        url_count += domain.sample_urls.len();
    }
    if !wire_domains.is_empty() {
        let payload = serde_json::Value::Array(wire_domains);
        let payload = serde_json::to_string(&payload)
            .map_err(|error| ApiError(StatusCode::BAD_REQUEST, error.to_string()))?;
        db.execute(
            r#"WITH batch AS (
                 SELECT * FROM jsonb_to_recordset($1::jsonb)
                 AS x(domain text, sector_score real, embedding text, sample_urls jsonb)
               )
               INSERT INTO public.cc_index_domains
                 (sector, domain, sector_similarity, domain_embedding, representative_urls, collection_name, processed_at)
               SELECT $2, domain, sector_score, embedding::vector, sample_urls, $3, NOW() FROM batch
               ON CONFLICT (sector, domain) DO UPDATE SET
                 sector_similarity=EXCLUDED.sector_similarity, domain_embedding=EXCLUDED.domain_embedding,
                 representative_urls=EXCLUDED.representative_urls, collection_name=EXCLUDED.collection_name,
                 classification_status='candidate', processed_at=NOW()"#,
            &[&payload, &input.sector, &input.collection],
        ).await.map_err(|error| internal_error(error.into()))?;
        db.execute(
            r#"WITH batch AS (
                 SELECT * FROM jsonb_to_recordset($1::jsonb)
                 AS x(domain text)
               )
               INSERT INTO public.domains (domain_name, category)
               SELECT DISTINCT domain, $2 FROM batch
               ON CONFLICT (domain_name) DO UPDATE SET category=EXCLUDED.category"#,
            &[&payload, &input.sector],
        )
        .await
        .map_err(|error| internal_error(error.into()))?;
        db.execute(
            r#"WITH domain_rows AS (
                 SELECT * FROM jsonb_to_recordset($1::jsonb)
                 AS x(domain text, sample_urls jsonb)
               ), items AS (
                 SELECT d.domain, u.* FROM domain_rows d
                 CROSS JOIN LATERAL jsonb_to_recordset(d.sample_urls) AS u(
                   url text, status integer, mime_type text, language text,
                   warc_filename text, warc_offset bigint, warc_length bigint, fetch_time text)
               )
               INSERT INTO public.cc_index_urls
                 (sector, domain, url, collection_name, http_status, mime_type, language,
                  warc_filename, warc_offset, warc_length, fetch_time)
               SELECT $2, domain, url, $3, status, mime_type, language,
                      warc_filename, warc_offset, warc_length, fetch_time FROM items
               ON CONFLICT (sector, url, collection_name) DO UPDATE SET
                 domain=EXCLUDED.domain, http_status=EXCLUDED.http_status, mime_type=EXCLUDED.mime_type,
                 language=EXCLUDED.language, warc_filename=EXCLUDED.warc_filename,
                 warc_offset=EXCLUDED.warc_offset, warc_length=EXCLUDED.warc_length, fetch_time=EXCLUDED.fetch_time"#,
            &[&payload, &input.sector, &input.collection],
        ).await.map_err(|error| internal_error(error.into()))?;
    }
    db.execute(
        r#"UPDATE public.cc_index_shards SET domain_count=GREATEST(domain_count,$4), updated_at=NOW()
           WHERE collection_name=$1 AND shard_path=$2 AND sector=$3"#,
        &[&input.collection, &input.shard_path, &input.sector, &input.domain_count],
    ).await.map_err(|error| internal_error(error.into()))?;
    Ok(Json(
        serde_json::json!({"domains_upserted":domain_count,"sample_urls_upserted":url_count}),
    ))
}

pub(crate) async fn complete_index_shard(
    State(state): State<AppState>,
    Json(input): Json<IndexCompleteRequest>,
) -> Result<Json<serde_json::Value>, ApiError> {
    validate_index_sector(&input.sector)?;
    if input.status != "completed" && input.status != "failed" {
        return Err(ApiError(
            StatusCode::BAD_REQUEST,
            "status must be completed or failed".to_string(),
        ));
    }
    let (db, _permit) = connect_request_database(&state, Some(&input.sector), None)
        .await
        .map_err(internal_error)?;
    db.execute(
        r#"INSERT INTO public.cc_index_shards
           (collection_name, shard_path, sector, status, domain_count, last_error, started_at, updated_at, completed_at)
           VALUES ($1,$2,$3,$4,$5,$6,NOW(),NOW(),CASE WHEN $4='completed' THEN NOW() ELSE NULL END)
           ON CONFLICT (collection_name, shard_path, sector) DO UPDATE SET
             status=EXCLUDED.status, domain_count=EXCLUDED.domain_count,
             last_error=EXCLUDED.last_error, updated_at=NOW(),
             completed_at=CASE WHEN EXCLUDED.status='completed' THEN NOW() ELSE NULL END"#,
        &[&input.collection, &input.shard_path, &input.sector, &input.status,
          &input.domain_count, &input.error],
    ).await.map_err(|error| internal_error(error.into()))?;
    Ok(Json(
        serde_json::json!({"status":input.status,"shard":input.shard_path}),
    ))
}

pub(crate) async fn index_progress(
    State(state): State<AppState>,
    Query(query): Query<IndexProgressQuery>,
) -> Result<Json<serde_json::Value>, ApiError> {
    validate_index_sector(&query.sector)?;
    let (db, _permit) = connect_request_database(&state, Some(&query.sector), None)
        .await
        .map_err(internal_error)?;
    let rows = db.query(
        "SELECT shard_path FROM public.cc_index_shards WHERE collection_name=$1 AND sector=$2 AND status='completed' ORDER BY shard_path",
        &[&query.collection, &query.sector],
    ).await.map_err(|error| internal_error(error.into()))?;
    let completed: Vec<String> = rows.into_iter().map(|row| row.get(0)).collect();
    Ok(Json(
        serde_json::json!({"collection":query.collection,"sector":query.sector,"completed_shards":completed}),
    ))
}

pub(crate) async fn store_query_discovery_batch(
    State(state): State<AppState>,
    Json(input): Json<QueryDiscoveryBatchRequest>,
) -> Result<Json<serde_json::Value>, ApiError> {
    validate_index_sector(&input.sector_id)?;
    if input.collection.trim().is_empty()
        || input.database_name.trim().is_empty()
        || !matches!(input.sector_group.as_str(), "technology" | "health")
        || input.domains.len() > 100
        || input.urls.len() > 1000
    {
        return Err(ApiError(
            StatusCode::BAD_REQUEST,
            "invalid query-discovery batch or sector routing metadata".to_string(),
        ));
    }

    let (mut db, _permit) = connect_request_database(
        &state,
        Some(&input.sector_group),
        Some(&input.database_name),
    )
    .await
    .map_err(internal_error)?;
    let transaction = db
        .transaction()
        .await
        .map_err(|error| internal_error(error.into()))?;
    let mut domains = input.domains;
    domains.extend(input.urls.iter().map(|item| item.domain.clone()));
    domains.sort();
    domains.dedup();
    let mut domain_count = 0usize;
    for raw_domain in domains {
        let domain = normalize_domain(&raw_domain)
            .map_err(|error| ApiError(StatusCode::BAD_REQUEST, error.to_string()))?;
        transaction
            .execute(
                r#"INSERT INTO public.domains (domain_name,category)
                   VALUES ($1,$2)
                   ON CONFLICT (domain_name) DO UPDATE SET category=EXCLUDED.category"#,
                &[&domain, &input.sector_id],
            )
            .await
            .map_err(|error| internal_error(error.into()))?;
        domain_count += 1;
    }

    let mut url_count = 0usize;
    for item in input.urls {
        let domain = normalize_domain(&item.domain)
            .map_err(|error| ApiError(StatusCode::BAD_REQUEST, error.to_string()))?;
        let parsed = Url::parse(&item.url).map_err(|_| {
            ApiError(
                StatusCode::BAD_REQUEST,
                format!("invalid discovered URL: {}", item.url),
            )
        })?;
        if !matches!(parsed.scheme(), "http" | "https")
            || !parsed
                .host_str()
                .is_some_and(|host| host == domain || host.ends_with(&format!(".{domain}")))
        {
            return Err(ApiError(
                StatusCode::BAD_REQUEST,
                "discovered URL must be HTTP(S) and belong to its registered domain".to_string(),
            ));
        }
        let status = item.http_status.unwrap_or(200);
        if status != 200 {
            continue;
        }
        let mime = item.mime_type.as_deref().unwrap_or("text/html");
        transaction
            .execute(
                r#"INSERT INTO public.cc_index_urls
                   (sector,domain,url,collection_name,http_status,mime_type,warc_filename,
                    warc_offset,warc_length,fetch_time)
                   VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10)
                   ON CONFLICT (sector,url,collection_name) DO UPDATE SET
                     domain=EXCLUDED.domain,http_status=EXCLUDED.http_status,mime_type=EXCLUDED.mime_type,
                     warc_filename=EXCLUDED.warc_filename,warc_offset=EXCLUDED.warc_offset,
                     warc_length=EXCLUDED.warc_length,fetch_time=EXCLUDED.fetch_time"#,
                &[
                    &input.sector_id,
                    &domain,
                    &item.url,
                    &input.collection,
                    &status,
                    &mime,
                    &item.warc_filename,
                    &item.warc_offset,
                    &item.warc_length,
                    &item.fetch_time,
                ],
            )
            .await
            .map_err(|error| internal_error(error.into()))?;
        transaction
            .execute(
                r#"INSERT INTO public.common_crawl_urls
                   (sector,domain,url,crawl_id,capture_timestamp,digest,warc_filename,
                    warc_offset,warc_length,http_status,mime_type)
                   VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11)
                   ON CONFLICT (crawl_id,url,capture_timestamp) DO UPDATE SET
                     domain=EXCLUDED.domain,warc_filename=EXCLUDED.warc_filename,
                     warc_offset=EXCLUDED.warc_offset,warc_length=EXCLUDED.warc_length,
                     http_status=EXCLUDED.http_status,mime_type=EXCLUDED.mime_type"#,
                &[
                    &input.sector_group,
                    &domain,
                    &item.url,
                    &input.collection,
                    &item.fetch_time.as_deref().unwrap_or(""),
                    &item.digest,
                    &item.warc_filename,
                    &item.warc_offset,
                    &item.warc_length,
                    &status,
                    &mime,
                ],
            )
            .await
            .map_err(|error| internal_error(error.into()))?;
        url_count += 1;
    }
    transaction
        .commit()
        .await
        .map_err(|error| internal_error(error.into()))?;
    Ok(Json(serde_json::json!({
        "domains_saved": domain_count,
        "urls_saved": url_count,
        "database_name": input.database_name,
    })))
}

pub(crate) fn validate_index_sector(sector: &str) -> Result<(), ApiError> {
    if sector.is_empty()
        || sector.len() > 50
        || !sector.chars().all(|character| {
            character.is_ascii_lowercase() || character.is_ascii_digit() || character == '_'
        })
    {
        return Err(ApiError(
            StatusCode::BAD_REQUEST,
            "sector must be a lowercase sector id using letters, numbers, and underscores"
                .to_string(),
        ));
    }
    Ok(())
}

pub(crate) async fn extract_page(
    State(state): State<AppState>,
    Json(input): Json<ExtractRequest>,
) -> Result<Json<serde_json::Value>, ApiError> {
    let url = input.url.trim();
    if url.is_empty() || Url::parse(url).is_err() {
        return Err(ApiError(
            StatusCode::BAD_REQUEST,
            "url must be a complete http(s) URL".to_string(),
        ));
    }
    let sector = normalize_sector(input.sector);
    let (db, _db_permit) =
        connect_request_database(&state, sector.as_deref(), input.database_name.as_deref())
            .await
            .map_err(internal_error)?;
    let mut state = state;
    state.db = Arc::new(db);
    let row = state
        .db
        .query_opt(
            r#"SELECT domain, crawl_id, capture_timestamp, digest, warc_filename,
                  warc_offset, warc_length, extracted_text, sector, http_status, mime_type
           FROM (
             SELECT domain, crawl_id, capture_timestamp, digest, warc_filename,
                    warc_offset, warc_length,
                    COALESCE(extracted_text,
                      (SELECT content FROM public.web_pages WHERE url=$1 ORDER BY id DESC LIMIT 1)) AS extracted_text,
                    sector, http_status, mime_type, url
             FROM public.common_crawl_urls WHERE url=$1
             UNION ALL
             SELECT domain, collection_name AS crawl_id, COALESCE(fetch_time,'') AS capture_timestamp,
                    NULL::text AS digest, warc_filename, warc_offset, warc_length,
                    (SELECT content FROM public.web_pages WHERE url=$1 ORDER BY id DESC LIMIT 1) AS extracted_text,
                    sector, http_status, mime_type, url
             FROM public.cc_index_urls
             WHERE url=$1 AND warc_filename IS NOT NULL AND warc_offset IS NOT NULL AND warc_length IS NOT NULL
           ) AS captures
           ORDER BY capture_timestamp DESC LIMIT 1"#,
            &[&url],
        )
        .await
        .map_err(|error| internal_error(error.into()))?
        .ok_or_else(|| {
            ApiError(
                StatusCode::NOT_FOUND,
                "URL is not indexed in this database".to_string(),
            )
        })?;
    let domain: String = row.get(0);
    let crawl_id: String = row.get(1);
    let timestamp: String = row.get(2);
    let digest: Option<String> = row.get(3);
    let filename: Option<String> = row.get(4);
    let offset: Option<i64> = row.get(5);
    let length: Option<i64> = row.get(6);
    let cached_text: Option<String> = row.get(7);
    let stored_sector: String = row.get(8);
    let http_status: Option<i32> = row.get(9);
    let mime_type: Option<String> = row.get(10);
    let cached = cached_text.is_some();
    let content = if let Some(text) = cached_text {
        text
    } else {
        let record = CdxRecord {
            timestamp: timestamp.clone(),
            url: url.to_string(),
            digest: digest.clone(),
            filename: filename.clone(),
            offset: offset.map(|v| v.to_string()),
            length: length.map(|v| v.to_string()),
            status: Some("200".to_string()),
            mime: Some("text/html".to_string()),
        };
        let domain_id = ensure_domain(
            &state.db,
            &domain,
            sector.as_deref().or(Some(&stored_sector)),
        )
        .await
        .map_err(internal_error)?;
        let source_id = ensure_crawl_source(&state.db, &crawl_id)
            .await
            .map_err(internal_error)?;
        fetch_and_store_page(&state, domain_id, source_id, &record)
            .await
            .map_err(internal_error)?;
        let content: Option<String> = state
            .db
            .query_opt(
                "SELECT content FROM public.web_pages WHERE url=$1 ORDER BY id DESC LIMIT 1",
                &[&url],
            )
            .await
            .map_err(|error| internal_error(error.into()))?
            .map(|row| row.get(0));
        let content = content.unwrap_or_default();
        state
            .db
            .execute(
                r#"INSERT INTO public.common_crawl_urls
               (sector,domain,url,crawl_id,capture_timestamp,digest,warc_filename,warc_offset,
                warc_length,http_status,mime_type,extracted_text,extracted_at)
               VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,NOW())
               ON CONFLICT (crawl_id,url,capture_timestamp) DO UPDATE SET
                 extracted_text=EXCLUDED.extracted_text, extracted_at=NOW()"#,
                &[
                    &stored_sector,
                    &domain,
                    &url,
                    &crawl_id,
                    &timestamp,
                    &digest,
                    &filename,
                    &offset,
                    &length,
                    &http_status,
                    &mime_type,
                    &content,
                ],
            )
            .await
            .map_err(|error| internal_error(error.into()))?;
        content
    };
    let top_lines = preview_lines(&content, 30, 120);
    Ok(Json(
        serde_json::json!({"url":url,"domain":domain,"sector":sector.unwrap_or(stored_sector),"cached":cached,"top_lines":top_lines}),
    ))
}

pub(crate) async fn extract_live_page(
    State(state): State<AppState>,
    Json(input): Json<ExtractRequest>,
) -> Result<Json<serde_json::Value>, ApiError> {
    crate::livecrawl::extract_live_url(&state, &input)
        .await
        .map(Json)
        .map_err(internal_error)
}

pub(crate) async fn embed_missing_pages(
    State(state): State<AppState>,
    Json(input): Json<EmbedMissingPagesRequest>,
) -> Result<Json<serde_json::Value>, ApiError> {
    if !(1..=500).contains(&input.limit) {
        return Err(ApiError(
            StatusCode::BAD_REQUEST,
            "limit must be between 1 and 500".to_string(),
        ));
    }
    let (db, _permit) = connect_request_database(
        &state,
        input.sector_group.as_deref(),
        Some(&input.database_name),
    )
    .await
    .map_err(internal_error)?;
    let mut state = state;
    state.db = Arc::new(db);
    let rows = state
        .db
        .query(
            r#"SELECT p.id, p.title, p.description, p.content
           FROM public.web_pages p
           WHERE COALESCE(p.content, p.description, p.title, '') <> ''
             AND NOT EXISTS (SELECT 1 FROM public.web_page_chunks c WHERE c.page_id=p.id)
           ORDER BY p.id LIMIT $1"#,
            &[&input.limit],
        )
        .await
        .map_err(|error| internal_error(error.into()))?;
    let mut pages_indexed = 0usize;
    let mut chunks_indexed = 0usize;
    for row in rows {
        let page_id: i64 = row.get(0);
        let title: Option<String> = row.get(1);
        let description: Option<String> = row.get(2);
        let content: Option<String> = row.get(3);
        chunks_indexed += store_page_chunks(
            &state,
            page_id,
            title.as_deref(),
            description.as_deref(),
            content.as_deref().unwrap_or(""),
        )
        .await
        .map_err(internal_error)?;
        pages_indexed += 1;
    }
    Ok(Json(serde_json::json!({
        "database_name": input.database_name,
        "pages_indexed": pages_indexed,
        "chunks_indexed": chunks_indexed,
        "remaining_limit_reached": pages_indexed as i64 == input.limit,
    })))
}

pub(crate) fn preview_lines(text: &str, limit: usize, width: usize) -> Vec<String> {
    let mut lines = Vec::new();
    let mut current = String::new();
    for word in text.split_whitespace() {
        if !current.is_empty() && current.chars().count() + word.chars().count() + 1 > width {
            lines.push(std::mem::take(&mut current));
            if lines.len() >= limit {
                return lines;
            }
        }
        if !current.is_empty() {
            current.push(' ');
        }
        current.push_str(word);
    }
    if !current.is_empty() && lines.len() < limit {
        lines.push(current);
    }
    lines
}

pub(crate) async fn search(
    State(state): State<AppState>,
    Json(mut input): Json<SearchRequest>,
) -> Result<Json<SearchResponse>, ApiError> {
    let keywords = clean_keywords(&input.keywords);
    // Natural-language queries often contain multiple distinct entities (for
    // example, Java AND Python). Match any keyword, then rank relevant pages.
    let keyword_query = keywords.join(" OR ");
    let sector = normalize_sector(input.sector_group.take().or_else(|| input.sector.take()));
    let index_sector = input.sector_id.clone().or_else(|| sector.clone());
    let (db, _db_permit) =
        connect_request_database(&state, sector.as_deref(), input.database_name.as_deref())
            .await
            .map_err(internal_error)?;
    let mut state = state;
    state.db = Arc::new(db);
    let query_embedding = if input.query_embedding.is_empty() {
        None
    } else {
        if input.query_embedding.len() != 384
            || input.query_embedding.iter().any(|value| !value.is_finite())
        {
            return Err(ApiError(
                StatusCode::BAD_REQUEST,
                "query_embedding must contain 384 finite numbers".to_string(),
            ));
        }
        Some(input.query_embedding.clone())
    };
    if !input.url_embeddings.is_empty() {
        let Some(target_sector) = index_sector.as_deref() else {
            return Err(ApiError(
                StatusCode::BAD_REQUEST,
                "sector is required with url_embeddings".to_string(),
            ));
        };
        store_url_embeddings(&state.db, target_sector, &input.url_embeddings)
            .await
            .map_err(internal_error)?;
    }
    let requested_domain = input
        .requested_domain
        .as_deref()
        .map(normalize_domain)
        .transpose()
        .map_err(|error| ApiError(StatusCode::BAD_REQUEST, error.to_string()))?;
    // An explicit hostname is the strongest scope. Its stored category may be
    // absent or stale, so do not let sector metadata hide pages for that host.
    let sector_filter = if requested_domain.is_some() {
        None
    } else {
        sector.as_deref()
    };

    let mut websites = db_search(
        &state.db,
        requested_domain.as_deref(),
        sector_filter,
        &keyword_query,
        query_embedding.as_deref(),
    )
    .await
    .map_err(internal_error)?;
    if websites.is_empty() {
        websites = db_search_url_metadata(
            &state.db,
            sector_filter,
            index_sector.as_deref(),
            &keywords,
            query_embedding.as_deref(),
        )
        .await
        .map_err(internal_error)?;
    }
    let registered_domains = if websites.is_empty()
        && requested_domain.is_none()
        && input.candidate_domains.is_empty()
    {
        db_registered_domains(&state.db, &keywords)
            .await
            .map_err(internal_error)?
    } else {
        Vec::new()
    };
    let mut crawl_id = None;
    let mut crawled_pages = 0usize;
    let mut crawl_failures = 0usize;
    let mut candidate_domains = Vec::new();
    for raw_candidate in &input.candidate_domains {
        let mut candidate = match raw_candidate {
            CandidateDomainInput::Name(domain) => CandidateDomain {
                domain: domain.clone(),
                captures: None,
                matched_pages: None,
                example_url: None,
                discovery_source: None,
                category: None,
                similarity: None,
            },
            CandidateDomainInput::Details(details) => details.clone(),
        };
        candidate.domain = normalize_domain(&candidate.domain)
            .map_err(|error| ApiError(StatusCode::BAD_REQUEST, error.to_string()))?;
        if !candidate_domains
            .iter()
            .any(|existing: &CandidateDomain| existing.domain == candidate.domain)
        {
            candidate_domains.push(candidate);
        }
    }
    if candidate_domains.is_empty() {
        candidate_domains.extend(registered_domains.iter().map(|domain| CandidateDomain {
            domain: domain.clone(),
            captures: None,
            matched_pages: None,
            example_url: None,
            discovery_source: Some("postgres_registered_domain".to_string()),
            category: None,
            similarity: None,
        }));
    }
    if candidate_domains.is_empty() && requested_domain.is_none() && registered_domains.is_empty() {
        if let (Some(target_sector), Some(embedding)) =
            (index_sector.as_deref(), query_embedding.as_deref())
        {
            candidate_domains = db_semantic_domain_candidates(
                &state.db,
                target_sector,
                embedding,
                state.domain_similarity_threshold,
            )
            .await
            .map_err(internal_error)?;
        }
    }
    if candidate_domains.is_empty()
        && websites.is_empty()
        && requested_domain.is_none()
        && registered_domains.is_empty()
    {
        let catalog_name = std::env::var("TRANCO_DB_NAME")
            .unwrap_or_else(|_| "searchengine_catalog".to_string());
        match connect_database_to(&state.database_config, &catalog_name).await {
            Ok(catalog_db) => match db_tranco_domain_candidates(&catalog_db, &keywords).await {
                Ok(candidates) => candidate_domains = candidates,
                Err(error) => eprintln!("Tranco domain lookup unavailable: {error:#}"),
            },
            Err(error) => eprintln!("Tranco catalog database unavailable: {error:#}"),
        }
    }

    let candidate_names: Vec<String> = candidate_domains
        .iter()
        .map(|candidate| candidate.domain.clone())
        .collect();
    let mut candidate_urls = if let Some(target_sector) = index_sector.as_deref() {
        db_indexed_candidate_urls(
            &state.db,
            target_sector,
            &candidate_names,
            query_embedding.as_deref(),
        )
        .await
        .map_err(internal_error)?
    } else {
        Vec::new()
    };

    if !input.force_crawl {
        if let (Some(target_sector), Some(embedding)) =
            (index_sector.as_deref(), query_embedding.as_deref())
        {
            let url_embedding_candidates =
                db_unembedded_url_candidates(&state.db, target_sector, &candidate_names)
                    .await
                    .map_err(internal_error)?;
            if !url_embedding_candidates.is_empty() {
                let domains: Vec<String> = candidate_domains
                    .iter()
                    .map(|candidate| candidate.domain.clone())
                    .collect();
                let original_query = if input.original_query.trim().is_empty() {
                    input.normalized_query.clone()
                } else {
                    input.original_query.clone()
                };
                let _ = embedding;
                return Ok(Json(SearchResponse {
                    status: "embedding_required".to_string(),
                    source: "pgvector-domain-index".to_string(),
                    index_collection: input.index_collection.clone(),
                    requested_domain: requested_domain.clone(),
                    sector: sector.clone(),
                    keywords: keywords.clone(),
                    original_query,
                    domains,
                    registered_domains: registered_domains.clone(),
                    candidate_domains,
                    candidate_urls,
                    websites: Vec::new(),
                    matched_count: 0,
                    crawled_pages: 0,
                    crawl_failures: 0,
                    needs_candidates: false,
                    needs_url_embeddings: true,
                    url_embedding_candidates,
                    message: "Candidate-domain URLs need embeddings; Go will compute them through Python and resubmit.".to_string(),
                }));
            }
        }
    }
    let mut targets: Vec<String> = candidate_domains
        .iter()
        .map(|candidate| candidate.domain.clone())
        .collect();
    if targets.is_empty() {
        if let Some(domain) = requested_domain.as_ref() {
            targets.push(domain.clone());
        }
    }

    if !input.defer_crawl
        && (input.force_crawl || websites.len() < TOP_K as usize)
        && !targets.is_empty()
    {
        let (collection, index_url) = selected_index(&state, input.index_collection.as_deref())
            .await
            .map_err(internal_error)?;
        crawl_id = Some(collection.clone());
        let source_id = ensure_crawl_source(&state.db, &collection)
            .await
            .map_err(internal_error)?;
        let target_count = targets.len();
        let mut crawl_tasks = tokio::task::JoinSet::new();
        for (index, domain) in targets.into_iter().enumerate() {
            let page_budget = match input.pages_per_domain {
                Some(requested) => requested.clamp(1, 15),
                None => (state.page_limit / target_count
                    + usize::from(index < state.page_limit % target_count))
                .min(6),
            };
            if page_budget == 0 {
                continue;
            }
            let task_state = state.clone();
            let task_sector = sector.clone();
            let task_collection = collection.clone();
            let task_index_url = index_url.clone();
            let task_keywords = keywords.clone();
            let task_candidate_urls: Vec<CandidateURL> = input
                .candidate_urls
                .iter()
                .filter(|candidate| candidate.domain.eq_ignore_ascii_case(&domain))
                .cloned()
                .collect();
            let task_source_id = source_id;
            let task_progress_tracker = input.progress_tracker.clone();
            let task_progress_job_id = input.progress_job_id;
            crawl_tasks.spawn(async move {
                let permit = match task_state.index_semaphore.clone().acquire_owned().await {
                    Ok(permit) => permit,
                    Err(error) => {
                        return (
                            domain,
                            Err(anyhow!("Common Crawl concurrency control failed: {error}")),
                        )
                    }
                };
                let result = crawl_domain(
                    &task_state,
                    &domain,
                    task_sector.as_deref(),
                    &task_collection,
                    &task_index_url,
                    &task_keywords,
                    &task_candidate_urls,
                    task_source_id,
                    page_budget,
                    input.metadata_only,
                    task_progress_job_id,
                    task_progress_tracker,
                )
                .await;
                drop(permit);
                (domain, result)
            });
        }
        while let Some(task_result) = crawl_tasks.join_next().await {
            match task_result {
                Ok((_domain, Ok((saved, failed)))) => {
                    crawled_pages += saved;
                    crawl_failures += failed;
                }
                Ok((domain, Err(error))) => {
                    crawl_failures += 1;
                    eprintln!("Common Crawl failed for {domain}: {error:#}");
                }
                Err(error) => {
                    crawl_failures += 1;
                    eprintln!("Common Crawl task failed: {error}");
                }
            }
        }
        websites = db_search(
            &state.db,
            requested_domain.as_deref(),
            sector_filter,
            &keyword_query,
            query_embedding.as_deref(),
        )
        .await
        .map_err(internal_error)?;
        if websites.is_empty() {
            websites = db_search_url_metadata(
                &state.db,
                sector_filter,
                index_sector.as_deref(),
                &keywords,
                query_embedding.as_deref(),
            )
            .await
            .map_err(internal_error)?;
        }
        if websites.is_empty() && !candidate_domains.is_empty() {
            let domains: Vec<String> = candidate_domains
                .iter()
                .map(|candidate| candidate.domain.clone())
                .collect();
            websites = db_search_urls_from_domains(
                &state.db,
                sector_filter,
                &domains,
                query_embedding.as_deref(),
            )
            .await
            .map_err(internal_error)?;
        }
    }

    if let Some(tracker) = input.progress_tracker.as_ref() {
        let progress = tracker.lock().await;
        if let Some(progress_urls) = progress
            .get("candidate_urls")
            .and_then(serde_json::Value::as_array)
        {
            for value in progress_urls {
                if let Ok(candidate) = serde_json::from_value::<CandidateURL>(value.clone()) {
                    if !candidate_urls
                        .iter()
                        .any(|known| known.url == candidate.url)
                    {
                        candidate_urls.push(candidate);
                    }
                }
            }
        }
    }

    let mut domains: Vec<String> = Vec::new();
    for website in &websites {
        if !domains.contains(&website.domain) && domains.len() < TOP_K as usize {
            domains.push(website.domain.clone());
        }
    }
    let needs_candidates = websites.is_empty()
        && requested_domain.is_none()
        && input.candidate_domains.is_empty()
        && candidate_domains.is_empty()
        && registered_domains.is_empty();
    let source = if crawled_pages > 0 {
        "database+common_crawl"
    } else {
        "database"
    };
    let message = if !websites.is_empty() {
        format!("Found {} matching website page(s).", websites.len())
    } else if needs_candidates {
        "No matching URL metadata is stored yet. Run Common Crawl Parquet domain discovery, then submit candidate domains for CDX URL-index metadata.".to_string()
    } else if crawl_failures > 0 {
        "No matching URLs found; Common Crawl or the metadata database was unavailable.".to_string()
    } else {
        "No matching URLs were found in the database or selected Common Crawl captures.".to_string()
    };

    Ok(Json(SearchResponse {
        status: if websites.is_empty() {
            "no_results"
        } else {
            "success"
        }
        .to_string(),
        source: source.to_string(),
        index_collection: crawl_id,
        requested_domain,
        sector,
        keywords,
        original_query: if input.original_query.trim().is_empty() {
            input.normalized_query
        } else {
            input.original_query
        },
        domains,
        registered_domains,
        candidate_domains,
        candidate_urls,
        matched_count: websites.len(),
        websites,
        crawled_pages,
        crawl_failures,
        needs_candidates,
        needs_url_embeddings: false,
        url_embedding_candidates: Vec::new(),
        message,
    }))
}
