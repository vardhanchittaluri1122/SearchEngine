//! Request and response models shared by crawler routes.
use serde::{Deserialize, Serialize};
use std::sync::Arc;
use tokio::sync::Mutex;

pub(crate) const COLLINFO_URL: &str = "https://index.commoncrawl.org/collinfo.json";
pub(crate) const TOP_K: i64 = 5;
pub(crate) const DEFAULT_RECORD_LIMIT: usize = 100;
pub(crate) const DEFAULT_PAGE_LIMIT: usize = 30;
pub(crate) const MAX_PAGE_LIMIT: usize = 30;
pub(crate) const MAX_WARC_RECORD_BYTES: usize = 8 * 1024 * 1024;
pub(crate) const MAX_TEXT_CHARS: usize = 50_000;
#[derive(Debug, Deserialize, Serialize)]
pub(crate) struct SearchRequest {
    #[serde(default)]
    pub(crate) original_query: String,
    #[serde(default)]
    pub(crate) normalized_query: String,
    #[serde(default)]
    pub(crate) requested_domain: Option<String>,
    #[serde(default)]
    pub(crate) candidate_domains: Vec<CandidateDomainInput>,
    #[serde(default)]
    pub(crate) candidate_urls: Vec<CandidateURL>,
    #[serde(default)]
    pub(crate) index_collection: Option<String>,
    #[serde(default)]
    pub(crate) sector: Option<String>,
    #[serde(default)]
    pub(crate) sector_group: Option<String>,
    #[serde(default)]
    pub(crate) sector_id: Option<String>,
    #[serde(default)]
    pub(crate) database_name: Option<String>,
    #[serde(default)]
    pub(crate) keywords: Vec<String>,
    /// Store only capture metadata when requested; query discovery can queue a
    /// separate targeted archive crawl for its matching URLs.
    #[serde(default = "default_true")]
    pub(crate) metadata_only: bool,
    #[serde(default)]
    pub(crate) query_embedding: Vec<f32>,
    #[serde(default)]
    pub(crate) url_embeddings: Vec<UrlEmbeddingInput>,
    #[serde(default)]
    pub(crate) defer_crawl: bool,
    /// Crawl supplied new domains even when stored results already fill TOP_K.
    #[serde(default)]
    pub(crate) force_crawl: bool,
    /// Explicit Crawl mode fetches live pages instead of Common Crawl WARC data.
    #[serde(default)]
    pub(crate) live_crawl: bool,
    /// Explicit user-triggered crawl cap. Query-driven background crawls use
    /// the normal distributed page budget when this is absent.
    #[serde(default)]
    pub(crate) pages_per_domain: Option<usize>,
    /// Runtime-only progress channel for a persistent explicit crawl job.
    #[serde(skip)]
    pub(crate) progress_job_id: Option<i64>,
    #[serde(skip)]
    pub(crate) progress_tracker: Option<Arc<Mutex<serde_json::Value>>>,
}

#[derive(Debug, Deserialize, Serialize)]
pub(crate) struct UrlEmbeddingInput {
    pub(crate) url: String,
    pub(crate) embedding: Vec<f32>,
}

#[derive(Debug, Serialize)]
pub(crate) struct TextEmbeddingRequest<'a> {
    pub(crate) texts: &'a [String],
}

#[derive(Debug, Deserialize)]
pub(crate) struct TextEmbeddingResponse {
    pub(crate) embeddings: Vec<Vec<f32>>,
}

#[derive(Debug, Deserialize)]
pub(crate) struct ExtractRequest {
    pub(crate) url: String,
    #[serde(default)]
    pub(crate) sector: Option<String>,
    #[serde(default)]
    pub(crate) sector_id: Option<String>,
    #[serde(default)]
    pub(crate) database_name: Option<String>,
}

pub(crate) fn default_true() -> bool {
    true
}

#[derive(Debug, Deserialize, Serialize)]
#[serde(untagged)]
pub(crate) enum CandidateDomainInput {
    Name(String),
    Details(CandidateDomain),
}

#[derive(Debug, Clone, Deserialize, Serialize)]
pub(crate) struct CandidateDomain {
    pub(crate) domain: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) captures: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) matched_pages: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) example_url: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) discovery_source: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) category: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) similarity: Option<f32>,
}

#[derive(Debug, Clone, Deserialize, Serialize)]
pub(crate) struct CandidateURL {
    pub(crate) url: String,
    pub(crate) domain: String,
    #[serde(default)]
    pub(crate) match_score: i32,
    #[serde(default)]
    pub(crate) discovery_source: Option<String>,
}

#[derive(Debug, Deserialize)]
pub(crate) struct DiscoveredURL {
    pub(crate) url: String,
    pub(crate) domain: String,
    #[serde(default)]
    pub(crate) http_status: Option<i32>,
    #[serde(default)]
    pub(crate) mime_type: Option<String>,
    #[serde(default)]
    pub(crate) digest: Option<String>,
    #[serde(default)]
    pub(crate) warc_filename: Option<String>,
    #[serde(default)]
    pub(crate) warc_offset: Option<i64>,
    #[serde(default)]
    pub(crate) warc_length: Option<i64>,
    #[serde(default)]
    pub(crate) fetch_time: Option<String>,
}

#[derive(Debug, Deserialize)]
pub(crate) struct QueryDiscoveryBatchRequest {
    pub(crate) collection: String,
    pub(crate) sector_id: String,
    pub(crate) sector_group: String,
    pub(crate) database_name: String,
    #[serde(default)]
    pub(crate) domains: Vec<String>,
    #[serde(default)]
    pub(crate) urls: Vec<DiscoveredURL>,
}

#[derive(Debug, Deserialize)]
pub(crate) struct CrawlInfo {
    pub(crate) id: String,
    #[serde(rename = "cdx-api")]
    pub(crate) cdx_api: String,
}

#[derive(Debug, Deserialize)]
pub(crate) struct CdxRecord {
    pub(crate) timestamp: String,
    pub(crate) url: String,
    pub(crate) digest: Option<String>,
    pub(crate) length: Option<String>,
    pub(crate) offset: Option<String>,
    pub(crate) filename: Option<String>,
    pub(crate) status: Option<String>,
    pub(crate) mime: Option<String>,
}

#[derive(Debug, Serialize)]
pub(crate) struct Website {
    pub(crate) domain: String,
    pub(crate) category: Option<String>,
    pub(crate) url: String,
    pub(crate) title: Option<String>,
    pub(crate) description: Option<String>,
    pub(crate) snippet: String,
    pub(crate) crawl_timestamp: Option<String>,
    pub(crate) warc_filename: Option<String>,
    pub(crate) warc_offset: Option<i64>,
    pub(crate) related_links: Vec<RelatedLink>,
}

#[derive(Debug, Serialize)]
pub(crate) struct RelatedLink {
    pub(crate) url: String,
    pub(crate) anchor_text: Option<String>,
}

#[derive(Debug, Serialize)]
pub(crate) struct SearchResponse {
    pub(crate) status: String,
    pub(crate) source: String,
    pub(crate) index_collection: Option<String>,
    pub(crate) requested_domain: Option<String>,
    pub(crate) sector: Option<String>,
    pub(crate) keywords: Vec<String>,
    pub(crate) original_query: String,
    pub(crate) domains: Vec<String>,
    pub(crate) registered_domains: Vec<String>,
    pub(crate) candidate_domains: Vec<CandidateDomain>,
    pub(crate) candidate_urls: Vec<CandidateURL>,
    pub(crate) websites: Vec<Website>,
    pub(crate) matched_count: usize,
    pub(crate) crawled_pages: usize,
    pub(crate) crawl_failures: usize,
    pub(crate) needs_candidates: bool,
    pub(crate) needs_url_embeddings: bool,
    pub(crate) url_embedding_candidates: Vec<String>,
    pub(crate) message: String,
}

#[derive(Debug, Deserialize, Serialize)]
pub(crate) struct IndexedURL {
    pub(crate) url: String,
    pub(crate) status: Option<i32>,
    pub(crate) mime_type: Option<String>,
    pub(crate) language: Option<String>,
    pub(crate) warc_filename: Option<String>,
    pub(crate) warc_offset: Option<i64>,
    pub(crate) warc_length: Option<i64>,
    pub(crate) fetch_time: Option<String>,
}

#[derive(Debug, Deserialize)]
pub(crate) struct IndexedDomain {
    pub(crate) domain: String,
    pub(crate) sector_score: f32,
    pub(crate) embedding: Vec<f32>,
    #[serde(default)]
    pub(crate) sample_urls: Vec<IndexedURL>,
}

#[derive(Debug, Deserialize)]
pub(crate) struct IndexBatchRequest {
    pub(crate) collection: String,
    pub(crate) shard_path: String,
    pub(crate) sector: String,
    pub(crate) domain_count: i64,
    pub(crate) domains: Vec<IndexedDomain>,
}

#[derive(Debug, Deserialize)]
pub(crate) struct SectorEmbeddingInput {
    pub(crate) sector: String,
    pub(crate) description: String,
    pub(crate) embedding: Vec<f32>,
}

#[derive(Debug, Deserialize)]
pub(crate) struct SectorEmbeddingsRequest {
    pub(crate) sectors: Vec<SectorEmbeddingInput>,
}

#[derive(Debug, Deserialize)]
pub(crate) struct IndexCompleteRequest {
    pub(crate) collection: String,
    pub(crate) shard_path: String,
    pub(crate) sector: String,
    pub(crate) status: String,
    pub(crate) domain_count: i64,
    pub(crate) error: Option<String>,
}

#[derive(Debug, Deserialize)]
pub(crate) struct IndexProgressQuery {
    pub(crate) collection: String,
    pub(crate) sector: String,
}

#[derive(Debug, Deserialize)]
pub(crate) struct CrawlJobDatabaseQuery {
    pub(crate) database_name: String,
    pub(crate) sector_group: Option<String>,
}

#[derive(Debug, Deserialize)]
pub(crate) struct EmbedMissingPagesRequest {
    pub(crate) database_name: String,
    pub(crate) sector_group: Option<String>,
    #[serde(default = "default_backfill_limit")]
    pub(crate) limit: i64,
}

pub(crate) fn default_backfill_limit() -> i64 {
    100
}
