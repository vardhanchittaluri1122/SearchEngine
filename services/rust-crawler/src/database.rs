//! PostgreSQL schema and persistence/search queries.
use super::models::*;
use super::utils::*;
use anyhow::Context;
use anyhow::Result;
use tokio_postgres::Client as PgClient;

pub(crate) async fn ensure_metadata_schema(db: &PgClient) -> Result<()> {
    db.batch_execute(
        r#"
        CREATE EXTENSION IF NOT EXISTS vector;
        CREATE TABLE IF NOT EXISTS public.domains (
            id BIGSERIAL PRIMARY KEY,
            domain_name TEXT NOT NULL UNIQUE,
            category TEXT,
            created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
        );
        -- Older project databases used VARCHAR(10) for category. Sector IDs
        -- such as "devops_and_sre" exceed that size, making Common Crawl
        -- batch writes fail with HTTP 502. CREATE TABLE IF NOT EXISTS does not
        -- alter an existing column, so migrate it explicitly on initialization.
        ALTER TABLE public.domains
            ALTER COLUMN category TYPE TEXT USING category::text;
        CREATE TABLE IF NOT EXISTS public.crawl_sources (
            id BIGSERIAL PRIMARY KEY,
            collection_name TEXT NOT NULL,
            record_type TEXT NOT NULL,
            manifest_path TEXT,
            created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
        );
        CREATE TABLE IF NOT EXISTS public.crawl_jobs (
            id BIGSERIAL PRIMARY KEY,
            seed_url TEXT NOT NULL,
            collection_name TEXT NOT NULL,
            status TEXT NOT NULL,
            pages_processed INTEGER NOT NULL DEFAULT 0,
            pages_failed INTEGER NOT NULL DEFAULT 0,
            started_at TIMESTAMPTZ,
            created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
            completed_at TIMESTAMPTZ
        );
        CREATE TABLE IF NOT EXISTS public.async_crawl_jobs (
            id BIGSERIAL PRIMARY KEY,
            status TEXT NOT NULL DEFAULT 'queued',
            payload TEXT NOT NULL,
            result_json TEXT,
            last_error TEXT,
            created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
            updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
            completed_at TIMESTAMPTZ
        );
        CREATE TABLE IF NOT EXISTS public.web_pages (
            id BIGSERIAL PRIMARY KEY,
            domain_id BIGINT REFERENCES public.domains(id),
            crawl_source_id BIGINT REFERENCES public.crawl_sources(id),
            url TEXT NOT NULL,
            title TEXT,
            description TEXT,
            content TEXT,
            content_hash TEXT,
            language TEXT,
            crawl_timestamp TEXT,
            warc_filename TEXT,
            warc_offset BIGINT,
            warc_length BIGINT,
            created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
        );
        CREATE INDEX IF NOT EXISTS web_pages_url_idx ON public.web_pages (url);
        CREATE INDEX IF NOT EXISTS web_pages_domain_id_idx ON public.web_pages (domain_id);
        ALTER TABLE public.web_pages
            ADD COLUMN IF NOT EXISTS search_vector tsvector
            GENERATED ALWAYS AS (
                setweight(to_tsvector('simple', COALESCE(title, '')), 'A') ||
                setweight(to_tsvector('simple', COALESCE(description, '')), 'B') ||
                setweight(to_tsvector('simple', COALESCE(content, '')), 'C')
            ) STORED;
        CREATE INDEX IF NOT EXISTS web_pages_search_vector_gin
            ON public.web_pages USING GIN (search_vector);
        CREATE TABLE IF NOT EXISTS public.web_page_chunks (
            id BIGSERIAL PRIMARY KEY,
            page_id BIGINT NOT NULL REFERENCES public.web_pages(id) ON DELETE CASCADE,
            chunk_index INTEGER NOT NULL,
            chunk_text TEXT NOT NULL,
            embedding vector(384) NOT NULL,
            embedding_model TEXT NOT NULL DEFAULT 'BAAI/bge-small-en-v1.5',
            created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
            UNIQUE (page_id, chunk_index)
        );
        CREATE INDEX IF NOT EXISTS web_page_chunks_page_idx ON public.web_page_chunks (page_id);
        CREATE INDEX IF NOT EXISTS web_page_chunks_embedding_hnsw
            ON public.web_page_chunks USING hnsw (embedding vector_cosine_ops);
        CREATE TABLE IF NOT EXISTS public.page_links (
            id BIGSERIAL PRIMARY KEY,
            source_page_id BIGINT NOT NULL REFERENCES public.web_pages(id),
            target_page_id BIGINT REFERENCES public.web_pages(id),
            target_url TEXT NOT NULL,
            anchor_text TEXT,
            created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
        );
        CREATE TABLE IF NOT EXISTS public.common_crawl_urls (
            id BIGSERIAL PRIMARY KEY,
            sector VARCHAR(32) NOT NULL,
            domain TEXT NOT NULL,
            url TEXT NOT NULL,
            crawl_id TEXT NOT NULL,
            capture_timestamp TEXT NOT NULL,
            digest TEXT,
            warc_filename TEXT,
            warc_offset BIGINT,
            warc_length BIGINT,
            http_status INTEGER,
            mime_type TEXT,
            extracted_text TEXT,
            extracted_at TIMESTAMPTZ,
            created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
            UNIQUE (crawl_id, url, capture_timestamp)
        );
        CREATE INDEX IF NOT EXISTS common_crawl_urls_sector_domain_idx
            ON public.common_crawl_urls (sector, domain);
        CREATE INDEX IF NOT EXISTS common_crawl_urls_url_idx
            ON public.common_crawl_urls (url);
        CREATE TABLE IF NOT EXISTS public.cc_index_sectors (
            sector TEXT PRIMARY KEY,
            description TEXT NOT NULL,
            embedding vector(384) NOT NULL,
            model_name TEXT NOT NULL DEFAULT 'BAAI/bge-small-en-v1.5',
            updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
        );
        CREATE TABLE IF NOT EXISTS public.cc_index_domains (
            sector TEXT NOT NULL,
            domain TEXT NOT NULL,
            sector_similarity REAL NOT NULL,
            domain_embedding vector(384) NOT NULL,
            representative_urls JSONB NOT NULL DEFAULT '[]'::jsonb,
            collection_name TEXT NOT NULL,
            classification_status TEXT NOT NULL DEFAULT 'candidate',
            processed_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
            PRIMARY KEY (sector, domain)
        );
        CREATE INDEX IF NOT EXISTS cc_index_domains_embedding_hnsw
            ON public.cc_index_domains USING hnsw (domain_embedding vector_cosine_ops);
        CREATE INDEX IF NOT EXISTS cc_index_domains_sector_score_idx
            ON public.cc_index_domains (sector, sector_similarity DESC);
        CREATE TABLE IF NOT EXISTS public.cc_index_urls (
            sector TEXT NOT NULL,
            domain TEXT NOT NULL,
            url TEXT NOT NULL,
            collection_name TEXT NOT NULL,
            http_status INTEGER,
            mime_type TEXT,
            language TEXT,
            warc_filename TEXT,
            warc_offset BIGINT,
            warc_length BIGINT,
            fetch_time TEXT,
            url_embedding vector(384),
            embedding_model TEXT,
            created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
            PRIMARY KEY (sector, url, collection_name)
        );
        CREATE INDEX IF NOT EXISTS cc_index_urls_domain_idx
            ON public.cc_index_urls (sector, domain);
        CREATE INDEX IF NOT EXISTS cc_index_urls_embedding_hnsw
            ON public.cc_index_urls USING hnsw (url_embedding vector_cosine_ops)
            WHERE url_embedding IS NOT NULL;
        ALTER TABLE public.common_crawl_urls
            ALTER COLUMN sector TYPE TEXT USING sector::text;
        ALTER TABLE public.cc_index_urls
            ALTER COLUMN sector TYPE TEXT USING sector::text;
        CREATE TABLE IF NOT EXISTS public.cc_index_shards (
            collection_name TEXT NOT NULL,
            shard_path TEXT NOT NULL,
            sector TEXT NOT NULL,
            status TEXT NOT NULL,
            domain_count BIGINT NOT NULL DEFAULT 0,
            last_error TEXT,
            started_at TIMESTAMPTZ,
            updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
            completed_at TIMESTAMPTZ,
            PRIMARY KEY (collection_name, shard_path, sector)
        );
    "#,
    )
    .await
    .context("could not create Common Crawl URL metadata table")?;
    Ok(())
}

pub(crate) async fn db_search_url_metadata(
    db: &PgClient,
    sector: Option<&str>,
    index_sector: Option<&str>,
    keywords: &[String],
    query_embedding: Option<&[f32]>,
) -> Result<Vec<Website>> {
    let patterns: Vec<String> = keywords
        .iter()
        .filter(|word| word.as_str() != "c")
        .map(|word| format!("%{}%", word.to_lowercase()))
        .collect();
    if patterns.is_empty() {
        return Ok(Vec::new());
    }
    let rows = if let Some(embedding) = query_embedding {
        let vector = vector_literal(embedding)?;
        db.query(
            r#"WITH stored_urls AS (
                 SELECT COALESCE(NULLIF(regexp_replace(regexp_replace(lower(split_part(split_part(c.url,'://',2),'/',1)), ':[0-9]+$', ''), '^www[.]', ''), ''),c.domain) AS domain,
                        c.url,c.capture_timestamp,c.warc_filename,c.warc_offset,c.extracted_text,
                        u.url_embedding
                 FROM public.common_crawl_urls c
                 LEFT JOIN LATERAL (
                     SELECT i.url_embedding FROM public.cc_index_urls i
                     WHERE i.sector=$4 AND i.url=c.url AND i.url_embedding IS NOT NULL
                     ORDER BY i.created_at DESC LIMIT 1
                 ) u ON TRUE
                 WHERE ($1::text IS NULL OR c.sector=$1)
                   AND (lower(c.domain) LIKE ANY($2::text[]) OR lower(c.url) LIKE ANY($2::text[]))
                 UNION ALL
                 SELECT COALESCE(NULLIF(regexp_replace(regexp_replace(lower(split_part(split_part(i.url,'://',2),'/',1)), ':[0-9]+$', ''), '^www[.]', ''), ''),i.domain),
                        i.url,COALESCE(i.fetch_time,''),i.warc_filename,i.warc_offset,
                        NULL::text,i.url_embedding
                 FROM public.cc_index_urls i
                 WHERE ($4::text IS NULL OR i.sector=$4)
                   AND (lower(i.domain) LIKE ANY($2::text[]) OR lower(i.url) LIKE ANY($2::text[]))
               ), ranked AS (
                 SELECT DISTINCT ON (url) domain,url,capture_timestamp,warc_filename,warc_offset,
                        extracted_text,url_embedding
                 FROM stored_urls
                 ORDER BY url,capture_timestamp DESC
               )
               SELECT domain,url,capture_timestamp,warc_filename,warc_offset,extracted_text
               FROM ranked
               ORDER BY url_embedding <=> $3::text::vector ASC NULLS LAST,capture_timestamp DESC
               LIMIT 5"#,
            &[&sector, &patterns, &vector, &index_sector],
        ).await.context("could not vector-rank stored Common Crawl URLs")?
    } else {
        db.query(
            r#"WITH stored_urls AS (
                 SELECT COALESCE(NULLIF(regexp_replace(regexp_replace(lower(split_part(split_part(c.url,'://',2),'/',1)), ':[0-9]+$', ''), '^www[.]', ''), ''),c.domain) AS domain,
                        c.url,c.capture_timestamp,c.warc_filename,c.warc_offset,c.extracted_text
                 FROM public.common_crawl_urls c
                 WHERE ($1::text IS NULL OR c.sector=$1)
                   AND (lower(c.domain) LIKE ANY($2::text[]) OR lower(c.url) LIKE ANY($2::text[]))
                 UNION ALL
                 SELECT COALESCE(NULLIF(regexp_replace(regexp_replace(lower(split_part(split_part(i.url,'://',2),'/',1)), ':[0-9]+$', ''), '^www[.]', ''), ''),i.domain),
                        i.url,COALESCE(i.fetch_time,''),i.warc_filename,i.warc_offset,NULL::text
                 FROM public.cc_index_urls i
                 WHERE ($3::text IS NULL OR i.sector=$3)
                   AND (lower(i.domain) LIKE ANY($2::text[]) OR lower(i.url) LIKE ANY($2::text[]))
               )
               SELECT DISTINCT ON (url) domain,url,capture_timestamp,warc_filename,warc_offset,extracted_text
               FROM stored_urls
               ORDER BY url,capture_timestamp DESC
               LIMIT 5"#,
            &[&sector, &patterns, &index_sector],
        )
        .await
        .context("could not search stored Common Crawl URL metadata")?
    };
    let mut results = Vec::new();
    for row in rows {
        let domain: String = row.get(0);
        let url: String = row.get(1);
        let timestamp: String = row.get(2);
        let filename: Option<String> = row.get(3);
        let offset: Option<i64> = row.get(4);
        let text: Option<String> = row.get(5);
        let snippet = text
            .as_deref()
            .map(|body| make_snippet(body, &[]))
            .unwrap_or_else(|| {
                "Common Crawl URL metadata; page content has not been extracted.".to_string()
            });
        results.push(Website {
            domain,
            category: sector.map(str::to_string),
            url,
            title: None,
            description: None,
            snippet,
            crawl_timestamp: Some(timestamp),
            warc_filename: filename,
            warc_offset: offset,
            related_links: Vec::new(),
        });
    }
    Ok(results)
}

pub(crate) async fn store_url_embeddings(
    db: &PgClient,
    sector: &str,
    embeddings: &[UrlEmbeddingInput],
) -> Result<usize> {
    let mut stored = 0usize;
    for item in embeddings {
        let vector = vector_literal(&item.embedding)?;
        let count = db
            .execute(
                r#"UPDATE public.cc_index_urls
               SET url_embedding=$3::text::vector, embedding_model='BAAI/bge-small-en-v1.5'
               WHERE sector=$1 AND url=$2"#,
                &[&sector, &item.url, &vector],
            )
            .await
            .context("could not cache candidate URL embedding")?;
        stored += count as usize;
    }
    Ok(stored)
}

pub(crate) async fn db_semantic_domain_candidates(
    db: &PgClient,
    sector: &str,
    query_embedding: &[f32],
    threshold: f32,
) -> Result<Vec<CandidateDomain>> {
    let query_vector = vector_literal(query_embedding)?;
    let rows = db
        .query(
            r#"SELECT d.domain,
                  1.0 - (d.domain_embedding <=> s.embedding) AS sector_score,
                  d.representative_urls->0->>'url' AS example_url
           FROM public.cc_index_domains d
           JOIN public.cc_index_sectors s ON s.sector=d.sector
           WHERE d.sector=$1
             AND 1.0 - (d.domain_embedding <=> s.embedding) >= $3::real
           ORDER BY d.domain_embedding <=> $2::text::vector
           LIMIT 5"#,
            &[&sector, &query_vector, &threshold],
        )
        .await
        .context("could not search the pgvector domain index")?;
    Ok(rows
        .into_iter()
        .map(|row| CandidateDomain {
            domain: row.get(0),
            captures: None,
            matched_pages: None,
            example_url: row.get(2),
            discovery_source: Some("pgvector_domain_embedding".to_string()),
            category: Some("sector_candidate".to_string()),
            similarity: Some(row.get(1)),
        })
        .collect())
}

pub(crate) async fn db_indexed_candidate_urls(
    db: &PgClient,
    sector: &str,
    domains: &[String],
    query_embedding: Option<&[f32]>,
) -> Result<Vec<CandidateURL>> {
    if domains.is_empty() {
        return Ok(Vec::new());
    }
    let rows = if let Some(embedding) = query_embedding {
        let vector = vector_literal(embedding)?;
        db.query(
            r#"WITH latest AS (
                 SELECT DISTINCT ON (url) url, domain, url_embedding, fetch_time
                 FROM public.cc_index_urls
                 WHERE sector=$1 AND domain=ANY($2::text[])
                 ORDER BY url, (url_embedding IS NOT NULL) DESC, fetch_time DESC NULLS LAST
               )
               SELECT url, domain FROM latest
               ORDER BY url_embedding <=> $3::text::vector ASC NULLS LAST, fetch_time DESC NULLS LAST, url
               LIMIT 30"#,
            &[&sector, &domains, &vector],
        )
        .await
        .context("could not rank indexed candidate URLs")?
    } else {
        db.query(
            r#"SELECT DISTINCT ON (url) url, domain
               FROM public.cc_index_urls
               WHERE sector=$1 AND domain=ANY($2::text[])
               ORDER BY url, fetch_time DESC NULLS LAST
               LIMIT 30"#,
            &[&sector, &domains],
        )
        .await
        .context("could not load indexed candidate URLs")?
    };
    Ok(rows
        .into_iter()
        .map(|row| CandidateURL {
            url: row.get(0),
            domain: row.get(1),
            match_score: 0,
            discovery_source: Some("commoncrawl_parquet".to_string()),
        })
        .collect())
}

pub(crate) async fn db_unembedded_url_candidates(
    db: &PgClient,
    sector: &str,
    domains: &[String],
) -> Result<Vec<String>> {
    if domains.is_empty() {
        return Ok(Vec::new());
    }
    let rows = db
        .query(
            r#"SELECT DISTINCT ON (url) url
           FROM public.cc_index_urls
           WHERE sector=$1 AND domain=ANY($2::text[]) AND url_embedding IS NULL
           ORDER BY url, fetch_time DESC NULLS LAST
           LIMIT 100"#,
            &[&sector, &domains],
        )
        .await
        .context("could not find candidate URLs requiring embeddings")?;
    Ok(rows.into_iter().map(|row| row.get(0)).collect())
}

pub(crate) async fn db_search_urls_from_domains(
    db: &PgClient,
    sector: Option<&str>,
    domains: &[String],
    query_embedding: Option<&[f32]>,
) -> Result<Vec<Website>> {
    if domains.is_empty() {
        return Ok(Vec::new());
    }
    let rows = if let Some(embedding) = query_embedding {
        let vector = vector_literal(embedding)?;
        db.query(
            r#"SELECT DISTINCT ON (c.domain) c.domain, c.url, c.capture_timestamp, c.warc_filename, c.warc_offset
               FROM public.common_crawl_urls c
               LEFT JOIN LATERAL (
                   SELECT i.url_embedding FROM public.cc_index_urls i
                   WHERE i.sector=c.sector AND i.url=c.url AND i.url_embedding IS NOT NULL
                   ORDER BY i.created_at DESC LIMIT 1
               ) u ON TRUE
               WHERE ($1::text IS NULL OR c.sector = $1) AND c.domain = ANY($2::text[])
               ORDER BY c.domain, u.url_embedding <=> $3::text::vector ASC NULLS LAST, c.capture_timestamp DESC
               LIMIT 5"#,
            &[&sector, &domains, &vector],
        ).await.context("could not vector-rank candidate-domain URLs")?
    } else {
        db.query(
            r#"SELECT DISTINCT ON (domain) domain, url, capture_timestamp, warc_filename, warc_offset
               FROM public.common_crawl_urls
               WHERE ($1::text IS NULL OR sector = $1) AND domain = ANY($2::text[])
               ORDER BY domain, capture_timestamp DESC
               LIMIT 5"#,
            &[&sector, &domains],
        ).await.context("could not load URLs from discovered candidate domains")?
    };
    let mut results = Vec::with_capacity(rows.len());
    for row in rows {
        let domain: String = row.get(0);
        let url: String = row.get(1);
        let timestamp: String = row.get(2);
        let filename: Option<String> = row.get(3);
        let offset: Option<i64> = row.get(4);
        results.push(Website {
            domain,
            category: sector.map(str::to_string),
            url,
            title: None,
            description: None,
            snippet: "Common Crawl URL capture found for a sector-relevant candidate domain; page text is not verified yet.".to_string(),
            crawl_timestamp: Some(timestamp),
            warc_filename: filename,
            warc_offset: offset,
            related_links: Vec::new(),
        });
    }
    Ok(results)
}

pub(crate) async fn db_search(
    db: &PgClient,
    domain: Option<&str>,
    sector: Option<&str>,
    keywords: &str,
    query_embedding: Option<&[f32]>,
) -> Result<Vec<Website>> {
    let query_vector = query_embedding.map(vector_literal).transpose()?;
    let rows = db.query(
        r#"
        WITH scoped_pages AS (
            SELECT p.id AS page_id, d.domain_name, d.category, p.url, p.title, p.description,
                   left(COALESCE(p.content, ''), 4000) AS page_text,
                   p.content, p.search_vector, p.crawl_timestamp, p.warc_filename, p.warc_offset
            FROM public.web_pages p
            LEFT JOIN public.domains d ON d.id = p.domain_id
            WHERE ($1::text IS NULL OR lower(d.domain_name) = $1 OR lower(d.domain_name) LIKE '%.' || $1)
              AND ($2::text IS NULL OR lower(d.category) = $2)
        ),
        lexical_pages AS (
            SELECT page_id,
                   ROW_NUMBER() OVER (ORDER BY lexical_score DESC, page_id) AS result_rank
            FROM (
                SELECT page_id, ts_rank_cd(search_vector, websearch_to_tsquery('simple', $3)) AS lexical_score
                FROM scoped_pages
                WHERE $3 <> '' AND (
                    search_vector @@ websearch_to_tsquery('simple', $3)
                )
                ORDER BY lexical_score DESC
                LIMIT 100
            ) matches
        ),
        semantic_chunks AS (
            SELECT chunks.page_id, chunks.embedding <=> $4::text::vector AS distance
            FROM public.web_page_chunks chunks
            JOIN scoped_pages pages ON pages.page_id = chunks.page_id
            WHERE $4::text IS NOT NULL
            ORDER BY chunks.embedding <=> $4::text::vector
            LIMIT 300
        ),
        semantic_pages AS (
            SELECT page_id,
                   ROW_NUMBER() OVER (ORDER BY MIN(distance), page_id) AS result_rank
            FROM semantic_chunks
            GROUP BY page_id
        ),
        combined_ranks AS (
            SELECT COALESCE(lexical.page_id, semantic.page_id) AS page_id,
                   COALESCE(1.0 / (60 + lexical.result_rank), 0) +
                   COALESCE(1.0 / (60 + semantic.result_rank), 0) AS relevance
            FROM lexical_pages lexical
            FULL OUTER JOIN semantic_pages semantic USING (page_id)
        )
        SELECT pages.page_id, pages.domain_name, pages.category, pages.url,
               pages.title, pages.description, pages.page_text,
               pages.crawl_timestamp, pages.warc_filename, pages.warc_offset
        FROM combined_ranks ranked
        JOIN scoped_pages pages USING (page_id)
        ORDER BY ranked.relevance DESC, pages.crawl_timestamp DESC NULLS LAST
        LIMIT 5
        "#,
        &[&domain, &sector, &keywords, &query_vector],
    ).await.context("database search failed")?;
    let mut pages = Vec::new();
    for row in rows {
        let page_id: i64 = row.get(0);
        let domain_name: Option<String> = row.get(1);
        let category: Option<String> = row.get(2);
        let url: String = row.get(3);
        let title: Option<String> = row.get(4);
        let description: Option<String> = row.get(5);
        let text: String = row.get(6);
        let timestamp: Option<String> = row.get(7);
        let filename: Option<String> = row.get(8);
        let offset: Option<i64> = row.get(9);
        let snippet = make_snippet(&text, &keywords.split_whitespace().collect::<Vec<_>>());
        let link_rows = db.query(
            "SELECT target_url, anchor_text FROM public.page_links WHERE source_page_id=$1 ORDER BY id DESC LIMIT 200",
            &[&page_id],
        ).await.context("could not load related page links")?;
        let terms: Vec<String> = keywords
            .split_whitespace()
            .map(|term| {
                term.trim_matches(|ch: char| !ch.is_alphanumeric())
                    .to_lowercase()
            })
            .filter(|term| term.len() > 2)
            .collect();
        let mut related_links: Vec<RelatedLink> = link_rows
            .into_iter()
            .filter_map(|link_row| {
                let target_url: String = link_row.get(0);
                let anchor_text: Option<String> = link_row.get(1);
                let searchable = format!("{} {}", target_url, anchor_text.as_deref().unwrap_or(""))
                    .to_lowercase();
                if terms.is_empty() || terms.iter().any(|term| searchable.contains(term)) {
                    Some(RelatedLink {
                        url: target_url,
                        anchor_text,
                    })
                } else {
                    None
                }
            })
            .take(10)
            .collect();
        related_links.dedup_by(|left, right| left.url == right.url);
        pages.push(Website {
            domain: domain_name.unwrap_or_else(|| host_from_url(&url)),
            category,
            url,
            title,
            description,
            snippet,
            crawl_timestamp: timestamp,
            warc_filename: filename,
            warc_offset: offset,
            related_links,
        });
    }
    pages.truncate(TOP_K as usize);
    Ok(pages)
}

pub(crate) async fn db_registered_domains(
    db: &PgClient,
    keywords: &[String],
) -> Result<Vec<String>> {
    let patterns: Vec<String> = keywords
        .iter()
        .filter(|keyword| keyword.as_str() != "c")
        .map(|keyword| format!("%{}%", keyword.to_lowercase()))
        .collect();
    if patterns.is_empty() {
        return Ok(Vec::new());
    }
    let rows = db
        .query(
            r#"SELECT domain FROM (
                 SELECT domain_name AS domain FROM public.domains
                 WHERE lower(domain_name) LIKE ANY($1::text[])
                 UNION
                 SELECT domain FROM public.cc_index_urls
                 WHERE lower(domain) LIKE ANY($1::text[]) OR lower(url) LIKE ANY($1::text[])
               ) AS matches
               GROUP BY domain ORDER BY domain LIMIT 5"#,
            &[&patterns],
        )
        .await
        .context("could not find registered domains related to the query")?;
    Ok(rows
        .into_iter()
        .map(|row| row.get::<_, String>(0))
        .collect())
}

/// Find popular Tranco domains whose hostnames contain one of the query terms.
/// Tranco contributes popularity order only; it does not provide page-topic
/// relevance, so this is a fallback candidate source after sector data is empty.
pub(crate) async fn db_tranco_domain_candidates(
    db: &PgClient,
    keywords: &[String],
) -> Result<Vec<CandidateDomain>> {
    const STOP_WORDS: &[&str] = &[
        "about", "and", "are", "between", "can", "does", "for", "from", "how", "is",
        "of", "the", "to", "what", "when", "where", "which", "who", "why",
    ];
    let words: Vec<String> = keywords
        .iter()
        .map(|keyword| keyword.to_lowercase())
        .filter(|word| word.len() > 2 && !STOP_WORDS.contains(&word.as_str()))
        .collect();
    let mut patterns: Vec<String> = words
        .iter()
        .map(|word| {
            let escaped = word.replace('\\', "\\\\").replace('%', "\\%").replace('_', "\\_");
            format!("%{escaped}%")
        })
        .collect();
    // Also try a compact form such as "civilengineering" when the query
    // keywords are commonly written together in hostnames.
    if (2..=4).contains(&words.len()) {
        patterns.push(format!("%{}%", words.join("")));
    }
    if patterns.is_empty() {
        return Ok(Vec::new());
    }
    let rows = db
        .query(
            r#"SELECT domain, tranco_rank
               FROM public.tranco_domains
               WHERE lower(domain) LIKE ANY($1::text[])
               ORDER BY tranco_rank ASC
               LIMIT 5"#,
            &[&patterns],
        )
        .await
        .context("could not search the Tranco domain catalog")?;
    Ok(rows
        .into_iter()
        .map(|row| {
            let rank: i32 = row.get(1);
            CandidateDomain {
                domain: row.get(0),
                captures: None,
                matched_pages: None,
                example_url: None,
                discovery_source: Some(format!("tranco_popularity_rank_{rank}")),
                category: Some("popular_domain_candidate".to_string()),
                similarity: None,
            }
        })
        .collect())
}

pub(crate) async fn ensure_domain(
    db: &PgClient,
    domain: &str,
    sector: Option<&str>,
) -> Result<i64> {
    let row = db.query_one(
        "INSERT INTO public.domains AS d (domain_name, category, created_at) VALUES ($1, $2, NOW()) ON CONFLICT (domain_name) DO UPDATE SET category=COALESCE(d.category, EXCLUDED.category) RETURNING id",
        &[&domain, &sector],
    ).await.context("could not create or retrieve registered domain")?;
    Ok(row.get(0))
}

pub(crate) async fn ensure_crawl_source(db: &PgClient, crawl_id: &str) -> Result<i64> {
    // The existing schema check constraint allows only WET and WARC.
    if let Some(row) = db.query_opt("SELECT id FROM public.crawl_sources WHERE collection_name=$1 AND record_type='WARC' ORDER BY id LIMIT 1", &[&crawl_id]).await? {
        return Ok(row.get(0));
    }
    let row = db.query_one("INSERT INTO public.crawl_sources (collection_name, record_type, manifest_path, created_at) VALUES ($1, 'WARC', NULL, NOW()) RETURNING id", &[&crawl_id]).await?;
    Ok(row.get(0))
}

pub(crate) async fn store_url_metadata(
    db: &PgClient,
    domain: &str,
    sector: Option<&str>,
    crawl_id: &str,
    record: &CdxRecord,
) -> Result<()> {
    let offset = record
        .offset
        .as_deref()
        .and_then(|value| value.parse::<i64>().ok());
    let length = record
        .length
        .as_deref()
        .and_then(|value| value.parse::<i64>().ok());
    let status = record
        .status
        .as_deref()
        .and_then(|value| value.parse::<i32>().ok());
    db.execute(
        r#"INSERT INTO public.common_crawl_urls
           (sector, domain, url, crawl_id, capture_timestamp, digest, warc_filename,
            warc_offset, warc_length, http_status, mime_type)
           VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11)
           ON CONFLICT (crawl_id, url, capture_timestamp) DO UPDATE SET
             sector=EXCLUDED.sector, domain=EXCLUDED.domain, digest=EXCLUDED.digest,
             warc_filename=EXCLUDED.warc_filename, warc_offset=EXCLUDED.warc_offset,
             warc_length=EXCLUDED.warc_length, http_status=EXCLUDED.http_status,
             mime_type=EXCLUDED.mime_type"#,
        &[
            &sector.unwrap_or("technology"),
            &domain,
            &record.url,
            &crawl_id,
            &record.timestamp,
            &record.digest,
            &record.filename,
            &offset,
            &length,
            &status,
            &record.mime,
        ],
    )
    .await
    .context("could not insert Common Crawl URL metadata")?;
    Ok(())
}

pub(crate) async fn page_capture_exists(db: &PgClient, url: &str, timestamp: &str) -> Result<bool> {
    Ok(db.query_opt(
        "SELECT id FROM public.web_pages WHERE url=$1 AND crawl_timestamp=$2 ORDER BY id LIMIT 1",
        &[&url, &timestamp],
    ).await?.is_some())
}

pub(crate) async fn store_links(
    db: &PgClient,
    source_page_id: i64,
    links: &[(String, Option<String>)],
) -> Result<()> {
    for (target_url, anchor_text) in links {
        let target_id: Option<i64> = db
            .query_opt(
                "SELECT id FROM public.web_pages WHERE url=$1 ORDER BY id LIMIT 1",
                &[target_url],
            )
            .await?
            .map(|row| row.get(0));
        if let Some(link) = db
            .query_opt(
                "SELECT id FROM public.page_links WHERE source_page_id=$1 AND target_url=$2 ORDER BY id LIMIT 1",
                &[&source_page_id, target_url],
            )
            .await?
        {
            let link_id: i64 = link.get(0);
            db.execute(
                "UPDATE public.page_links SET target_page_id=$1, anchor_text=$2 WHERE id=$3",
                &[&target_id, anchor_text, &link_id],
            )
            .await?;
        } else {
            db.execute(
                "INSERT INTO public.page_links (source_page_id, target_page_id, target_url, anchor_text, created_at) VALUES ($1,$2,$3,$4,NOW())",
                &[&source_page_id, &target_id, target_url, anchor_text],
            )
            .await?;
        }
    }
    Ok(())
}
