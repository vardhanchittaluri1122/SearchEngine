# Rust Common Crawl metadata service

Go routes each request to the shared Rust process. Rust uses the `database_name` chosen by Python to connect to the corresponding sector database. `DB_NAME` is only the startup/default database; local credentials and connection settings are read from `.env`.

## Rust source layout

- `src/main.rs` starts the service and binds the HTTP port.
- `src/api.rs` registers routes and handles search, index, crawl-job, and extraction requests.
- `src/models.rs` defines the JSON request and response types.
- `src/state.rs` loads configuration, opens PostgreSQL connections, and initializes shared service state.
- `src/database.rs` creates the tables and runs PostgreSQL search and persistence queries.
- `src/commoncrawl.rs` reads CDX/WARC archive records and extracts page content and links.
- `src/page_indexing.rs` chunks extracted page text, requests embeddings from Python, and stores the vectors.
- `src/utils.rs` contains shared URL, keyword, and vector helpers; `src/errors.rs` maps failures to HTTP responses.

## Search behavior

`POST /api/v1/search` checks stored pages and supplied candidate domains. Go returns candidate URLs from the Parquet URL index immediately, then Rust checks Common Crawl CDX in a background job. The job fetches matching WARC captures, extracts page text and outgoing links, splits the text into overlapping chunks, asks Python to embed those chunks, and stores the text plus 384-dimensional vectors in `web_page_chunks` in the selected sector database. Search combines PostgreSQL full-text rank and pgvector chunk similarity with reciprocal-rank fusion. Later searches reuse the stored chunks and do not re-download those pages.

Rust needs the Python embedding endpoint at `PYTHON_EMBED_TEXTS_URL` (default `http://localhost:8000/internal/v1/commoncrawl/embed-texts`) when it processes pages. The local launcher sets this automatically. Existing `web_pages` rows are not embedded automatically at startup; backfill them in batches by posting to `POST http://localhost:8081/internal/v1/pages/embed-missing`:

```json
{"database_name":"searchengine_team_sports","sector_group":"technology","limit":100}
```

Repeat while `pages_indexed` equals the batch limit. The endpoint returns the number of pages and chunks indexed.

On first use of a sector database, Rust creates the metadata tables, page chunk table, and pgvector indexes if they do not exist.

## Explicit page extraction

`POST /api/v1/pages/extract` accepts a `url` and optional `sector`. It must find that URL in the selected database's `common_crawl_urls` table. Rust uses the stored WARC byte range to extract and cache text, then returns up to 30 non-empty lines. Repeat requests reuse `extracted_text` and do not fetch WARC again.

```json
{"sector":"technology","url":"https://example.org/page"}
```

## Start instances

Technology database:

```powershell
cd services\rust-crawler
$env:DB_NAME = 'searchengine_db'
$env:CRAWLER_LISTEN_ADDR = '127.0.0.1:8081'
cargo run
```

Health database in a separate terminal:

```powershell
cd services\rust-crawler
$env:DB_NAME = 'searchengine_health'
$env:CRAWLER_LISTEN_ADDR = '127.0.0.1:8082'
cargo run
```

`CC_RECORD_LIMIT` controls how many CDX records Rust requests per domain (default 100). `CC_PAGE_LIMIT` controls how many URL metadata records are stored per query (default 30, with at most six per domain). `CC_MAX_PARALLEL_DOMAINS` limits simultaneous domain lookups (default 2). CDX requests have a 30-second timeout and at most three attempts; a 404 stating no captures is treated as an empty result. The Common Crawl archive itself is not downloaded locally.

The project includes a restartable Common Crawl Parquet indexer in the Python service. It reads the remote WARC-subset Parquet shards with DuckDB, stores sector/domain/URL vectors in `cc_index_sectors`, `cc_index_domains`, and `cc_index_urls`, and checkpoints each shard in `cc_index_shards`. Run it separately using the instructions in `services/go-orchestrator/README.md`; starting Rust does not automatically launch the full snapshot job. Configure `CC_DOMAIN_SIMILARITY_THRESHOLD` (default `0.35`) to tune semantic domain filtering. Search can lazily cache URL vectors through the Go-to-Python embedding endpoint. The actual snapshot still needs to be indexed by running the background job, which can be long-running and resource intensive.
