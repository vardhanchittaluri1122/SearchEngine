# Python Query Service

FastAPI accepts natural-language search requests and explicit extract/crawl actions. For Search, it uses `BAAI/bge-small-en-v1.5` sentence embeddings to classify a specific topic (`programming`, `ai`, `technology`, `education`, `health`, or `general`), then forwards the selected database to Go. Crawl mode also accepts user-supplied domains or seed URLs.

## Run

```powershell
.\.venv\Scripts\Activate.ps1
python -m uvicorn app.main:app --reload --port 8000
```

If `.venv` is missing, create and install it first:

```powershell
py -3 -m venv .venv
.\.venv\Scripts\Activate.ps1
pip install -r requirements.txt
```

After changing `requirements.txt`, activate the environment and run `pip install -r requirements.txt` again. The first service startup downloads `BAAI/bge-small-en-v1.5`; later starts use the local model cache.

## Request

```powershell
$body = @{ query = 'What is Java?' } | ConvertTo-Json
Invoke-RestMethod -Method Post -Uri http://localhost:8000/api/v1/query/analyze -ContentType 'application/json' -Body $body
```

The model and topic-description embeddings load once at Python service startup. The first setup downloads the model; later starts reuse the local Hugging Face cache. The response includes extracted keywords, specific topic and similarity, discovered domains, and up to five website results returned through Go and Rust. `GO_ORCHESTRATOR_URL` can override the default Go URL.

When stored pages do not answer a query, Go queues query-specific Parquet discovery. Python samples up to 30 Parquet shards spread across the selected snapshot by default, filters archived URL metadata for the query terms, and sends only matches to Rust for storage in the selected topic database. It stops sooner after finding five domains and at least 15 URLs. Results clearly indicate when the scan covered only part of the snapshot. Set `CC_QUERY_MAX_SHARDS=0` before starting Python to scan every shard when completeness matters more than speed. Rust then queues archived extraction for the matching URLs and stores page headings, useful text, links, and embeddings. Later searches use the local PostgreSQL indexes. Python also exposes `POST /internal/v1/commoncrawl/embed-urls` for on-demand URL embeddings.

## Search bar actions

- **Search** classifies the query, searches the selected database, and shows query-matched Common Crawl candidate domains and URLs when indexed results are missing.
- **Extract** takes a query plus a Common Crawl URL already indexed in the selected topic database. Rust reads the archived WARC capture, saves the page, and returns up to 30 useful lines. Repeated extraction reuses the stored page.
- **Crawl** takes a query plus up to 10 comma-separated domains or seed URLs. Seed URLs are reduced to their hostname. Rust looks for Common Crawl CDX captures, extracts matching pages and headings, and stores their useful text and outgoing links.
- **AI Answer** first classifies the prompt with BGE and directly searches the selected topic database. It skips Common Crawl discovery for this request. Gemini then decides whether local page text is enough or whether to use live Crawl/Extract on a local candidate. AI Answer can return as soon as a first crawled page is ready while the rest of the site crawl continues in the background.

## Configure Gemini AI Answer

1. Copy `.env.example` to `.env` in this Python service folder.
2. Set `GEMINI_API_KEY` to your key from Google AI Studio. Keep the key in `.env`; do not commit it or paste it into source files.
3. Keep `GEMINI_CHAT_MODEL=gemini-3.6-flash` and `GEMINI_CHAT_FALLBACK_MODEL=gemini-3.5-flash`, or choose models enabled for your key. On a temporary 503 overload, AI Answer retries once after a short delay, then tries the fallback model.
4. In the Python virtual environment, install the updated package list and restart the service:

```powershell
pip install -r requirements.txt
```

AI Answer is available at `POST /api/v1/query/ai-answer`. The browser uses this endpoint when **AI Answer** is selected. Search, Crawl, and Extract continue to use their existing endpoints and behavior.

The AI Answer flow uses BGE to choose the topic database; Gemini does not choose or override the database. Search runs directly before the Gemini request, avoiding a model round trip just to invoke Search. This mode skips Parquet and Common Crawl discovery; Go returns any saved pages, registered domains, or Tranco candidates immediately. Gemini can then use live Crawl or Extract, limited to domains and exact URLs surfaced by that local search/crawl flow. If no useful page text can be retrieved, the service reports that instead of inventing a sourced answer.

While a Search or Crawl job is active, the UI pauses other chat actions and checks job status every five seconds. These `GET .../discover/jobs/...` requests read job progress; they do not start additional crawls.

The crawler already stores page hyperlinks and follows archived same-domain links. It does not yet fetch live XML sitemaps or automatically queue external domains found in those hyperlinks; user-provided domains can be added through Crawl mode.

The full sector snapshot index remains an optional offline job. Normal user searches no longer launch it. To run that optional index manually, use `python -m app.services.commoncrawl_indexer --max-files 2 --sector both` from this service's virtual environment after Rust is running. The full run checkpoints each shard and may take a long time.
