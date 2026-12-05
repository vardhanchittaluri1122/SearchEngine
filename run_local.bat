@echo off
setlocal
cd /d "%~dp0"
if not exist "services\python-query-service-corrected\.venv\Scripts\python.exe" (
  echo Python virtual environment not found.
  echo Create it and install requirements using the steps in README.md.
  pause
  exit /b 1
)
start "Rust Sector Router - 8081" cmd /k "cd /d services\rust-crawler && set DB_NAME=searchengine_python_programming&&set TRANCO_DB_NAME=searchengine_catalog&&set CRAWLER_LISTEN_ADDR=127.0.0.1:8081&&set PYTHON_EMBED_TEXTS_URL=http://localhost:8000/internal/v1/commoncrawl/embed-texts&&cargo run"
start "Python Query API - 8000" cmd /k "cd /d services\python-query-service-corrected && set CC_DUCKDB_MEMORY_LIMIT=1GB&&set CC_DUCKDB_THREADS=1&&set CC_DUCKDB_TEMP_DIR=.cc-duckdb-tmp&&.venv\Scripts\python.exe -m uvicorn app.main:app --host 127.0.0.1 --port 8000"
start "Go Orchestrator - 8080" cmd /k "cd /d services\go-orchestrator && set CRAWLER_SERVICE_URL=http://localhost:8081/api/v1/search&&set COMMONCRAWL_DISCOVERY_URL=http://localhost:8000/internal/v1/commoncrawl/discover&&set COMMONCRAWL_EMBED_URLS=http://localhost:8000/internal/v1/commoncrawl/embed-urls&&go run ."
echo Started Rust, Python, and Go in separate windows.
echo Wait for startup, then open http://localhost:8000/.
