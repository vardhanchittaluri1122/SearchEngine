param(
    [Parameter(Mandatory = $true)][string]$DockerContainer,
    [Parameter(Mandatory = $true)][string]$UserName
)

$ErrorActionPreference = "Stop"
$databaseName = "searchengine_catalog"
$downloadUri = "https://tranco-list.eu/top-1m.csv.zip"
$workDir = Join-Path ([System.IO.Path]::GetTempPath()) ("searchengine-tranco-" + [guid]::NewGuid().ToString("N"))
$securePassword = Read-Host "PostgreSQL password for Docker container $DockerContainer" -AsSecureString
$passwordPtr = [Runtime.InteropServices.Marshal]::SecureStringToBSTR($securePassword)
$env:PGPASSWORD = [Runtime.InteropServices.Marshal]::PtrToStringBSTR($passwordPtr)

function Invoke-DockerPsql([string[]]$PsqlArgs) {
    $dockerCommandArgs = @("exec", "-e", "PGPASSWORD=$env:PGPASSWORD", $DockerContainer, "psql", "-X", "-v", "ON_ERROR_STOP=1", "-U", $UserName) + $PsqlArgs
    $output = & docker @dockerCommandArgs
    if ($LASTEXITCODE -ne 0) { throw "psql failed (exit $LASTEXITCODE)" }
    return $output
}

try {
    New-Item -ItemType Directory -Path $workDir -Force | Out-Null
    $zipPath = Join-Path $workDir "tranco-top-1m.csv.zip"
    Invoke-WebRequest -Uri $downloadUri -OutFile $zipPath
    Expand-Archive -LiteralPath $zipPath -DestinationPath $workDir -Force
    $csvPath = Join-Path $workDir "top-1m.csv"
    if (-not (Test-Path -LiteralPath $csvPath)) {
        throw "The downloaded Tranco ZIP did not contain top-1m.csv"
    }

    $databaseState = (Invoke-DockerPsql @("-d", "postgres", "-tAc", "SELECT CASE WHEN EXISTS (SELECT 1 FROM pg_database WHERE datname='$databaseName') THEN 'exists' ELSE 'missing' END") | Out-String).Trim()
    if ($databaseState -ne "exists") {
        $null = Invoke-DockerPsql @("-d", "postgres", "-c", "CREATE DATABASE $databaseName")
    }

    $tableSql = @"
CREATE EXTENSION IF NOT EXISTS pg_trgm;
CREATE TABLE IF NOT EXISTS public.tranco_domains (
    domain TEXT PRIMARY KEY,
    tranco_rank INTEGER NOT NULL,
    list_id TEXT NOT NULL,
    imported_at TIMESTAMPTZ NOT NULL
);
CREATE INDEX IF NOT EXISTS tranco_domains_rank_idx ON public.tranco_domains (tranco_rank);
CREATE INDEX IF NOT EXISTS tranco_domains_name_trgm_idx ON public.tranco_domains USING GIN (lower(domain) gin_trgm_ops);
"@
    $null = Invoke-DockerPsql @("-d", $databaseName, "-c", $tableSql)

    $containerCsv = "/tmp/tranco-top-1m.csv"
    & docker cp $csvPath "${DockerContainer}:$containerCsv"
    if ($LASTEXITCODE -ne 0) { throw "Could not copy the Tranco CSV into the Docker container" }

    $importedOn = Get-Date -Format "yyyy-MM-dd"
    $listId = "top-1m"
    $sqlPath = Join-Path $workDir "import-tranco.sql"
    @"
BEGIN;
CREATE TEMP TABLE tranco_import (tranco_rank INTEGER NOT NULL, domain TEXT NOT NULL) ON COMMIT DROP;
\copy tranco_import (tranco_rank, domain) FROM '$containerCsv' WITH (FORMAT CSV)
INSERT INTO public.tranco_domains (domain, tranco_rank, list_id, imported_at)
SELECT lower(trim(domain)), tranco_rank, '$listId', transaction_timestamp()
FROM tranco_import
WHERE domain <> ''
ON CONFLICT (domain) DO UPDATE SET
    tranco_rank=EXCLUDED.tranco_rank,
    list_id=EXCLUDED.list_id,
    imported_at=EXCLUDED.imported_at;
DELETE FROM public.tranco_domains
WHERE list_id='$listId' AND imported_at < transaction_timestamp();
COMMIT;
"@ | Set-Content -LiteralPath $sqlPath -Encoding ascii

    $containerSql = "/tmp/import-tranco.sql"
    & docker cp $sqlPath "${DockerContainer}:$containerSql"
    if ($LASTEXITCODE -ne 0) { throw "Could not copy the Tranco import SQL into the Docker container" }
    $null = Invoke-DockerPsql @("-d", $databaseName, "-f", $containerSql)
    $count = Invoke-DockerPsql @("-d", $databaseName, "-tAc", "SELECT count(*) FROM public.tranco_domains")
    Write-Host "Imported Tranco domains into $databaseName ($($count.Trim()) rows, list $listId, refreshed $importedOn)."
    Write-Host "The CSV is not stored in the project; it was downloaded to a temporary folder and removed."
}
finally {
    Remove-Item Env:PGPASSWORD -ErrorAction SilentlyContinue
    if ($passwordPtr -ne [IntPtr]::Zero) { [Runtime.InteropServices.Marshal]::ZeroFreeBSTR($passwordPtr) }
    & docker exec $DockerContainer rm -f /tmp/tranco-top-1m.csv /tmp/import-tranco.sql 2>$null | Out-Null
    Remove-Item -LiteralPath $workDir -Recurse -Force -ErrorAction SilentlyContinue
}
