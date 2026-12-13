$ErrorActionPreference = 'Stop'
$projectRoot = Split-Path -Parent $PSScriptRoot
Push-Location $projectRoot
try {
    $docker = Get-Command docker -ErrorAction SilentlyContinue
    if (-not $docker) {
        throw 'Docker CLI is missing. Install and start Docker Desktop, then rerun this script.'
    }
    & docker compose version | Out-Null
    if ($LASTEXITCODE -ne 0) { throw 'Docker Compose v2 is not available.' }
    if (-not (Test-Path -LiteralPath '.env')) {
        Copy-Item -LiteralPath '.env.example' -Destination '.env'
    }
    & docker compose up --build -d
    if ($LASTEXITCODE -ne 0) { throw 'The Docker Compose stack failed to start. Run docker compose logs for details.' }
    Write-Output 'Stack started. Dashboard: http://localhost:8080'
    Write-Output 'Logs: docker compose logs -f stream-processor simulator'
} finally {
    Pop-Location
}
