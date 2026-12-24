$ErrorActionPreference = "Stop"

$labDir = Split-Path -Parent $MyInvocation.MyCommand.Path
$projectRoot = Split-Path -Parent $labDir
$python = Join-Path $projectRoot ".venv\Scripts\python.exe"

if (-not (Test-Path $python)) {
    throw "Python environment not found at $python. Create .venv and install lab10_streaming\requirements.txt first."
}

docker compose -f (Join-Path $labDir "docker-compose.yml") up -d --wait
if ($LASTEXITCODE -ne 0) {
    throw "Kafka did not start. Open Docker Desktop and run this script again."
}

Push-Location $labDir
try {
    & $python "prepare_batch.py"
    if ($LASTEXITCODE -ne 0) {
        throw "Failed to prepare the Silver batch."
    }

    & $python "run_failure_demo.py"
    if ($LASTEXITCODE -ne 0) {
        throw "The streaming pipeline did not complete successfully. Check logs."
    }
}
finally {
    Pop-Location
}
