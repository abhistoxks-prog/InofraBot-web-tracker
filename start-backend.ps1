<#
.SYNOPSIS
    Starts Inofra backend infrastructure (Docker infra), API server, and workers
    in a single PowerShell window. Press Ctrl+C to stop everything cleanly.

.EXAMPLE
    .\start-backend.ps1
    .\start-backend.ps1 -CoreOnly   # API + probe + poller + matcher (skips stream & delivery)
    .\start-backend.ps1 -WithWeb    # Also starts the Vite React UI in the same terminal
#>
param(
    [switch]$CoreOnly,
    [switch]$SkipInfra,
    [switch]$WithWeb
)

$ErrorActionPreference = "Stop"
$RepoRoot = Split-Path -Parent $MyInvocation.MyCommand.Path
Set-Location $RepoRoot

# 1. Pin all caches inside repo .cache\ and resolve Docker Desktop dynamically
$env:UV_CACHE_DIR = Join-Path $RepoRoot ".cache\uv"
$env:PLAYWRIGHT_BROWSERS_PATH = Join-Path $RepoRoot ".cache\playwright"
$env:FASTEMBED_CACHE_PATH = Join-Path $RepoRoot ".cache\fastembed"
$DockerBin = Join-Path $env:LOCALAPPDATA "Programs\DockerDesktop\resources\bin"
if ((Test-Path $DockerBin) -and ($env:PATH -notlike "*$DockerBin*")) {
    $env:PATH = "$DockerBin;$env:PATH"
}

$LogDir = Join-Path $RepoRoot ".cache\logs"
New-Item -ItemType Directory -Force -Path $LogDir | Out-Null

# 2. Ensure Docker infra (Postgres, Redis, Qdrant) is healthy before running migrations
if (-not $SkipInfra) {
    Write-Host "[1/3] Starting Postgres, Redis, and Qdrant (docker compose --profile infra up -d --wait)..." -ForegroundColor Cyan
    docker compose --profile infra up -d --wait
    if ($LASTEXITCODE -ne 0) {
        throw "docker compose --profile infra up -d --wait failed with exit code $LASTEXITCODE"
    }
}

Write-Host "[2/3] Checking database migrations (alembic upgrade head)..." -ForegroundColor Cyan
uv run alembic upgrade head
if ($LASTEXITCODE -ne 0) {
    throw "alembic upgrade head failed with exit code $LASTEXITCODE"
}

# 3. Launch API + Workers (+ optional Vite UI)
$Services = @(
    @{ Name = "api";      File = "uv"; Args = @("run", "uvicorn", "api.main:create_app", "--factory", "--host", "127.0.0.1", "--port", "8000") },
    @{ Name = "probe";    File = "uv"; Args = @("run", "python", "-m", "workers.runner", "probe") },
    @{ Name = "poller";   File = "uv"; Args = @("run", "python", "-m", "workers.runner", "poller") },
    @{ Name = "matcher";  File = "uv"; Args = @("run", "python", "-m", "workers.runner", "matcher") }
)

if (-not $CoreOnly) {
    $Services += @(
        @{ Name = "stream";   File = "uv"; Args = @("run", "python", "-m", "workers.runner", "stream") },
        @{ Name = "delivery"; File = "uv"; Args = @("run", "python", "-m", "workers.runner", "delivery") },
        @{ Name = "manager";  File = "uv"; Args = @("run", "python", "-m", "workers.runner", "manager") }
    )
}

if ($WithWeb) {
    $Services += @(
        @{ Name = "web";      File = "npm.cmd"; Args = @("--prefix", "web", "run", "dev") }
    )
}

Write-Host "[3/3] Launching $($Services.Count) services..." -ForegroundColor Cyan
$Procs = @()

try {
    foreach ($svc in $Services) {
        $outLog = Join-Path $LogDir "$($svc.Name).out.log"
        $errLog = Join-Path $LogDir "$($svc.Name).err.log"
        $p = Start-Process -FilePath $svc.File `
            -ArgumentList $svc.Args `
            -WorkingDirectory $RepoRoot `
            -NoNewWindow `
            -RedirectStandardOutput $outLog `
            -RedirectStandardError $errLog `
            -PassThru
        $Procs += [PSCustomObject]@{
            Name   = $svc.Name
            Proc   = $p
            OutLog = $outLog
            ErrLog = $errLog
        }
        Write-Host ("  Started {0,-10} (PID {1}) -> logs: .cache\logs\{0}.*.log" -f $svc.Name, $p.Id) -ForegroundColor Green
    }

    Write-Host ""
    Write-Host "All services are running! API: http://127.0.0.1:8000" -ForegroundColor Green
    if ($WithWeb) {
        Write-Host "React UI: http://localhost:5173" -ForegroundColor Green
    } else {
        Write-Host "Start UI in a second tab (or re-run with -WithWeb):  npm --prefix web run dev" -ForegroundColor Yellow
    }
    Write-Host "Press Ctrl+C in this window to stop all services cleanly." -ForegroundColor Yellow

    while ($true) {
        Start-Sleep -Seconds 2
        foreach ($entry in $Procs) {
            if ($entry.Proc.HasExited) {
                Write-Host "WARNING: '$($entry.Name)' exited (code $($entry.Proc.ExitCode)). Check $($entry.ErrLog)" -ForegroundColor Red
                $Procs = $Procs | Where-Object { $_.Name -ne $entry.Name }
            }
        }
        if ($Procs.Count -eq 0) {
            Write-Host "All processes have exited." -ForegroundColor Red
            break
        }
    }
}
finally {
    Write-Host ""
    Write-Host "Stopping services and child process trees..." -ForegroundColor Yellow
    foreach ($entry in $Procs) {
        if (-not $entry.Proc.HasExited) {
            try {
                & taskkill /PID $entry.Proc.Id /T /F 2>&1 | Out-Null
                Write-Host "  Stopped $($entry.Name) (PID $($entry.Proc.Id) tree)" -ForegroundColor DarkGray
            } catch {}
        }
    }
    Write-Host "All services stopped." -ForegroundColor Cyan
}
