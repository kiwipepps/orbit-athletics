<#
.SYNOPSIS
    Nightly World Athletics data pipeline: events -> results ->
    safe duplicate cleanup -> image matching/downloads (time-boxed).
    Rankings run weekly instead (see run_weekly_maintenance.ps1) since World
    Athletics only recalculates them once a week.

.PARAMETER DryRun
    Preview mode. Leaves SCRAPER_LIVE unset so every script falls back to its own
    safe default (prints intended writes instead of touching Supabase). Use this
    to sanity-check the pipeline order/logging without writing anything.

.EXAMPLE
    .\run_nightly.ps1              # real nightly run (writes to Supabase)
    .\run_nightly.ps1 -DryRun      # preview only, no writes
#>
param(
    [switch]$DryRun
)

$ErrorActionPreference = "Continue"
$SportsRoot = Split-Path -Parent $MyInvocation.MyCommand.Path
$LogDir = Join-Path $SportsRoot "logs"
New-Item -ItemType Directory -Force -Path $LogDir | Out-Null
$LogFile = Join-Path $LogDir ("nightly_{0}.log" -f (Get-Date -Format "yyyy-MM-dd_HHmmss"))

$env:PYTHONIOENCODING = "utf-8"
if ($DryRun) {
    Remove-Item Env:\SCRAPER_LIVE -ErrorAction SilentlyContinue
    "*** DRY RUN - no writes will be made ***" | Tee-Object -FilePath $LogFile -Append
} else {
    $env:SCRAPER_LIVE = "1"
}

$RunTracked = Join-Path $SportsRoot "run_tracked.py"

function Invoke-Step {
    param([string]$Name, [string]$ScriptPath)
    "`n=== [$(Get-Date -Format 'HH:mm:ss')] Starting: $Name ===" | Tee-Object -FilePath $LogFile -Append
    py -3.13 $RunTracked "nightly" "$Name" "$ScriptPath" 2>&1 | Tee-Object -FilePath $LogFile -Append
    if ($LASTEXITCODE -ne 0) {
        "[WARN] $Name exited with code $LASTEXITCODE - continuing to next step." | Tee-Object -FilePath $LogFile -Append
    }
    "=== [$(Get-Date -Format 'HH:mm:ss')] Finished: $Name ===" | Tee-Object -FilePath $LogFile -Append
}

function Invoke-BoundedStep {
    param([string]$Name, [string]$ScriptPath, [int]$TimeoutMinutes)
    "`n=== [$(Get-Date -Format 'HH:mm:ss')] Starting (bounded ${TimeoutMinutes}m): $Name ===" | Tee-Object -FilePath $LogFile -Append

    $env:RUN_ONCE = "1"
    $job = Start-Job -ScriptBlock {
        param($runTracked, $path, $name)
        py -3.13 $runTracked "nightly" "$name" "$path"
    } -ArgumentList $RunTracked, $ScriptPath, $Name

    $done = Wait-Job $job -Timeout ($TimeoutMinutes * 60)
    if (-not $done) {
        "[INFO] $Name hit the ${TimeoutMinutes}m time budget - stopping here, will pick up where it left off next run." | Tee-Object -FilePath $LogFile -Append
        Stop-Job $job | Out-Null
    }
    Receive-Job $job | Tee-Object -FilePath $LogFile -Append
    Remove-Job $job -Force
    "=== [$(Get-Date -Format 'HH:mm:ss')] Finished: $Name ===" | Tee-Object -FilePath $LogFile -Append
}

"Nightly run started $(Get-Date) $(if ($DryRun) {'[DRY RUN]'})" | Tee-Object -FilePath $LogFile

# 1. Events calendar - must run first; upserts meets into the Supabase `meets` table.
#    Rolling window (default: 7 days back, 60 days ahead) computed automatically -
#    override with EVENTS_LOOKBACK_DAYS / EVENTS_LOOKAHEAD_DAYS env vars if needed.
Invoke-Step "Events calendar" (Join-Path $SportsRoot "scrapers\WorldAthleticsEvents.py")

# 2. Meet results - scrapes meets in the window that the `meets` table marks as
#    pending / no_results / failed, and records each outcome there. Runs the
#    combined-events (Decathlon/Heptathlon/Pentathlon) linking fix itself at the end.
Invoke-Step "Meet results" (Join-Path $SportsRoot "scrapers\WorldAthleticsResults.py")

# 3. Safe duplicate-name merges - nationality + DOB gated, no external site calls,
#    fast enough to run every night.
Invoke-Step "Duplicate name cleanup" (Join-Path $SportsRoot "audits\name_cleanup.py")

# NOTE: Rankings (scrapers\AthleticsAthletes.py) moved to run_weekly_maintenance.ps1 -
# World Athletics only recalculates rankings once a week (its own "Rank Dates" filter
# is always 7 days apart), so scraping it nightly just re-fetches the same data.

# 5-6. Image pipeline - bounded. Draining the full backlog can take hours the
#      first time (one Wikipedia lookup per athlete, rate-limited), so each step
#      gets a time budget and picks up where it left off on the next run. RUN_ONCE
#      lets it exit early once genuinely caught up instead of waiting out the clock.
#      These two scripts have no dry-run mode of their own (they always write to
#      Supabase/Storage for real) - skip them entirely under -DryRun rather than
#      let -DryRun silently perform real writes.
if ($DryRun) {
    "`n[SKIP] Image matching + downloads - no dry-run mode available, skipped under -DryRun." | Tee-Object -FilePath $LogFile -Append
} else {
    Invoke-BoundedStep "Image matching (Wikipedia)" (Join-Path $SportsRoot "images\AthleteImageLink.py") 20
    Invoke-BoundedStep "Image downloads" (Join-Path $SportsRoot "images\AthleteImage.py") 20
}

"`nNightly run finished $(Get-Date). Log: $LogFile" | Tee-Object -FilePath $LogFile -Append
