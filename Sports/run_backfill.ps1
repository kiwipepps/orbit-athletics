<#
.SYNOPSIS
    One-shot historical backfill for a specific date range: events -> results ->
    safe duplicate cleanup. No rankings (not date-scoped) and no images (run
    those separately from the dashboard or on their own schedule) - just the
    date-range-dependent scraping, for pulling in a large chunk of history at
    once rather than waiting for the rolling nightly window to get there.

.PARAMETER StartDate
    YYYY-MM-DD, inclusive.

.PARAMETER EndDate
    YYYY-MM-DD, inclusive.

.PARAMETER DryRun
    Preview mode. Leaves SCRAPER_LIVE unset so every script falls back to its
    own safe default (prints intended writes instead of touching Supabase).

.EXAMPLE
    .\run_backfill.ps1 -StartDate 2020-01-01 -EndDate 2020-12-31
    .\run_backfill.ps1 -StartDate 2020-01-01 -EndDate 2020-12-31 -DryRun
#>
param(
    [Parameter(Mandatory = $true)][string]$StartDate,
    [Parameter(Mandatory = $true)][string]$EndDate,
    [switch]$DryRun
)

$ErrorActionPreference = "Continue"
$SportsRoot = Split-Path -Parent $MyInvocation.MyCommand.Path
$LogDir = Join-Path $SportsRoot "logs"
New-Item -ItemType Directory -Force -Path $LogDir | Out-Null
$LogFile = Join-Path $LogDir ("backfill_{0}.log" -f (Get-Date -Format "yyyy-MM-dd_HHmmss"))
$RunTracked = Join-Path $SportsRoot "run_tracked.py"

$env:PYTHONIOENCODING = "utf-8"
$env:EVENTS_START_DATE = $StartDate
$env:EVENTS_END_DATE = $EndDate
if ($DryRun) {
    Remove-Item Env:\SCRAPER_LIVE -ErrorAction SilentlyContinue
    "*** DRY RUN - no writes will be made ***" | Tee-Object -FilePath $LogFile -Append
} else {
    $env:SCRAPER_LIVE = "1"
}

function Invoke-Step {
    param([string]$Name, [string]$ScriptPath)
    "`n=== [$(Get-Date -Format 'HH:mm:ss')] Starting: $Name ===" | Tee-Object -FilePath $LogFile -Append
    py -3.13 $RunTracked "backfill" "$Name" "$ScriptPath" 2>&1 | Tee-Object -FilePath $LogFile -Append
    if ($LASTEXITCODE -ne 0) {
        "[WARN] $Name exited with code $LASTEXITCODE - continuing to next step." | Tee-Object -FilePath $LogFile -Append
    }
    "=== [$(Get-Date -Format 'HH:mm:ss')] Finished: $Name ===" | Tee-Object -FilePath $LogFile -Append
}

"Backfill started $(Get-Date) [$StartDate to $EndDate] $(if ($DryRun) {'[DRY RUN]'})" | Tee-Object -FilePath $LogFile

# 1. Events calendar for the exact requested range (EVENTS_START_DATE/END override
#    the rolling-window default - see scrapers\WorldAthleticsEvents.py).
Invoke-Step "Events calendar (backfill)" (Join-Path $SportsRoot "scrapers\WorldAthleticsEvents.py")

# 2. Meet results - scrapes the range's meets that step 1 put in the `meets` table.
#    Large ranges can mean many meets; resumable (status in `meets`) if re-run after
#    an interruption - just run the same command again.
Invoke-Step "Meet results (backfill)" (Join-Path $SportsRoot "scrapers\WorldAthleticsResults.py")

# 3. Safe duplicate-name merges - cheap, worth running after a large backfill.
Invoke-Step "Duplicate name cleanup (backfill)" (Join-Path $SportsRoot "audits\name_cleanup.py")

"`nBackfill finished $(Get-Date). Log: $LogFile" | Tee-Object -FilePath $LogFile -Append
