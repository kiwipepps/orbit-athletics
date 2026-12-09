<#
.SYNOPSIS
    Weekly maintenance: rankings refresh, web-verified duplicate merges, stale
    event cleanup, storage dedup. Rankings are here rather than the nightly
    pipeline because World Athletics only recalculates them once a week; the
    rest is heavier/slower than the nightly steps (Selenium + live World
    Athletics searches), so kept on a weekly cadence rather than nightly.

.PARAMETER DryRun
    Preview mode. Leaves SCRAPER_LIVE unset (rankings step falls back to its
    own safe default) and temporarily forces audit_duplicateathletes.py's
    COMMIT_CHANGES=False for this run instead of editing the file.

.EXAMPLE
    .\run_weekly_maintenance.ps1
    .\run_weekly_maintenance.ps1 -DryRun
#>
param(
    [switch]$DryRun
)

$ErrorActionPreference = "Continue"
$SportsRoot = Split-Path -Parent $MyInvocation.MyCommand.Path
$LogDir = Join-Path $SportsRoot "logs"
New-Item -ItemType Directory -Force -Path $LogDir | Out-Null
$LogFile = Join-Path $LogDir ("weekly_{0}.log" -f (Get-Date -Format "yyyy-MM-dd_HHmmss"))

$env:PYTHONIOENCODING = "utf-8"
if (-not $DryRun) { $env:SCRAPER_LIVE = "1" }

$RunTracked = Join-Path $SportsRoot "run_tracked.py"

function Invoke-Step {
    param([string]$Name, [string]$ScriptPath)
    "`n=== [$(Get-Date -Format 'HH:mm:ss')] Starting: $Name ===" | Tee-Object -FilePath $LogFile -Append
    py -3.13 $RunTracked "weekly" "$Name" "$ScriptPath" 2>&1 | Tee-Object -FilePath $LogFile -Append
    if ($LASTEXITCODE -ne 0) {
        "[WARN] $Name exited with code $LASTEXITCODE - continuing to next step." | Tee-Object -FilePath $LogFile -Append
    }
    "=== [$(Get-Date -Format 'HH:mm:ss')] Finished: $Name ===" | Tee-Object -FilePath $LogFile -Append
}

"Weekly maintenance started $(Get-Date) $(if ($DryRun) {'[DRY RUN]'})" | Tee-Object -FilePath $LogFile

# 1. Rankings - World Athletics only recalculates these weekly, so this doesn't
#    need to be in the nightly pipeline.
Invoke-Step "Rankings" (Join-Path $SportsRoot "scrapers\AthleticsAthletes.py")

# 2. Web-verified duplicate merges (Selenium + live worldathletics.org search).
#    audit_duplicateathletes.py's COMMIT_CHANGES flag lives in the file itself
#    (not an env var, unlike the nightly scripts) - -DryRun here temporarily
#    patches it to False for this run only, then restores it afterward.
$dupScript = Join-Path $SportsRoot "audits\audit_duplicateathletes.py"
if ($DryRun) {
    $original = Get-Content $dupScript -Raw
    ($original -replace "COMMIT_CHANGES = True", "COMMIT_CHANGES = False") | Set-Content $dupScript
}
Invoke-Step "Web-verified duplicate merges" $dupScript
if ($DryRun) { $original | Set-Content $dupScript }

# 3-4. Stale event cleanup + storage dedup - both delete rows/files directly with
#      no dry-run mode of their own. Skip entirely under -DryRun rather than let
#      -DryRun silently perform real deletes.
if ($DryRun) {
    "`n[SKIP] Stale event cleanup + storage dedup - no dry-run mode available, skipped under -DryRun." | Tee-Object -FilePath $LogFile -Append
} else {
    Invoke-Step "Stale event cleanup" (Join-Path $SportsRoot "audits\cleanup.py")
    Invoke-Step "Storage cleanup" (Join-Path $SportsRoot "audits\storagecleanup.py")
}

"`nWeekly maintenance finished $(Get-Date). Log: $LogFile" | Tee-Object -FilePath $LogFile -Append
