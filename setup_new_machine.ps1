# Orbit - set up a new Windows computer (laptop etc.)
#
# Run in PowerShell with ONE line:
#   irm https://raw.githubusercontent.com/kiwipepps/orbit-athletics/main/setup_new_machine.ps1 | iex
#
# Safe to run again: it skips what's already done. Contains no secrets.
# You'll be asked to paste a Supabase SECRET key (create a new one for this
# computer: Supabase > OrbitApp > Project Settings > API Keys > Add new secret key).

$ErrorActionPreference = "Continue"
$Root    = "C:\dev"
$SupaUrl = "https://wiccrhvxzawpmsyqhmhu.supabase.co"
$PubKey  = "sb_publishable_pQMmQN29PSq37Q5xR7-lmw_pZAJZga6"   # publishable = public, safe to share

function Step($t) { Write-Host "`n=== $t ===" -ForegroundColor Cyan }
function RefreshPath {
    $env:Path = [Environment]::GetEnvironmentVariable("Path", "Machine") + ";" + [Environment]::GetEnvironmentVariable("Path", "User")
}

Step "0/6 OneDrive check"
# Code must live outside OneDrive: OneDrive locks / cloud-only files break Node, Expo and Python.
$oneDrives = @($env:OneDrive, $env:OneDriveConsumer, $env:OneDriveCommercial) | Where-Object { $_ } | Select-Object -Unique
foreach ($od in $oneDrives) {
    if ($Root.StartsWith($od, [StringComparison]::OrdinalIgnoreCase)) {
        Write-Host "  $Root is inside OneDrive ($od) - stopping. Edit `$Root at the top of this script." -ForegroundColor Red
        return
    }
}
Write-Host "  Code will go in $Root (outside OneDrive) - good."

# Old copies of the project inside OneDrive (from before the move to C:\dev)
foreach ($od in $oneDrives) {
    $old = Get-ChildItem -Path (Join-Path $od "Desktop") -Directory -ErrorAction SilentlyContinue |
           Where-Object { $_.Name -match "orbit" }
    foreach ($o in $old) {
        Write-Host "  Old OneDrive copy found: $($o.FullName)" -ForegroundColor Yellow
        Write-Host "    Don't work in it. Delete it once C:\dev works on both computers (OneDrive deletes it everywhere)."
    }
}

# Old scheduled tasks (the nightly/weekly runs used to point at the OneDrive copy)
$oldTasks = Get-ScheduledTask -ErrorAction SilentlyContinue | Where-Object {
    $_.TaskName -match "orbit|nightly|weekly_maintenance|backfill" -or
    ($_.Actions | Where-Object { "$($_.Execute) $($_.Arguments) $($_.WorkingDirectory)" -match "run_nightly|run_weekly|run_backfill|orbit-athletics" })
}
if ($oldTasks) {
    Write-Host "  Found scheduled tasks from the old setup:" -ForegroundColor Yellow
    $oldTasks | ForEach-Object { Write-Host "    - $($_.TaskName) [$($_.State)]" }
    $ans = Read-Host "  Disable them so they stop running old code? (Y/N)"
    if ($ans -match "^[Yy]") {
        $oldTasks | ForEach-Object { Disable-ScheduledTask -TaskName $_.TaskName -TaskPath $_.TaskPath | Out-Null; Write-Host "    disabled $($_.TaskName)" }
    }
} else { Write-Host "  No old Orbit scheduled tasks found." }

Step "1/6 Installing tools (skips any already installed)"
$tools = @(
    @{ id = "Git.Git";                  cmd = "git" },
    @{ id = "Python.Python.3.13";       cmd = "py" },
    @{ id = "OpenJS.NodeJS.LTS";        cmd = "node" },
    @{ id = "Microsoft.VisualStudioCode"; cmd = "code" }
)
foreach ($t in $tools) {
    if ($t.id -eq "Python.Python.3.13") { $have = (Get-Command py -ErrorAction SilentlyContinue) -and ((py -0 2>$null) -match "3\.13") }
    else { $have = Get-Command $t.cmd -ErrorAction SilentlyContinue }
    if ($have) { Write-Host "  $($t.id): already installed" }
    else {
        Write-Host "  Installing $($t.id)..."
        winget install --id $t.id -e --accept-source-agreements --accept-package-agreements
    }
}
RefreshPath

Step "2/6 Git identity"
if (-not (git config --global user.name))  { git config --global user.name  "kiwipepps" }
if (-not (git config --global user.email)) { git config --global user.email "joshpepper96@gmail.com" }
Write-Host "  $(git config --global user.name) <$(git config --global user.email)>"

Step "3/6 Getting the code into $Root"
New-Item -ItemType Directory -Force -Path $Root | Out-Null
foreach ($repo in @("orbit-athletics", "orbit-app")) {
    $dir = Join-Path $Root $repo
    if (Test-Path (Join-Path $dir ".git")) { Write-Host "  $repo exists - pulling latest"; git -C $dir pull }
    else { git clone "https://github.com/kiwipepps/$repo.git" $dir }
}

Step "4/6 Creating .env files (not stored in GitHub)"
$appEnv = Join-Path $Root "orbit-app\.env"
if (Test-Path $appEnv) { Write-Host "  orbit-app\.env already exists - left alone" }
else {
    "EXPO_PUBLIC_SUPABASE_URL=$SupaUrl`nEXPO_PUBLIC_SUPABASE_KEY=$PubKey" | Set-Content -Encoding ascii $appEnv
    Write-Host "  Wrote orbit-app\.env"
}
$scrEnv = Join-Path $Root "orbit-athletics\Sports\.env"
if (Test-Path $scrEnv) { Write-Host "  Sports\.env already exists - left alone" }
else {
    Write-Host "  Paste the Supabase SECRET key for this computer (starts with sb_secret_)."
    Write-Host "  It won't show as you paste. Press Enter when done."
    $sec = Read-Host -AsSecureString "  Secret key"
    $plain = [Runtime.InteropServices.Marshal]::PtrToStringAuto([Runtime.InteropServices.Marshal]::SecureStringToBSTR($sec))
    if ($plain -notlike "sb_secret_*") { Write-Host "  That doesn't look like an sb_secret_ key - skipped. Re-run this script to try again." -ForegroundColor Yellow }
    else {
        "SUPABASE_URL=$SupaUrl`nSUPABASE_KEY=$plain" | Set-Content -Encoding ascii $scrEnv
        Write-Host "  Wrote Sports\.env"
    }
    $plain = $null
}

Step "5/6 Installing libraries"
Push-Location (Join-Path $Root "orbit-athletics\Sports")
py -3.13 -m pip install -q -r requirements.txt
Pop-Location
Push-Location (Join-Path $Root "orbit-app")
npm.cmd install --no-fund --no-audit
Pop-Location

Step "6/6 Checking the database connection"
Push-Location (Join-Path $Root "orbit-athletics\Sports")
py -3.13 -c "from utils.db_utils import supabase; d=supabase.table('entities').select('id').limit(1).execute().data; print('  Connected OK' if d else '  Connected, but no rows?')"
Pop-Location

Write-Host "`nAll set. Last step (one-off): sign in to Expo:" -ForegroundColor Green
Write-Host "  cd C:\dev\orbit-app"
Write-Host "  npx.cmd expo login"
Write-Host "`nEach session: 'git pull' in both repos to start, 'git add -A; git commit -m ""...""; git push' to finish."
Write-Host "If Supabase says the project is paused, open the dashboard and click Restore."
