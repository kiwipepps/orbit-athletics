import os
import socket
import subprocess
import sys
import threading
from datetime import datetime, timezone, date

from flask import Flask, render_template_string, request, redirect, url_for

# 🟢 BULLETPROOF IMPORT PATHING
sys.path.append(os.path.abspath(os.path.join(os.path.dirname(__file__), '..')))
from utils.db_utils import supabase
from utils.run_tracking import finish_run

app = Flask(__name__)

SPORTS_ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
RUN_TRACKED = os.path.join(SPORTS_ROOT, "run_tracked.py")
RUN_BACKFILL = os.path.join(SPORTS_ROOT, "run_backfill.ps1")

# Individual scripts, in the order they normally run. "manual" is the pipeline
# label used when triggered from here (vs "nightly"/"weekly" from the
# scheduled .ps1 scripts) so history stays distinguishable either way.
SCRIPTS = [
    {"key": "events", "label": "Events calendar", "path": "scrapers/WorldAthleticsEvents.py"},
    {"key": "results", "label": "Meet results", "path": "scrapers/WorldAthleticsResults.py"},
    {"key": "combined_events_fix", "label": "Link combined events (Dec/Hep/Pen)", "path": "audits/fix_combined_events.py"},
    {"key": "backfill_details", "label": "Backfill entity details stubs", "path": "audits/backfill_entity_details.py"},
    {"key": "rankings", "label": "Rankings", "path": "scrapers/AthleticsAthletes.py"},
    {"key": "name_cleanup", "label": "Duplicate name cleanup", "path": "audits/name_cleanup.py"},
    {"key": "image_link", "label": "Image matching (Wikipedia)", "path": "images/AthleteImageLink.py"},
    {"key": "image_download", "label": "Image downloads", "path": "images/AthleteImage.py"},
    {"key": "dup_audit", "label": "Web-verified duplicate merges", "path": "audits/audit_duplicateathletes.py"},
    {"key": "stale_events", "label": "Stale event cleanup", "path": "audits/cleanup.py"},
    {"key": "storage_cleanup", "label": "Storage cleanup", "path": "audits/storagecleanup.py"},
]

PIPELINES = [
    {"key": "nightly", "label": "Nightly Pipeline", "script": "run_nightly.ps1"},
    {"key": "weekly", "label": "Weekly Maintenance", "script": "run_weekly_maintenance.ps1"},
]

# 🟢 The image audit tool is its own standing Flask server (audits/audit_images.py,
# port 5000) rather than a one-shot script, so it can't run through run_tracked.py
# like everything in SCRIPTS above. It's launched as a plain background process and
# opened in a new tab instead.
AUDIT_TOOL_SCRIPT = os.path.join(SPORTS_ROOT, "audits", "audit_images.py")
AUDIT_TOOL_PORT = 5000
AUDIT_TOOL_URL = f"http://127.0.0.1:{AUDIT_TOOL_PORT}"


def is_port_open(host, port):
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.settimeout(0.5)
        return s.connect_ex((host, port)) == 0

# Steps with no dry-run mode of their own - always write/delete for real
# regardless of the Dry Run checkbox. Surfaced in the UI rather than silently
# ignoring the checkbox for these.
NO_DRY_RUN_SCRIPTS = {"image_link", "image_download", "stale_events", "storage_cleanup", "combined_events_fix"}

STALE_RUNNING_MINUTES = 90

# 🟢 Bundle runs (nightly/weekly/backfill) are launched as a top-level
# powershell.exe that itself sequences several run_tracked.py-wrapped steps.
# Cancelling the *current* step's own pid only stops that one step - the
# outer .ps1 would just move on to the next one. Tracking the top-level
# Popen here (in-memory only - resets if the dashboard restarts) lets
# /cancel also kill the whole chain, not just the step shown in that row.
ACTIVE_BUNDLES = {}

MAIN_TEMPLATE = """
<!DOCTYPE html>
<html>
<head>
    <title>Pipeline Dashboard</title>
    <style>
        body { font-family: -apple-system, sans-serif; background: #f4f4f4; padding: 20px; color: #222; }
        .container { max-width: 1150px; margin: 0 auto; }
        h1 { margin-bottom: 5px; }
        .subtitle { color: #666; margin-top: 0; margin-bottom: 25px; }
        .card { background: white; border-radius: 12px; padding: 20px; box-shadow: 0 2px 8px rgba(0,0,0,0.08); margin-bottom: 25px; }
        h2 { margin-top: 0; font-size: 18px; }
        table { width: 100%; border-collapse: collapse; font-size: 14px; }
        th, td { text-align: left; padding: 8px 10px; border-bottom: 1px solid #eee; vertical-align: top; }
        th { color: #888; font-weight: 600; font-size: 12px; text-transform: uppercase; }
        .badge { padding: 3px 9px; border-radius: 12px; font-size: 12px; font-weight: bold; color: white; display: inline-block; }
        .badge-success { background: #28a745; }
        .badge-failed { background: #dc3545; }
        .badge-running { background: #007bff; }
        .badge-stale { background: #ffc107; color: #333; }
        .btn { padding: 8px 14px; border: none; border-radius: 6px; cursor: pointer; font-weight: bold; font-size: 13px; background: #007bff; color: white; margin: 3px; }
        .btn:hover { background: #0056b3; }
        .btn:disabled { background: #aaa; cursor: not-allowed; }
        .btn-bundle { background: #6f42c1; }
        .btn-bundle:hover { background: #59339d; }
        .btn-cancel { background: #dc3545; padding: 4px 10px; font-size: 12px; margin: 0; }
        .btn-cancel:hover { background: #a71d2a; }
        .grid { display: grid; grid-template-columns: repeat(auto-fill, minmax(220px, 1fr)); gap: 8px; }
        .script-btn-wrap { display: flex; align-items: center; justify-content: space-between; background: #f9f9f9; border: 1px solid #eee; border-radius: 8px; padding: 8px 10px; }
        .script-name { font-size: 13px; }
        .no-dry-run-tag { font-size: 10px; color: #b8860b; display: block; }
        .dry-run-toggle { margin-bottom: 15px; font-size: 14px; }
        .log-link { font-size: 12px; color: #007bff; text-decoration: none; }
        .summary { max-width: 300px; overflow-wrap: break-word; }
        .empty { color: #999; text-align: center; padding: 30px; }
        .progress-bar-bg { background: #eee; border-radius: 6px; height: 8px; overflow: hidden; width: 120px; margin-bottom: 3px; }
        .progress-bar-fill { background: #007bff; height: 100%; }
        .progress-text { font-size: 11px; color: #666; }
    </style>
</head>
<body>
<div class="container">
    <h1>Pipeline Dashboard</h1>
    <p class="subtitle">Run history refreshes every 3s (in place - won't disturb forms below). Orbit Athletics scraper pipeline.</p>

    <div class="card">
        <h2>Backfill by Date Range</h2>
        <p style="color:#666; font-size:13px; margin-top:-8px;">
            Runs Events calendar -> Meet results -> Duplicate cleanup for the exact
            range below (not the rolling nightly window). No rankings or images -
            trigger those separately below if you need them. Large ranges can take
            a long time; safe to re-run the same range if interrupted (already-scraped
            meets are skipped automatically).
        </p>
        <form method="post" action="/trigger_backfill">
            <div style="display:flex; align-items:center; gap:15px; flex-wrap:wrap; margin-bottom:12px;">
                <label>Start date <input type="date" name="start_date" value="{{ default_start }}" required></label>
                <label>End date <input type="date" name="end_date" value="{{ default_end }}" required></label>
                <label><input type="checkbox" name="dry_run" value="1" checked> Dry Run</label>
                <button class="btn btn-bundle" type="submit">Run Backfill</button>
            </div>
        </form>
    </div>

    <div class="card">
        <h2>Run Now</h2>
        <form method="post" action="/trigger" id="trigger-form">
            <div class="dry-run-toggle">
                <label><input type="checkbox" name="dry_run" value="1" checked> Dry Run (preview only, no writes)</label>
            </div>
            <div style="margin-bottom: 15px;">
                {% for p in pipelines %}
                <button class="btn btn-bundle" type="submit" name="target" value="pipeline:{{ p.key }}">Run {{ p.label }} Now</button>
                {% endfor %}
            </div>
            <div class="grid">
                {% for s in scripts %}
                <div class="script-btn-wrap">
                    <span class="script-name">{{ s.label }}
                        {% if s.key in no_dry_run_keys %}<span class="no-dry-run-tag">no dry-run mode</span>{% endif %}
                    </span>
                    <button class="btn" type="submit" name="target" value="script:{{ s.key }}">Run</button>
                </div>
                {% endfor %}
            </div>
        </form>
    </div>

    <div class="card">
        <h2>Tools</h2>
        <p style="color:#666; font-size:13px; margin-top:-8px;">
            Standing tools that stay open in their own tab rather than running as a
            tracked pipeline step.
        </p>
        <button class="btn btn-bundle" type="button" onclick="launchAuditTool(this)">🖼️ Open Image Audit Queue</button>
    </div>

    <div class="card">
        <h2>Recent Runs</h2>
        <div id="runs-container">{{ runs_html | safe }}</div>
    </div>
</div>
<script>
function refreshRuns() {
    fetch('/api/runs').then(r => r.text()).then(html => {
        document.getElementById('runs-container').innerHTML = html;
    });
}
setInterval(refreshRuns, 3000);

function cancelRun(id) {
    if (!confirm('Cancel this run?')) return;
    fetch('/cancel/' + id, { method: 'POST' }).then(refreshRuns);
}

function launchAuditTool(btn) {
    btn.disabled = true;
    btn.innerText = 'Launching...';
    fetch('/launch_audit', { method: 'POST' })
        .then(r => r.json())
        .then(data => {
            // Small delay so the audit tool's own dev server has time to bind
            // its port if this call just started it (already-running case opens
            // right away since /launch_audit returns immediately either way).
            setTimeout(() => { window.open(data.url, '_blank'); }, data.just_started ? 1000 : 0);
        })
        .finally(() => {
            btn.disabled = false;
            btn.innerText = '🖼️ Open Image Audit Queue';
        });
}
</script>
</body>
</html>
"""

RUNS_TABLE_TEMPLATE = """
{% if runs %}
<table>
    <tr><th>Pipeline</th><th>Step</th><th>Status</th><th>Started</th><th>Progress</th><th>Triggered</th><th>Summary</th><th>Log</th><th></th></tr>
    {% for r in runs %}
    <tr>
        <td>{{ r.pipeline }}</td>
        <td>{{ r.step_name }}</td>
        <td><span class="badge badge-{{ r.display_status }}">{{ r.display_status }}</span></td>
        <td>{{ r.started_display }}</td>
        <td>
            {% if r.progress_pct is not none %}
            <div class="progress-bar-bg"><div class="progress-bar-fill" style="width: {{ r.progress_pct }}%;"></div></div>
            <div class="progress-text">{{ r.progress_current }}/{{ r.progress_total }} ({{ r.progress_pct }}%) {{ r.eta_display }}</div>
            {% else %}
            {{ r.duration_display }}
            {% endif %}
        </td>
        <td>{{ r.triggered_by }}</td>
        <td class="summary">{{ r.summary or '' }}</td>
        <td>{% if r.log_path %}<a class="log-link" href="/log?path={{ r.log_path | urlencode }}" target="_blank">view</a>{% endif %}</td>
        <td>{% if r.display_status in ('running', 'stale') %}<button class="btn btn-cancel" onclick="cancelRun('{{ r.id }}')">Cancel</button>{% endif %}</td>
    </tr>
    {% endfor %}
</table>
{% else %}
<p class="empty">No runs recorded yet.</p>
{% endif %}
"""

LOG_TEMPLATE = """
<!DOCTYPE html>
<html>
<head><title>Log: {{ name }}</title>
<style>body { font-family: monospace; background: #1e1e1e; color: #ddd; padding: 20px; } pre { white-space: pre-wrap; word-wrap: break-word; }</style>
</head>
<body><pre>{{ content }}</pre></body>
</html>
"""


def script_by_key(key):
    return next((s for s in SCRIPTS if s["key"] == key), None)


def pipeline_by_key(key):
    return next((p for p in PIPELINES if p["key"] == key), None)


def fetch_recent_runs(limit=100):
    res = (
        supabase.table("pipeline_runs")
        .select("*")
        .order("started_at", desc=True)
        .limit(limit)
        .execute()
    )
    rows = res.data or []
    now = datetime.now(timezone.utc)
    for r in rows:
        started = datetime.fromisoformat(r["started_at"].replace("Z", "+00:00"))
        r["started_display"] = started.strftime("%Y-%m-%d %H:%M:%S")
        r["progress_pct"] = None
        r["eta_display"] = ""

        if r["status"] == "running":
            age_minutes = (now - started).total_seconds() / 60
            if age_minutes > STALE_RUNNING_MINUTES:
                r["display_status"] = "stale"
                r["duration_display"] = f"still running after {int(age_minutes)}m (may have been interrupted)"
            else:
                r["display_status"] = "running"
                r["duration_display"] = f"{int(age_minutes)}m so far"

            current, total = r.get("progress_current"), r.get("progress_total")
            if current is not None and total:
                r["progress_pct"] = min(100, round(current / total * 100))
                elapsed = (now - started).total_seconds()
                if current > 0:
                    eta_seconds = elapsed / current * (total - current)
                    if eta_seconds < 120:
                        r["eta_display"] = f"- ~{int(eta_seconds)}s left"
                    else:
                        r["eta_display"] = f"- ~{int(eta_seconds / 60)}m left"
        else:
            r["display_status"] = r["status"]
            if r.get("finished_at"):
                finished = datetime.fromisoformat(r["finished_at"].replace("Z", "+00:00"))
                r["duration_display"] = f"{(finished - started).total_seconds():.0f}s"
            else:
                r["duration_display"] = ""
    return rows


def run_in_background(cmd, env, bundle_key=None):
    def _target():
        if bundle_key:
            proc = subprocess.Popen(cmd, cwd=SPORTS_ROOT, env=env)
            ACTIVE_BUNDLES[bundle_key] = proc
            proc.wait()
            ACTIVE_BUNDLES.pop(bundle_key, None)
        else:
            subprocess.run(cmd, cwd=SPORTS_ROOT, env=env)
    thread = threading.Thread(target=_target, daemon=True)
    thread.start()


def kill_pid(pid):
    subprocess.run(["taskkill", "/PID", str(pid), "/F", "/T"], capture_output=True)


@app.route("/")
def home():
    runs = fetch_recent_runs()
    runs_html = render_template_string(RUNS_TABLE_TEMPLATE, runs=runs)
    today = date.today()
    one_year_ago = today.replace(year=today.year - 1)
    return render_template_string(
        MAIN_TEMPLATE,
        runs_html=runs_html,
        scripts=SCRIPTS,
        pipelines=PIPELINES,
        no_dry_run_keys=NO_DRY_RUN_SCRIPTS,
        default_start=one_year_ago.isoformat(),
        default_end=today.isoformat(),
    )


@app.route("/api/runs")
def api_runs():
    runs = fetch_recent_runs()
    return render_template_string(RUNS_TABLE_TEMPLATE, runs=runs)


@app.route("/trigger", methods=["POST"])
def trigger():
    target = request.form.get("target", "")
    dry_run = request.form.get("dry_run") == "1"

    kind, _, key = target.partition(":")

    if kind == "pipeline":
        pipeline = pipeline_by_key(key)
        if not pipeline:
            return "Unknown pipeline.", 400
        script_path = os.path.join(SPORTS_ROOT, pipeline["script"])
        args = ["powershell.exe", "-NoProfile", "-ExecutionPolicy", "Bypass", "-File", script_path]
        if dry_run:
            args.append("-DryRun")
        run_in_background(args, env=os.environ.copy(), bundle_key=key)

    elif kind == "script":
        script = script_by_key(key)
        if not script:
            return "Unknown script.", 400
        script_path = os.path.join(SPORTS_ROOT, script["path"])
        env = os.environ.copy()
        env["PYTHONIOENCODING"] = "utf-8"
        if not dry_run:
            env["SCRAPER_LIVE"] = "1"
        args = [sys.executable, RUN_TRACKED, "manual", script["label"], script_path, "manual"]
        run_in_background(args, env=env)

    else:
        return "Invalid target.", 400

    return redirect(url_for("home"))


@app.route("/launch_audit", methods=["POST"])
def launch_audit():
    just_started = False
    if not is_port_open("127.0.0.1", AUDIT_TOOL_PORT):
        env = os.environ.copy()
        env["PYTHONIOENCODING"] = "utf-8"
        subprocess.Popen([sys.executable, AUDIT_TOOL_SCRIPT], cwd=SPORTS_ROOT, env=env)
        just_started = True
    return {"url": AUDIT_TOOL_URL, "just_started": just_started}


@app.route("/trigger_backfill", methods=["POST"])
def trigger_backfill():
    start_date = request.form.get("start_date", "")
    end_date = request.form.get("end_date", "")
    dry_run = request.form.get("dry_run") == "1"

    try:
        parsed_start = datetime.strptime(start_date, "%Y-%m-%d").date()
        parsed_end = datetime.strptime(end_date, "%Y-%m-%d").date()
    except ValueError:
        return "Invalid date format - expected YYYY-MM-DD.", 400
    if parsed_start > parsed_end:
        return "Start date must be on or before end date.", 400

    args = [
        "powershell.exe", "-NoProfile", "-ExecutionPolicy", "Bypass", "-File", RUN_BACKFILL,
        "-StartDate", start_date, "-EndDate", end_date,
    ]
    if dry_run:
        args.append("-DryRun")
    run_in_background(args, env=os.environ.copy(), bundle_key="backfill")

    return redirect(url_for("home"))


@app.route("/cancel/<run_id>", methods=["POST"])
def cancel_run(run_id):
    res = supabase.table("pipeline_runs").select("pid,pipeline,status").eq("id", run_id).execute()
    if not res.data:
        return "Run not found.", 404
    row = res.data[0]
    if row["status"] != "running":
        return "Run is not active.", 400

    if row.get("pid"):
        kill_pid(row["pid"])

    bundle_proc = ACTIVE_BUNDLES.pop(row["pipeline"], None)
    if bundle_proc:
        kill_pid(bundle_proc.pid)

    finish_run(run_id, "failed", summary="Cancelled by user.")
    return "OK"


@app.route("/log")
def view_log():
    path = request.args.get("path", "")
    # Only allow viewing logs from this project's own logs directory.
    logs_dir = os.path.abspath(os.path.join(SPORTS_ROOT, "logs"))
    requested = os.path.abspath(path)
    if not requested.startswith(logs_dir):
        return "Invalid log path.", 400
    if not os.path.exists(requested):
        return "Log file not found.", 404
    with open(requested, "r", encoding="utf-8", errors="replace") as f:
        content = f.read()
    return render_template_string(LOG_TEMPLATE, name=os.path.basename(requested), content=content)


if __name__ == "__main__":
    print("Pipeline Dashboard running on http://127.0.0.1:5002")
    app.run(debug=True, port=5002, use_reloader=False)
