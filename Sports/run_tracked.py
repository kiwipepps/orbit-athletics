"""
Runs one pipeline step as a subprocess, recording its outcome (and best-effort
live progress) to the `pipeline_runs` Supabase table (see
utils/run_tracking.py). Reused by both run_nightly.ps1/run_weekly_maintenance.ps1/
run_backfill.ps1 and the dashboard's manual-trigger buttons so run history
looks the same regardless of how a step was started.

Usage:
    python run_tracked.py <pipeline> "<step name>" <target_script.py> [triggered_by]

    pipeline      "nightly" | "weekly" | "backfill" | "manual"
    step name     human-readable label shown in the dashboard
    target_script path to the .py file to run
    triggered_by  optional, defaults to "schedule" ("manual" from the dashboard)
"""
import os
import re
import subprocess
import sys
import time
from datetime import datetime

BASE_DIR = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, BASE_DIR)
from utils.run_tracking import start_run, finish_run, update_pid, update_progress

PROGRESS_UPDATE_INTERVAL_S = 2.0

# 🟢 None of these scripts were built with a progress-reporting API - they
# just print to stdout (several via tqdm). These patterns recognize the
# formats already in use rather than requiring every script to be rewritten.
# Order matters: first match wins.
PROGRESS_PATTERNS = [
    # tqdm's default render: "Scraping Meets:  45%|#####  | 45/100 [00:12<...]"
    re.compile(r"\|\s*(\d+)/(\d+)\s*\["),
    # audit_duplicateathletes.py: "[2/19] Checking: ..."
    re.compile(r"^\[(\d+)/(\d+)\]"),
    # WorldAthleticsEvents.py: "Offset 100: 100 events (of 1284 total)"
    re.compile(r"Offset (\d+): \d+ events \(of (\d+) total\)"),
]


def parse_progress(line):
    for pattern in PROGRESS_PATTERNS:
        m = pattern.search(line)
        if m:
            current, total = int(m.group(1)), int(m.group(2))
            if total > 0:
                return current, total
    return None


def read_chunks(stream):
    """Yield each chunk of output split on \\r or \\n. tqdm updates its bar
    in-place using \\r and may not emit \\n until it's done - splitting only
    on \\n (the default for `for line in stream`) would miss every
    in-progress tick, so this reads char-by-char and treats either as a
    terminator."""
    buf = []
    while True:
        ch = stream.read(1)
        if ch == "":
            break
        if ch in ("\r", "\n"):
            if buf:
                yield "".join(buf)
                buf = []
        else:
            buf.append(ch)
    if buf:
        yield "".join(buf)


def main():
    if len(sys.argv) < 4:
        print("Usage: python run_tracked.py <pipeline> \"<step name>\" <target_script.py> [triggered_by]")
        sys.exit(2)

    pipeline = sys.argv[1]
    step_name = sys.argv[2]
    target_script = sys.argv[3]
    triggered_by = sys.argv[4] if len(sys.argv) > 4 else "schedule"

    log_dir = os.path.join(BASE_DIR, "logs")
    os.makedirs(log_dir, exist_ok=True)
    safe_step = "".join(c if c.isalnum() else "_" for c in step_name).strip("_")
    log_path = os.path.join(log_dir, f"{safe_step}_{datetime.now().strftime('%Y-%m-%d_%H%M%S')}.log")

    run_id = start_run(pipeline, step_name, triggered_by)

    env = os.environ.copy()
    env["PYTHONIOENCODING"] = "utf-8"
    # 🟢 Python fully buffers stdout in blocks (not line-by-line) once it's
    # piped rather than an interactive terminal - without this, sparse
    # printers like WorldAthleticsEvents.py (one line per 100-event page) can
    # go minutes without a single byte reaching this process, even though the
    # script itself is working fine underneath. -u forces unbuffered stdout;
    # PYTHONUNBUFFERED covers any subprocess the target script spawns of its own.
    env["PYTHONUNBUFFERED"] = "1"

    last_lines = []
    exit_code = 1
    last_progress_update = 0.0
    try:
        with open(log_path, "w", encoding="utf-8") as log_file:
            process = subprocess.Popen(
                [sys.executable, "-u", target_script],
                stdout=subprocess.PIPE,
                stderr=subprocess.STDOUT,
                text=True,
                encoding="utf-8",
                errors="replace",
                env=env,
            )
            try:
                update_pid(run_id, process.pid)
            except Exception:
                pass  # pid column may not exist yet - progress/cancel just won't work for this run

            for chunk in read_chunks(process.stdout):
                print(chunk)
                log_file.write(chunk + "\n")
                stripped = chunk.strip()
                if stripped:
                    last_lines.append(stripped)
                    last_lines = last_lines[-5:]

                    progress = parse_progress(stripped)
                    if progress and (time.time() - last_progress_update) >= PROGRESS_UPDATE_INTERVAL_S:
                        try:
                            update_progress(run_id, progress[0], progress[1])
                            last_progress_update = time.time()
                        except Exception:
                            pass  # progress columns may not exist yet - non-fatal

            exit_code = process.wait()
    except Exception as e:
        last_lines.append(f"run_tracked.py error: {e}")
    finally:
        status = "success" if exit_code == 0 else "failed"
        summary = last_lines[-1] if last_lines else "(no output)"
        finish_run(run_id, status, summary=summary, log_path=log_path)

    sys.exit(exit_code)


if __name__ == "__main__":
    main()
