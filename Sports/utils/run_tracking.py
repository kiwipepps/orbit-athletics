from datetime import datetime, timezone

from utils.db_utils import supabase


def start_run(pipeline: str, step_name: str, triggered_by: str = "schedule") -> str:
    """Insert a 'running' row for one pipeline step. Returns the row id."""
    payload = {
        "pipeline": pipeline,
        "step_name": step_name,
        "status": "running",
        "triggered_by": triggered_by,
    }
    res = supabase.table("pipeline_runs").insert(payload).execute()
    return res.data[0]["id"]


def finish_run(run_id: str, status: str, summary: str = None, log_path: str = None):
    """Mark a run as finished. status should be 'success' or 'failed'."""
    payload = {
        "status": status,
        "finished_at": datetime.now(timezone.utc).isoformat(),
    }
    if summary is not None:
        payload["summary"] = summary[:2000]
    if log_path is not None:
        payload["log_path"] = log_path
    supabase.table("pipeline_runs").update(payload).eq("id", run_id).execute()


def update_pid(run_id: str, pid: int):
    """Record the OS process id of the actual running script, so the
    dashboard's Cancel button can find and kill it later."""
    supabase.table("pipeline_runs").update({"pid": pid}).eq("id", run_id).execute()


def update_progress(run_id: str, current: int, total: int):
    """Best-effort progress, parsed from the subprocess's own output (tqdm
    bars, '[i/N]' style prints, etc). Not all scripts have a recognizable
    pattern - callers simply don't call this when nothing matched."""
    supabase.table("pipeline_runs").update(
        {"progress_current": current, "progress_total": total}
    ).eq("id", run_id).execute()
