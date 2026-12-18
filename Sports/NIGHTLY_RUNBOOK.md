# Nightly Data Pipeline Runbook

How to run every scraper in the correct order, automatically, every night — and
a lighter weekly pass for slower maintenance tasks.

## TL;DR

```powershell
cd Sports
.\run_nightly.ps1              # real run, writes to Supabase
.\run_nightly.ps1 -DryRun       # preview only, writes nothing
```

Schedule `run_nightly.ps1` nightly and `run_weekly_maintenance.ps1` weekly via
Windows Task Scheduler (see [Scheduling](#scheduling) below). Run
`py -3.13 dashboard\pipeline_dashboard.py` any time you want to see run history,
trigger a step manually, or pull a large historical date range in one go (see
[Dashboard](#dashboard) and [Backfilling a date range](#backfilling-a-date-range)
below).

## World Athletics' new site (since 2026-12-16)

worldathletics.org was rebuilt in December 2026 (pages under `/en/...`). The
scrapers read it like this (all in `utils/wa_fetch.py`):

| Data | How |
|---|---|
| Meet list | JSON address `/en/api/competitions?toggle=results\|upcoming&from=…&to=…&top=50&skip=…` |
| Meet results | Page download (default day) + the page's `getCompetitionResultsView` action for other days |
| World rankings | The rankings page's `getWorldRankingsData` action (event, gender, page of 50) — top 100 per event |

"Actions" are the requests the site's own pages send when a visitor picks a
day/event/page. Their ids change whenever World Athletics updates the site, so
the scraper looks them up by name in the page's scripts at the start of each
run (and once more if a call fails).

Athletes are matched on World Athletics' athlete **number** (`external_id`,
e.g. `14826088`), which is the same on old and new pages.

**If the site changes again**: the results scraper stops after 5 meets in a row
with unreadable pages ("World Athletics has probably changed its site again").
Those meets are marked `failed` and are retried on the next run once the
scraper is fixed - nothing is lost.

## Pipeline order, and why it's fixed

```
1. WorldAthleticsEvents.py   -->  upserts meets in the date window into Supabase `meets`
2. WorldAthleticsResults.py  -->  scrapes meets that `meets` says still need results
3. name_cleanup.py           -->  safe duplicate-athlete merges (fast, no external calls)
4. AthleteImageLink.py       -->  find candidate Wikipedia photos (bounded, 20 min)
5. AthleteImage.py           -->  download/upload matched photos (bounded, 20 min)
```

Rankings (`AthleticsAthletes.py`) run in the **weekly** script instead — World
Athletics only recalculates rankings once a week (its own "Rank Dates" filter
is always 7 days apart), so scraping it nightly just re-fetches identical data
most nights.

Steps 1 -> 2 are a hard dependency: `WorldAthleticsResults.py` asks the
Supabase `meets` table for meets in its window whose `scrape_status` is
`pending`, `no_results` or `failed`, so the events scraper must run first to
put new meets there.

### Pipeline state lives in Supabase (`meets` table)

Since 2026-12-11 there are no state files: the old `data/scraped_log.txt` and
`data/world_athletics_events_*.csv` were imported once with
`audits/import_meets_from_files.py` and are no longer read. Every machine (or a
cloud runner) sees the same state, so nothing needs syncing through git.

| `scrape_status` | Meaning | Retried? |
|---|---|---|
| `pending` | Found by the events scraper, not tried yet | yes |
| `no_results` | Page had no results yet | yes, while inside the window |
| `failed` | Fetch error (`last_error` says why) | yes, while inside the window |
| `scraped` | Results saved (`results_count`, `last_scraped_at`) | no (unless forced) |

`scrape_attempts` counts tries. Handy checks in the Supabase SQL editor:

```sql
select scrape_status, count(*) from meets group by 1;
select * from meets where scrape_status = 'failed' order by date desc;
```
Steps 3-5 don't depend on anything upstream and could run in any order, but
keeping them in this sequence keeps the log easy to read.

Everything after step 1 also depends on data already being in Supabase for
some checks (e.g. `name_cleanup.py` and the combined-events linking both
query existing rows), so running the pipeline as one script beats running
pieces ad hoc out of order.

### How a meet gets scraped (since 2026-12-11)

`WorldAthleticsResults.py` is split into small parts in `utils/`:

| Part | Job |
|---|---|
| `wa_fetch.py` | Fetch pages. A 5xx answer ("nothing posted yet") is retried once, not 3x. |
| `results_parser.py` | Turn a meet's pages into result rows. No network, no database. |
| `results_writer.py` | Save a meet's rows in batches: one lookup for known athletes, one details call, results 500 per request. New athletes and combined events still go one by one. |
| `raw_store.py` | Save a gzip copy of each meet's pages to the private bucket `raw-meets`, kept 60 days (`RAW_KEEP_DAYS`). `SAVE_RAW=0` turns it off. |

Fixed a parser bug? Rebuild meets from their saved copies without contacting
World Athletics:

```powershell
py -3.13 scrapers\rebuild_from_raw.py 7237667            # preview one meet
py -3.13 scrapers\rebuild_from_raw.py --all --live       # rewrite every saved meet
```

Photos are shrunk to app size (600 px short side) before upload; existing ones
can be shrunk with `py -3.13 images\shrink_images.py` (preview) / `--live`.

## The rolling date window

`WorldAthleticsEvents.py` no longer has a hardcoded date range. Every run it
computes:

```
start = today - EVENTS_LOOKBACK_DAYS   (default 7)
end   = today + EVENTS_LOOKAHEAD_DAYS  (default 60)
```

- **Lookback** (default 7 days) re-checks recent meets in case results were
  posted a few days late — `WorldAthleticsResults.py` skips meets already
  marked `scraped` in `meets`, so this is cheap: only meets still `pending`,
  `no_results` or `failed` get fetched. The results scraper uses the same
  window but stops at today (future meets have no results).
- **Lookahead** (default 60 days) keeps the upcoming-events calendar populated
  for the app.

Override either with environment variables if you want a different window for
one run, or set `EVENTS_START_DATE` / `EVENTS_END_DATE` (`YYYY-MM-DD`) to pin
an exact range instead (e.g. for a one-off historical backfill):

```powershell
$env:EVENTS_LOOKBACK_DAYS = "14"
$env:EVENTS_LOOKAHEAD_DAYS = "30"
py -3.13 scrapers\WorldAthleticsEvents.py
```

## Safety: dry-run by default, live only when told

`WorldAthleticsEvents.py`, `WorldAthleticsResults.py`, `AthleticsAthletes.py`, and `name_cleanup.py` all
default to `DRY_RUN = True` when run directly — they print what they'd do
instead of writing to Supabase. This is intentional: if you double-click one
of these files or run it manually, it stays safe.

`run_nightly.ps1` sets `$env:SCRAPER_LIVE = "1"` before calling them, which
flips that default to live writes for the scheduled run only. Pass `-DryRun`
to the wrapper script to suppress that (leaves `SCRAPER_LIVE` unset, so every
step falls back to its own safe default) — useful for testing the pipeline
order/logging without touching the database.

`AthleteImageLink.py` and `AthleteImage.py` have no dry-run mode of their own
(they always write for real), so `run_nightly.ps1 -DryRun` skips them
entirely rather than let `-DryRun` be misleading.

## Known caveat: late-posted results

If a meet is only partially complete when first scraped (day 1 posted, day 2
not yet), it is marked `scraped` and **skipped** on future runs even after
day 2's results go up. In practice most meets post final results within a day
or two, so this mostly affects multi-day championships. If a meet is missing
results, set it back to pending in the Supabase SQL editor and the next run
picks it up (as long as it's inside the window):

```sql
update meets set scrape_status = 'pending' where wa_id = 7237667;
```

To re-scrape everything in a window instead, set `FORCE_RESCRAPE=1`:

```powershell
$env:SCRAPER_LIVE = "1"; $env:FORCE_RESCRAPE = "1"
py -3.13 scrapers\WorldAthleticsResults.py
Remove-Item Env:\FORCE_RESCRAPE
```

To scrape only one series, set `MEET_CATEGORY` (matched against the meet's WA
category, case-insensitive). E.g. every 2026 Diamond League meeting still pending:

```powershell
$env:EVENTS_START_DATE = "2026-01-01"; $env:EVENTS_END_DATE = "2026-12-31"; $env:MEET_CATEGORY = "Diamond League"
py -3.13 scrapers\WorldAthleticsResults.py                          # preview: lists the meets, writes nothing
$env:SCRAPER_LIVE = "1"; py -3.13 scrapers\WorldAthleticsResults.py  # live
Remove-Item Env:\SCRAPER_LIVE, Env:\MEET_CATEGORY, Env:\EVENTS_START_DATE, Env:\EVENTS_END_DATE
```

Meets only exist here once `WorldAthleticsEvents.py` has loaded the calendar for
their dates (same `EVENTS_START_DATE` / `EVENTS_END_DATE` variables).

## Inactive athlete clean-up (runs inside Supabase, weekly)

Since 2026-12-11 a database job removes athletes with **no result in the last
24 months**, unless they have a photo, a follower or a world ranking/points.
Their older results go with them. If they compete again, the results scraper
simply creates them again (new profile).

- Runs Sundays ~4:17 am NZ time via `pg_cron` (job `prune-inactive-athletes-weekly`),
  no PC needed. Free-tier projects that are paused don't run it.
- Each run's removed list is saved in `maintenance.removed_athletes` (kept 1 year).
- Refuses to run if it would remove more than 60% of all athletes.

```sql
select public.inactive_athletes_summary(24);           -- preview: who would go, who is kept and why
select * from cron.job_run_details order by start_time desc limit 5;   -- last runs
select run_at, removed from maintenance.removed_athletes order by run_at desc;
select cron.unschedule('prune-inactive-athletes-weekly');              -- turn it off
```

## Data rules (since 2026-12-14)

The database refuses an athlete whose `gender` isn't `male`/`female` or whose
`nationality` isn't a 3-letter code. Event names are checked against the
`disciplines` table: a result with a **new** name is still saved, and the name
is added with `needs_review = true`. Check for new names now and then:

```sql
select name, first_seen from disciplines where needs_review order by first_seen desc;
-- real new event:  update disciplines set needs_review = false where name = '...';
-- spelling variant: fix utils/event_names.py, rename the results, then delete the row
```

Photos: the app shows `entities.image_url`. The downloader now sets it (and
`entity_images`); rejecting a photo in `audits/audit_images.py` clears both, and
the Wikipedia matcher never re-matches a rejected athlete.

## Weekly maintenance

`run_weekly_maintenance.ps1` runs the heavier, slower cleanup that doesn't
need to happen nightly:

```
1. AthleticsAthletes.py        -->  rankings (WA only recalculates these weekly)
2. audit_duplicateathletes.py  -->  web-verified merges (Selenium + live WA search)
3. audits/cleanup.py           -->  deletes stale "upcoming" events >30 days past start
4. audits/storagecleanup.py    -->  removes duplicate athlete image uploads
```

`audit_duplicateathletes.py` still uses its own `COMMIT_CHANGES` flag inside
the file (not an env var) — `run_weekly_maintenance.ps1 -DryRun` temporarily
patches it to `False` for that one run and restores it afterward, so you don't
need to hand-edit the file to preview. `audits/cleanup.py` and
`audits/storagecleanup.py` have no dry-run mode at all (they delete rows/files
directly) and are skipped entirely under `-DryRun` rather than risk real
deletes during a preview run.

This runs on a weekly cadence rather than nightly because it launches a real
Chrome browser via Selenium for every duplicate-name group found, which is
slower and more fragile than the plain HTTP scrapers.

## Dashboard

```powershell
py -3.13 dashboard\pipeline_dashboard.py
# then open http://127.0.0.1:5002
```

A local Flask app (same pattern as `audits/audit_images.py` / `audit_disciplines.py`
already in this repo — no auth, meant to run on your own machine) showing:

- **Recent Runs** — every step from every source (scheduled nightly/weekly
  runs *and* manual triggers) in one table: pipeline, step, status, when it
  started, live progress (see below), who/what triggered it, its summary
  line, and a link to the full log. Refreshes in place every 3s — only the
  runs table re-renders, so it never disturbs the Backfill date pickers or
  any other form on the page, even mid-interaction.
- **Run Now** — a button per script, plus two bundle buttons that just launch
  `run_nightly.ps1` / `run_weekly_maintenance.ps1` directly. A **Dry Run**
  checkbox is checked by default, matching the safe-by-default posture used
  everywhere else in this project — uncheck it to actually write.
- **Progress + ETA** — best-effort, parsed from each script's own console
  output as it streams (tqdm bars, `audit_duplicateathletes.py`'s `[i/N]`
  style prints, `WorldAthleticsEvents.py`'s `Offset X: Y (of Z total)`).
  Scripts without a recognizable pattern (`name_cleanup.py`,
  `audits/cleanup.py`, `audits/storagecleanup.py`, the image scripts' inner
  loop) just show elapsed time, same as before — this was never meant to be
  a purpose-built instrumentation API, just reading what's already printed.
- **Cancel** — appears next to any `running`/`stale` row. Kills the actual OS
  process (`taskkill /F /T`) and marks the row `failed`. For a step that's
  part of a triggered nightly/weekly/backfill run, Cancel also stops the rest
  of that run rather than letting it move on to the next step (verified: the
  dashboard tracks the top-level orchestrator's process id in memory
  alongside the current step's, and kills both).

How the tracking works: every step, wherever it's triggered from, runs
through `run_tracked.py` (`py -3.13 run_tracked.py <pipeline> "<step name>"
<script.py>`), which inserts a `running` row into the `pipeline_runs` Supabase
table, records the subprocess's OS process id, tees its output to a log file
in `Sports/logs/` (parsing each line for a recognizable progress pattern along
the way), and updates the row to `success`/`failed` with a summary (the last
non-empty output line) when it finishes. `run_nightly.ps1` and
`run_weekly_maintenance.ps1` already call through this wrapper for every
step, and the dashboard's "Run Now" buttons call the exact same wrapper — so
history looks identical no matter how a run was started.

**Caveats:**
- `AthleteImageLink.py`, `AthleteImage.py`, `audits/cleanup.py`, and
  `audits/storagecleanup.py` have no dry-run mode of their own (flagged with
  "no dry-run mode" next to their button) — the Dry Run checkbox has no effect
  on them; they always write/delete for real when run.
- If a step gets forcibly killed by something *other* than the dashboard's own
  Cancel button (e.g. a bounded image step hits its 20-minute timeout via
  `Stop-Job`, or the machine loses power), its row can get stuck at `running`
  forever since nothing calls `finish_run()` on a hard kill from outside this
  tool. The dashboard treats any `running` row older than 90 minutes as
  **stale** (shown as such, not a spinner) rather than trying to detect this
  in the database — Cancel still works on a stale row (it'll just find
  nothing left to kill and mark it `failed`).
- The bundle-cancel-also-kills-the-orchestrator behavior relies on an
  in-memory map of currently-running bundles inside the dashboard process —
  if you restart the dashboard while a nightly/weekly/backfill run is in
  flight, Cancel on a step afterward still kills that step, but can no longer
  reach the orphaned orchestrator, which will then just continue to the next
  step on its own.
- No locking between runs — triggering the same script twice just runs it
  twice. Fine for a single-user local tool; don't double-click (or if you do,
  Cancel one of them from the Recent Runs table — same thing that happened
  earlier this session with an accidental double-backfill).

## Backfilling a date range

For pulling in a large chunk of history at once (e.g. the initial data load)
rather than waiting for the rolling nightly window to get there day by day,
use the **Backfill by Date Range** card at the top of the dashboard: pick a
start/end date, leave Dry Run checked to preview first, then uncheck it and
run for real.

This runs [run_backfill.ps1](run_backfill.ps1) under the hood — the same
three-step chain as the nightly pipeline (events -> results -> duplicate
cleanup) but for the exact range you give it via `EVENTS_START_DATE`/
`EVENTS_END_DATE`, instead of the rolling window. Rankings and images are
deliberately **not** included — rankings aren't date-scoped (nothing to
backfill) and images are meant to run as their own separate step, exactly as
requested. Trigger those individually from the "Run Now" section below once
the backfill has enough entities in the database to match photos against.

Can also be run directly without the dashboard:
```powershell
.\run_backfill.ps1 -StartDate 2020-01-01 -EndDate 2020-12-31 -DryRun
.\run_backfill.ps1 -StartDate 2020-01-01 -EndDate 2020-12-31
```

**A wide range means a lot of meets**, and each one takes a few seconds to
scrape — a multi-year backfill could run for hours. That's expected and safe
to leave running: if it gets interrupted partway (closed terminal, machine
sleep, etc.), just re-run the exact same command — meets already marked
`scraped` in `meets` get skipped, so it resumes rather than starting over.
(This resumability only applies to **live** runs, though — dry runs never
write to `meets`, by design, so repeating a dry-run backfill always re-fetches
everything from scratch. A dry-run backfill also only sees meets already in
`meets`, because the dry-run events step doesn't add new ones.)

## Scheduling

Both scripts write a timestamped log to `Sports/logs/`. To schedule them:

1. Open **Task Scheduler** (`taskschd.msc`).
2. **Create Task** (not "Basic Task" — you need the extra options):
   - **General**: name it e.g. "Orbit Athletics Nightly", check "Run whether
     user is logged on or not" if you want it to run unattended.
   - **Triggers**: New -> Daily, pick a time (e.g. 3:00 AM).
   - **Actions**: New -> Start a program:
     - Program/script: `powershell.exe`
     - Add arguments: `-NoProfile -ExecutionPolicy Bypass -File "C:\dev\orbit-athletics\Sports\run_nightly.ps1"`
     - Start in: `C:\dev\orbit-athletics\Sports`
3. Repeat for weekly maintenance with a **Weekly** trigger (e.g. Sunday 4:00 AM)
   pointing at `run_weekly_maintenance.ps1` instead.

Check `Sports/logs/nightly_*.log` and `weekly_*.log`, or just open the
[dashboard](#dashboard), after the first few scheduled runs to confirm
everything's working before trusting it unattended.

## What "done" looks like each night

- New / refreshed rows in the `meets` table for the date window.
- Meets in the window move from `pending` / `no_results` to `scraped`.
- New rows / updated `details` in the `entities` table (rankings + results).
- Occasional `[WARN]` lines for a step that failed — the pipeline keeps going
  past a failed step rather than aborting the whole run, so check the log for
  those even if the run "succeeds" overall.
- Image steps print `[INFO] ... hit the 20m time budget` if there's still a
  backlog — that's expected on the first several runs while the ~93% of
  athletes currently missing photos gradually get worked through; it'll taper
  off as the backlog shrinks.
