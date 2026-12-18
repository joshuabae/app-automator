# Zillow App Scheduler 🏠🕒

**Automatically start and stop your Databricks Apps on a schedule.**

Databricks Apps bill for compute while they're running. Zillow App Scheduler
keeps apps up during **business hours (6:00 AM – 6:00 PM Pacific by default)**
and shuts them down outside that window — automatically — so you don't pay for
idle compute overnight and on weekends.

It's a single, tiny [Declarative Automation Bundle (DAB)](https://docs.databricks.com/dev-tools/bundles/index.html)
that deploys **one serverless job**. You list your apps and their hours in a
simple YAML file, deploy once, and forget about it.

```
┌────────────────────┐      every 15 min       ┌──────────────────────┐
│  config/apps.yml   │  ───────────────────▶   │  Serverless job runs │
│  (your schedule)   │                         │  src/reconcile.py    │
└────────────────────┘                         └───────────┬──────────┘
                                                            │ compares "should be on?"
                                                            │ vs actual app state
                                                            ▼
                                          starts / stops your apps via the SDK
```

---

## Why it's cheap 💸

- **Serverless job** — no cluster to leave running. Compute spins up only for
  the few seconds the check takes.
- **The job does almost nothing most of the time.** It wakes up, reads your
  config, and in the common case makes zero API calls that change anything.
- Default cadence is **every 15 minutes** (96 tiny runs/day). Each run is a
  few seconds of serverless compute. You can make it cheaper still by running
  less often (see [Tuning cost](#tuning-cost)).
- The savings from **stopping idle apps** dwarf the cost of running this.

---

## Prerequisites

1. **Databricks CLI** v0.230+ installed and logged in to your workspace:
   ```bash
   databricks --version
   databricks auth login --host https://<your-workspace>.cloud.databricks.com -p my-workspace
   ```
2. **Serverless compute** enabled in the workspace (the default in most workspaces).
3. **`CAN_MANAGE` on every app the job will start or stop.** The job runs as
   whoever deploys it. To cover every app in the workspace, have a workspace
   admin own it (see [RUNBOOK.md](RUNBOOK.md)).
4. **A SQL warehouse you can use, and read access to `system.access.audit`.**
   The job reads the audit log to tell its own stops apart from a person's.
   Check both with one query in the SQL editor:
   `SELECT 1 FROM system.access.audit LIMIT 1`. If it fails, ask a metastore
   admin for `SELECT` on `system.access.audit`.

   The job uses the **`shared-interactive`** warehouse, looked up by name, so
   there's nothing to set if your workspace has it. To use a different one,
   pick an ID from `databricks warehouses list -p my-workspace` and set it once
   in [`databricks.yml`](databricks.yml), replacing the `lookup:` block:
   ```yaml
   warehouse_id:
     description: SQL warehouse ID for the audit-log lookup.
     default: "<your-warehouse-id>"
   ```

---

## Quick start (about 10 minutes)

### 0. Clone the repo

```bash
git clone https://github.com/joshuabae/app-automator.git
cd app-automator
```

Run every command below from this folder.

### 1. Choose which apps get shut down

Open [`config/apps.yml`](config/apps.yml) and pick **one** of these two setups.
Use app **names** from `databricks apps list -p my-workspace` (the `Name`
column, not the URL).

**A. Just your team's apps (the shipped default, no admin needed).** Only the
apps you list are started and stopped; every other app is left alone. You need
`CAN_MANAGE` on each listed app (app owners have it).

```yaml
settings:
  default_timezone: "America/Los_Angeles"
  manage_all_apps: false

apps:
  - name: my-dashboard-app      # exact name from `databricks apps list`
    start: "06:00"              # turn ON at 6:00 AM
    stop:  "18:00"              # turn OFF at 6:00 PM
    days:  [mon, tue, wed, thu, fri]   # weekdays (the default)
```

**B. Every app in the workspace, except the ones you protect.** Needs a
workspace admin to own the job (see [RUNBOOK.md](RUNBOOK.md)), because it must
be able to stop any app.

```yaml
settings:
  default_timezone: "America/Los_Angeles"
  manage_all_apps: true
  default_schedule:              # applied to every app
    start: "06:00"
    stop:  "18:00"
    days:  [mon, tue, wed, thu, fri]
  protect: [prod-dashboard]      # never started or stopped

apps: []                         # optional per-app windows (see below)
```

### 2. Deploy as a dry run and check what it would do

```bash
databricks bundle deploy -t dev -p my-workspace --var="dry_run=true"
databricks bundle run app_automator -t dev -p my-workspace
```

The run output lists every managed app with what the job *would* do:
`> app: STOP`, `> app: START`, `= app: already ON/OFF`, or
`= app: left OFF (stopped outside the scheduler)`. Nothing is started or stopped
in a dry run. If an app that must stay up shows `STOP`, add it to `protect:` and
redeploy.

### 3. Go live

```bash
databricks bundle deploy -t dev -p my-workspace
```

The job now runs every 15 minutes. After hours it stops running apps. When the
window opens it restarts only the apps it stopped itself, so an app someone
shut down on purpose stays off until a person starts it again.

**After any edit to `config/apps.yml`, redeploy (step 3) for it to take effect.**

---

## Configuring apps

Everything lives in [`config/apps.yml`](config/apps.yml). Each app supports:

| Field      | Required | Description                                                                 |
|------------|----------|-----------------------------------------------------------------------------|
| `name`     | ✅       | App name exactly as in `databricks apps list`.                              |
| `start`    | ✅       | Time to turn the app **on**, `"HH:MM"` 24-hour.                             |
| `stop`     | ✅       | Time to turn the app **off**, `"HH:MM"` 24-hour.                            |
| `timezone` | –        | IANA timezone (e.g. `America/Los_Angeles`). Defaults to `default_timezone`. |
| `days`     | –        | Days to run: any of `[mon,tue,wed,thu,fri,sat,sun]`. Defaults to Mon–Fri.   |
| `enabled`  | –        | `false` to make the automator ignore this app. Defaults to `true`.          |

**Overnight windows** work naturally — if `stop` is earlier than `start`, the
app stays on through midnight:

```yaml
  - name: my-overnight-app
    start: "22:00"   # 10 PM
    stop:  "06:00"   # 6 AM next day
```

**With bulk mode off, apps you don't list are never touched.** App Automator
only starts or stops apps that appear in this file. (Bulk mode, off by
default, manages every app; see below.)

After editing the config, **redeploy** to push the change:
```bash
databricks bundle deploy -t dev -p my-workspace
```

---

## Manage every app at once (bulk mode) 🧹

Listing apps one by one is fine for a handful. To put **every app in the
workspace** on the same schedule — and just carve out a few exceptions — turn on
**bulk mode**:

```yaml
settings:
  default_timezone: "America/New_York"

  manage_all_apps: true          # manage every app in the workspace
  default_schedule:              # the window applied to each one
    start: "08:00"
    stop:  "17:30"
    days:  [mon, tue, wed, thu, fri]

  protect: [prod-dashboard]      # never started or stopped, in any mode

apps:
  # Optional per-app overrides — same fields as usual. An app listed here
  # keeps its own window instead of default_schedule.
  - name: batch-ui
    start: "22:00"
    stop:  "06:00"
```

Each run pulls the live app inventory (`apps.list`) and reconciles every app.
Precedence per app, highest first:

1. **`protect`** — never started or stopped.
2. **`apps:` override** — a "special" app you list runs on its **own** custom
   time instead of `default_schedule`.
3. **`default_schedule`** — everything else follows the bulk window.

So one config can bulk-cycle the whole workspace, keep a few special apps on a
custom schedule, and leave a few untouched — all at once.

**It only restarts what it stopped.** This applies to every app, listed or
bulk. In the morning it starts an app only if the app's most recent start/stop
in the audit log (`system.access.audit`) was a stop by this job. Apps that
someone stopped on purpose stay stopped until a person starts them again; from
then on they follow their window as usual. The same goes for an app you add to
`apps:` while it's off: start it once by hand. The job tags its API calls
with the user agent `app-automator/...` so its stops are easy to tell apart, and
the lookup runs through the `warehouse_id` bundle variable. The job's identity
needs `CAN_USE` on that warehouse and `SELECT` on the audit table (or a filtered
view of it). If the lookup fails, nothing is restarted, stops still run, and
the run fails so the failure email fires.

The audit log can lag by an hour or more, so the job also keeps its own record
of every start/stop it makes in `ledger.json` (in the bundle's workspace
folder). If its last action on an app was a start and the app is now off,
someone stopped it, so it stays off, even before the audit log shows that
stop. The job's identity needs write access to that folder (the deployer and
workspace admins have it). Apps with no ledger entry yet, such as on the first
run after upgrading, use the audit log alone.

Bulk mode is **off** in the shipped `config/apps.yml` (and if the key is
missing). Turning it on shuts down every app after hours unless it's
protected, so deploy with `--var dry_run=true` first to see which apps the
first run would stop.

---

## How it works

The job runs [`src/reconcile.py`](src/reconcile.py), which is **idempotent**:

1. Reads `config/apps.yml`.
2. For each app, computes whether it *should* be running right now (based on
   its `start`/`stop`/`days`/`timezone`).
3. Fetches the app's actual compute state via the Databricks SDK.
4. If they differ, it calls `apps.start()` or `apps.stop()`. If they already
   match, it does nothing.

Because it just re-checks state each run, a missed run is self-correcting: the
next reconcile brings everything back to your schedule. One exception: an app
that someone stopped is left stopped (see above).

---

## Tuning cost

The check cadence is a bundle variable. Run **less often** to spend less:

```bash
# Every 30 minutes instead of 15:
databricks bundle deploy -t dev -p my-workspace \
  --var="reconcile_cron=0 0/30 * * * ?"

# Once an hour, on the hour:
databricks bundle deploy -t dev -p my-workspace \
  --var="reconcile_cron=0 0 * * * ?"
```

The trade-off: a coarser cadence means an app might turn on/off up to that many
minutes late. 15 minutes is a good default.

---

## Testing safely

**Dry run** — see what the job *would* do without starting/stopping anything:

```bash
databricks bundle deploy -t dev -p my-workspace --var="dry_run=true"
databricks bundle run app_automator -t dev -p my-workspace
```

Check the run output in the Jobs UI (or the CLI output). Each app gets one
line: `= app: already ON/OFF`, `> app: START/STOP` (what it would do), or
`= app: left OFF (stopped outside the scheduler)`. Set `dry_run=false` (the
default) and redeploy when you're happy.

**Run the logic locally** (no deploy needed):

```bash
pip install -r requirements-dev.txt
python src/reconcile.py --config config/apps.yml --dry-run true -p my-workspace \
  --warehouse <sql-warehouse-id>
```

Without `--warehouse` the audit lookup is skipped: apps due to start are left
off and the run exits 1.

**Unit tests** for the schedule math (no Databricks connection needed):

```bash
python tests/test_schedule.py
```

---

## Removing it

Tear down the job completely:

```bash
databricks bundle destroy -t dev -p my-workspace
```

Your apps are left in whatever state they were in — nothing else is affected.

---

## Repository layout

```
app-automator/
├── databricks.yml              # Bundle definition (name, targets, variables)
├── resources/
│   └── reconcile_job.yml        # The serverless job + schedule
├── src/
│   └── reconcile.py             # The reconcile logic (start/stop apps)
├── config/
│   └── apps.yml                 # 👈 YOU EDIT THIS: your apps + schedules
├── tests/
│   └── test_schedule.py         # Unit tests for the schedule math
├── requirements-dev.txt
├── LICENSE
└── README.md
```

---

## FAQ

**Does this delete or redeploy my apps?** No. It only calls start/stop on the
app's compute. Your app code and deployment are untouched.

**What if an app in my config doesn't exist?** It's logged as a `NOT FOUND`
warning and skipped; the run still succeeds and other apps still reconcile.
(So the job won't turn red just because of a typo in one app name.)

**What about App Space apps?** Skipped. Apps in an App Space (built with Genie
App Builder) scale to zero and wake on request by themselves, so the automator
never starts or stops them.

**Who does the job run as?** By default, the identity that deployed the bundle.
That identity needs `CAN_MANAGE` on each app it controls.

**Can I manage apps across multiple workspaces?** Deploy the bundle once per
workspace, each with its own `config/apps.yml`.

---

## License

MIT — see [LICENSE](LICENSE).
