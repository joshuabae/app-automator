# Admin Runbook: Zillow App Scheduler

Only needed for **bulk mode** (`manage_all_apps: true`, every app in the
workspace). For just your team's apps (the default), follow the README; no
admin is involved.

For the workspace admin who will own the scheduler job. Someone on the team
deploys the bundle (the **deployer**); you take over the job so it runs with
admin rights.

**Why an admin:** the job stops and starts apps as its **Run as** identity.
That identity needs manage rights on every app, and only a workspace admin has
that across the workspace.

**What it does:** every 15 minutes it compares each app to the window in
`config/apps.yml` (default: 6:00 AM to 6:00 PM Pacific, Monday to Friday).
After hours it stops running apps. At 6:00 AM it restarts only the apps it
stopped itself. Apps someone stopped on purpose stay off. App Space apps are
never touched (they scale to zero on their own).

---

## 1. Check access (5 min, once)

Run on the SQL warehouse the job uses (`shared-interactive` by
default):

```sql
SELECT 1 FROM system.access.audit LIMIT 1;
```

If it fails, a metastore admin grants you `USE CATALOG` on `system`,
`USE SCHEMA` on `system.access`, and `SELECT` on `system.access.audit`.
Without it, apps still stop at 6:00 PM but nothing restarts in the morning,
and each morning run fails (you get the failure email).

## 2. Take over the job (2 min)

The deployer deploys first as a dry run
(`databricks bundle deploy -t dev -p <profile> --var="dry_run=true"`: logs
only, no app changes). Then open the job **[Zillow] App Scheduler** in Jobs:

1. **Permissions:** set the owner to yourself. Give the deployer **Can Manage**
   so they can redeploy and read logs.
2. **Job details > Run as:** set it to yourself and save. The owner change
   does not change Run as.

## 3. Review the dry run (after 6:00 PM PT)

Open the 6:00 PM run's output. Each line is one app:

| Line | Meaning |
|---|---|
| `> app: STOP` | Would be stopped |
| `= app: already ON` / `already OFF` | No change |
| `= app: left OFF (stopped outside the scheduler)` | Someone else stopped it; stays off |
| `- app: skipped (App Space ...)` | Never touched |

Send the deployer any app that must stay up after hours. They add it to
`protect:` in `config/apps.yml` (or give it its own window under `apps:`) and
redeploy.

## 4. Go live

The deployer redeploys without the dry-run flag
(`databricks bundle deploy -t dev -p <profile>`). Then:

1. **Check Run as** still shows you. If it switched back to the deployer, set
   it again and tell them (after each redeploy until it is confirmed stable).
2. **After the 6:00 PM run:** the `STOP` apps are stopped.
3. **After the 6:00 AM run:** those same apps are back on.

To see what the scheduler did right away, open `ledger.json` in the bundle
folder (its last start/stop per app). The audit log has the full history, but
rows can land an hour or more after each call:

```sql
SELECT event_time, action_name, request_params.name AS app
FROM system.access.audit
WHERE service_name = 'apps'
  AND action_name IN ('startApp', 'stopApp')
  AND user_agent LIKE 'app-automator/%'
  AND event_date >= current_date() - INTERVAL 2 DAYS
ORDER BY event_time DESC;
```

---

## Day to day

- **Exempt an app:** add it to `protect:`, then redeploy. The job reads the
  deployed copy of `apps.yml`, so edits apply only after a redeploy.
- **Emergency stop:** pause the schedule on the job page. No redeploy needed.
- **Someone starts an app after hours:** it is stopped again within 15
  minutes unless it is in `protect`.
- **A run fails:** the job emails on failure. `ERROR` lines name the app and
  the API error; other apps still get processed.
  `! app: left OFF (audit lookup failed ...)` lines mean the audit query
  failed, so nothing was restarted; check the warehouse and step 1's grants.
