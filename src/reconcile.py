"""App Automator — reconcile Databricks Apps to their scheduled on/off windows.

This script is run by the serverless job defined in resources/reconcile_job.yml.
It is intentionally simple and idempotent: every run it figures out, for each
app in config/apps.yml, whether the app *should* be running right now, compares
that to the app's actual compute state, and starts or stops it if they differ.

Because it's idempotent, a missed run (or running it twice) is harmless — the
next run just brings everything back in line.

You can also run it locally to test:
    python src/reconcile.py --config config/apps.yml --dry-run true -p <profile>
"""

from __future__ import annotations

import argparse
import json
import sys
import time as _time
from dataclasses import dataclass
from datetime import datetime, time
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

import yaml
from databricks.sdk import WorkspaceClient
from databricks.sdk.errors import NotFound
from databricks.sdk.service.sql import StatementState
from databricks.sdk.service.workspace import ImportFormat

# Every API call is tagged with this in the user agent, so the audit log can
# tell the scheduler's stops apart from a person's.
PRODUCT = "app-automator"

# Audit lookup: how long to wait for the query, and how often to check.
LOOKUP_TIMEOUT_S = 300
POLL_S = 5

# States that mean "compute is up or on its way up" -> treat app as ON.
_RUNNING_STATES = {"ACTIVE", "STARTING", "UPDATING"}

_DAY_ALIASES = {
    "mon": 0, "monday": 0,
    "tue": 1, "tues": 1, "tuesday": 1,
    "wed": 2, "weds": 2, "wednesday": 2,
    "thu": 3, "thur": 3, "thurs": 3, "thursday": 3,
    "fri": 4, "friday": 4,
    "sat": 5, "saturday": 5,
    "sun": 6, "sunday": 6,
}
_DEFAULT_DAYS = [0, 1, 2, 3, 4]  # Mon–Fri


@dataclass
class AppSchedule:
    """One app's parsed schedule."""

    name: str
    on_time: time
    off_time: time
    tz: ZoneInfo
    days: list[int]
    enabled: bool = True

    def should_be_on(self, now: datetime) -> bool:
        """Return True if this app should be running at `now` (tz-aware)."""
        local = now.astimezone(self.tz)
        if self.on_time == self.off_time:
            # Degenerate window -> never on.
            return False

        overnight = self.off_time < self.on_time
        if overnight:
            # Window wraps past midnight, e.g. 22:00 -> 06:00.
            # It's "on" if we're after on-time today (evening portion) or
            # before off-time today (morning portion). The day-of-week gate
            # applies to the day the window STARTED (the evening).
            in_evening = local.time() >= self.on_time
            in_morning = local.time() < self.off_time
            if in_evening:
                return local.weekday() in self.days
            if in_morning:
                # Belongs to yesterday's window; check yesterday's weekday.
                yesterday = (local.weekday() - 1) % 7
                return yesterday in self.days
            return False

        # Normal same-day window, e.g. 08:00 -> 19:00.
        if local.weekday() not in self.days:
            return False
        return self.on_time <= local.time() < self.off_time


def _parse_time(value: str, app_name: str) -> time:
    try:
        hh, mm = str(value).strip().split(":")
        return time(int(hh), int(mm))
    except Exception as exc:  # noqa: BLE001 - surface a clear config error
        raise ValueError(
            f"App '{app_name}': invalid time {value!r}, expected 'HH:MM' (24h)."
        ) from exc


def _parse_days(value, app_name: str) -> list[int]:
    if value is None:
        return list(_DEFAULT_DAYS)
    if not isinstance(value, list):
        raise ValueError(f"App '{app_name}': 'days' must be a list, e.g. [mon, tue].")
    out: list[int] = []
    for d in value:
        key = str(d).strip().lower()
        if key not in _DAY_ALIASES:
            raise ValueError(
                f"App '{app_name}': unknown day {d!r}. Use mon/tue/wed/thu/fri/sat/sun."
            )
        out.append(_DAY_ALIASES[key])
    return sorted(set(out))


def _resolve_tz(name: str, app_name: str) -> ZoneInfo:
    try:
        return ZoneInfo(name)
    except ZoneInfoNotFoundError as exc:
        raise ValueError(
            f"App '{app_name}': unknown timezone {name!r}. Use an IANA name "
            f"like 'America/New_York'."
        ) from exc


def _load_yaml(path: str) -> dict:
    with open(path, "r", encoding="utf-8") as fh:
        return yaml.safe_load(fh) or {}


def _schedules_from(raw: dict) -> list[AppSchedule]:
    """Build the explicitly-listed app schedules from parsed config."""
    settings = raw.get("settings") or {}
    default_tz_name = settings.get("default_timezone", "UTC")

    apps_raw = raw.get("apps") or []
    if not isinstance(apps_raw, list):
        raise ValueError("Config 'apps' must be a list. See config/apps.yml comments.")

    schedules: list[AppSchedule] = []
    for entry in apps_raw:
        if not isinstance(entry, dict) or "name" not in entry:
            raise ValueError(f"Each app entry needs a 'name'. Got: {entry!r}")
        name = str(entry["name"]).strip()
        for required in ("start", "stop"):
            if required not in entry:
                raise ValueError(f"App '{name}': missing required field '{required}'.")
        tz_name = entry.get("timezone", default_tz_name)
        schedules.append(
            AppSchedule(
                name=name,
                on_time=_parse_time(entry["start"], name),
                off_time=_parse_time(entry["stop"], name),
                tz=_resolve_tz(tz_name, name),
                days=_parse_days(entry.get("days"), name),
                enabled=bool(entry.get("enabled", True)),
            )
        )
    return schedules


def load_config(path: str) -> list[AppSchedule]:
    """Parse config/apps.yml into a list of AppSchedule objects."""
    return _schedules_from(_load_yaml(path))


@dataclass
class Policy:
    """Workspace-wide settings that drive bulk (manage-all) behavior."""

    manage_all: bool
    default: AppSchedule | None  # template window; its name is filled per app
    protect: set[str]


def _policy_from(raw: dict) -> Policy:
    """Parse the `settings:` block for bulk-management options."""
    s = raw.get("settings") or {}
    default_tz_name = s.get("default_timezone", "UTC")
    protect = {str(n).strip() for n in (s.get("protect") or [])}
    ds = s.get("default_schedule")
    default = None
    if ds:
        for req in ("start", "stop"):
            if req not in ds:
                raise ValueError(f"settings.default_schedule: missing '{req}'.")
        default = AppSchedule(
            name="",
            on_time=_parse_time(ds["start"], "default_schedule"),
            off_time=_parse_time(ds["stop"], "default_schedule"),
            tz=_resolve_tz(ds.get("timezone", default_tz_name), "default_schedule"),
            days=_parse_days(ds.get("days"), "default_schedule"),
        )
    return Policy(bool(s.get("manage_all_apps", False)), default, protect)


def plan_managed(
    live_names: list[str], explicit: list[AppSchedule], policy: Policy
) -> list[AppSchedule]:
    """Expand the live app inventory into per-app schedules (bulk mode).

    Listed apps win as overrides; protected apps are dropped; every other live
    app gets the default window. Pure -> unit-testable without a workspace.
    """
    by_name = {s.name: s for s in explicit}
    out: list[AppSchedule] = []
    for name in live_names:
        if name in policy.protect:
            continue
        if name in by_name:
            out.append(by_name[name])
        elif policy.default is not None:
            d = policy.default
            out.append(AppSchedule(name, d.on_time, d.off_time, d.tz, list(d.days)))
    return out


def decide(want_on: bool, is_on: bool, we_stopped: bool) -> str | None:
    """Return "START", "STOP", "HOLD" (stopped by someone else; leave it), or None.

    Apps are only restarted if this job stopped them, so apps people stopped on
    purpose stay stopped until a person starts them again.
    """
    if want_on == is_on:
        return None
    if not want_on:
        return "STOP"
    return "START" if we_stopped else "HOLD"


def may_restart(app: str, ledger: dict, latest: dict) -> bool:
    """True if this job stopped `app` and nobody has touched it since.

    `ledger` is this job's own record of its last start/stop per app, written
    the moment it acts. `latest` is the newest start/stop per app visible in
    the audit log: {app: (action, by_us, event_time_iso)}. The audit log lags
    (~80 min observed), so on its own it can't see a person stopping an app
    shortly after this job started it; the ledger can.
    """
    mine = ledger.get(app)
    ev = latest.get(app)
    if mine is None:
        # No ledger entry yet (first run after upgrade): audit-only rule.
        return bool(ev and ev[1] and ev[0] == "stopApp")
    if mine["action"] != "stop":
        return False  # we started it last, so someone (or a crash) stopped it
    # We stopped it last; hold if a person acted on it after that.
    return not (ev and not ev[1] and _ts(ev[2]) > _ts(mine["at"]))


def _ts(iso: str) -> datetime:
    return datetime.fromisoformat(str(iso).replace("Z", "+00:00"))


def _load_ledger(w: WorkspaceClient, path: str | None) -> dict | None:
    """This job's own action log, {} if it doesn't exist yet, None if unreadable."""
    if not path:
        return {}
    try:
        return json.loads(w.workspace.download(path).read() or b"{}")
    except NotFound:
        return {}
    except Exception as exc:  # noqa: BLE001 - treated like a failed lookup
        print(f"  ! ledger read failed ({exc}); no restarts this run")
        return None


def _save_ledger(w: WorkspaceClient, path: str, ledger: dict) -> bool:
    try:
        w.workspace.upload(path, json.dumps(ledger, indent=1, sort_keys=True).encode(),
                           format=ImportFormat.AUTO, overwrite=True)
        return True
    except Exception as exc:  # noqa: BLE001 - surfaced as a run failure
        print(f"  ! ledger write failed ({exc})")
        return False


def _audit_latest(w: WorkspaceClient, warehouse_id: str | None) -> dict | None:
    """Newest start/stop per app in the audit log: {app: (action, by_us, time)}.

    Returns None if the lookup failed. Callers treat that as "restart nothing"
    rather than "restart everything", and fail the run so someone notices.
    """
    if not warehouse_id:
        print("  ! no --warehouse given; audit lookup skipped, no restarts this run")
        return None
    try:
        # 30 days covers a job paused for a few weeks. Longer windows scan
        # more of the (account-wide) audit table: ~18s at 30d vs ~67s at 365d.
        sql = f"""
            SELECT request_params.name,
                   max_by(action_name, event_time),
                   max_by(user_agent, event_time),
                   max(event_time)
            FROM system.access.audit
            WHERE service_name = 'apps' AND action_name IN ('startApp', 'stopApp')
              AND response.status_code = 200
              AND workspace_id = {int(w.get_workspace_id())}
              AND event_date >= current_date() - INTERVAL 30 DAYS
            GROUP BY 1"""
        resp = w.statement_execution.execute_statement(sql, warehouse_id, wait_timeout="50s")
        # A cold warehouse or slow scan comes back PENDING/RUNNING after 50s;
        # keep polling (bounded) instead of treating that as a failure.
        deadline = _time.monotonic() + LOOKUP_TIMEOUT_S
        while (resp.status.state in (StatementState.PENDING, StatementState.RUNNING)
               and _time.monotonic() < deadline):
            _time.sleep(POLL_S)
            resp = w.statement_execution.get_statement(resp.statement_id)
    except Exception as exc:  # noqa: BLE001 - fail safe, keep stopping apps
        print(f"  ! audit lookup failed ({exc}); no restarts this run")
        return None
    if resp.status.state != StatementState.SUCCEEDED:
        print(f"  ! audit lookup {resp.status.state.value}; no restarts this run")
        return None
    return {
        app: (action, (agent or "").startswith(PRODUCT + "/"), at)
        for app, action, agent, at in (resp.result.data_array or [])
    }


def _current_state(w: WorkspaceClient, app_name: str) -> tuple[str | None, bool]:
    """Return (compute state, is App Space app). State is None if the app doesn't exist."""
    try:
        # Raw GET: older SDKs drop the `space` field from the App dataclass.
        app = w.api_client.do("GET", f"/api/2.0/apps/{app_name}")
    except NotFound:
        return None, False
    return (app.get("compute_status") or {}).get("state"), bool(app.get("space"))


def reconcile(
    config_path: str, dry_run: bool, profile: str | None = None,
    warehouse_id: str | None = None, ledger_path: str | None = None,
) -> int:
    """Bring every managed app in line with its schedule. Returns exit code."""
    raw = _load_yaml(config_path)
    policy = _policy_from(raw)
    # `protect` wins in both modes, even over an app's own `apps:` entry.
    schedules = [s for s in _schedules_from(raw) if s.name not in policy.protect]
    # In the job, auth comes from the job's identity; locally, from the profile.
    w = WorkspaceClient(profile=profile, product=PRODUCT, product_version="1.0")

    if policy.manage_all:
        # Bulk mode: pull the live inventory and apply the default window to
        # every app (listed apps override, protected apps are left alone).
        live = [a.name for a in w.apps.list()]
        schedules = plan_managed(live, schedules, policy)
        print(f"manage_all_apps: {len(live)} live app(s); managing "
              f"{len(schedules)} after {len(policy.protect)} protected + overrides")

    # Audit lookup + ledger read, run at most once and only if some app wants
    # to start. `latest`/`ledger` stay None if either failed.
    looked_up = False
    latest: dict | None = None
    ledger = _load_ledger(w, ledger_path)
    ledger_dirty = False

    now = datetime.now(tz=ZoneInfo("UTC"))
    print(f"App Automator reconcile @ {now.isoformat()}  (dry_run={dry_run})")
    print(f"Managing {len(schedules)} app(s) from {config_path}\n")

    changed = 0
    errors = 0
    warnings = 0
    for sched in schedules:
        if not sched.enabled:
            print(f"  - {sched.name}: skipped (enabled: false)")
            continue

        want_on = sched.should_be_on(now)
        state, in_space = _current_state(w, sched.name)
        if in_space:
            # App Space apps scale to zero and wake on request by themselves.
            # API start/stop on them left the app broken in testing.
            print(f"  - {sched.name}: skipped (App Space: scales to zero on its own)")
            continue
        if state is None:
            # Missing app = likely a typo or an app not created yet. Warn and
            # keep going — don't fail the whole scheduled job over one entry.
            print(f"  ! {sched.name}: NOT FOUND in workspace — skipping "
                  f"(check the name in `databricks apps list`).")
            warnings += 1
            continue

        is_on = state in _RUNNING_STATES
        want_word = "ON" if want_on else "OFF"
        local = now.astimezone(sched.tz).strftime("%a %H:%M %Z")

        if want_on and not is_on and not looked_up:
            latest, looked_up = _audit_latest(w, warehouse_id), True
        lookup_ok = latest is not None and ledger is not None
        action = decide(want_on, is_on,
                        lookup_ok and may_restart(sched.name, ledger, latest))
        if action is None:
            print(f"  = {sched.name}: already {want_word} (state={state}, {local})")
            continue
        if action == "HOLD":
            if not lookup_ok:
                print(f"  ! {sched.name}: left OFF (audit lookup failed, can't tell who stopped it)")
                errors += 1
            else:
                print(f"  = {sched.name}: left OFF (stopped outside the scheduler, {local})")
            continue

        print(f"  > {sched.name}: {action} (state={state} -> want {want_word}, {local})")
        changed += 1
        if dry_run:
            continue
        try:
            if action == "START":
                w.apps.start(name=sched.name)
            else:
                w.apps.stop(name=sched.name)
        except Exception as exc:  # noqa: BLE001 - keep going for other apps
            print(f"    ERROR {action} {sched.name}: {exc}")
            errors += 1
            continue
        if ledger is not None:
            ledger[sched.name] = {"action": action.lower(),
                                  "at": datetime.now(tz=ZoneInfo("UTC")).isoformat()}
            ledger_dirty = True

    if ledger_dirty and ledger_path and not _save_ledger(w, ledger_path, ledger):
        # Without the record, a person's stop soon after one of these starts
        # could be undone while the audit log catches up. Make it visible.
        errors += 1

    verb = "would change" if dry_run else "changed"
    print(f"\nDone. {verb} {changed} app(s), {warnings} warning(s), "
          f"{errors} error(s).")
    # A start/stop API failure, or an app left off because the audit lookup
    # failed, fails the job. Missing apps are warnings so a stray config entry
    # doesn't turn every run red.
    return 1 if errors else 0


def _str2bool(value: str) -> bool:
    return str(value).strip().lower() in {"1", "true", "yes", "y", "on"}


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Reconcile Databricks Apps to schedule.")
    parser.add_argument("--config", required=True, help="Path to apps.yml")
    parser.add_argument(
        "--dry-run", default="false", help="true = log only, don't start/stop"
    )
    parser.add_argument(
        "-p", "--profile", default=None, help="CLI profile (local runs only)"
    )
    parser.add_argument(
        "--warehouse", default=None,
        help="SQL warehouse ID for the audit-log lookup (needed for restarts)",
    )
    parser.add_argument(
        "--ledger", default=None,
        help="Workspace file where the job records its own starts/stops",
    )
    args = parser.parse_args(argv)
    return reconcile(args.config, _str2bool(args.dry_run), args.profile,
                     args.warehouse, args.ledger)


if __name__ == "__main__":
    # Only exit non-zero on real errors. A bare sys.exit(0) is reported as a
    # task failure by the Databricks serverless Python task runner, so on
    # success we simply fall through and let the task terminate normally.
    _code = main()
    if _code:
        sys.exit(_code)
