"""Unit tests for the schedule logic. No Databricks connection needed.

Run:  python -m pytest tests/ -q      (or)   python tests/test_schedule.py
"""

import os
import sys
from types import SimpleNamespace
from datetime import datetime, time
from zoneinfo import ZoneInfo

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src"))

from databricks.sdk.errors import NotFound  # noqa: E402
from databricks.sdk.service.sql import StatementState  # noqa: E402
import reconcile  # noqa: E402
from reconcile import (  # noqa: E402
    AppSchedule, Policy, _audit_latest, _current_state, decide, load_config, may_restart,
    plan_managed,
)

ET = ZoneInfo("America/New_York")


def _sched(on, off, days, tz=ET):
    hh1, mm1 = on.split(":")
    hh2, mm2 = off.split(":")
    return AppSchedule(
        name="t",
        on_time=time(int(hh1), int(mm1)),
        off_time=time(int(hh2), int(mm2)),
        tz=tz,
        days=days,
    )


def at(y, mo, d, h, mi, tz=ET):
    """A UTC instant corresponding to the given local wall-clock time."""
    return datetime(y, mo, d, h, mi, tzinfo=tz).astimezone(ZoneInfo("UTC"))


def check(cond, msg):
    print(("PASS" if cond else "FAIL"), msg)
    assert cond, msg


def run():
    # Weekday 08:00–19:00 window. 2026-07-30 is a Thursday.
    s = _sched("08:00", "19:00", [0, 1, 2, 3, 4])
    check(not s.should_be_on(at(2026, 7, 30, 7, 59)), "before on -> off")
    check(s.should_be_on(at(2026, 7, 30, 8, 0)), "at on -> on")
    check(s.should_be_on(at(2026, 7, 30, 12, 0)), "midday -> on")
    check(not s.should_be_on(at(2026, 7, 30, 19, 0)), "at off -> off")
    check(not s.should_be_on(at(2026, 7, 30, 20, 0)), "after off -> off")

    # Weekend excluded (2026-08-01 is Saturday).
    check(not s.should_be_on(at(2026, 8, 1, 12, 0)), "saturday -> off")

    # Overnight window 22:00–06:00, weekdays (start day gated).
    o = _sched("22:00", "06:00", [0, 1, 2, 3, 4])
    check(o.should_be_on(at(2026, 7, 30, 23, 0)), "thu 23:00 evening -> on")
    check(o.should_be_on(at(2026, 7, 31, 5, 0)), "fri 05:00 (thu's window) -> on")
    check(not o.should_be_on(at(2026, 7, 31, 7, 0)), "fri 07:00 -> off")
    # Sunday morning belongs to Saturday's window -> Saturday not in weekdays.
    check(not o.should_be_on(at(2026, 8, 2, 5, 0)), "sun 05:00 (sat window) -> off")
    # Saturday night start not in weekdays -> off.
    check(not o.should_be_on(at(2026, 8, 1, 23, 0)), "sat 23:00 -> off")

    # Timezone independence: 12:00 ET == 09:00 PT.
    pt = _sched("08:00", "19:00", [0, 1, 2, 3, 4], tz=ZoneInfo("America/Los_Angeles"))
    check(pt.should_be_on(at(2026, 7, 30, 9, 0, tz=ZoneInfo("America/Los_Angeles"))),
          "PT 09:00 -> on")

    # Config parsing round-trip. An empty apps: list is valid (bulk mode
    # manages the live inventory instead), so we only check that whatever
    # is listed parses into a real window.
    cfg = load_config(os.path.join(os.path.dirname(__file__), "..", "config", "apps.yml"))
    check(all(c.on_time != c.off_time for c in cfg), "every listed app has a real window")

    print("\nAll schedule tests passed.")


def run_plan():
    # Bulk mode: default window applied to unlisted apps, overrides win,
    # protected apps dropped.
    default = _sched("08:00", "17:15", [0, 1, 2, 3, 4], tz=ZoneInfo("America/Chicago"))
    default.name = ""
    override = _sched("22:00", "06:00", [0, 1, 2, 3, 4])
    override.name = "batch"
    pol = Policy(manage_all=True, default=default, protect={"keepme"})

    live = ["app-a", "app-b", "keepme", "batch"]
    plan = {s.name: s for s in plan_managed(live, [override], pol)}
    check("keepme" not in plan, "protected app dropped")
    check(set(plan) == {"app-a", "app-b", "batch"}, "all non-protected apps managed")
    check(plan["app-a"].off_time == time(17, 15), "unlisted app gets default window")
    check(plan["batch"].off_time == time(6, 0), "listed app keeps its override")

    # No default template -> only explicitly listed apps are managed.
    pol2 = Policy(manage_all=True, default=None, protect=set())
    plan2 = plan_managed(["app-a", "batch"], [override], pol2)
    check([s.name for s in plan2] == ["batch"], "no default -> only overrides managed")

    print("plan_managed tests passed.")


def _fake_w(app):
    """Stands in for WorkspaceClient: api_client.do returns a canned app."""
    return SimpleNamespace(api_client=SimpleNamespace(do=lambda method, path: app))


def run_state():
    # App Space apps are flagged so reconcile skips them.
    got = _current_state(_fake_w({"compute_status": {"state": "STOPPED"}, "space": "s"}), "a")
    check(got == ("STOPPED", True), "App Space app flagged")
    got = _current_state(_fake_w({"compute_status": {"state": "ACTIVE"}}), "a")
    check(got == ("ACTIVE", False), "classic app not flagged")
    print("_current_state tests passed.")


def run_decide():
    # (want_on, is_on, we_stopped) -> action. Same rule for listed and bulk apps.
    check(decide(True, False, True) == "START", "app we stopped -> restart")
    check(decide(True, False, False) == "HOLD", "app stopped by someone else -> leave off")
    check(decide(False, True, False) == "STOP", "running outside window -> stop")
    check(decide(True, True, False) is None, "already right -> nothing")

    ours, cli = "app-automator/1.0 databricks-sdk-py/0.81.0", "cli/1.14.1 databricks-sdk-go"

    def fake(rows=None, state=StatementState.SUCCEEDED, boom=False, pending=0):
        """pending: number of PENDING responses before the final `state`."""
        left = [pending]

        def resp():
            st = StatementState.PENDING if left[0] > 0 else state
            left[0] -= 1
            return SimpleNamespace(status=SimpleNamespace(state=st), statement_id="s1",
                                   result=SimpleNamespace(data_array=rows))

        def run(sql, warehouse_id, wait_timeout):
            if boom:
                raise RuntimeError("no SELECT on system.access.audit")
            return resp()
        return SimpleNamespace(get_workspace_id=lambda: 123, statement_execution=SimpleNamespace(
            execute_statement=run, get_statement=lambda sid: resp()))

    T = "2026-12-17T22:00:00Z"
    rows = [["a", "stopApp", ours, T],     # we stopped it last -> restart
            ["b", "stopApp", cli, T],      # a person stopped it -> leave off
            ["c", "startApp", ours, T]]    # last event was a start -> nothing to restart

    def restartable(latest):  # audit-only rule (no ledger entries)
        return {a for a in latest if may_restart(a, {}, latest)}

    check(restartable(_audit_latest(fake(rows), "wh")) == {"a"}, "only apps whose last event is our stop")
    reconcile.POLL_S = 0
    check(restartable(_audit_latest(fake(rows, pending=2), "wh")) == {"a"},
          "PENDING then done -> waits for result")
    reconcile.LOOKUP_TIMEOUT_S = 0
    check(_audit_latest(fake(rows, pending=99), "wh") is None, "still PENDING at deadline -> None")
    reconcile.LOOKUP_TIMEOUT_S, reconcile.POLL_S = 300, 5
    check(_audit_latest(fake(None), "wh") == {}, "no rows -> restart nothing")
    # Failed lookups return None (not an empty dict) so reconcile can fail the run.
    check(_audit_latest(fake(boom=True), "wh") is None, "lookup error -> None")
    check(_audit_latest(fake(state=StatementState.FAILED), "wh") is None, "failed query -> None")
    check(_audit_latest(fake(rows), None) is None, "no warehouse -> None")
    print("decide/audit tests passed.")


def run_ledger():
    """may_restart: the ledger (our own record) wins over a lagging audit log."""
    stop, start = {"action": "stop", "at": "2026-12-17T18:00:00+00:00"}, \
        {"action": "start", "at": "2026-12-18T08:30:00+00:00"}
    our_stop = ("stopApp", True, "2026-12-17T18:00:00Z")
    check(may_restart("a", {"a": stop}, {"a": our_stop}), "we stopped it, nobody since -> restart")
    check(may_restart("a", {"a": stop}, {}), "we stopped it, audit not caught up -> restart")
    # The lag bug: we started it at 08:30, a person stopped it at 08:40, the
    # audit log still shows only our 18:00 stop. The ledger says "start" -> hold.
    check(not may_restart("a", {"a": start}, {"a": our_stop}), "we started it last -> hold (lag-proof)")
    check(not may_restart("a", {"a": stop}, {"a": ("stopApp", False, "2026-12-17T20:10:00Z")}),
          "person acted after our stop -> hold")
    check(may_restart("a", {"a": stop}, {"a": ("startApp", False, "2026-12-17T17:00:00Z")}),
          "person acted before our stop -> restart")
    check(not may_restart("a", {}, {"a": ("stopApp", False, "2026-12-17T20:10:00Z")}),
          "no ledger entry, person stopped -> hold")
    print("ledger tests passed.")


# ponytail: the app's window is 00:00-23:59 on real "now", so a run at exactly 23:59 UTC flakes.
def run_reconcile():
    """End to end with a fake workspace.

    App `a` is off but due on; app `b` is running outside its window (its
    00:00-00:00 window is never on), so every run should stop `b`.
    """
    import tempfile

    def write_cfg(settings=""):
        f = tempfile.NamedTemporaryFile("w", suffix=".yml", delete=False)
        f.write(settings + 'apps:\n  - {name: a, start: "00:00", stop: "23:59", '
                'days: [mon, tue, wed, thu, fri, sat, sun]}\n'
                '  - {name: b, start: "00:00", stop: "00:00"}\n')
        f.close()
        return f.name

    cfg = write_cfg()
    protected_cfg = write_cfg("settings:\n  protect: [a]\n")  # bulk mode off

    def fake_client(rows, boom=None, files=None):
        """boom: None, "query" (execute raises) or "wsid" (get_workspace_id raises)."""
        started, stopped = [], []
        states = {"a": "STOPPED", "b": "ACTIVE"}

        def execute(sql, warehouse_id, wait_timeout):
            if boom == "query":
                raise RuntimeError("no SELECT on system.access.audit")
            return SimpleNamespace(status=SimpleNamespace(state=StatementState.SUCCEEDED),
                                   result=SimpleNamespace(data_array=rows))

        def workspace_id():
            if boom == "wsid":
                raise RuntimeError("transient")
            return 123

        files = dict(files or {})

        def download(path):
            if path not in files:
                raise NotFound("no ledger yet")
            return SimpleNamespace(read=lambda: files[path])

        def upload(path, content, format, overwrite):
            files[path] = content

        w = SimpleNamespace(
            workspace=SimpleNamespace(download=download, upload=upload),
            api_client=SimpleNamespace(
                do=lambda m, p: {"compute_status": {"state": states[p.rsplit("/", 1)[1]]}}),
            get_workspace_id=workspace_id,
            statement_execution=SimpleNamespace(execute_statement=execute),
            apps=SimpleNamespace(start=lambda name: started.append(name),
                                 stop=lambda name: stopped.append(name)),
        )
        w.files = files
        return w, started, stopped

    real = reconcile.WorkspaceClient
    try:
        ours = "app-automator/1.0 databricks-sdk-py/0.81.0"
        T = "2026-12-17T22:00:00Z"
        cases = [
            ([["a", "stopApp", ours, T]], None, 0, ["a"], "listed app we stopped -> START"),
            ([["a", "stopApp", "cli/1.14.1", T]], None, 0, [], "listed app a person stopped -> left off"),
            (None, "query", 1, [], "audit query fails -> left off, run fails, b still stopped"),
            (None, "wsid", 1, [], "workspace id fails -> left off, run fails, b still stopped"),
        ]
        for rows, boom, want_code, want_started, msg in cases:
            w, started, stopped = fake_client(rows, boom)
            reconcile.WorkspaceClient = lambda **kw: w
            code = reconcile.reconcile(cfg, dry_run=False, warehouse_id="wh")
            check(code == want_code and started == want_started and stopped == ["b"], msg)

        # Ledger: actions get recorded, and a recorded "start" beats a stale audit stop.
        import json
        w, started, stopped = fake_client([["a", "stopApp", ours, T]])
        reconcile.WorkspaceClient = lambda **kw: w
        code = reconcile.reconcile(cfg, dry_run=False, warehouse_id="wh", ledger_path="L")
        saved = json.loads(w.files["L"])
        check(code == 0 and started == ["a"] and saved["a"]["action"] == "start"
              and saved["b"]["action"] == "stop", "actions recorded in the ledger")
        lag = {"L": json.dumps({"a": {"action": "start", "at": "2026-12-18T08:30:00+00:00"}}).encode()}
        w, started, stopped = fake_client([["a", "stopApp", ours, T]], files=lag)
        reconcile.WorkspaceClient = lambda **kw: w
        code = reconcile.reconcile(cfg, dry_run=False, warehouse_id="wh", ledger_path="L")
        check(code == 0 and started == [], "ledger says we started it, audit lags -> left off")

        w, started, stopped = fake_client([["a", "stopApp", ours, T]])
        reconcile.WorkspaceClient = lambda **kw: w
        code = reconcile.reconcile(protected_cfg, dry_run=False, warehouse_id="wh")
        check(code == 0 and started == [] and stopped == ["b"],
              "listed + protected, bulk off -> untouched")
    finally:
        reconcile.WorkspaceClient = real
        os.unlink(cfg)
        os.unlink(protected_cfg)
    print("reconcile tests passed.")


if __name__ == "__main__":
    run_reconcile()
    run_decide()
    run_ledger()
    run_state()
    run_plan()
    run()
