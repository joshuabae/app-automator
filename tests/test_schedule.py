"""Unit tests for the schedule logic. No Databricks connection needed.

Run:  python -m pytest tests/ -q      (or)   python tests/test_schedule.py
"""

import os
import sys
from types import SimpleNamespace
from datetime import datetime, time
from zoneinfo import ZoneInfo

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src"))

from databricks.sdk.service.sql import StatementState  # noqa: E402
from reconcile import (  # noqa: E402
    AppSchedule, Policy, _current_state, _stopped_by_us, decide, load_config, plan_managed,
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
    # (want_on, is_on, explicit, we_stopped) -> action
    check(decide(True, False, False, True) == "START", "bulk app we stopped -> restart")
    check(decide(True, False, False, False) == "HOLD", "bulk app stopped by someone else -> leave off")
    check(decide(True, False, True, False) == "START", "listed app always follows its window")
    check(decide(False, True, False, False) == "STOP", "running outside window -> stop")
    check(decide(True, True, False, False) is None, "already right -> nothing")

    ours, cli = "app-automator/1.0 databricks-sdk-py/0.81.0", "cli/1.14.1 databricks-sdk-go"

    def fake(rows=None, state=StatementState.SUCCEEDED, boom=False):
        def run(sql, warehouse_id, wait_timeout):
            if boom:
                raise RuntimeError("no SELECT on system.access.audit")
            return SimpleNamespace(status=SimpleNamespace(state=state),
                                   result=SimpleNamespace(data_array=rows))
        return SimpleNamespace(get_workspace_id=lambda: 123,
                               statement_execution=SimpleNamespace(execute_statement=run))

    rows = [["a", "stopApp", ours],     # we stopped it last -> restart
            ["b", "stopApp", cli],      # a person stopped it -> leave off
            ["c", "startApp", ours]]    # last event was a start -> nothing to restart
    check(_stopped_by_us(fake(rows), "wh") == {"a"}, "only apps whose last event is our stop")
    check(_stopped_by_us(fake(boom=True), "wh") == set(), "lookup error -> restart nothing")
    check(_stopped_by_us(fake(state=StatementState.FAILED), "wh") == set(), "failed query -> restart nothing")
    check(_stopped_by_us(fake(None), "wh") == set(), "no rows -> restart nothing")
    check(_stopped_by_us(fake(rows), None) == set(), "no warehouse -> restart nothing")
    print("decide/audit tests passed.")


if __name__ == "__main__":
    run_decide()
    run_state()
    run_plan()
    run()
