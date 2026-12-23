"""Which CI jobs run on which event. Every push to a branch without a PR runs nothing, a PR runs the
full set once, a draft PR a reduced set, and each scheduled cron drives exactly the jobs meant for
it. The ``if:`` conditions are parsed and evaluated, so a cron string edited in ``on.schedule`` but
not in a job's ``if``, or a new job left out of the gate, fails here instead of silently turning a
check off. The gate's and the schedule report's scripts are run against made-up results."""

from __future__ import annotations

import json
import os
import re
import shutil
import subprocess
from pathlib import Path
from typing import Any

import pytest
import yaml

REPO = Path(__file__).resolve().parent.parent
WORKFLOW = REPO / ".github" / "workflows" / "ci.yml"
REPORT_SCRIPT = REPO / "tools" / "ci" / "report-schedule.sh"
NIGHTLY_JOBS = {"fuzz"}
WEEKLY_JOBS = {"audit", "el8-audit"}
DRAFT_JOBS = {"checks", "package"}
GATE = "gate"
REPORT = "report"

needs_jq = pytest.mark.skipif(shutil.which("jq") is None, reason="jq not available")


def _workflow() -> dict[Any, Any]:
    document = yaml.safe_load(WORKFLOW.read_text())
    assert isinstance(document, dict)
    return document


def _triggers() -> dict[Any, Any]:
    # PyYAML (YAML 1.1) reads the key `on` as the boolean True.
    triggers = _workflow().get("on", _workflow().get(True))
    assert isinstance(triggers, dict)
    return triggers


def _crons() -> list[str]:
    return [entry["cron"] for entry in _triggers()["schedule"]]


def _cron_of(jobs: set[str]) -> str:
    """The one cron that starts every job in ``jobs``, found by evaluation, not list order."""
    found = [c for c in _crons() if jobs <= _jobs_run(event="schedule", schedule=c)]
    assert len(found) == 1, (jobs, found)
    return found[0]


# --- GitHub's expression language, as far as the workflow uses it --------------------------------

_TOKEN = re.compile(r"\s*(?:(\|\||&&|==|!=|!|\(|\))|'([^']*)'|(true|false)\b|([A-Za-z_][\w.]*))")


def _evaluate(expression: str, context: dict[str, object]) -> object:
    """``!``, ``==``/``!=``, ``&&``, ``||`` (tightest first; ``&&`` and ``||`` return an operand, as
    in JavaScript), parentheses, string and boolean literals, context names, status functions."""
    tokens: list[tuple[str, object]] = []
    position = 0
    text = expression.strip()
    while position < len(text):
        match = _TOKEN.match(text, position)
        assert match is not None, f"unsupported expression: {text[position:]!r}"
        operator, string, boolean, name = match.groups()
        if operator:
            tokens.append((operator, None))
        elif name:
            assert name in context, f"unknown name {name!r} in {expression!r}"
            tokens.append(("value", context[name]))
        else:
            tokens.append(("value", string if string is not None else boolean == "true"))
        position = match.end()
    tokens.append(("end", None))

    def take(kind: str) -> bool:
        if tokens[0][0] == kind:
            tokens.pop(0)
            return True
        return False

    def unary() -> object:
        if take("!"):
            return not unary()
        if take("("):
            value = either()
            assert take(")"), f"unbalanced parentheses in {expression!r}"
            return value
        kind, value = tokens.pop(0)
        assert kind == "value", f"unexpected {kind!r} in {expression!r}"
        if callable(value):
            assert take("(") and take(")"), f"a status function takes no argument: {expression!r}"
            return value()
        return value

    def comparison() -> object:
        left = unary()
        if take("=="):
            return (left or "") == (unary() or "")  # null, false and '' compare equal
        if take("!="):
            return (left or "") != (unary() or "")
        return left

    def both() -> object:
        value = comparison()
        while take("&&"):
            right = comparison()
            value = right if value else value
        return value

    def either() -> object:
        value = both()
        while take("||"):
            right = both()
            value = value if value else right
        return value

    result = either()
    assert take("end"), f"trailing text in {expression!r}"
    return result


def _context(
    *, event: str, schedule: str = "", draft: bool = False, fuzz: bool = False
) -> dict[str, object]:
    pull_request = event == "pull_request"
    return {
        "github.event_name": event,
        "github.event.schedule": schedule or None,
        "github.event.pull_request.draft": draft if pull_request else None,
        "github.event.pull_request.number": 7 if pull_request else None,
        "github.run_id": 1234,
        "inputs.fuzz": fuzz if event == "workflow_dispatch" else None,
        "always": lambda: True,
        "cancelled": lambda: False,
    }


def _render(template: str, context: dict[str, object]) -> str:
    return re.sub(r"\$\{\{(.*?)\}\}", lambda m: str(_evaluate(m.group(1), context) or ""), template)


def _jobs_run(
    *, event: str, schedule: str = "", draft: bool = False, fuzz: bool = False
) -> set[str]:
    """The jobs an event starts, given that its trigger fires."""
    context = _context(event=event, schedule=schedule, draft=draft, fuzz=fuzz)
    return {
        name
        for name, job in _workflow()["jobs"].items()
        if _evaluate(str(job.get("if", "true")), context)
    }


@pytest.mark.parametrize(
    ("expression", "value"),
    [
        ("github.event_name == 'push'", True),
        ("github.event_name != 'push' || !github.event.pull_request.draft", True),
        ("!(github.event_name == 'push') && always()", False),
        ("github.event.pull_request.draft == true", False),
        ("github.event.pull_request.draft && 'a' || github.event_name == 'push' && 'b' || ''", "b"),
        ("github.event.schedule == ''", True),
    ],
)
def test_the_expression_evaluator(expression: str, value: object) -> None:
    assert _evaluate(expression, _context(event="push")) == value


# --- What runs when ------------------------------------------------------------------------------


def _full_set() -> set[str]:
    """Every job that checks the code: all but the scheduled ones and the two summaries. A new job
    lands here by default, and so in every expectation below."""
    return set(_workflow()["jobs"]) - NIGHTLY_JOBS - WEEKLY_JOBS - {GATE, REPORT}


def test_a_push_runs_nothing_except_on_main() -> None:
    """A bare ``push`` would run every work-in-progress commit, and every PR commit twice."""
    assert _triggers()["push"] == {"branches": ["main"]}


def test_a_pull_request_has_no_filter_and_reruns_when_it_leaves_draft() -> None:
    """A path or branch filter would leave the required check unreported (or a change ungated)."""
    trigger = _triggers()["pull_request"]
    assert set(trigger) == {"types"}
    assert set(trigger["types"]) == {"opened", "synchronize", "reopened", "ready_for_review"}


def test_the_full_set_and_the_gate_run_on_a_pull_request_and_on_main() -> None:
    assert len(_full_set()) >= 6
    for event in ("push", "pull_request"):
        assert _jobs_run(event=event) == _full_set() | {GATE}, event


def test_a_draft_runs_only_the_reduced_set() -> None:
    assert _jobs_run(event="pull_request", draft=True) == DRAFT_JOBS | {GATE}


def test_manual_dispatch_adds_the_audits_and_optionally_fuzzing() -> None:
    assert "fuzz" in _triggers()["workflow_dispatch"]["inputs"]
    manual = _full_set() | WEEKLY_JOBS | {GATE}
    assert _jobs_run(event="workflow_dispatch") == manual
    assert _jobs_run(event="workflow_dispatch", fuzz=True) == manual | NIGHTLY_JOBS


def test_each_cron_runs_only_its_own_jobs() -> None:
    crons = _crons()
    assert len(crons) == len(set(crons)) == 2
    nightly, weekly = _cron_of(NIGHTLY_JOBS), _cron_of(WEEKLY_JOBS)
    assert nightly != weekly
    assert _jobs_run(event="schedule", schedule=nightly) == _full_set() | NIGHTLY_JOBS | {REPORT}
    assert _jobs_run(event="schedule", schedule=weekly) == WEEKLY_JOBS | {REPORT}


def test_only_runs_of_the_same_pull_request_cancel_each_other() -> None:
    concurrency = _workflow()["concurrency"]
    assert concurrency["cancel-in-progress"] is True
    group = concurrency["group"]
    for event in ("push", "schedule", "workflow_dispatch"):
        assert "1234" in _render(group, _context(event=event)), event
    assert "1234" not in _render(group, _context(event="pull_request"))
    assert "7" in _render(group, _context(event="pull_request"))


# --- The gate ------------------------------------------------------------------------------------


def _script(job: str) -> dict[str, Any]:
    steps = [step for step in _workflow()["jobs"][job]["steps"] if "run" in step]
    assert len(steps) == 1
    return steps[0]


def _needs_json(**results: str) -> str:
    return json.dumps(
        {name.replace("_", "-"): {"result": r, "outputs": {}} for name, r in results.items()}
    )


def test_the_gate_waits_for_the_full_set_and_cannot_be_skipped_by_a_failure() -> None:
    gate = _workflow()["jobs"][GATE]
    assert set(gate["needs"]) == _full_set()
    # Without always() a failed or cancelled job skips the gate, and GitHub lets a skipped
    # required check pass.
    assert re.match(r"always\(\) &&", gate["if"])
    assert "continue-on-error" not in gate
    assert not [n for n in _full_set() if "continue-on-error" in _workflow()["jobs"][n]]


def test_only_the_full_set_on_a_pr_or_main_reports_as_gate() -> None:
    name = _workflow()["jobs"][GATE]["name"]
    assert _render(name, _context(event="pull_request")) == GATE
    assert _render(name, _context(event="push")) == GATE
    assert _render(name, _context(event="pull_request", draft=True)) != GATE
    assert _render(name, _context(event="workflow_dispatch")) != GATE


@needs_jq
@pytest.mark.parametrize(
    ("draft", "needs", "passes"),
    [
        (False, _needs_json(checks="success", el8_cfs="success"), True),
        (False, _needs_json(checks="success", el8_cfs="failure"), False),
        (False, _needs_json(checks="cancelled", el8_cfs="success"), False),
        (False, _needs_json(checks="success", el8_cfs="skipped"), False),
        (True, _needs_json(checks="success", el8_cfs="skipped"), True),
        (True, _needs_json(checks="failure", el8_cfs="skipped"), False),
        (False, "", False),
        (False, "{}", False),
        (False, "not json", False),
    ],
)
def test_the_gate_script(draft: bool, needs: str, passes: bool) -> None:
    done = subprocess.run(
        ["bash", "-e", "-c", _script(GATE)["run"]],
        env={**os.environ, "NEEDS": needs, "DRAFT": str(draft).lower()},
        capture_output=True,
        text=True,
        check=False,
        timeout=30,
    )
    assert (done.returncode == 0) == passes, done.stdout + done.stderr


# --- The report on a scheduled run ---------------------------------------------------------------


def test_the_report_covers_every_job_and_alone_may_write_issues() -> None:
    workflow = _workflow()
    jobs = workflow["jobs"]
    assert set(jobs[REPORT]["needs"]) == set(jobs) - {GATE, REPORT}
    assert "!cancelled()" in jobs[REPORT]["if"]  # else a failed job skips the report of it
    assert workflow["permissions"] == {"contents": "read"}
    assert {name for name, job in jobs.items() if "permissions" in job} == {REPORT}
    assert jobs[REPORT]["permissions"]["issues"] == "write"


def test_the_report_names_the_schedule_that_ran() -> None:
    name = _script(REPORT)["env"]["SCHEDULE"]
    nightly, weekly = _cron_of(NIGHTLY_JOBS), _cron_of(WEEKLY_JOBS)
    assert "nightly" in _render(name, _context(event="schedule", schedule=nightly))
    assert "weekly" in _render(name, _context(event="schedule", schedule=weekly))


# Answers `gh issue list` from ISSUES and `gh api` from FAKE_JOBS (empty: the call fails), and logs
# the first three words of every call.
_FAKE_GH = """#!/usr/bin/env bash
echo "$1 $2 $3" >> "$CALLS"
case "$1 $2" in
    "issue list") printf '%s' "$ISSUES" ;;
    "api "*) [ -n "$FAKE_JOBS" ] || exit 1; echo "$FAKE_JOBS" ;;
    "issue create" | "issue edit") printf '%s\\n' "$@" > "$CALLS.body" ;;
esac
"""


def _report(tmp_path: Path, *, needs: str, issues: list[dict[str, object]], jobs: str) -> list[str]:
    """The writing `gh` calls that report-schedule.sh makes, each as its first three words."""
    gh = tmp_path / "gh"
    gh.write_text(_FAKE_GH)
    gh.chmod(0o755)
    calls = tmp_path / "calls"
    done = subprocess.run(
        [str(REPORT_SCRIPT), "nightly"],
        env={
            "PATH": f"{tmp_path}:{os.environ['PATH']}",
            "CALLS": str(calls),
            "ISSUES": json.dumps(issues),
            "FAKE_JOBS": jobs,
            "NEEDS": needs,
            "GH_REPO": "owner/repo",
            "GITHUB_RUN_ID": "42",
            "GITHUB_SERVER_URL": "https://github.invalid",
            "GITHUB_SHA": "c0ffee",
        },
        capture_output=True,
        text=True,
        check=False,
        timeout=30,
    )
    assert done.returncode == 0, done.stdout + done.stderr
    return [c for c in calls.read_text().splitlines() if not c.startswith(("issue list", "api"))]


def _issue(number: int, state: str, title: str = "Scheduled CI is failing: nightly") -> Any:
    return {"number": number, "title": title, "state": state}


_FAILED = _needs_json(checks="success", fuzz="failure", audit="skipped")
_PASSED = _needs_json(checks="success", fuzz="success", audit="skipped")


@needs_jq
@pytest.mark.parametrize(
    ("needs", "issues", "calls"),
    [
        (_FAILED, [], ["label create scheduled-ci", "issue create --title"]),
        (_FAILED, [_issue(5, "OPEN"), _issue(3, "CLOSED")], ["issue edit 5"]),
        (_FAILED, [_issue(5, "CLOSED")], ["issue edit 5", "issue reopen 5"]),
        (_PASSED, [_issue(5, "OPEN")], ["issue close 5"]),
        (_PASSED, [_issue(5, "CLOSED")], []),
        (_PASSED, [], []),
        # the other schedule's issue is not this one's
        (_PASSED, [_issue(5, "OPEN", "Scheduled CI is failing: weekly audit")], []),
    ],
)
def test_the_report_keeps_one_issue_per_schedule(
    tmp_path: Path, needs: str, issues: list[dict[str, object]], calls: list[str]
) -> None:
    assert _report(tmp_path, needs=needs, issues=issues, jobs="- fuzz grammar: failure") == calls


@needs_jq
@pytest.mark.parametrize(
    ("jobs", "named"), [("- fuzz grammar: failure", "fuzz grammar"), ("", "fuzz: failure")]
)
def test_the_report_names_the_failed_jobs_even_without_the_jobs_api(
    tmp_path: Path, jobs: str, named: str
) -> None:
    _report(tmp_path, needs=_FAILED, issues=[], jobs=jobs)
    body = (tmp_path / "calls.body").read_text()
    assert named in body
    assert "https://github.invalid/owner/repo/actions/runs/42" in body


# --- Pinned actions ------------------------------------------------------------------------------


def _uses_lines() -> list[str]:
    return re.findall(r"^\s*(?:- )?uses:\s*(.+?)\s*$", WORKFLOW.read_text(), re.M)


def test_every_action_is_pinned_to_a_commit_with_its_version_noted() -> None:
    """A tag can be moved to other code; a commit cannot. Dependabot (.github/dependabot.yml)
    moves the pins, and reads the version comment to do it."""
    steps = [s["uses"] for j in _workflow()["jobs"].values() for s in j["steps"] if "uses" in s]
    lines = _uses_lines()
    assert len(lines) == len(steps) > 0
    loose = [ln for ln in lines if not re.fullmatch(r"[\w./-]+@[0-9a-f]{40} # v\d+\.\d+\.\d+", ln)]
    assert not loose, loose


def test_one_action_is_pinned_to_one_commit() -> None:
    pins: dict[str, set[str]] = {}
    for line in _uses_lines():
        action, _, pin = line.partition("@")
        pins.setdefault("/".join(action.split("/")[:2]), set()).add(pin)
    assert all(len(found) == 1 for found in pins.values()), pins
