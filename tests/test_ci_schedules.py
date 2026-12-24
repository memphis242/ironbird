"""Which CI jobs run on which event. Every push to a branch without a PR runs nothing, a PR runs the
full set once, a draft PR a reduced set, and each scheduled cron drives exactly the jobs meant for
it. The ``if:`` conditions are parsed and evaluated, so a cron string edited in ``on.schedule`` but
not in a job's ``if``, or a new job left out of the gate, fails here instead of silently turning a
check off. The gate's and the schedule report's scripts are run against made-up results, and the
inputs and outputs of the pinned actions, which actionlint cannot see, are checked against
tables."""

from __future__ import annotations

import json
import os
import re
import shutil
import subprocess
import sys
from collections.abc import Iterator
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


def _text(value: object) -> str:
    """A value as GitHub writes it into a string."""
    if isinstance(value, bool):
        return str(value).lower()
    return "" if value is None else str(value)


def _render(template: object, context: dict[str, object]) -> str:
    return re.sub(
        r"\$\{\{(.*?)\}\}", lambda m: _text(_evaluate(m.group(1), context)), _text(template)
    )


def _jobs_run(
    *, event: str, schedule: str = "", draft: bool = False, fuzz: bool = False
) -> set[str]:
    """The jobs an event starts, given that its trigger fires. A job whose ``needs`` did not all
    start is skipped, unless its ``if`` overrides that with a status function."""
    context = _context(event=event, schedule=schedule, draft=draft, fuzz=fuzz)
    jobs = _workflow()["jobs"]

    def starts(name: str) -> bool:
        condition = str(jobs[name].get("if", "true"))
        needs = jobs[name].get("needs", [])
        needs = [needs] if isinstance(needs, str) else needs
        overrides = "always()" in condition or "!cancelled()" in condition
        return bool(_evaluate(condition, context)) and (overrides or all(map(starts, needs)))

    return set(filter(starts, jobs))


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


def test_there_are_no_other_triggers() -> None:
    assert set(_triggers()) == {"push", "pull_request", "workflow_dispatch", "schedule"}


def test_manual_dispatch_adds_the_audits_and_optionally_fuzzing() -> None:
    fuzz = _triggers()["workflow_dispatch"]["inputs"]["fuzz"]
    assert fuzz["type"] == "boolean"
    assert fuzz["default"] is False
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
    assert "if" not in _script(GATE)


def test_no_job_or_step_may_fail_quietly() -> None:
    """A swallowed failure would pass the gate, or be reported to the schedule's issue as a pass."""
    for name, job in _workflow()["jobs"].items():
        # el8 matrix legs included: a best-effort image skips its steps, it does not ignore them
        assert "continue-on-error" not in job, name
        assert not [s for s in job["steps"] if "continue-on-error" in s], name


def test_only_the_full_set_on_a_pr_or_main_reports_as_gate() -> None:
    name = _workflow()["jobs"][GATE]["name"]
    assert _render(name, _context(event="pull_request")) == GATE
    assert _render(name, _context(event="push")) == GATE
    assert _render(name, _context(event="pull_request", draft=True)) != GATE
    assert _render(name, _context(event="workflow_dispatch")) != GATE


_GATE_EVENTS: dict[str, dict[str, Any]] = {
    "ready": {"event": "pull_request"},
    "draft": {"event": "pull_request", "draft": True},
    "main": {"event": "push"},
    "manual": {"event": "workflow_dispatch"},
}


@needs_jq
@pytest.mark.parametrize(
    ("event", "needs", "passes"),
    [
        ("ready", _needs_json(checks="success", el8_cfs="success"), True),
        ("ready", _needs_json(checks="success", el8_cfs="failure"), False),
        ("ready", _needs_json(checks="cancelled", el8_cfs="success"), False),
        ("ready", _needs_json(checks="success", el8_cfs="skipped"), False),
        ("main", _needs_json(checks="success", el8_cfs="skipped"), False),
        ("manual", _needs_json(checks="success", el8_cfs="skipped"), False),
        ("draft", _needs_json(checks="success", el8_cfs="skipped"), True),
        ("draft", _needs_json(checks="failure", el8_cfs="skipped"), False),
        ("ready", "", False),
        ("ready", "{}", False),
        ("ready", "not json", False),
    ],
)
def test_the_gate_script(event: str, needs: str, passes: bool) -> None:
    step = _script(GATE)
    assert step["env"]["NEEDS"] == "${{ toJSON(needs) }}"
    context = _context(**_GATE_EVENTS[event])
    env = {name: _render(v, context) for name, v in step["env"].items() if name != "NEEDS"}
    done = subprocess.run(
        ["bash", "-e", "-c", step["run"]],
        env={**os.environ, **env, "NEEDS": needs},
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
    # always(): a failed, timed out or cancelled job must not skip the report of it
    assert jobs[REPORT]["if"] == "always() && github.event_name == 'schedule'"
    assert workflow["permissions"] == {"contents": "read"}
    assert {name for name, job in jobs.items() if "permissions" in job} == {REPORT}
    assert jobs[REPORT]["permissions"] == {"contents": "read", "actions": "read", "issues": "write"}


def test_nothing_can_skip_the_report_step() -> None:
    steps = _workflow()["jobs"][REPORT]["steps"]
    at = steps.index(_script(REPORT))
    checkout = [s for s in steps[:at] if s.get("uses", "").startswith("actions/checkout@")]
    assert len(checkout) == 1  # the script comes from the tree
    assert "if" not in checkout[0]
    assert "if" not in steps[at]


@pytest.mark.parametrize(
    ("tools", "passes"),
    [
        ({"shellcheck": 0, "actionlint": 0}, True),
        ({"shellcheck": 0, "actionlint": 1}, False),
        ({"actionlint": 0}, False),  # actionlint would pass, having checked no run block
    ],
)
def test_the_workflow_lint_step_fails_loudly(
    tmp_path: Path, tools: dict[str, int], passes: bool
) -> None:
    steps = _workflow()["jobs"]["checks"]["steps"]
    lint = [s for s in steps if re.search(r"^\s*actionlint\b", s.get("run", ""), re.M)]
    assert len(lint) == 1 and "if" not in lint[0]
    for tool, status in tools.items():
        (tmp_path / tool).write_text(f"#!/bin/sh\nexit {status}\n")
        (tmp_path / tool).chmod(0o755)
    bash = shutil.which("bash")
    assert bash is not None
    done = subprocess.run(
        [bash, "-e", "-c", lint[0]["run"]],
        env={"PATH": str(tmp_path)},
        capture_output=True,
        text=True,
        check=False,
        timeout=30,
    )
    assert (done.returncode == 0) == passes, done.stdout + done.stderr


def test_the_report_step_hands_the_script_the_schedule_that_ran() -> None:
    step = _script(REPORT)
    assert step["run"] == 'tools/ci/report-schedule.sh "$SCHEDULE"'
    env = dict(step["env"])
    schedule = env.pop("SCHEDULE")
    assert env == {
        "GH_TOKEN": "${{ github.token }}",
        "GH_REPO": "${{ github.repository }}",
        "NEEDS": "${{ toJSON(needs) }}",
    }
    for jobs, name in ((NIGHTLY_JOBS, "nightly"), (WEEKLY_JOBS, "weekly audit")):
        context = _context(event="schedule", schedule=_cron_of(jobs))
        assert _render(schedule, context) == name


# Logs the whole argv of every call. Answers `issue list` from ISSUES, `api` by running its --jq
# filter over the FAKE_JOBS payload (empty: the call fails) and `issue create` with a URL; a call
# whose argv starts with FAIL fails.
_FAKE_GH = (
    f"#!{sys.executable}\n"
    + """
import json, os, subprocess, sys

args = sys.argv[1:]
with open(os.environ["CALLS"], "a") as log:
    log.write(json.dumps(args) + "\\n")
if os.environ["FAIL"] and " ".join(args).startswith(os.environ["FAIL"]):
    sys.exit("HTTP 502: Bad Gateway")
if args[:2] == ["issue", "list"]:
    print(os.environ["ISSUES"])
elif args[0] == "api":
    if not os.environ["FAKE_JOBS"]:
        sys.exit(1)
    jq = ["jq", "-r", args[args.index("--jq") + 1]]
    sys.exit(subprocess.run(jq, input=os.environ["FAKE_JOBS"], text=True).returncode)
elif args[:2] == ["issue", "create"]:
    print("https://github.invalid/owner/repo/issues/9")
"""
)

_RUN_URL = "https://github.invalid/owner/repo/actions/runs/42"
_TITLE = "Scheduled CI is failing: nightly"
_NEW_URL = "https://github.invalid/owner/repo/issues/9"


def _job(name: str, conclusion: str | None) -> dict[str, object]:
    return {"name": name, "conclusion": conclusion, "html_url": f"https://github.invalid/{name}"}


# What the jobs API answers: one entry per matrix leg.
_JOBS = json.dumps(
    {
        "jobs": [
            _job("fuzz grammar", "failure"),
            _job("lint", "success"),
            _job("audit", "skipped"),
            _job("report", None),
            _job("fuzz decode", "timed_out"),
        ]
    }
)


def _report(
    tmp_path: Path,
    *,
    needs: str,
    issues: list[dict[str, object]] | None = None,
    jobs: str = _JOBS,
    fail: str = "",
    run: str = "42",
    attempt: str = "1",
) -> tuple[subprocess.CompletedProcess[str], list[list[str]], list[str]]:
    """Run report-schedule.sh as a run of the nightly. Returns the finished process, the argv of
    every `gh` call (issue bodies and the jq filter replaced by a placeholder), and the bodies."""
    gh = tmp_path / "gh"
    gh.write_text(_FAKE_GH)
    gh.chmod(0o755)
    calls_file = tmp_path / "calls"
    done = subprocess.run(
        [str(REPORT_SCRIPT), "nightly"],
        env={
            "PATH": f"{tmp_path}:{os.environ['PATH']}",
            "CALLS": str(calls_file),
            "ISSUES": json.dumps(issues or []),
            "FAKE_JOBS": jobs,
            "FAIL": fail,
            "NEEDS": needs,
            "GH_REPO": "owner/repo",
            "GITHUB_RUN_ID": run,
            "GITHUB_RUN_ATTEMPT": attempt,
            "GITHUB_SERVER_URL": "https://github.invalid",
            "GITHUB_SHA": "c0ffee",
        },
        capture_output=True,
        text=True,
        check=False,
        timeout=30,
    )
    lines = calls_file.read_text().splitlines() if calls_file.exists() else []
    calls: list[list[str]] = [json.loads(line) for line in lines]
    bodies: list[str] = []
    for call in calls:
        for flag, placeholder in (("--body", "BODY"), ("--jq", "FILTER")):
            if flag in call:
                at = call.index(flag) + 1
                if flag == "--body":
                    bodies.append(call[at])
                call[at] = placeholder
    return done, calls, bodies


def _issue(
    number: int, state: str, title: str = _TITLE, run: int | None = None
) -> dict[str, object]:
    marker = "" if run is None else f"<!-- run:{run} -->\n"
    return {"number": number, "title": title, "state": state, "body": f"{marker}old text"}


_LIST = ["issue", "list", "--label", "scheduled-ci", "--state", "all", "--limit", "100"]
_LIST += ["--json", "number,title,state,body"]
_API = ["api", "--paginate", "repos/owner/repo/actions/runs/42/jobs?per_page=100", "--jq", "FILTER"]
_LABEL = ["label", "create", "scheduled-ci", "--force", "--color", "B60205", "--description"]
_LABEL += ["A scheduled CI run is failing (managed by tools/ci/report-schedule.sh)"]
_CREATE = ["issue", "create", "--title", _TITLE, "--label", "scheduled-ci", "--body", "BODY"]
_ASSIGN = ["issue", "edit", _NEW_URL, "--add-assignee", "owner"]
_OPEN_NEW = [_LABEL, _CREATE, _ASSIGN]


def _edit(number: int) -> list[str]:
    return ["issue", "edit", str(number), "--body", "BODY"]


def _reopen(number: int) -> list[str]:
    return ["issue", "reopen", str(number), "--comment", f"Failing again: {_RUN_URL}"]


def _close(number: int) -> list[list[str]]:
    """A pass records its run in the issue, then closes it."""
    return [
        _edit(number),
        ["issue", "close", str(number), "--comment", f"Passed again: {_RUN_URL}"],
    ]


_FAILED = _needs_json(checks="success", fuzz="failure", audit="skipped")
_PASSED = _needs_json(checks="success", fuzz="success", audit="skipped")


@needs_jq
@pytest.mark.parametrize(
    ("needs", "issues", "writes"),
    [
        (_FAILED, [], _OPEN_NEW),
        (_FAILED, [_issue(5, "OPEN"), _issue(3, "CLOSED")], [_edit(5)]),
        (_FAILED, [_issue(5, "CLOSED")], [_edit(5), _reopen(5)]),
        (_FAILED, [_issue(5, "CLOSED"), _issue(3, "OPEN")], [_edit(3)]),
        (_PASSED, [_issue(5, "OPEN")], _close(5)),
        (_PASSED, [_issue(5, "CLOSED"), _issue(3, "OPEN")], _close(3)),
        (_PASSED, [_issue(3, "OPEN"), _issue(5, "OPEN")], _close(5) + _close(3)),
        (_PASSED, [_issue(5, "CLOSED")], []),
        (_PASSED, [], []),
        # the other schedule's issue is not this one's
        (_PASSED, [_issue(5, "OPEN", "Scheduled CI is failing: weekly audit")], []),
        # a re-run of a run older than the one an issue records changes nothing
        (_PASSED, [_issue(5, "OPEN", run=43)], []),
        (_FAILED, [_issue(5, "OPEN", run=43)], []),
        (_FAILED, [_issue(5, "CLOSED", run=43)], []),
        (_PASSED, [_issue(5, "CLOSED", run=43), _issue(3, "OPEN", run=41)], []),
        # the recorded run itself (its re-run) and newer ones act
        (_FAILED, [_issue(5, "OPEN", run=41)], [_edit(5)]),
        (_PASSED, [_issue(5, "OPEN", run=42)], _close(5)),
    ],
)
def test_the_report_keeps_one_issue_per_schedule(
    tmp_path: Path, needs: str, issues: list[dict[str, object]], writes: list[list[str]]
) -> None:
    done, calls, bodies = _report(tmp_path, needs=needs, issues=issues, attempt="2")
    assert done.returncode == 0, done.stdout + done.stderr
    api = [_API] if needs == _FAILED and writes else []
    assert calls == [_LIST, *api, *writes]
    assert all(body.startswith("<!-- run:42 -->\n") for body in bodies), bodies
    if needs == _PASSED:
        assert all(body == "<!-- run:42 -->\nold text" for body in bodies), bodies


@needs_jq
@pytest.mark.parametrize(
    ("jobs", "listed"),
    [
        (
            _JOBS,
            [
                "- [fuzz grammar](https://github.invalid/fuzz grammar): failure",
                "- [fuzz decode](https://github.invalid/fuzz decode): timed_out",
            ],
        ),
        ("", ["- fuzz: failure"]),  # the jobs API fails: the job results alone
    ],
)
def test_the_report_names_the_failed_jobs_even_without_the_jobs_api(
    tmp_path: Path, jobs: str, listed: list[str]
) -> None:
    done, _, bodies = _report(tmp_path, needs=_FAILED, jobs=jobs)
    assert done.returncode == 0, done.stdout + done.stderr
    assert [line for line in bodies[0].splitlines() if line.startswith("- ")] == listed
    assert _RUN_URL in bodies[0]


@needs_jq
@pytest.mark.parametrize(
    ("run", "issues", "acts"),
    [
        ("10", [_issue(5, "OPEN", run=9)], True),
        ("9", [_issue(5, "OPEN", run=10)], False),
        ("9", [_issue(5, "OPEN", run=10), _issue(3, "CLOSED", run=9)], False),
    ],
)
def test_run_numbers_are_compared_as_numbers(
    tmp_path: Path, run: str, issues: list[dict[str, object]], acts: bool
) -> None:
    done, calls, _ = _report(tmp_path, needs=_PASSED, issues=issues, run=run, attempt="2")
    assert done.returncode == 0, done.stdout + done.stderr
    assert (len(calls) > 1) == acts, calls


@needs_jq
@pytest.mark.parametrize(
    ("state", "writes"), [("OPEN", [_edit(5)]), ("CLOSED", [_edit(5), _reopen(5)])]
)
def test_a_first_attempt_acts_whatever_an_issue_records(
    tmp_path: Path, state: str, writes: list[list[str]]
) -> None:
    issues = [_issue(5, state, run=99999999999999999)]
    done, calls, bodies = _report(tmp_path, needs=_FAILED, issues=issues)
    assert done.returncode == 0, done.stdout + done.stderr
    assert calls == [_LIST, _API, *writes]
    assert bodies[0].startswith("<!-- run:42 -->\n")  # the wrong number is gone


@needs_jq
@pytest.mark.parametrize("attempt", ["", "0", "two"])
def test_the_report_refuses_to_guess_the_attempt(tmp_path: Path, attempt: str) -> None:
    done, calls, _ = _report(tmp_path, needs=_FAILED, attempt=attempt)
    assert done.returncode != 0, done.stdout
    assert "GITHUB_RUN_ATTEMPT" in done.stderr
    assert calls == []


@needs_jq
@pytest.mark.parametrize(
    "needs", ["{}", "[]", _needs_json(checks="skipped", fuzz="skipped"), "  ", ""]
)
def test_a_run_in_which_nothing_succeeded_is_not_a_pass(tmp_path: Path, needs: str) -> None:
    done, calls, _ = _report(tmp_path, needs=needs, issues=[_issue(5, "OPEN")])
    assert done.returncode != 0, done.stdout
    assert "report-schedule.sh: error:" in done.stderr
    assert calls == []


@needs_jq
@pytest.mark.parametrize(
    ("fail", "needs", "issues", "message"),
    [
        ("issue list", _FAILED, [], "cannot list the issues"),
        ("label create", _FAILED, [], "cannot create the label"),
        ("issue create", _FAILED, [], "cannot open the issue"),
        ("issue edit 5", _FAILED, [_issue(5, "OPEN")], "cannot update issue #5"),
        ("issue edit 5", _FAILED, [_issue(5, "CLOSED")], "cannot update issue #5"),
        ("issue reopen", _FAILED, [_issue(5, "CLOSED")], "cannot reopen issue #5"),
        ("issue edit 5", _PASSED, [_issue(5, "OPEN")], "cannot record this run on issue #5"),
        ("issue close", _PASSED, [_issue(5, "OPEN")], "cannot close issue #5"),
    ],
)
def test_a_failing_gh_call_says_what_failed_and_what_to_do(
    tmp_path: Path, fail: str, needs: str, issues: list[dict[str, object]], message: str
) -> None:
    done, calls, _ = _report(tmp_path, needs=needs, issues=issues, fail=fail)
    assert done.returncode != 0, done.stdout
    assert message in done.stderr
    assert f"re-run the 'report' job of {_RUN_URL}" in done.stderr
    assert " ".join(calls[-1]).startswith(fail), calls  # nothing is attempted after it


@needs_jq
def test_an_owner_who_cannot_be_assigned_does_not_lose_the_issue(tmp_path: Path) -> None:
    done, calls, _ = _report(tmp_path, needs=_FAILED, fail=f"issue edit {_NEW_URL}")
    assert done.returncode == 0, done.stdout + done.stderr
    assert calls[-3:] == _OPEN_NEW
    assert "::warning::" in done.stdout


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


# --- What actionlint cannot see of the pinned actions --------------------------------------------

# The `with:` inputs the workflow may pass each action, and the outputs it may read from it.
_ACTION_INPUTS: dict[str, set[str]] = {
    "actions/checkout": set(),
    "actions/setup-python": {"python-version", "cache", "cache-dependency-path"},
    "actions/cache/restore": {"path", "key", "restore-keys"},
    "actions/cache/save": {"path", "key"},
    "actions/upload-artifact": {"name", "path", "if-no-files-found"},
}
_ACTION_OUTPUTS: dict[str, set[str]] = {
    "actions/cache/restore": {"cache-hit", "cache-primary-key"},
}


def _strings(node: object) -> Iterator[str]:
    if isinstance(node, dict):
        for value in node.values():
            yield from _strings(value)
    elif isinstance(node, list):
        for value in node:
            yield from _strings(value)
    elif isinstance(node, str):
        yield node


def _written_outputs(run: str, tmp_path: Path) -> set[str]:
    """The step outputs a ``run`` script writes: its own ``echo "name=..."`` lines, and what a CI
    script it redirects to ``$GITHUB_OUTPUT`` prints (run here, with a stand-in for ``rpm``)."""
    names = set(re.findall(r'echo "([\w-]+)=[^"]*" >> "\$GITHUB_OUTPUT"', run))
    redirected = r'^\s*(tools/ci/[\w-]+\.sh)([^\n>]*)>> "\$GITHUB_OUTPUT"'
    for script, arguments in re.findall(redirected, run, re.M):
        rpm = tmp_path / "rpm"
        rpm.write_text("#!/bin/sh\necho fake-1.0\n")
        rpm.chmod(0o755)
        done = subprocess.run(
            [str(REPO / script), *arguments.split()],
            env={**os.environ, "PATH": f"{tmp_path}:{os.environ['PATH']}"},
            capture_output=True,
            text=True,
            check=True,
            timeout=30,
        )
        names |= set(re.findall(r"^([\w-]+)=", done.stdout, re.M))
    return names


def _action_problems(workflow: dict[Any, Any], tmp_path: Path) -> list[str]:
    problems: list[str] = []
    for job_name, job in workflow["jobs"].items():
        outputs: dict[str, set[str]] = {}
        for step in job["steps"]:
            if "uses" in step:
                action = step["uses"].partition("@")[0]
                if action not in _ACTION_INPUTS:
                    problems.append(f"{job_name}: {action} is not in _ACTION_INPUTS")
                for name in set(step.get("with", {})) - _ACTION_INPUTS.get(action, set()):
                    problems.append(f"{job_name}: {action} has no input {name!r}")
                written = _ACTION_OUTPUTS.get(action, set())
            else:
                written = _written_outputs(step["run"], tmp_path)
            if "id" in step:
                outputs[step["id"]] = written
        for text in _strings(job):
            for step_id, name in re.findall(r"\bsteps\.([\w-]+)\.outputs\.([\w-]+)", text):
                if name not in outputs.get(step_id, set()):
                    problems.append(f"{job_name}: no step {step_id!r} with an output {name!r}")
    return problems


def test_action_inputs_and_step_outputs_exist(tmp_path: Path) -> None:
    assert _action_problems(_workflow(), tmp_path) == []


@pytest.mark.parametrize(
    ("old", "new"),
    [
        ("if-no-files-found: ignore", "if-no-file-found: ignore"),
        ("steps.cache.outputs.cache-hit !=", "steps.cache.outputs.cache-hitt !="),
        ("steps.setup.outputs.ready", "steps.setpu.outputs.ready"),
        ("steps.pin.outputs.toolchain", "steps.pin.outputs.toolchan"),
        ("cache-key.sh --toolchain >>", "cache-key.sh >>"),
        ('echo "ready=true" >>', 'echo "redy=true" >>'),
    ],
)
def test_the_action_check_catches_typos(tmp_path: Path, old: str, new: str) -> None:
    text = WORKFLOW.read_text()
    assert old in text
    assert _action_problems(yaml.safe_load(text.replace(old, new)), tmp_path)
