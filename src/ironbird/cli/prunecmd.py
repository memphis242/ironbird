"""``ib ledger prune`` and ``ib rec prune``: list, confirm, delete exactly what was listed.

The only deletion in ironbird. Nothing is deleted without an explicit confirmation: ``y`` or
``yes`` at an interactive prompt, or ``--yes`` when no person is there to ask; a decline, an end of
input or any other answer deletes nothing (exit 0). A prune needs a ledger (the deletion must
leave a trace), so with ``IB-LED-002`` it refuses to delete; ``--dry-run`` still lists.
"""

from __future__ import annotations

import json
import os
import shlex
import sys
import time
from collections.abc import Callable
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Final

from ironbird.cli.output import Console
from ironbird.config import RecordingConfig, RetentionConfig, SystemConfig
from ironbird.errors import Code, IronbirdError
from ironbird.fsops import REAL_FS, FileSystem
from ironbird.ledger import Ledger, default_state_dir
from ironbird.prune import (
    Outcome,
    Plan,
    confirmed,
    execute_plan,
    interactive,
    list_lines,
    make_plan,
    unreachable_summary,
)
from ironbird.recording.session import default_recording_dir
from ironbird.render import term
from ironbird.retention import FUTURE, LIVE, DirScan, full_scan, recording_blocks
from ironbird.sigmask import Interrupted, wait_readable
from ironbird.units import (
    SIZE_LIMIT_TEXT,
    format_size,
    parse_count,
    parse_duration,
    parse_size,
)

MAX_SKIPS_SHOWN: Final = 5
MAX_ANSWER_BYTES: Final = 4096  # an answer at the prompt is read up to its line end or this


@dataclass(frozen=True, slots=True)
class PruneFlags:
    older_than_s: int | None
    until_under: int | None
    keep: int | None
    dry_run: bool
    yes: bool
    json: bool


def parse_flags(
    older_than: str | None,
    until_under: str | None,
    keep: str | None,
    *,
    dry_run: bool,
    yes: bool,
    fmt_json: bool,
) -> PruneFlags:
    """The flags in the config grammars (never ``"unlimited"``); anything else is ``IB-CLI-001``."""

    def bad(flag: str, value: str, forms: str) -> IronbirdError:
        return IronbirdError(
            Code.CLI_USAGE, f"{flag} {term(value, 40, err=True)!r} must be {forms}"
        )

    age = size = count = None
    if older_than is not None:
        age = parse_duration(older_than)
        if age is None:
            raise bad(
                "--older-than",
                older_than,
                "a duration such as '90s', '10min', '24h', '7d' (more than zero)",
            )
    if until_under is not None:
        size = parse_size(until_under)
        if size is None:
            raise bad(
                "--until-under",
                until_under,
                f"a size such as '512MiB' or '1GiB', under {SIZE_LIMIT_TEXT}",
            )
    if keep is not None:
        count = parse_count(keep)
        if count is None:
            raise bad("--keep", keep, "a whole number from 0 to 1000")
    return PruneFlags(age, size, count, dry_run, yes, fmt_json)


def _directory(kind: str, config: SystemConfig | None) -> Path:
    if kind == "ledger":
        return default_state_dir()
    return default_recording_dir(config.recording if config is not None else RecordingConfig())


def _json_plan(plan: Plan, now: float) -> dict[str, Any]:
    return {
        "directory": str(plan.scan.path),
        "kind": plan.scan.kind,
        "total_bytes": plan.total_bytes,
        "selected_bytes": plan.selected_bytes,
        "target_bytes": plan.target,
        "unreachable": plan.unreachable,
        "protected_bytes": plan.protected,
        "sessions": [
            {
                "session": c.session.id,
                "start": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(c.session.start)),
                "parts": c.session.parts,
                "bytes": c.session.size,
                "age_s": max(0, int(now - c.session.newest_mtime)),
                "reason": c.reason,
                "files": [f.name for f in c.session.files],
            }
            for c in plan.candidates
        ],
    }


def _unrecovered_reserves(scan: DirScan) -> int:
    """Files a recovery would have handled, as distinct files: the leftover reserves of every
    session but the live ones and those another process holds (:data:`BUSY`: a recovery is
    skipped there with a ledger too, but for the reserves it had passed before the lock that
    stopped it), and the ``.damaged`` originals whose records are in no part."""
    files: set[tuple[int, int]] = set()
    for session in scan.sessions.values():
        if LIVE in session.protected or FUTURE in session.protected:
            continue
        if session.id in scan.busy:
            files.update(
                (f.dev, f.ino) for f in session.reserves if f.name in scan.passed_before_busy
            )
            continue
        files.update((f.dev, f.ino) for f in session.reserves)
        files.update((f.dev, f.ino) for f in session.damaged if f.name in scan.pending_damaged)
    return len(files)


def work(
    kind: str,
    flags: PruneFlags,
    config: SystemConfig | None,
    ledger: Ledger,
    console: Console,
    *,
    verbose: bool,
    fs: FileSystem = REAL_FS,
    ask: Callable[[str], str] | None = None,
) -> int:
    """Run one prune; returns the exit code (0, 1 for a failure or an unreachable target, 2
    for a usage error)."""
    assert kind in ("ledger", "recording")
    retention: RetentionConfig = config.retention if config is not None else RetentionConfig()
    try:
        directory = _directory(kind, config)
        recordings_dir = _directory("recording", config) if kind == "ledger" else None
    except IronbirdError as exc:
        console.err(term(exc.user_line(), 1000, err=True))
        return exc.exit_code
    if not ledger.enabled and not flags.dry_run:
        console.err(
            "error IB-LED-002: refusing to delete: the action ledger is required and cannot be "
            "used; nothing was deleted (--dry-run still lists)"
        )
        return 1
    now = time.time()
    older = flags.older_than_s if flags.older_than_s is not None else retention.max_age_s
    keep = flags.keep if flags.keep is not None else retention.keep_recent
    recordings: DirScan | None = None
    if recordings_dir is not None:
        recordings = full_scan(
            fs, recordings_dir, "recording", now=now, own_session=None, keep_recent=keep
        )

    def record_recovery(event: str, fields: dict[str, Any]) -> None:
        ledger.record("state", event, **fields)

    # A recovery renames files, so it needs the trace the ledger keeps; a dry run without a
    # ledger renames nothing, but still runs the checks that protect a session from a prune.
    recover = ledger.enabled

    # Each recovery step is ledgered as it ends, so a signal that ends the scan leaves a record
    # of every file it changed.
    scan = full_scan(
        fs,
        directory,
        kind,
        now=now,
        own_session=ledger.session_id if kind == "ledger" else None,
        keep_recent=keep,
        has_recording=recording_blocks(recordings, now, older),
        recover=recover,
        check_only=not recover,
        on_record=record_recovery,
    )
    if kind == "ledger" and not recover:
        left = _unrecovered_reserves(scan)
        if left:
            console.err(
                f"warning {Code.LED_DIR.value}: the action ledger cannot be used, so {left} "
                "leftover reserve(s) or set-aside original(s) were not recovered (a recovery "
                "must leave a trace); fix the ledger and run again"
            )
    for message in (*scan.messages, *([scan.partial] if scan.partial else [])):
        console.err(f"warning {Code.RET_SCAN.value}: {term(message, 1000, err=True)}")
        ledger.warn(  # shown above; the ledger gets it in full
            Code.RET_SCAN,
            message,
            event="retention.warning",
            display=False,
            shown=True,
            directory=str(directory),
        )
    plan = make_plan(scan, older_than_s=older, until_under=flags.until_under, now=now)
    ledger.record(
        "action",
        "prune.plan",
        directory=str(directory),
        what=kind,
        older_than_s=older,
        until_under=flags.until_under,
        keep=keep,
        dry_run=flags.dry_run,
        sessions=[
            {"session": c.session.id, "reason": c.reason, "bytes": c.session.size}
            for c in plan.candidates
        ],
    )
    if flags.json:
        console.out(json.dumps(_json_plan(plan, now)))
    else:
        for line in list_lines(plan, now):
            console.out(term(line, 400))
    unreachable = plan.unreachable
    if unreachable:
        console.err(
            f"warning {Code.RET_TARGET.value}: {term(unreachable_summary(plan), 1000, err=True)}"
        )
    if scan.unsafe:
        where = term(str(directory), 400, err=True)
        quoted = term(shlex.quote(str(directory)), 400, err=True)
        # a dry run deletes nothing either way: it only warns that a real prune is refused
        severity = "warning" if flags.dry_run else "error"
        console.err(
            f"{severity} {Code.RET_UNSAFE.value}: prune "
            f"{'would be refused' if flags.dry_run else 'refused'}: {where} is writable by "
            "others without the sticky bit, so another user could swap names under it; "
            f"run 'chmod go-w {quoted}', or 'chmod +t {quoted}' if the directory is shared"
        )
        if not flags.dry_run:
            return 1
    if flags.dry_run:
        return 0
    if not plan.candidates:
        if not flags.json:
            console.out("nothing to prune")
        return 1 if unreachable else 0
    return _confirm_and_delete(kind, plan, flags, ledger, console, fs, ask, unreachable)


def _confirm_and_delete(
    kind: str,
    plan: Plan,
    flags: PruneFlags,
    ledger: Ledger,
    console: Console,
    fs: FileSystem,
    ask: Callable[[str], str] | None,
    unreachable: bool,
) -> int:
    what = "ledger sessions" if kind == "ledger" else "recordings"
    question = f"delete {len(plan.candidates)} {what} ({format_size(plan.selected_bytes)})? [y/N] "
    if flags.yes:
        answer = "yes"
    elif ask is not None or interactive():
        answer = (ask or _ask)(question)
    else:
        console.err(
            f"error {Code.CLI_USAGE.value}: nothing was deleted: this is not a terminal, so "
            "pass --yes to confirm the list above"
        )
        return 2
    if not confirmed(answer):
        ledger.record("action", "prune.declined", directory=str(plan.scan.path))
        console.err("declined: nothing was deleted")
        return 0
    ledger.record("action", "prune.confirmed", directory=str(plan.scan.path), by_flag=flags.yes)

    def record(event: str, **fields: Any) -> None:
        ledger.record("action", event, **fields)

    outcome = Outcome()
    try:
        execute_plan(fs, plan, record, outcome)
    except Interrupted:
        ledger.record(
            "action",
            "prune.interrupted",
            deleted_sessions=outcome.deleted_sessions,
            of=len(plan.candidates),
            deleted_bytes=outcome.deleted_bytes,
        )
        console.err(
            f"deleted {outcome.deleted_sessions} of {len(plan.candidates)} {what} "
            f"({format_size(outcome.deleted_bytes)}) before the interruption"
        )
        _show_skips(outcome, console)
        raise
    summary = (
        f"deleted {outcome.deleted_sessions} {what} ({format_size(outcome.deleted_bytes)}, "
        f"{outcome.deleted_files} files)"
    )
    if outcome.gone_files:
        summary += f"; {outcome.gone_files} files were already gone"
    console.out(summary)
    _show_skips(outcome, console)
    return 1 if outcome.skipped or unreachable else 0


def _show_skips(outcome: Outcome, console: Console) -> None:
    """One ``RET_PRUNE`` warning for each of the first :data:`MAX_SKIPS_SHOWN` sessions the
    prune left in place, then the count of the rest."""
    for session, reason in outcome.skipped[:MAX_SKIPS_SHOWN]:
        console.err(
            f"warning {Code.RET_PRUNE.value}: session {term(session, 40, err=True)} not deleted: "
            f"{term(reason, 300, err=True)}"
        )
    if len(outcome.skipped) > MAX_SKIPS_SHOWN:
        console.err(
            f"warning {Code.RET_PRUNE.value}: {len(outcome.skipped) - MAX_SKIPS_SHOWN} more "
            "sessions not deleted (see the ledger)"
        )


def _ask(question: str) -> str:
    """The answer typed at the terminal, up to its line end (``""`` at its end or failure).

    Read from the descriptor once it has data, so a shutdown signal ends the wait for the
    answer (see :func:`~ironbird.sigmask.wait_readable`)."""
    sys.stderr.write(question)
    sys.stderr.flush()
    answer = b""
    try:
        fd = sys.stdin.fileno()
        while b"\n" not in answer and len(answer) < MAX_ANSWER_BYTES:
            wait_readable(fd)
            chunk = os.read(fd, MAX_ANSWER_BYTES)
            if not chunk:
                break
            answer += chunk
    except (AttributeError, OSError, ValueError):
        return ""
    return answer.split(b"\n", 1)[0].decode("utf-8", "replace")  # the first line only
