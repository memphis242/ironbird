"""Command line front-end. Thin: parse arguments, call the session, print results.

Errors leave as one line ``error IB-XXX-NNN: summary`` on stderr (full detail with
``--verbose`` and always in the ledger) and a non-zero exit code.
"""

from __future__ import annotations

import asyncio
import contextlib
import dataclasses
import errno
import inspect
import json
import math
import os
import resource
import shlex
import signal
import sys
import threading
import time
import traceback
from collections.abc import Awaitable, Callable, Coroutine, Mapping, Sequence, Set
from dataclasses import dataclass, field
from enum import StrEnum
from pathlib import Path
from types import MappingProxyType
from typing import Annotated, Any, Final

import typer

from ironbird import render
from ironbird.ccdd.model import SEVERITY_LABELS, MessageKind
from ironbird.cli import prunecmd
from ironbird.cli.output import (
    CLOSE_WAIT_S,
    WRITE_SLICE,
    BoundedWriter,
    Console,
    encode_line,
    fit_line,
    line_codec,
    write_within,
)
from ironbird.codec import Codec, EncodedPacket, PreparedPacket, parse_ascii_int
from ironbird.config import (
    MAX_EXPORT_JOBS,
    ExportConfig,
    RecordingConfig,
    RetentionConfig,
    SystemConfig,
    find_config,
    load_config,
)
from ironbird.engine import RECORDER, SETTLE_S
from ironbird.errors import Code, IronbirdError, counted
from ironbird.filter import Filter
from ironbird.fsops import REAL_FS
from ironbird.ledger import ExitReport, Ledger, TxSeries, default_state_dir
from ironbird.notice import Level, Notice
from ironbird.pacer import SPIN_NS, Built, Kind, Report, SeriesPacer, ThreadWaiter
from ironbird.recording import inspect as rec_inspect
from ironbird.recording.defs import (
    EXPORT_HINT,
    REPLAY_HINT,
    config_codecs,
    differences_from_config,
    embedded_codecs,
    lost_definitions,
)
from ironbird.recording.export import (
    Destination,
    ExportFormat,
    ExportResult,
    Selection,
    StdoutDestination,
    WriteProgress,
    check_messages,
    check_single_layout,
    input_guard,
    refuse_unsafe_output,
    stale_temporaries,
    write_to_directory,
    write_to_file,
)
from ironbird.recording.export import export as run_export
from ironbird.recording.pexport import (
    ConfigDefinitions,
    Definitions,
    EmbeddedDefinitions,
    ParallelOptions,
    default_jobs,
    make_options,
)
from ironbird.recording.player import Ending, OutputFormat, compile_where, play
from ironbird.recording.reader import Damage
from ironbird.recording.render import damage_summary, info_json, info_lines, size_text
from ironbird.recording.replay import (
    Pacer,
    Replay,
    check_range,
    check_speed,
    parse_time_spec,
)
from ironbird.recording.session import (
    PendingRecording,
    RecordRequest,
    default_recording_dir,
    parse_split,
)
from ironbird.recording.writer import Recorder, RecorderStats
from ironbird.retention import LONG_COMMANDS
from ironbird.retnotices import Notices
from ironbird.retservice import Retention
from ironbird.sanitize import hex_preview
from ironbird.sendmodes import (
    Grid,
    SendPlan,
    SystemClock,
    Tally,
    check_open_window,
    fmt_ns,
    iso_utc,
    outcome_fields,
    parse_spec,
    plan_fields,
    resolve,
    start_grid,
    timing_text,
    wait_for_wall,
)
from ironbird.seqstate import PRIME_TAKE_WITHIN_S, SequenceStore, SeriesCounts, node_stem
from ironbird.session import Route, SentCommand, Session, Side
from ironbird.sigmask import (
    HANDLED_SIGNALS,
    Hold,
    Interrupted,
    checkpoint,
    deliver,
    discard,
    masked,
)

EXIT_TIMEOUT: Final = 3  # --count was given and not reached before --timeout
EXIT_OUTPUT_LOST: Final = 4  # the command completed but stdout lines were lost
EXIT_DAMAGED_INPUT: Final = 5  # output produced, but the input recording was damaged mid-file
EXIT_UNLOGGED: Final = 6  # a command or reply went out but its ledger record was never written
STATUS_INTERVAL_S: Final = 5.0  # ``ib record`` status line on stderr
NS_PER_S: Final = 1_000_000_000
PRIME_FINE_NS: Final = 5_000_000  # how closely the second phase of a series' prime is timed
RAW_ENUM_HINT: Final = "use --raw-enum"
RAW_ENUM_SHOWN: Final = 3  # raw enum values named in a confirmation line
SEND_LINE_MAX_RATE: Final = 2.0  # a series up to this many packets/s prints a line for each
SEND_LINE_MAX_BURST: Final = 10  # a back-to-back series of at most this many does too
MAX_TIMEOUT_S: Final = 365 * 24 * 3600.0
OUTPUT_POLL_S: Final = 0.5
DRAIN_NOTICE_S: Final = 2.0  # waiting this long for the reader of stdout earns one notice
SIGNAL_POLL_S: Final = 0.02
MIN_FREE_FDS: Final = 8  # event loop (3), UDP sockets, ledger, resolver threads, margin
_SIGNALS: Final = HANDLED_SIGNALS
# Keyword arguments for the ledger of this process (``fs``, ``clock``, ``join_timeout_s``, ...).
# Production leaves it empty; a test wrapper module assigns it before calling ``main()``.
LEDGER_OPTIONS: Final[dict[str, Any]] = {}

app = typer.Typer(
    name="ironbird",
    help="Integrated/system test tool for cFS vehicles: send commands, listen to telemetry.",
    no_args_is_help=True,
    add_completion=False,
    pretty_exceptions_enable=False,
    rich_markup_mode="markdown",
)
rec_app = typer.Typer(
    name="rec",
    help="Inspect, check and repair recordings (.ibrec files).",
    no_args_is_help=True,
    add_completion=False,
    pretty_exceptions_enable=False,
    rich_markup_mode="markdown",
)
app.add_typer(rec_app, name="rec")
ledger_app = typer.Typer(
    name="ledger",
    help="Manage the action ledger files (list and delete old sessions after confirmation).",
    no_args_is_help=True,
    add_completion=False,
    pretty_exceptions_enable=False,
    rich_markup_mode="markdown",
)
app.add_typer(ledger_app, name="ledger")
seq_app = typer.Typer(
    name="seq",
    help="Show or reset the CCSDS sequence counts kept between sends.",
    no_args_is_help=True,
    add_completion=False,
    pretty_exceptions_enable=False,
    rich_markup_mode="markdown",
)
app.add_typer(seq_app, name="seq")


class Format(StrEnum):
    LINE = "line"
    JSON = "json"


class DefsSource(StrEnum):
    RECORDING = "recording"
    CONFIG = "config"


def _min_type_names() -> str:
    return ", ".join(name.lower() for name in SEVERITY_LABELS)


def _check_min_type(value: str | None) -> str | None:
    """``--min-type`` takes every spelling an event type enum label may have in a CCDD (case
    does not matter): the CCDD's own ``INFORMATION`` as well as ``info``."""
    if value is not None and value.upper() not in SEVERITY_LABELS:
        raise typer.BadParameter(f"{value[:40]!r} is not one of {_min_type_names()}")
    return value


@dataclass(frozen=True, slots=True)
class Globals:
    config: Path | None
    role: str | None
    verbose: bool


def term(text: str, max_len: int = 256, *, err: bool = False) -> str:
    """Terminal text for any config/CCDD/packet string; see :func:`ironbird.render.term`."""
    return render.term(text, max_len, err=err)


AsOption = Annotated[
    str | None, typer.Option("--as", help="Act as this node (default: acts_as in the config).")
]
VerboseOption = Annotated[
    bool, typer.Option("--verbose", "-v", help="Show full error detail and packet hex.")
]
LinkOption = Annotated[str | None, typer.Option("--link", help="Link name, if several match.")]
RecordOption = Annotated[
    str | None,
    typer.Option(
        "--record",
        help=(
            "Also record every frame of the captured links to this .ibrec file "
            "('auto': the default location and name)."
        ),
    ),
]
CountOption = Annotated[int | None, typer.Option("--count", min=1, help="Stop after N packets.")]
WhereOption = Annotated[
    str | None,
    typer.Option(
        "--where",
        help=(
            "Only frames matching this filter expression, e.g. "
            "'msg == SAMPLE_APP_HK and CommandCounter > 0'. "
            "Limits only what is shown: --record still records every frame."
        ),
    ),
]
ListenWhereOption = Annotated[
    str | None,
    typer.Option(
        "--where",
        help=(
            "Only frames matching this filter expression, e.g. "
            "'msg == SAMPLE_APP_HK and CommandCounter > 0' (combines with --mid by and). "
            "Limits only what is shown: --record still records every frame."
        ),
    ),
]


def _check_timeout(value: float | None) -> float | None:
    if value is not None and not (math.isfinite(value) and 0.01 <= value <= MAX_TIMEOUT_S):
        raise typer.BadParameter(f"must be a number of seconds from 0.01 to {MAX_TIMEOUT_S:.0f}")
    return value


TimeoutOption = Annotated[
    float | None,
    typer.Option(
        "--timeout",
        callback=_check_timeout,
        help=(
            "Stop after this many seconds (exit 3 if --count was not reached). Output already "
            "queued may keep draining after the timeout (see README)."
        ),
    ),
]


@app.callback()
def _root(
    ctx: typer.Context,
    config: Annotated[
        Path | None,
        typer.Option("--config", "-c", help="Path to ironbird.toml (or $IRONBIRD_CONFIG)."),
    ] = None,
    as_node: AsOption = None,
    verbose: VerboseOption = False,
) -> None:
    ctx.obj = Globals(config, as_node, verbose)


# -- signals ------------------------------------------------------------------------------


class _SignalState:
    """SIGINT/SIGTERM/SIGHUP end the command orderly, whatever it is doing.

    The handler never raises. While the event loop runs the command, it cancels the main task,
    so ``finally`` blocks and ``async with`` exits unwind normally. Otherwise (before the
    command, and in a command that runs without a loop) it hands the signal to
    :func:`ironbird.sigmask.deliver`, and the command acts on it at its next checkpoint, a held
    scope's end, a commit point or the next slice of a wait (see :mod:`ironbird.sigmask`); an
    :class:`~ironbird.sigmask.Interrupted` therefore never lands where Python would swallow it
    (a weakref callback, a ``__del__``, an unraisable hook). From :meth:`attach` on, a signal
    after the main task ended, and from :meth:`detach` on any signal, is only recorded:
    :func:`_finish` announces whatever was recorded and not yet :attr:`announced`. Only the
    first signal acts; repeats are ignored, except that every signal (:attr:`received` counts
    them) cuts the waits of the exit short.
    """

    def __init__(self) -> None:
        self.signum = 0
        self.received = 0  # signals handled since install, repeats included
        self.announced = False  # the ledger and the user were told about ``signum``
        self._installed = False  # the handlers are ours (``main`` ran, not an in-process caller)
        self._raises = True  # a signal is delivered to the command (until :meth:`detach`)
        self._task: asyncio.Task[Any] | None = None
        self._loop: asyncio.AbstractEventLoop | None = None

    def install(self) -> None:
        """Handle the signals from here on. A signal that arrives while the handlers are set
        waits for them (the signals are blocked meanwhile) instead of taking its default
        action."""
        self.signum, self.received, self.announced, self._raises = 0, 0, False, True
        self._task = self._loop = None
        discard()
        with masked():
            for sig in _SIGNALS:
                with contextlib.suppress(ValueError, OSError):  # not the main thread
                    signal.signal(sig, self._handle)
                    self._installed = True

    def restore_default(self) -> None:
        """Give the signals their default action back, once the shutdown is complete: a later
        signal ends the process by that signal instead of landing in a handler that has nothing
        left to record it in. A no-op where :meth:`install` did not run."""
        if not self._installed:
            return
        self._installed = False
        for sig in _SIGNALS:
            with contextlib.suppress(ValueError, OSError):
                signal.signal(sig, signal.SIG_DFL)

    def attach(self, task: asyncio.Task[Any], loop: asyncio.AbstractEventLoop) -> None:
        self._task, self._loop = task, loop

    def detach(self) -> None:
        """The command is over: from here a signal is only recorded, and one still owed to the
        command (it ended before acting on it) is :func:`_finish`'s to announce."""
        self._raises = False
        self._task = self._loop = None
        discard()

    def unannounced(self) -> int:
        """The signal that ended the run and was not announced (0: none)."""
        return 0 if self.announced else self.signum

    def _handle(self, signum: int, _frame: object) -> None:
        self.received += 1
        if self.signum:
            return
        self.signum = signum
        task, loop = self._task, self._loop
        if loop is not None:  # the event loop runs the command
            if task is not None and not task.done():
                loop.call_soon_threadsafe(task.cancel)
        elif self._raises:
            deliver(signum)


_STATE: Final = _SignalState()


# -- plumbing --------------------------------------------------------------------------


@dataclass(slots=True)
class _Run:
    """What one command invocation shares between the loop and the code around it."""

    console: Console
    verbose: bool
    session: Session | None = None
    pipe_closed: asyncio.Event = field(default_factory=asyncio.Event)
    config: SystemConfig | None = None  # loaded before the ledger opens, so [ledger] applies
    config_error: IronbirdError | None = None
    config_missing: bool = False  # no configuration file at all (not an error for offline tools)
    retention: Retention | None = None
    # an output complete under its final name, as "the export was written to X" (for a signal)
    wrote: str | None = None
    # the series of sends (``ib send --repeat/--every``) under way or just ended, kept current
    # by the series for a signal's notice and for the loss of stdout
    series: Tally | None = None
    series_command: str = ""


Body = Callable[[Session, SystemConfig, "_Run"], Awaitable[int]]
OfflineBody = Callable[[Ledger, Console, "_Run"], int]


def _print_error(console: Console, exc: IronbirdError, verbose: bool) -> None:
    assert not exc.code.is_warning, "a warning code is reported, never raised"
    line = exc.user_line()
    if not verbose and exc.detail_text():  # the pointer is only worth a word when there is more
        line += " (more: -v)"
    console.err(term(line, 1000, err=True))
    if verbose:
        for line in exc.detail_text().splitlines():
            console.err(f"  {term(line, 2000, err=True)}")


def _print_ledger_unusable(
    console: Console, exc: IronbirdError, verbose: bool, *, transmits: bool
) -> None:
    """The one line for a state directory the ledger cannot use. A transmission is refused (an
    error: nothing was sent); a command that only reads goes on, so it is a warning that the run
    is not logged."""
    if transmits:
        refused = IronbirdError(
            exc.code, f"nothing sent: {exc.summary}", details=exc.details, cause=exc.cause
        )
        _print_error(console, refused, verbose)
        return
    line = f"warning {exc.code.value}: this run is not logged: {exc.summary}"
    console.err(term(line, 1000, err=True))
    if verbose:
        for detail in exc.detail_text().splitlines():
            console.err(f"  {term(detail, 2000, err=True)}")


def _coded_line(ledger: Ledger, console: Console, level: Level, code: Code, summary: str) -> None:
    """Ledger and print one coded line of an offline command (which has no session to coalesce
    through); the ledger keeps what the terminal shows."""
    shown = term(summary, 1000, err=True)
    if level is Level.INFO:
        ledger.record("state", "notice.info", code=code.value, summary=summary)
    else:
        ledger.record(level.label, code.value, summary=summary)
    console.err(f"{level.label} {code.value}: {shown}")


def _filter_warnings(flt: Filter, ledger: Ledger, console: Console) -> None:
    """One warning for each part of a ``--where`` that can never be true for some message."""
    for warning in flt.warnings:
        _coded_line(ledger, console, Level.WARNING, warning.code, warning.summary)


def _report_output_drops(session: Session, console: Console) -> None:
    stdout, stderr = console.take_new_drops()
    for name, count in (("stdout", stdout), ("stderr", stderr)):
        if count:
            session.report(
                counted(
                    Code.OUT_DROPPED,
                    f"{name} is not keeping up: {{n}} line(s) were dropped; only a recording "
                    "(--record) still holds their data; read it faster or redirect it to a file",
                    count,
                ),
                context=name,
                level=Level.WARNING,
            )


async def _watch_output(session: Session, console: Console) -> None:
    while True:
        await asyncio.sleep(OUTPUT_POLL_S)
        _report_output_drops(session, console)


async def _main(glob: Globals, ledger: Ledger, body: Body, run: _Run) -> int:
    loop = asyncio.get_running_loop()
    task = asyncio.current_task()
    assert task is not None
    _STATE.attach(task, loop)  # from here a signal cancels this task
    checkpoint()  # one that came before the loop ran ends the command now
    console = run.console
    pipe_closed = run.pipe_closed

    def reader_gone() -> None:  # called from the writer thread
        # The loop may be gone (the reader left during the final drain); the writer's
        # ``reader_gone`` flag is what the code after the loop looks at.
        with contextlib.suppress(RuntimeError):
            loop.call_soon_threadsafe(pipe_closed.set)

    console.stdout.set_on_closed(reader_gone)
    try:
        return await _main_body(glob, ledger, body, run)
    finally:
        console.stdout.set_on_closed(None)  # nothing may call into the loop once it is closing


async def _main_body(glob: Globals, ledger: Ledger, body: Body, run: _Run) -> int:
    console = run.console
    if run.config is None:
        exc = run.config_error or IronbirdError(Code.INTERNAL, "the configuration was not loaded")
        ledger.record_error(exc)
        _print_error(console, exc, run.verbose)
        return exc.exit_code
    config = run.config
    try:
        async with Session(
            config,
            role=glob.role,
            ledger=ledger,
            notify=lambda notice: console.err(
                term(notice.line(verbose=run.verbose), 1000, err=True)
            ),
        ) as session:
            run.session = session
            watcher = asyncio.ensure_future(_watch_output(session, console))
            try:
                return await body(session, config, run)
            except IronbirdError as exc:
                session.fatal(exc)
                _print_error(console, exc, run.verbose)
                return exc.exit_code
            finally:
                watcher.cancel()
                _report_output_drops(session, console)
    except IronbirdError as exc:  # role resolution failed before the session started
        ledger.record_error(exc)
        _print_error(console, exc, run.verbose)
        return exc.exit_code


def _packet_label(command: str, sequence: int | None) -> str:
    """How an error names a packet of a series: its command and sequence count."""
    return command if sequence is None else f"{command} sequence count {sequence}"


def _interrupt_notice(name: str, signum: int, run: _Run) -> str:
    sig = signal.Signals(signum).name
    tx = run.session.last_tx if run.session is not None else None
    if name != "send":
        if run.wrote is not None:
            return f"interrupted ({sig}) after {run.wrote}"
        return f"interrupted ({sig})"
    if run.series is not None:
        done = run.series
        # An interrupted series says so in "interrupted (SIGINT)"; any other end is added.
        ended = f" (series {done.outcome})" if done.outcome not in ("", "interrupted") else ""
        return (
            f"interrupted ({sig}) after {done.sent} of {done.planned} "
            f"{term(run.series_command)} sends{ended}"
        )
    if tx is None:
        return f"interrupted ({sig}): no command was built, so nothing was sent"
    if tx.went_out:
        return f"interrupted ({sig}): {tx.command} was sent; delivery was not confirmed"
    return f"interrupted ({sig}): {tx.command} was not sent"


def _recording_dir(config: SystemConfig | None) -> Path | None:
    """Where recordings are kept, or ``None`` when that cannot be resolved (no warning then)."""
    try:
        return default_recording_dir(config.recording if config is not None else RecordingConfig())
    except IronbirdError:
        return None


def _check_descriptors() -> None:
    """Refuse up front when too few file descriptors are left for the event loop and sockets.

    Failing inside the event loop's own setup would leave a half-built loop behind and a
    coroutine that was never awaited.
    """
    held: list[int] = []
    try:
        for _ in range(MIN_FREE_FDS):
            held.append(os.open(os.devnull, os.O_RDONLY))
    except OSError as exc:
        limit = resource.getrlimit(resource.RLIMIT_NOFILE)[0]
        raise IronbirdError(
            Code.SYS_RESOURCE,
            f"too few file descriptors free to run (limit {limit}, {len(held)} free, need "
            f"{MIN_FREE_FDS}); raise the limit with 'ulimit -n' or close other files",
            cause=exc,
        ) from exc
    finally:
        for fd in held:
            os.close(fd)


def _record_signal(
    name: str, signum: int, run: _Run, ledger: Ledger, console: Console, *, direct: bool = False
) -> int:
    """Ledger and announce a signal that ended the command; returns the exit code 128+n.

    ``direct`` writes the notice to the process's stderr instead of the console, for when the
    console's stderr writer is already closed. The record is on disk before the notice is
    written, and the notice goes through a fresh :class:`BoundedWriter` closed after
    :data:`CLOSE_WAIT_S`: the exit is under way, so a stderr nobody reads must not be able to
    stall it.
    """
    _STATE.announced = True
    notice = _interrupt_notice(name, signum, run)
    tx = run.session.last_tx if run.session is not None else None
    ledger.record(
        "state",
        "cli.signal",
        command=name,
        signal=signal.Signals(signum).name,
        signum=int(signum),
        notice=notice,
        tx_command=tx.command if tx else None,
        tx_went_out=tx.went_out if tx else None,
        series_sent=run.series.sent if run.series else None,
        series_planned=run.series.planned if run.series else None,
        series_outcome=(run.series.outcome or None) if run.series else None,
    )
    if not direct:
        console.err(notice)
        return 128 + int(signum)
    ledger.flush()
    _late_err(ledger, term(notice, 1000, err=True))
    return 128 + int(signum)


def _signal_since(received: int) -> Callable[[], bool]:
    """Whether a shutdown signal arrived after :attr:`_SignalState.received` was ``received``
    (asked by the waits of the exit, which end at once; the signal is kept for the exit code)."""
    return lambda: _STATE.received != received


def _late_err(ledger: Ledger, text: str) -> None:
    """Write a line to the process's stderr after the console's writer is closed (bounded)."""
    if sys.stderr is None:  # closed with ``2>&-``: nobody to tell
        return
    late = BoundedWriter(sys.stderr)
    late.write(text)
    if not late.close(CLOSE_WAIT_S):
        ledger.record("state", "output.stderr_lost", lost=late.lost, notice=text)


def _drain(writer: BoundedWriter, on_slow: Callable[[], None] | None = None) -> int:
    """Wait with no deadline until ``writer`` has written every line it accepted.

    For a run that no signal ended yet: the first signal is recorded by the handler and seen
    here within :data:`SIGNAL_POLL_S`, and returned (the wait is over, the caller abandons what
    is left); 0 means everything was written. ``on_slow`` runs once if the wait lasts
    :data:`DRAIN_NOTICE_S`.
    """
    writer.begin_close()
    slow_at = time.monotonic() + DRAIN_NOTICE_S
    while not writer.wait(SIGNAL_POLL_S):
        if on_slow is not None and time.monotonic() >= slow_at:
            on_slow()
            on_slow = None
        if _STATE.signum:
            return _STATE.signum
    return 0


def _stdout_loss(console: Console, name: str, run: _Run) -> IronbirdError | None:
    out = console.stdout
    if not out.lost:
        return None
    tx = run.session.last_tx if run.session is not None else None
    sent = f"; {tx.command} was sent" if name == "send" and tx is not None and tx.went_out else ""
    if name == "send" and run.series is not None:
        sent = f"; {run.series.sent} of {run.series.planned} {term(run.series_command)} sent"
    if out.unavailable:
        summary = f"stdout is closed: {out.lost} line(s) of output could not be shown{sent}"
    else:
        parts = [
            f"{count} {what}"
            for count, what in (
                (out.dropped_total, "dropped while it was not being read"),
                (out.abandoned_total, "abandoned at exit"),
                (out.undelivered_total, "undeliverable"),
            )
            if count
        ]
        cause = f" ({os.strerror(out.error.errno)})" if out.error and out.error.errno else ""
        summary = (
            f"output incomplete: {out.lost} line(s) lost ({', '.join(parts)}){cause}; "
            f"redirect it to a file (> out.txt) or read it faster{sent}"
        )
    return IronbirdError(Code.OUT_LOST, summary)


def _apply_ledger_report(code: int, report: ExitReport) -> int:
    """Fold the ledger's account into the exit code.

    Replies withheld under ``on_full = "refuse_commands"`` are an error (1, above 3, 4, 5 and 6);
    a transmission whose record was never written or was possibly lost is 6, which wins over 4
    and 5 and yields to an error (1, 2), to 3 and to a signal.
    """
    if report.withheld and code in (0, EXIT_TIMEOUT, EXIT_OUTPUT_LOST, EXIT_DAMAGED_INPUT, 6):
        return 1
    if report.unlogged and code in (0, EXIT_OUTPUT_LOST, EXIT_DAMAGED_INPUT):
        return EXIT_UNLOGGED
    return code


def _closing_news(report: ExitReport, closing: ExitReport) -> tuple[Notice, ...]:
    """The exit lines of the final close for a code the earlier account did not already print
    (the close may fail where the last write attempt did not). A code that was shown is not shown
    again with other figures: two lines that disagree on how many records were not written are
    worse than one."""
    seen = {notice.code for notice in report.notices}
    return tuple(notice for notice in closing.notices if notice.code not in seen)


def _report_ledger(report: ExitReport, run: _Run, console: Console, code: int) -> int:
    """Print the ledger's exit lines (and, with ``--verbose``, the unwritten transmission
    records as JSON lines, so their trace survives in the terminal or CI log)."""
    for notice in report.notices:
        console.err(term(notice.line(verbose=run.verbose), 1000, err=True))
    if run.verbose:
        for line in report.unwritten_tx_lines:
            console.err(term(line, 4000, err=True))
    return _apply_ledger_report(code, report)


_OUTCOMES: Final[Mapping[int, str]] = MappingProxyType(
    {
        0: "ok",
        1: "error",
        2: "usage",
        EXIT_TIMEOUT: "count_not_reached",
        EXIT_OUTPUT_LOST: "output_lost",
        EXIT_DAMAGED_INPUT: "input_damaged",
        EXIT_UNLOGGED: "unlogged",
    }
)


def _session_end(code: int) -> dict[str, Any]:
    """The fields of the ledger's closing ``session.end`` record: the exit code and what it
    means, so the end of a session can be read without the terminal it ran in."""
    if code > 128:
        try:
            return {"exit": code, "outcome": "signal", "signal": signal.Signals(code - 128).name}
        except ValueError:
            return {"exit": code, "outcome": "signal"}
    return {"exit": code, "outcome": _OUTCOMES.get(code, "error")}


def _finish(name: str, run: _Run, ledger: Ledger, console: Console, code: int) -> int:
    """Write out everything still queued, close the ledger and return the exit code.

    Runs after :meth:`_SignalState.detach`, so a signal here is only recorded and nothing it
    does can cut a flush or a close in two. A normal end waits for the reader of stdout with no
    deadline, so a slow reader loses nothing; a signal cuts the wait short and the rest is
    abandoned and counted, and every signal ends the waits on a slow disk at once. After a
    signal already ended the run, the drain is bounded by :data:`CLOSE_WAIT_S`. A signal that
    was recorded but not yet announced (it arrived after the command could act on it) is
    announced here. Anything lost on stdout is reported once, ledgered with its counts, and
    turns an exit code of 0 into :data:`EXIT_OUTPUT_LOST`. Repeated signals change nothing:
    the handlers stay in place until the very end, when the default actions come back.
    """
    out, err = console.stdout, console.stderr
    ledger.begin_exit(_signal_since(_STATE.received))  # one bound for every wait on a slow disk
    if run.retention is not None:
        run.retention.finish()  # a scan in flight reports before the account is made
    report = ledger.finish()  # the last write attempt, and the account of what is unwritten
    signum = _STATE.signum
    fresh = _STATE.unannounced()  # a signal that still has to be ledgered

    def waiting() -> None:
        queued = out.queued_lines
        summary = (
            f"stdout is not being read: {queued} line(s) still queued; "
            "waiting for the reader (Ctrl-C quits without them)"
        )
        # A wait, not a failure: nothing is lost unless a signal cuts it short. Ledgered and
        # on disk first, because the wait has no deadline and may end in SIGKILL.
        ledger.record("warning", Code.OUT_WAITING.value, summary=summary, stdout_queued=queued)
        ledger.flush()
        console.err(f"warning {Code.OUT_WAITING.value}: {summary}")

    if not signum and (got := _drain(out, waiting)):
        signum = fresh = got
    out.close()  # bounded when a signal ended things; abandons what is left
    if not signum and (got := _STATE.signum):
        signum = fresh = got
    if fresh:
        code = _record_signal(name, fresh, run, ledger, console)
    loss = _stdout_loss(console, name, run)
    if loss is not None:
        ledger.record_error(
            loss,
            stdout_lost=out.lost,
            stdout_dropped=out.dropped_total,
            stdout_abandoned=out.abandoned_total,
            stdout_undelivered=out.undelivered_total,
            stdout_unavailable=out.unavailable,
        )
        console.err(loss.user_line())
        if code == 0:
            code = EXIT_OUTPUT_LOST
    code = _report_ledger(report, run, console, code)
    if not signum and (got := _drain(err)):
        signum = got
        code = _record_signal(name, got, run, ledger, console)
    err.close()
    if out.reader_gone:
        ledger.record("state", "output.pipe_closed", stream="stdout")
    if err.lost or err.reader_gone:
        ledger.record(
            "state",
            "output.stderr_lost",
            lost=err.lost,
            unavailable=err.unavailable,
            reader_gone=err.reader_gone,
        )
    closing = ledger.close(_session_end(code))
    ledger.set_notifier(None)
    code = _apply_ledger_report(code, closing)  # a sync error at close; the exit says so
    for notice in _closing_news(report, closing):  # and never without its line
        _late_err(ledger, term(notice.line(verbose=run.verbose), 1000, err=True))
    # With the signals blocked, a signal is either seen by this last check and announced, or
    # waits until the default actions are back and then ends the process by that signal.
    with masked():
        if not signum and (got := _STATE.signum):  # arrived while the ledger was closing
            code = _record_signal(name, got, run, ledger, console, direct=True)
            ledger.close()
        _STATE.restore_default()
    return code


_EARLY_PREFIXES: Final = ("IB-CLI-", "IB-FLT-", "IB-EVT-")  # errors of the invocation itself


def _usage_error(
    run: _Run, role: str | None, precheck: Callable[[Session], None] | None
) -> IronbirdError | None:
    """The usage error that ``precheck`` finds in the invocation, else ``None``.

    Only an error of the command line itself (:data:`_EARLY_PREFIXES`) is answered here. The
    check runs on a session with no ledger and no sockets, and any other error - a configuration,
    CCDD or header file that fails to load included - is left to the command, which reports and
    ledgers it like every other failure."""
    if precheck is None or run.config is None:
        return None
    try:
        precheck(
            Session(
                run.config,
                role=role,
                ledger=Ledger(Path("/nonexistent"), enabled=False),
                notify=lambda _notice: None,
            )
        )
    except IronbirdError as exc:
        return exc if exc.code.value.startswith(_EARLY_PREFIXES) else None
    return None


def _shown_replacement(stop: BaseException) -> Exception | None:
    """The failure that ``stop`` (a signal's exception) replaced and that is reported with the
    interruption (see :func:`_report_replaced`), if any."""
    replaced = stop.replaced if isinstance(stop, Interrupted) else None
    if isinstance(replaced, Exception) and not isinstance(replaced, typer.Exit):
        return replaced
    return None


def _report_replaced(stop: BaseException, ledger: Ledger, console: Console, verbose: bool) -> None:
    """Ledger and show the failure that a signal's exception replaced, if it replaced one.

    Only :attr:`~ironbird.sigmask.Interrupted.replaced` counts: the exception that was leaving a
    held scope as the signal was acted on at its end (a cleanup that runs for a failure is
    where a signal lands then). An exception that was being handled on purpose when a signal
    arrived is not one, and neither is anything on the ``__context__`` chain. An
    :class:`IronbirdError` is reported as it is; any other exception as ``IB-INT-001`` with its
    traceback, as it would have been without the signal."""
    replaced = _shown_replacement(stop)
    if replaced is None:
        return
    if isinstance(replaced, IronbirdError):
        error = replaced
    else:
        error = IronbirdError(
            Code.INTERNAL,
            f"unexpected {type(replaced).__name__}: {replaced}",
            details="".join(traceback.format_exception(replaced)),
            cause=replaced,
        )
    ledger.record_error(error)
    _print_error(console, error, verbose)


def _run(
    ctx: typer.Context,
    as_node: str | None,
    verbose: bool,
    body: Body | None,
    name: str,
    *,
    transmits: bool = False,
    offline: OfflineBody | None = None,
    scan: bool = True,
    precheck: Callable[[Session], None] | None = None,
) -> None:
    """Open the ledger, run ``body`` in an event loop, flush everything, exit with its code.

    ``precheck`` validates the invocation against the configuration before anything is opened: a
    error of the command line itself that it raises (``IB-CLI-``, ``IB-FLT-``, ``IB-EVT-``) is
    reported alone, with no ledger, reserve or retention scan opened for it; any other error
    is left to the command, which ledgers it.

    ``transmits`` commands (they put packets on a link) refuse to run without a ledger.
    ``offline`` runs instead of ``body``, synchronously and with no session: it is for commands
    that only read or write files (``ib rec ...``); it does without a configuration that is not
    found, but a configuration that is found and cannot be loaded ends the command with that
    error; a signal still ends it orderly.
    """
    base: Globals = ctx.obj
    glob = Globals(base.config, as_node or base.role, base.verbose or verbose)
    console = Console(sys.stdout, sys.stderr)
    run = _Run(console, glob.verbose)
    # The configuration is read before the ledger opens: its [ledger] table sets the allowances,
    # the reserve and the full-disk policy. A session command reports a bad one from its own
    # body (and ledgers it); an offline command reports one that is found but cannot be loaded
    # before it runs, and does without one that is not found.
    try:
        config_path = find_config(glob.config)
    except IronbirdError as exc:
        run.config_error, run.config_missing = exc, True
    else:
        try:
            run.config = load_config(config_path)
        except IronbirdError as exc:
            run.config_error = exc
    retention_cfg = run.config.retention if run.config is not None else RetentionConfig()
    fs = LEDGER_OPTIONS.get("fs", REAL_FS)
    ledger = Ledger(Path("/nonexistent"), enabled=False)
    code = 1
    try:
        usage = _usage_error(run, glob.role, precheck)
        if usage is not None:  # reported as it is found; the ledger gets it as a short session
            _print_error(console, usage, glob.verbose)
            scan = False  # no reserve and no retention scan for a typo
        try:
            state_dir = default_state_dir()
            notices = Notices(state_dir, fs=fs)
            ledger = Ledger(
                state_dir,
                # found while the command runs: whether anything went out is not this line's to say
                on_failure=lambda exc: (
                    _print_error(console, exc, glob.verbose)
                    if transmits
                    else _print_ledger_unusable(console, exc, glob.verbose, transmits=False)
                ),
                config=run.config.ledger if run.config is not None else None,
                session_class="long" if name in LONG_COMMANDS and usage is None else "short",
                command=name,
                warn_gate=lambda code: notices.allow(
                    code.value, state_dir, retention_cfg.warn_interval_s
                ),
                **LEDGER_OPTIONS,
            )
            ledger.set_notifier(
                lambda notice: console.err(term(notice.line(verbose=glob.verbose), 1000, err=True))
            )
            ledger.open()
            if scan and ledger.enabled:
                recordings = _recording_dir(run.config)
                run.retention = Retention(
                    ledger,
                    retention_cfg,
                    state_dir,
                    recordings,
                    long_session=name in LONG_COMMANDS,
                    notices=notices,
                    fs=fs,
                )
                ledger.add_ticker(run.retention.poll)
                run.retention.start()
            if glob.verbose:  # the `[ledger n=N]` pointers on notices refer to this file
                console.err(f"ledger: {term(str(ledger.path), 1000, err=True)}")
        except IronbirdError as exc:
            _print_ledger_unusable(console, exc, glob.verbose, transmits=transmits)
            if transmits:
                raise typer.Exit(exc.exit_code) from exc
            ledger.disable()
        ledger.record("action", "cli.invoke", command=name, argv=sys.argv[1:])
        main_coro: Coroutine[Any, Any, int] | None = None
        try:
            _check_descriptors()
            checkpoint()  # a signal that came while the ledger opened ends the command here
            if usage is not None:
                ledger.record_error(usage)
                code = usage.exit_code
            elif offline is not None:
                refused = _offline_config_error(run, ledger)
                code = refused if refused is not None else offline(ledger, console, run)
            else:
                assert body is not None
                main_coro = _main(glob, ledger, body, run)
                code = asyncio.run(main_coro)
        except (Interrupted, asyncio.CancelledError) as stop:
            if not _STATE.signum:
                raise
            signum = stop.signum if isinstance(stop, Interrupted) else _STATE.signum
            _report_replaced(stop, ledger, console, glob.verbose)
            code = _record_signal(name, signum, run, ledger, console)
        except IronbirdError as exc:
            ledger.record_error(exc)
            _print_error(console, exc, glob.verbose)
            code = exc.exit_code
        except Exception as exc:
            not_started = (
                main_coro is not None
                and inspect.getcoroutinestate(main_coro) == inspect.CORO_CREATED
            )
            if isinstance(exc, OSError) and not_started:  # the event loop could not be set up
                err: IronbirdError = IronbirdError(
                    Code.SYS_RESOURCE,
                    f"cannot start the event loop: {exc.strerror or exc}; "
                    "raise the limit with 'ulimit -n' or close other files",
                    cause=exc,
                )
            else:
                err = IronbirdError(
                    Code.INTERNAL,
                    f"unexpected {type(exc).__name__}: {exc}",
                    details=traceback.format_exc(),
                    cause=exc,
                )
            ledger.record_error(err)
            _print_error(console, err, glob.verbose)
            code = err.exit_code
        finally:
            if main_coro is not None:
                main_coro.close()  # no "never awaited" warning when the loop never started
    except typer.Exit as leaving:  # a usage or ledger error: _finish may replace its code
        code = leaving.exit_code
    finally:
        _STATE.detach()  # from here a signal is only recorded; _finish announces it
        code = _finish(name, run, ledger, console, code)
    raise typer.Exit(code)


def _offline_config_error(run: _Run, ledger: Ledger) -> int | None:
    """For an offline command: ``None`` when the configuration is usable or there is none to find
    (the tools that only read files do without one); otherwise the error is ledgered and shown
    and its exit code returned, so the command never runs on defaults in place of a configuration
    that is there but cannot be loaded (its ``[ledger]``, ``[export]``, ``[retention]`` and
    ``[recording]`` tables would be ignored without a word)."""
    exc = run.config_error
    if exc is None or run.config_missing:
        return None
    ledger.record_error(exc)
    _print_error(run.console, exc, run.verbose)
    return exc.exit_code


def _exit_for(
    reason: str,
    count: int | None,
    got: int,
    console: Console,
    noun: str,
    timeout: float | None,
) -> int:
    """0 normally; ``EXIT_TIMEOUT`` (with one line saying so) when ``--count`` was asked for and
    the timeout came first."""
    if reason == "timeout" and count is not None and got < count:
        assert timeout is not None, "only a timeout ends a run with the reason 'timeout'"
        console.err(f"timeout: {got} of {count} {noun} in {timeout:g} s (exit {EXIT_TIMEOUT})")
        return EXIT_TIMEOUT
    return 0


async def _run_until(
    consumer: Coroutine[Any, Any, None], timeout: float | None, name: str, run: _Run
) -> str:
    """Run ``consumer`` until it finishes, the timeout passes, or the reader of stdout goes away.

    Returns ``"done"``, ``"timeout"`` or ``"pipe_closed"``. A signal cancels the main task, so it
    arrives here as ``CancelledError`` after the ending is ledgered as ``"signal"``.
    """
    assert run.session is not None
    session = run.session
    if timeout is not None and run.retention is not None:
        run.retention.set_deadline(timeout)  # the projection's horizon is what is left to run
    task = asyncio.ensure_future(consumer)
    pipe = asyncio.ensure_future(run.pipe_closed.wait())
    reason = "signal"
    try:
        await asyncio.wait({task, pipe}, timeout=timeout, return_when=asyncio.FIRST_COMPLETED)
        reason = "done" if task.done() else ("pipe_closed" if pipe.done() else "timeout")
    finally:
        session.ledger.record("state", f"{name}.ending", reason=reason)
        for pending in (task, pipe):
            if not pending.done():
                pending.cancel()
        results = await asyncio.gather(task, pipe, return_exceptions=True)
    outcome = results[0]
    if isinstance(outcome, BaseException) and not isinstance(outcome, asyncio.CancelledError):
        raise outcome
    return reason


def _parse_args(items: list[str] | None) -> dict[str, str]:
    args: dict[str, str] = {}
    for item in items or []:
        key, sep, value = item.partition("=")
        if not sep or not key:
            raise IronbirdError(Code.CLI_USAGE, f"argument {item[:40]!r} must look like name=value")
        if key in args:
            raise IronbirdError(Code.CLI_USAGE, f"argument {key[:40]!r} given more than once")
        args[key] = value
    return args


def _parse_header_values(items: list[str] | None) -> dict[str, int]:
    """``--header FIELD=N`` options as header field values (the codec checks the names)."""
    values: dict[str, int] = {}
    for item in items or []:
        key, sep, text = item.partition("=")
        if not sep or not key:
            raise IronbirdError(Code.CLI_USAGE, f"--header {item[:40]!r} must look like field=N")
        if key in values:
            raise IronbirdError(Code.CLI_USAGE, f"--header {key[:40]!r} given more than once")
        try:
            values[key] = parse_ascii_int(text)
        except ValueError:
            raise IronbirdError(
                Code.CLI_USAGE, f"--header {key[:40]}={text[:40]!r}: the value must be an integer"
            ) from None
    return values


def _parse_sequence(text: str | None) -> int | None:
    """``--sequence N`` as an integer (the codec checks it against the sequence field)."""
    if text is None:
        return None
    try:
        return parse_ascii_int(text)
    except ValueError:
        raise IronbirdError(
            Code.CLI_USAGE, f"--sequence {text[:40]!r}: the value must be an integer"
        ) from None


class _RecordingScope:
    """``--record`` for one command: a recording that lives for the ``async with`` block.

    Entering it stages the capture's frames; ``commit`` (called right after the capture has
    opened, so a wrong argument or a busy port leaves no file) creates the recording and hands
    the staged frames to it; leaving it closes the recording after the capture has closed, so
    the closing records are written on every way out (normal end, ``--duration``, a signal).
    Without a target it does nothing. ``exit_code`` folds a failed recorder into the command's
    exit code (the capture goes on; the command exits 1 at the end).
    """

    def __init__(
        self,
        session: Session,
        run: _Run,
        target: str | None,
        command: str,
        *,
        nodes: Sequence[str],
        routes: Sequence[Route] | None = None,
        split: tuple[int | None, float | None] = (None, None),
    ) -> None:
        self.recorder: Recorder | None = None
        self._run = run
        self._pending: PendingRecording | None = None
        if target is not None and nodes:
            request = RecordRequest(
                None if target == "auto" else Path(target), split[0], split[1], command
            )
            self._pending = PendingRecording(session, request, nodes=nodes, routes=routes or [])

    async def __aenter__(self) -> _RecordingScope:
        if self._pending is not None:
            self._pending.begin()
        return self

    async def commit(self) -> None:
        """Create the recording now (call once the capture is open). A no-op without a target."""
        if self._pending is None:
            return
        self.recorder = self._pending.commit()
        if self._run.retention is not None:
            self._run.retention.add_rate_source(self.recorder.rate_bytes_per_s)
        self._run.console.err(f"recording to {term(str(self.recorder.path), 1000, err=True)}")

    async def __aexit__(self, exc_type: object, exc: BaseException | None, tb: object) -> None:
        pending = self._pending
        if pending is None:
            return
        try:
            stats = await pending.finish(interrupted=isinstance(exc, asyncio.CancelledError))
        except asyncio.CancelledError:
            # A signal while the recording closed: the close still completed (it finishes
            # before a cancellation goes on), so what it wrote is still said.
            if self.recorder is not None:
                self._summarize(self.recorder, self.recorder.stats())
            raise
        if stats is not None and self.recorder is not None:
            self._summarize(self.recorder, stats)

    def _summarize(self, recorder: Recorder, stats: RecorderStats) -> None:
        where = term(str(recorder.path), 1000, err=True)
        size = size_text(stats.file_bytes)
        if recorder.failed is not None:
            self._run.console.err(
                f"recording stopped after {stats.frames} frame(s), {stats.lost_frames} not "
                f"recorded ({size}) in {where}"
            )
        else:
            dropped = f", {stats.overrun_frames} dropped" if stats.overrun_frames else ""
            span = f"{len(recorder.parts)} parts from " if len(recorder.parts) > 1 else ""
            self._run.console.err(
                f"recorded {stats.frames} frame(s) ({size}{dropped}) to {span}{where}"
            )

    def exit_code(self, code: int) -> int:
        failed = self.recorder is not None and self.recorder.failed is not None
        return 1 if failed and code < 128 and code not in (1, 2) else code


# -- commands -----------------------------------------------------------------------------


@app.command()
def nodes(ctx: typer.Context, as_node: AsOption = None, verbose: VerboseOption = False) -> None:
    """List nodes, aliases, links, and which node we act as (also validates all files)."""

    async def body(session: Session, config: SystemConfig, run: _Run) -> int:
        out = run.console.out
        models = session.models()  # loads and validates every CCDD and header profile
        rows = [("NODE", "ALIAS", "MESSAGES", "CCDD / DESCRIPTION")]
        for name, node in config.nodes.items():
            mark = "*" if name == session.node.name else ""
            model = models.get(name)
            count = f"{len(model.commands())} cmd / {len(model.telemetry())} tlm" if model else "-"
            detail = str(node.ccdd) if node.ccdd else node.description or "-"
            rows.append((f"{term(name)}{mark}", term(node.alias), count, term(detail)))
        widths = [max(len(r[i]) for r in rows) for i in range(3)]
        for row in rows:
            out("  ".join(row[i].ljust(widths[i]) for i in range(3)) + "  " + row[3])
        out(f"acting as: {term(session.node.name)} ({term(session.node.alias)})   * = this node")
        if config.links:
            out("links:")
            for link in config.links:
                head = (
                    f"  {term(link.name)}: {term(link.source)} -> {term(link.destination)} "
                    f"{term(link.transport)}"
                )
                if link.serial is not None:
                    out(f"{head}  {term(link.serial.device)} at {link.serial.baud} baud")
                else:
                    out(
                        f"{head}  commands {term(str(link.command_endpoint))}  "
                        f"telemetry {term(str(link.telemetry_endpoint))}"
                    )
        return 0

    _run(ctx, as_node, verbose, body, "nodes")


@app.command()
def find(
    ctx: typer.Context,
    query: Annotated[str, typer.Argument(help="Name, MID (0x...), or words from a description.")],
    limit: Annotated[int, typer.Option(min=1, help="Maximum results.")] = 30,
    as_node: AsOption = None,
    verbose: VerboseOption = False,
) -> None:
    """Find commands/telemetry: exact name or MID, then name substring, then description."""

    async def body(session: Session, config: SystemConfig, run: _Run) -> int:
        if not query.strip():
            raise IronbirdError(
                Code.CLI_USAGE, "find needs text to search for: a name, a MID (0x...) or words"
            )
        matches = session.find(query)
        session.ledger.record("action", "find", query=query, results=len(matches))
        for match in matches[:limit]:
            msg = match.message
            fc = f" fc={msg.function_code}" if msg.function_code is not None else ""
            desc = f"  {term(msg.description, 80)}" if msg.description else ""
            cat = f" cat={msg.category.value}" if msg.kind is MessageKind.TELEMETRY else ""
            run.console.out(
                f"{match.tier:<11} {term(match.node)}  {msg.kind.value:<9} {term(msg.name)}"
                f"  mid=0x{msg.mid:04X}{fc}{cat}{desc}"
            )
        if len(matches) > limit:
            run.console.err(f"{len(matches) - limit} more matches not shown (raise --limit)")
        if not matches:
            run.console.err(f"no match for '{term(query, 40, err=True)}'")
            return 1
        return 0

    _run(ctx, as_node, verbose, body, "find")


def _check_length_delta(delta: int, bits: int, profile: str) -> None:
    """A delta must change the field: not 0 modulo 2^bits, and within +/- (2^bits - 1)."""
    span = 1 << bits
    if delta % span == 0 or abs(delta) >= span:
        raise IronbirdError(
            Code.CLI_USAGE,
            f"--length-delta {delta} "
            f"{'changes nothing' if delta % span == 0 else 'is out of range'}"
            f" for the {bits}-bit length field of profile {profile}; "
            f"use a nonzero value between -{span - 1} and {span - 1}",
        )


@app.command()
def send(
    ctx: typer.Context,
    node: Annotated[str, typer.Argument(help="Target node name or alias.")],
    command: Annotated[str, typer.Argument(help="Command name from the target's CCDD.")],
    args: Annotated[list[str] | None, typer.Argument(help="Arguments as name=value.")] = None,
    link: LinkOption = None,
    bad_checksum: Annotated[
        bool, typer.Option("--bad-checksum", help="Fault injection: corrupt the checksum.")
    ] = False,
    length_delta: Annotated[
        int | None,
        typer.Option("--length-delta", help="Fault injection: add N to the length field."),
    ] = None,
    header: Annotated[
        list[str] | None,
        typer.Option(
            "--header",
            metavar="FIELD=N",
            help="Set an input field of the command header profile for this packet "
            "(repeatable); wins over the command's CCDD header values and the profile default.",
        ),
    ] = None,
    allow_count_mismatch: Annotated[
        bool,
        typer.Option(
            "--allow-count-mismatch",
            help="Fault injection: accept a count or length value that disagrees with the "
            "data of the variable-length field it sizes.",
        ),
    ] = False,
    raw_enum: Annotated[
        bool,
        typer.Option(
            "--raw-enum",
            help="Fault injection: accept an integer outside the field's CCDD enum list for "
            "this invocation (the CCDD key allow_raw does it for every send).",
        ),
    ] = False,
    at: Annotated[
        str | None,
        typer.Option(
            "--at",
            metavar="TIME",
            help="Start at this time: UTC such as 2026-11-04T12:00:00Z (a time with no zone is "
            "UTC, never local) or an offset from now such as +10s. Must be in the future.",
        ),
    ] = None,
    repeat: Annotated[
        int | None,
        typer.Option(
            "--repeat",
            metavar="N",
            help="Send N packets. With --every, a cap on the packets; alone, back to back.",
        ),
    ] = None,
    every: Annotated[
        str | None,
        typer.Option(
            "--every",
            metavar="DURATION",
            help="Send one packet per period (1ms, 250ms, 1.5s, 2m; at least 1ms). Needs "
            "--repeat, --for or --until to end it; the first one reached does.",
        ),
    ] = None,
    until: Annotated[
        str | None,
        typer.Option(
            "--until",
            metavar="TIME",
            help="With --every: stop sending at this time (as --at; a packet is sent only "
            "before it).",
        ),
    ] = None,
    for_: Annotated[
        str | None,
        typer.Option(
            "--for",
            metavar="DURATION",
            help="With --every: stop sending this long after the first packet.",
        ),
    ] = None,
    sequence: Annotated[
        str | None,
        typer.Option(
            "--sequence",
            metavar="N",
            help="Send with sequence count N (within the header's sequence field) and count on "
            "from it: the next send gets N+1. In a series it is the first packet's count. "
            "Without it the count continues from the last send to this node and MID, kept in "
            "the state directory across invocations.",
        ),
    ] = None,
    as_node: AsOption = None,
    verbose: VerboseOption = False,
) -> None:
    """Encode and send one command; print a one-line confirmation.

    A variable-length argument is a list (Entries=1,2,3 or Entries=[1,2,3]), text, or hex for
    bytes; its count or length argument is filled in when left out.

    Send modes: --at starts later, --repeat N sends N packets, --every P with --repeat,
    --for or --until sends periodically (see README, "Send modes"). A series ends with a
    summary of what was sent and skipped and how late the packets were."""
    invoked_wall_ns = time.time_ns()  # what an offset such as +10s counts from

    def check_modes(_: Session) -> None:
        resolve(parse_spec(at, repeat, every, until, for_), invoked_wall_ns, time.time_ns())

    async def body(session: Session, config: SystemConfig, run: _Run) -> int:
        spec = parse_spec(at, repeat, every, until, for_)
        parsed = _parse_args(args)
        header_values = _parse_header_values(header)
        sequence_value = _parse_sequence(sequence)
        tamper: dict[str, int] = {}
        codec = session.codec_for(session.route(node, link_name=link).server.name)
        profile = codec.profile(MessageKind.COMMAND)
        if bad_checksum:
            if profile.checksum_field is None:
                raise IronbirdError(Code.CLI_USAGE, f"profile {profile.name} has no checksum field")
            tamper[profile.checksum_field.name] = 1
        if length_delta is not None:
            if profile.length_field is None:
                raise IronbirdError(Code.CLI_USAGE, f"profile {profile.name} has no length field")
            _check_length_delta(length_delta, profile.length_field.bits, profile.name)
            tamper[profile.length_field.name] = length_delta
        if allow_count_mismatch and not codec.count_field_names(command, MessageKind.COMMAND):
            raise IronbirdError(
                Code.CLI_USAGE,
                f"--allow-count-mismatch needs a command with a count or length field; "
                f"{term(command[:64])} has none",
            )
        raw_values: tuple[tuple[str, int], ...] = ()
        prepared: PreparedPacket | None = None
        if raw_enum or spec.is_series:  # refused now, not at the start time of a series
            prepared = codec.prepare_command(
                command,
                parsed,
                tamper=tamper,
                header=header_values,
                allow_count_mismatch=allow_count_mismatch,
                raw_enum=raw_enum,
                enum_hint=RAW_ENUM_HINT,
            )
            raw_values = prepared.raw_enums
            if sequence_value is not None:
                codec.check_sequence(MessageKind.COMMAND, sequence_value)
        if raw_enum and not raw_values:
            raise IronbirdError(
                Code.CLI_USAGE,
                f"--raw-enum needs an argument outside its field's enum list; every argument "
                f"of {term(command[:64])} is a named value or not an enum field",
            )
        faults = [
            text
            for text in (
                "bad checksum" if bad_checksum else "",
                f"length {length_delta:+d}" if length_delta is not None else "",
                "count/length mismatch allowed" if allow_count_mismatch else "",
                "raw enum value " + _raw_enum_text(raw_values) if raw_values else "",
            )
            if text
        ]
        if spec.is_series:
            assert prepared is not None
            plan = resolve(spec, invoked_wall_ns, time.time_ns())
            return await _send_series(
                session,
                config,
                run,
                plan,
                _SeriesRequest(
                    node=node,
                    command=command,
                    args=parsed,
                    tamper=tamper,
                    header=header_values,
                    link=link,
                    allow_count_mismatch=allow_count_mismatch,
                    raw_enum=raw_enum,
                    raw_values=raw_values,
                    prepared=prepared,
                    sequence=sequence_value,
                ),
                faults=faults,
                show_hex=session_verbose(ctx, verbose),
            )
        sent = await session.send_command(
            node,
            command,
            parsed,
            tamper=tamper,
            link=link,
            header=header_values,
            allow_count_mismatch=allow_count_mismatch,
            raw_enum=raw_enum,
            enum_hint=RAW_ENUM_HINT,
            sequence=sequence_value,
        )
        run.console.out(_sent_line(sent, faults))
        if session_verbose(ctx, verbose):
            run.console.out(f"  hex: {sent.data.hex(' ')}")
        return 0

    _run(ctx, as_node, verbose, body, "send", transmits=True, precheck=check_modes)


def _raw_enum_text(values: Sequence[tuple[str, int]]) -> str:
    """``mode=9, Entries[2]=10 +3 more``: the first few raw enum values of a command."""
    shown = ", ".join(f"{term(n, 40)}={v}" for n, v in values[:RAW_ENUM_SHOWN])
    rest = len(values) - RAW_ENUM_SHOWN
    return shown + (f" +{rest} more" if rest > 0 else "")


def _sent_line(sent: SentCommand, faults: Sequence[str], number: int | None = None) -> str:
    seq_text = "" if sent.sequence is None else f" seq {sent.sequence}"
    nth = "" if number is None else f" #{number}"
    return (
        f"sent{nth} {term(sent.command)} to {term(sent.node)} via "
        f"{term(sent.transport)} {term(sent.endpoint)} "
        f"(mid 0x{sent.mid:04X} fc {sent.function_code}{seq_text}, "
        f"{sent.size} bytes)" + (f" [fault injected: {', '.join(faults)}]" if faults else "")
    )


def _series_plan_text(
    plan: SendPlan, planned: int, command: str, node: str, *, now_wall_ns: int, open_ns: int
) -> str:
    """The one line announcing a series, with the times in UTC, and an ``--at`` the open of
    the link made late."""
    what = f"{planned} x {term(command)} to {term(node)}"
    if plan.every_ns is not None:
        what += f", one every {fmt_ns(plan.every_ns)}"
    elif planned > 1:
        what += ", back to back"
    if plan.start_wall_ns is not None:
        wait = plan.start_wall_ns - now_wall_ns
        if wait >= 0:
            when = f" starting at {iso_utc(plan.start_wall_ns)} UTC (in {fmt_ns(wait)})"
        else:
            when = (
                f" from {iso_utc(plan.start_wall_ns)} UTC, missed by {fmt_ns(-wait)}: the link "
                f"took {fmt_ns(open_ns)} to open"
            )
        if plan.assumed_utc:
            when += "; a time with no zone is read as UTC"
    else:
        when = " starting now"
    return f"sending {what}{when}"


@dataclasses.dataclass(frozen=True, slots=True)
class _SeriesRequest:
    """The command of a series, as typed and checked."""

    node: str
    command: str
    args: Mapping[str, object]
    tamper: Mapping[str, int]
    header: Mapping[str, int]
    link: str | None
    allow_count_mismatch: bool
    raw_enum: bool
    raw_values: tuple[tuple[str, int], ...]
    prepared: PreparedPacket  # encoded and checked once; each packet adds its count and time
    sequence: int | None  # ``--sequence``: the count of the first packet

    def ledger_fields(self) -> dict[str, object]:
        fields: dict[str, object] = {
            "args": dict(self.args),
            "tamper": dict(self.tamper),
            "header": dict(self.header),
            "link": self.link,
            "allow_count_mismatch": self.allow_count_mismatch,
            "raw_enums": [{"field": n, "value": v} for n, v in self.raw_values],
        }
        if self.sequence is not None:
            fields["sequence_set"] = self.sequence  # asked for; each packet's record has its count
        return fields


async def _send_series(
    session: Session,
    config: SystemConfig,
    run: _Run,
    plan: SendPlan,
    req: _SeriesRequest,
    *,
    faults: Sequence[str],
    show_hex: bool,
) -> int:
    """Run a series of sends (see :mod:`ironbird.sendmodes` and :mod:`ironbird.pacer`) and
    report how it went.

    The ledger gets ``send.plan`` first (the arguments, once), each packet's records (see
    :class:`~ironbird.ledger.TxSeries`), and ``send.outcome`` last, however the series ends. A
    send that fails, or a refusal the link reports for any packet of the series (checked within
    :data:`~ironbird.engine.SETTLE_S` of every send, and once after the last), ends the series
    with its coded error (exit 1, after the summary); a signal ends it with the summary and exit
    128+n. The pacer thread is stopped before either is reported, so the count sent is exact.

    The count of each packet is its own: the stream's next count in the state directory
    (:mod:`ironbird.seqstate`), taken as the packet is built, so the counts are unique and
    persistent across processes and invocations. Packets of two processes sending on one stream
    interleave on the wire, each process's in count order. A packet built and not sent (skipped,
    unsent, unconfirmed) has spent its count. ``--sequence`` seats the first packet's count; the
    counts used are in each packet's record and in ``send.outcome``.
    """
    command, node = req.command, req.node
    target = session.series_target(node, link=req.link)
    opening = time.monotonic_ns()
    link = await session.series_link(target)  # the link opens here, before any packet is built
    open_ns = time.monotonic_ns() - opening
    now_wall = time.time_ns()
    # the same refusal as start_grid's, before anything is planned or a count is taken for a
    # window the open closed
    check_open_window(plan, now_wall)
    tally = Tally(planned=plan.planned(plan.start_wall_ns or now_wall))
    run.series, run.series_command = tally, command  # a signal from here on reports the count
    rate = None if plan.every_ns is None else NS_PER_S / plan.every_ns
    # A line per packet for a slow series; a faster one prints progress lines, and under -v a
    # sample of its packets (with the hex), at most SEND_LINE_MAX_RATE a second.
    show_each = (rate is not None and rate <= SEND_LINE_MAX_RATE) or (
        rate is None and tally.planned <= SEND_LINE_MAX_BURST
    )
    sample_gap_s = 1 / SEND_LINE_MAX_RATE
    next_sample = 0.0
    session.ledger.record(
        "action",
        "send.plan",
        node=node,
        command=command,
        request=req.ledger_fields(),
        open_ns=open_ns,
        **plan_fields(plan, tally.planned),
    )
    run.console.err(
        _series_plan_text(plan, tally.planned, command, node, now_wall_ns=now_wall, open_ns=open_ns)
    )
    spin_below_ns = config.send.spin_below_us * 1000
    spins = plan.every_ns is None or plan.every_ns < spin_below_ns
    tally.pacer = {
        "direct": link.direct,
        "spin_below_us": config.send.spin_below_us,
        "spin_ns": SPIN_NS if spins else 0,
    }
    series = TxSeries(session.ledger)
    timed = target.codec.command_carries_time
    loop = asyncio.get_running_loop()
    last: list[SentCommand] = []
    next_status = time.monotonic() + STATUS_INTERVAL_S
    grid: Grid | None = None
    pacer: SeriesPacer[EncodedPacket] | None = None
    check: asyncio.TimerHandle | None = None
    refused: list[IronbirdError] = []  # a refusal found on the loop, the first only

    def wake() -> None:
        if pacer is not None:
            pacer.wake()

    counts = session.series_counts(
        target, req.prepared, seat=req.sequence, wake=wake, per_second=rate, planned=tally.planned
    )
    faults_recorded = False

    def build(number: int, slot: int) -> Built[EncodedPacket] | None:
        nonlocal faults_recorded
        assert grid is not None
        # A packet carries its slot's time (or, built late, the time it was built).
        stamp_ns = max(grid.slot_wall_ns(slot), time.time_ns())
        encoded = session.build_command(target, req.prepared, counts, at_time=stamp_ns / NS_PER_S)
        if encoded is None:  # its count is being taken; the pacer builds again when it is there
            return None
        if not faults_recorded:  # the faults injected are those of the request: ledgered once
            faults_recorded = True
            session.record_send_faults(target.route.server.name, req.prepared)
        return Built(number, slot, encoded.data, encoded)

    def check_refusal() -> None:
        nonlocal check
        check = None
        try:
            link.check()
        except IronbirdError as exc:
            refused[:] = refused or [exc]
            if pacer is not None:
                pacer.abort(exc)

    def progress() -> None:
        nonlocal next_status
        if show_each or time.monotonic() < next_status:
            return
        next_status = time.monotonic() + STATUS_INTERVAL_S
        extra = timing_text(tally, plan.every_ns)
        run.console.err(
            f"progress: sent {tally.sent} of {tally.planned}" + (f", {extra}" if extra else "")
        )

    def note_sent(encoded: EncodedPacket, mono_ns: int) -> SentCommand:
        """Count a packet that left (a SENT report, or one that failed after it left)."""
        tally.count_sent(encoded.sequence, mono_ns)
        sent = session.sent_command(target, encoded)
        last[:] = [sent]
        return sent

    def on_sent(report: Report[EncodedPacket]) -> None:
        nonlocal check, next_sample
        assert report.built is not None and grid is not None
        encoded = report.built.item
        sent_wall = time.time_ns() - (time.monotonic_ns() - report.mono_ns)
        link.sent(encoded.data, sent_wall)
        # A send the stop cut short with the head of the packet on the line: the rest follows
        # from the transport's buffer, and is reported torn (naming the packet) if the line does
        # not take it.
        cut = link.cut is encoded.data
        session.record_series_packet(
            series,
            target,
            encoded,
            result="sent",
            sent=True,
            at_ns=sent_wall,
            **({"cut": True} if cut else {}),
        )
        sent = note_sent(encoded, report.mono_ns)
        tally.send_max_ns = max(tally.send_max_ns, report.took_ns)
        if plan.every_ns is not None and report.took_ns > plan.every_ns:
            tally.overruns += 1
        if tally.sent == 1 and grid.at:
            tally.start_late_ns = report.mono_ns - grid.start_mono
        if report.late_ns is not None and plan.every_ns is not None:
            tally.note_late(report.late_ns)
        line = show_each
        if not line and show_hex and time.monotonic() >= next_sample:
            next_sample = time.monotonic() + sample_gap_s
            line = True
        if line:
            run.console.out(_sent_line(sent, faults, tally.sent))
            if show_hex:
                run.console.out(f"  hex: {sent.data.hex(' ')}")
        if check is None:
            check = loop.call_later(SETTLE_S, check_refusal)
        progress()

    def handle(report: Report[EncodedPacket]) -> BaseException | None:
        built = report.built
        match report.kind:
            case Kind.SENT:
                on_sent(report)
            case Kind.SKIPPED:
                tally.skipped += report.slots
                if report.starved:
                    tally.starved += report.slots
            case Kind.DISCARDED | Kind.UNSENT | Kind.UNCONFIRMED:
                assert built is not None
                result = {
                    Kind.DISCARDED: "skipped",
                    Kind.UNSENT: "unsent",
                    Kind.UNCONFIRMED: "unconfirmed",
                }[report.kind]
                tally.discarded += report.kind is Kind.DISCARDED
                tally.unsent += report.kind is Kind.UNSENT
                tally.unconfirmed += report.kind is Kind.UNCONFIRMED
                session.record_series_packet(series, target, built.item, result=result, sent=False)
            case Kind.ABANDONED:
                assert isinstance(report.error, IronbirdError)
                session.report(report.error, context="pacer")
            case Kind.FAILED:
                assert report.error is not None
                error = link.error(report.error)
                if built is not None:
                    if isinstance(error, IronbirdError):
                        error.details += ("\n" if error.details else "") + (
                            f"packet ({len(built.data)} bytes) hex: {hex_preview(built.data)}"
                        )
                    result = error.code.value if isinstance(error, IronbirdError) else "error"
                    session.record_series_packet(
                        series, target, built.item, result=result, sent=report.went_out
                    )
                    if report.went_out:
                        note_sent(built.item, time.monotonic_ns())
                return error
            case Kind.DONE:
                pass
        return None

    def late_failure(report: Report[EncodedPacket]) -> None:
        """In the abandoned pacer thread: a failure that came too late for the series."""
        assert report.error is not None
        error = link.error(report.error)
        coded = (
            error
            if isinstance(error, IronbirdError)
            else IronbirdError(Code.INTERNAL, f"send failed: {error!r}", cause=error)
        )
        packet = ""
        if report.built is not None:
            packet = f" ({_packet_label(command, report.built.item.sequence)})"
        session.ledger.post(
            "error",
            coded.code.value,
            summary=f"late failure of the abandoned pacer thread{packet}: {coded.summary}",
            details=coded.detail_text(),
            late=True,
        )

    def label() -> str:
        """What the transport names a packet by in its errors (the packet being sent)."""
        flight = pacer.in_flight if pacer is not None else None
        return "" if flight is None else _packet_label(command, flight.item.sequence)

    def send(data: bytes, stop: threading.Event) -> bool:
        return link.send(data, stop, label=label())

    def summary(outcome: str) -> str:
        where = ""
        if last:
            where = (
                f" to {term(last[0].node)} via {term(last[0].transport)} {term(last[0].endpoint)}"
            )
        elapsed = f" in {fmt_ns(tally.elapsed_ns)}" if tally.sent else ""
        extra = timing_text(tally, plan.every_ns)
        return (
            f"{outcome}: sent {tally.sent} of {tally.planned} {term(command)}{where}{elapsed}"
            + (f"; {extra}" if extra else "")
            + (f" [fault injected: {', '.join(faults)}]" if faults else "")
        )

    def finish(outcome: str, **more: Any) -> None:
        if check is not None:
            check.cancel()
        tally.outcome = outcome
        if pacer is not None:
            tally.pacer.update(pacer.facts)
        series.close()
        session.ledger.record(
            "state",
            "send.outcome",
            **outcome_fields(tally, outcome),
            totals=dict(series.totals),
            **more,
        )
        run.console.out(summary(outcome))

    try:
        try:
            during, spent = "ib waited for the start", ""
            if counts is not None:
                await _prime_counts(session, counts, plan)
                during = "ib took its sequence count and waited for the start"
                if req.sequence is not None:
                    spent = (
                        f", but --sequence {req.sequence} is set: the next send counts on from it"
                    )
            grid = await start_grid(plan, SystemClock(), during=during, spent=spent)
            tally.planned = grid.planned
            tally.first_mono_ns = tally.last_mono_ns = grid.start_mono
            waiter = ThreadWaiter(SPIN_NS if spins else 0)
            pacer = SeriesPacer(grid, send, waiter, timed=timed, late=late_failure)
            await pacer.run(build, handle)
            if check is not None:
                check.cancel()
                check = None
            if refused:
                raise refused[0]
            await link.settle()
        finally:
            link.close()
            if counts is not None:
                await counts.aclose()
    except asyncio.CancelledError:
        finish("interrupted")
        raise
    except IronbirdError as exc:
        finish("failed", error=exc.code.value)
        raise
    except Exception:
        finish("failed", error=Code.INTERNAL.value)
        raise
    finish("complete")
    return 0


async def _prime_counts(session: Session, counts: SeriesCounts, plan: SendPlan) -> None:
    """Get the series' first counts ready before its start, in two phases: at launch the files
    are opened and the ceiling raised (a failure there is a warning when the start is far
    enough to try again), and :data:`~ironbird.seqstate.PRIME_TAKE_WITHIN_S` before the start
    ``--sequence`` is seated and the first counts reserved, where a failure is the coded error,
    before anything is sent. The second phase waits no longer than the window of the series
    leaves room for a packet, so a series that is refused for that has seated nothing."""
    start_wall_ns = plan.start_wall_ns
    lead_s = 0.0 if start_wall_ns is None else (start_wall_ns - time.time_ns()) / NS_PER_S
    problem = await counts.prime_open(lead_s)
    if problem is not None:
        session.report(problem, context="series prime", level=Level.WARNING)
    if lead_s > PRIME_TAKE_WITHIN_S:
        assert start_wall_ns is not None
        await wait_for_wall(
            SystemClock(), start_wall_ns - round(PRIME_TAKE_WITHIN_S * NS_PER_S), PRIME_FINE_NS
        )
    within_s: float | None = None
    last_ns = plan.last_start_ns
    if last_ns is not None:
        now_ns = time.time_ns()
        check_open_window(plan, now_ns, "ib waited for the start")
        within_s = (last_ns - now_ns) / NS_PER_S
    await counts.prime_take(within_s)


def _sequence_store(session: Session) -> SequenceStore:
    """The state directory's sequence counts, for ``ib seq``."""
    ledger = session.ledger
    if not ledger.enabled:
        raise IronbirdError(
            Code.LED_DIR,
            "no usable state directory to keep sequence counts in; "
            "set IRONBIRD_STATE_DIR to a writable directory",
        )
    return SequenceStore(
        ledger.directory,
        report=session.report,
        record=lambda event, fields: ledger.record("state", event, **fields),
    )


def _sequence_masks(
    session: Session, config: SystemConfig, stems: Set[str]
) -> dict[tuple[str, str], int]:
    """The sequence field mask of the command and telemetry profile of each configured node in
    ``stems``, by ``(node stem, kind)``. A node whose definitions do not load is left out, its
    counts shown unmasked, with its error as a warning."""
    masks: dict[tuple[str, str], int] = {}
    for name in config.nodes:
        if node_stem(name) not in stems:
            continue
        try:
            codec = session.codec_for(name)
        except IronbirdError as exc:
            session.report(exc, context="seq show", level=Level.WARNING)
            continue
        for kind in (MessageKind.COMMAND, MessageKind.TELEMETRY):
            field = codec.profile(kind).sequence_field
            if field is not None:
                masks[(node_stem(name), kind.value)] = field.mask
    return masks


async def _seq_node(config: SystemConfig, store: SequenceStore, node: str) -> str:
    """The node ``ib seq`` is asked about: a configured one by name or alias, or one that is no
    longer configured, by the name its stored counts have."""
    try:
        return config.resolve(node).name
    except IronbirdError:
        if node_stem(node) == node and any(row[0] == node for row in await store.stored()):
            return node
        raise


def _seq_mid(session: Session, node: str, text: str) -> int:
    """A MID given as a number or as the name of a message of ``node``; only as a number when
    the node is not configured, as there are no definitions to look a name up in."""
    try:
        value = parse_ascii_int(text)
    except ValueError:
        if node not in session.config.nodes:
            raise IronbirdError(
                Code.CLI_USAGE,
                f"MID {text[:40]!r} is not a number, and {node} is not configured, so message "
                f"names cannot be looked up; give the MID as ib seq show {node} lists it (0x1890)",
            ) from None
        msg = session.codec_for(node).model.by_name.get(text)
        if msg is None:
            raise IronbirdError(
                Code.CLI_USAGE,
                f"MID {text[:40]!r} is neither a number nor a message name of {node}",
            ) from None
        return msg.mid
    if not 0 <= value < (1 << 32):
        raise IronbirdError(Code.CLI_USAGE, f"MID {text[:40]!r} is out of range")
    return value


def _seq_row(row: tuple[str, str, int, int] | tuple[str, str, int, int, int]) -> str:
    stem, kind, mid = row[:3]
    return f"{term(stem)} {kind} 0x{mid:04X}"


@seq_app.command("show")
def seq_show(
    ctx: typer.Context,
    node: Annotated[str | None, typer.Argument(help="Only this node (name or alias).")] = None,
    verbose: VerboseOption = False,
) -> None:
    """List the stored sequence counts: per node, kind and MID, the sequence field value the
    next packet gets (with --verbose also the unreduced count and the stored ceiling). Reads
    only: no file is created or changed, an invalid one included."""

    async def body(session: Session, config: SystemConfig, run: _Run) -> int:
        store = _sequence_store(session)
        wanted = await _seq_node(config, store, node) if node is not None else None
        rows = await store.stored()
        if wanted is not None:
            rows = [r for r in rows if r[0] == node_stem(wanted)]
        if not rows:
            run.console.out(
                "no stored sequence counts" + (f" for {term(wanted)}" if wanted else "")
            )
            return 0
        masks = _sequence_masks(session, config, {row[0] for row in rows})
        run.console.out("NODE KIND MID NEXT" + (" COUNT CEILING" if run.verbose else ""))
        for row in rows:
            mask = masks.get((row[0], row[1]))
            shown = str(row[3] & mask) if mask is not None else f"{row[3]} (no profile)"
            extra = f" {row[3]} {row[4]}" if run.verbose else ""
            run.console.out(f"{_seq_row(row)} {shown}{extra}")
        return 0

    _run(ctx, None, verbose, body, "seq.show")


@seq_app.command("reset")
def seq_reset(
    ctx: typer.Context,
    node: Annotated[str | None, typer.Argument(help="Node (name or alias) to reset.")] = None,
    mid: Annotated[
        str | None,
        typer.Argument(help="Only this MID (number or message name); default: all of the node."),
    ] = None,
    all_nodes: Annotated[
        bool, typer.Option("--all", help="Reset the counts of every node and MID.")
    ] = False,
    verbose: VerboseOption = False,
) -> None:
    """Forget stored sequence counts without sending anything: the next send of each starts at 0.

    Give NODE and MID, NODE alone, or --all; with none of them nothing is reset."""
    if all_nodes and node is not None:
        raise typer.BadParameter("--all takes no NODE or MID")
    if not all_nodes and node is None:
        raise typer.BadParameter("say what to reset: NODE MID, NODE, or --all")

    async def body(session: Session, config: SystemConfig, run: _Run) -> int:
        store = _sequence_store(session)
        target = await _seq_node(config, store, node) if node is not None else None
        wanted = _seq_mid(session, target, mid) if target is not None and mid is not None else None
        gone = await store.forget(target, wanted)
        session.ledger.record(
            "action",
            "seq.reset",
            node=target,
            mid=wanted,
            removed=[
                {"node": stem, "kind": kind, "mid": m, "next": mark} for stem, kind, m, mark in gone
            ],
        )
        for row in gone:
            run.console.out(f"reset {_seq_row(row)} (was next {row[3]})")
        what = (
            "everything"
            if target is None
            else f"{term(target)}" + (f" 0x{wanted:04X}" if wanted is not None else "")
        )
        if not gone:
            run.console.out(f"no stored sequence count for {what}; nothing reset")
        return 0

    _run(ctx, None, verbose, body, "seq.reset")


def session_verbose(ctx: typer.Context, local: bool) -> bool:
    base: Globals = ctx.obj
    return base.verbose or local


def _parse_mids(
    session: Session, node: str, items: list[str] | None, link: str | None
) -> frozenset[int] | None:
    """Resolve ``--mid`` values (number or message name) against the node's CCDD."""
    if not items:
        return None
    route = session.route(node, link_name=link)
    codec = session.codec_for(route.server.name)
    kind = MessageKind.TELEMETRY if route.side is Side.COMMANDER else MessageKind.COMMAND
    bits = codec.profile(kind).mid_bits
    mids: set[int] = set()
    for item in items:
        try:
            value = parse_ascii_int(item)
        except ValueError:
            msg = codec.model.by_name.get(item)
            if msg is None or msg.kind is not kind:
                raise IronbirdError(
                    Code.CLI_USAGE,
                    f"--mid {item[:40]!r} is neither a number nor a {kind.value} name of "
                    f"{route.server.name}",
                ) from None
            mids.add(msg.mid)
            continue
        if not 0 <= value < (1 << bits):
            raise IronbirdError(
                Code.CLI_USAGE, f"--mid {item[:40]!r} does not fit a {bits}-bit message ID"
            )
        if not codec.is_known_mid(kind, value):
            raise IronbirdError(
                Code.CLI_USAGE,
                f"--mid {item[:40]!r}: no {kind.value} with that MID in the CCDD of "
                f"{route.server.name} (see: ib find)",
            )
        mids.add(value)
    return frozenset(mids)


@app.command()
def listen(
    ctx: typer.Context,
    node: Annotated[str, typer.Argument(help="Peer node to listen to.")],
    mid: Annotated[
        list[str] | None, typer.Option("--mid", help="Only these MIDs (number or name).")
    ] = None,
    where: ListenWhereOption = None,
    fmt: Annotated[Format, typer.Option("--format", help="Output format.")] = Format.LINE,
    count: CountOption = None,
    timeout: TimeoutOption = None,
    link: LinkOption = None,
    record: RecordOption = None,
    as_node: AsOption = None,
    verbose: VerboseOption = False,
) -> None:
    """Decode and print incoming packets (telemetry as ground; commands as a flight node)."""

    async def body(session: Session, config: SystemConfig, run: _Run) -> int:
        route = session.route(node, link_name=link) if record is not None else None
        async with _RecordingScope(
            session,
            run,
            record,
            "listen",
            nodes=[route.server.name] if route is not None else [],
            routes=[route] if route is not None else [],
        ) as scope:
            code = await listen_body(session, config, run, scope)
        return scope.exit_code(code)

    async def listen_body(
        session: Session, config: SystemConfig, run: _Run, scope: _RecordingScope
    ) -> int:
        io = run.console
        mids = _parse_mids(session, node, mid, link)
        listener = await session.listen(node, mids=mids, link=link, where=where)
        io.err(render.listen_banner(node, listener.local_address, listener.device))
        shown = 0
        show_hex = session_verbose(ctx, verbose)

        async def consume() -> None:
            nonlocal shown
            async for rx in listener:
                node, time_ns = rx.frame.stream.node, rx.frame.time_ns
                if fmt is Format.JSON:
                    io.out(json.dumps(render.record(node, time_ns, rx.packet)))
                else:
                    io.out(render.line(node, time_ns, rx.packet))
                if show_hex:
                    io.err(
                        f"  from {term(rx.frame.source, err=True)} size {rx.packet.size} hex: "
                        f"{hex_preview(rx.frame.data, rx.frame.orig_len)}"
                    )
                shown += 1
                if count is not None and shown >= count:
                    return

        try:
            await scope.commit()
            reason = await _run_until(consume(), timeout, "listen", run)
        finally:
            await listener.close()
        return _exit_for(reason, count, shown, io, "packets", timeout)

    def check(session: Session) -> None:
        mids = _parse_mids(session, node, mid, link)
        session.plan_listen(node, mids=mids, link=link, where=where)

    _run(ctx, as_node, verbose, body, "listen", precheck=check)


@app.command()
def events(
    ctx: typer.Context,
    node: Annotated[
        list[str] | None,
        typer.Option("--node", help="Only this node's events; repeat for several (default: all)."),
    ] = None,
    min_type: Annotated[
        str | None,
        typer.Option(
            "--min-type",
            callback=_check_min_type,
            metavar="TYPE",
            help=(
                "Hide events below this type: debug, info (or information), warning (or warn), "
                "error, critical; any case."
            ),
        ),
    ] = None,
    where: WhereOption = None,
    fmt: Annotated[Format, typer.Option("--format", help="Output format.")] = Format.LINE,
    count: Annotated[
        int | None, typer.Option("--count", min=1, help="Stop after N events.")
    ] = None,
    timeout: TimeoutOption = None,
    record: RecordOption = None,
    as_node: AsOption = None,
    verbose: VerboseOption = False,
) -> None:
    """Listen on every telemetry link of all (or selected) nodes and print only events."""

    async def body(session: Session, config: SystemConfig, run: _Run) -> int:
        routes = session.event_routes(node) if record is not None else []
        async with _RecordingScope(
            session,
            run,
            record,
            "events",
            nodes=sorted({r.server.name for r in routes}),
            routes=routes,
        ) as scope:
            code = await events_body(session, config, run, scope)
        return scope.exit_code(code)

    async def events_body(
        session: Session, config: SystemConfig, run: _Run, scope: _RecordingScope
    ) -> int:
        io = run.console
        stream = await session.events(
            node,
            min_severity=SEVERITY_LABELS[min_type.upper()] if min_type is not None else None,
            where=where,
        )
        io.err(render.events_banner(stream.endpoints))
        shown = 0

        async def consume() -> None:
            nonlocal shown
            async for event in stream:
                if fmt is Format.JSON:
                    io.out(json.dumps(render.event_record(event)))
                else:
                    io.out(render.event_line(event))
                shown += 1
                if count is not None and shown >= count:
                    return

        try:
            await scope.commit()
            reason = await _run_until(consume(), timeout, "events", run)
        finally:
            await stream.close()
        return _exit_for(reason, count, shown, io, "events", timeout)

    def check(session: Session) -> None:
        session.plan_events(node, where=where)

    _run(ctx, as_node, verbose, body, "events", precheck=check)


@app.command()
def respond(
    ctx: typer.Context,
    peer: Annotated[str | None, typer.Option("--peer", help="Commanding node to answer.")] = None,
    count: CountOption = None,
    timeout: TimeoutOption = None,
    link: LinkOption = None,
    record: RecordOption = None,
    as_node: AsOption = None,
    verbose: VerboseOption = False,
) -> None:
    """Act as a flight-side node: decode commands, answer with configured telemetry."""

    async def body(session: Session, config: SystemConfig, run: _Run) -> int:
        route = session.respond_route(peer=peer, link=link) if record is not None else None
        async with _RecordingScope(
            session,
            run,
            record,
            "respond",
            nodes=[route.server.name] if route is not None else [],
            routes=[route] if route is not None else [],
        ) as scope:
            code = await respond_body(session, config, run, scope)
        return scope.exit_code(code)

    async def respond_body(
        session: Session, config: SystemConfig, run: _Run, scope: _RecordingScope
    ) -> int:
        io = run.console
        responder = await session.respond(peer=peer, link=link)
        io.err(render.respond_banner(session.node.name, responder.local_address, responder.device))
        handled = 0

        async def consume() -> None:
            nonlocal handled
            async for event in responder:
                handled += 1
                if event.command is not None:
                    io.out(
                        render.respond_line(
                            session.node.name,
                            event.command.message.name,
                            event.command.header.sequence,
                            event.reply.message.name if event.reply else None,
                        )
                    )
                if count is not None and handled >= count:
                    return

        try:
            await scope.commit()
            reason = await _run_until(consume(), timeout, "respond", run)
        finally:
            await responder.close()
        return _exit_for(reason, count, handled, io, "commands", timeout)

    _run(ctx, as_node, verbose, body, "respond", transmits=True)


# -- record and the recording tools -------------------------------------------------------------


async def _status_loop(recorder: Recorder, console: Console) -> None:
    """One status line on stderr every :data:`STATUS_INTERVAL_S` (frames, bytes, rate, drops)."""
    last_time, last_frames = time.monotonic(), 0
    while True:
        await asyncio.sleep(STATUS_INTERVAL_S)
        stats, now = recorder.stats(), time.monotonic()
        rate = (stats.frames - last_frames) / max(now - last_time, 1e-9)
        last_time, last_frames = now, stats.frames
        dropped = stats.overrun_frames + stats.not_recorded_frames
        console.err(
            f"recording: {stats.frames} frames, {size_text(stats.file_bytes)}, "
            f"{rate:.0f} frames/s, {dropped} dropped"
        )


async def _close_when_failed(recorder: Recorder, capture: Any) -> None:
    """A recorder that stopped (a failed write) ends ``ib record`` at once."""
    assert recorder.failed_event is not None
    await recorder.failed_event.wait()
    await capture.close()


@app.command()
def record(
    ctx: typer.Context,
    nodes: Annotated[
        list[str] | None,
        typer.Argument(help="Record only the links to these nodes (default: all links)."),
    ] = None,
    link: LinkOption = None,
    output: Annotated[
        Path | None,
        typer.Option("-o", "--output", help="Recording file (default: the recording directory)."),
    ] = None,
    duration: Annotated[
        float | None,
        typer.Option(
            "--duration",
            callback=_check_timeout,
            help="Stop after this many seconds (a normal end, exit 0).",
        ),
    ] = None,
    count: Annotated[
        int | None, typer.Option("--count", min=1, help="Stop after at least N frames.")
    ] = None,
    split: Annotated[
        str | None,
        typer.Option("--split", help="Start a new part at this size (1GiB) or age (1h)."),
    ] = None,
    quiet: Annotated[bool, typer.Option("--quiet", help="No status line every 5 seconds.")] = False,
    as_node: AsOption = None,
    verbose: VerboseOption = False,
) -> None:
    """Capture all (or the selected) links of this node into a recording, decoding nothing."""

    async def body(session: Session, config: SystemConfig, run: _Run) -> int:
        io = run.console
        parts = parse_split(split) if split is not None else (None, None)
        routes = session.record_routes(nodes, link_name=link)
        scope = _RecordingScope(
            session,
            run,
            str(output) if output is not None else "auto",
            "record",
            nodes=sorted({r.server.name for r in routes}),
            routes=routes,
            split=parts,
        )
        async with scope:
            capture = await session.capture(routes, consumer=RECORDER)
            try:
                await scope.commit()
            except BaseException:
                await capture.close()
                raise
            recorder = scope.recorder
            assert recorder is not None
            helpers = [asyncio.ensure_future(_close_when_failed(recorder, capture))]
            if not quiet:
                helpers.append(asyncio.ensure_future(_status_loop(recorder, io)))
            try:
                where = ", ".join(term(s.endpoint, 200, err=True) for s in capture.streams)
                io.err(f"recording: listening on {where}")

                async def consume() -> None:
                    while True:
                        if not await capture.next_batch():
                            return
                        if count is not None and recorder.frames >= count:
                            return

                await _run_until(consume(), duration, "record", run)
            finally:
                for helper in helpers:
                    helper.cancel()
                await asyncio.gather(*helpers, return_exceptions=True)
                await capture.close()
                held = capture.stats()
                session.ledger.record(
                    "state",
                    "record.capture",
                    offered=held.frames,
                    queue_not_shown=held.not_shown,
                    queue_peak_bytes=held.peak_bytes,
                    unread=held.unread,
                )
        return scope.exit_code(0)

    _run(ctx, as_node, verbose, body, "record")


def _rec_failure(ledger: Ledger, console: Console, run: _Run, exc: IronbirdError) -> int:
    ledger.record_error(exc)
    _print_error(console, exc, run.verbose)
    return exc.exit_code


def _damage_lines(report: rec_inspect.Report, *, verbose: bool = False) -> list[str]:
    """The problems ``rec check`` reports: all the damage in one line (``verbose`` lists the
    stretches kept; the ledger has the same detail), then findings and unexplained holes."""
    lines: list[str] = []
    live = report.status == "recording"  # a writer holds it: an end without a trailer is not damage
    if report.damage_total and live:
        lines.append(
            f"info {Code.REC_TORN.value}: the recording is still being written, so its last "
            "record may be incomplete for now; check it again after it closes"
        )
    elif report.damage_total:
        code = Code.REC_DAMAGED if report.mid_file_damage else Code.REC_TORN
        severity = "error" if report.mid_file_damage else "warning"
        next_step = (
            "read past it with --skip-damage (replay, export) or copy the valid part with "
            "'ib rec repair'"
            if report.mid_file_damage
            else "'ib rec repair' makes a clean copy"
        )
        lines.append(f"{severity} {code.value}: {damage_summary(report)}; {next_step}")
        if verbose and report.damage_total > 1:
            lines += [f"  {d.offset}+{d.span}: {d.reason}" for d in report.damage]
    for finding in report.findings:
        lines.append(f"error {Code.REC_DAMAGED.value}: {finding}")
    if len(report.holes) == 1:
        first, last = report.holes[0]
        lines.append(
            f"error {Code.REC_DAMAGED.value}: sequence {first}..{last} is missing and no GAP "
            "record explains it"
        )
    elif report.holes:
        first, last = report.holes[0]
        lines.append(
            f"error {Code.REC_DAMAGED.value}: {report.hole_frames} frame(s) are missing in "
            f"sequence holes no GAP record explains, the first {first}..{last}"
        )
    if report.trailer is None and not report.damage:
        lines.append(
            f"info {Code.REC_TORN.value}: the recording is still being written; check it again "
            "after it closes"
            if live
            else f"warning {Code.REC_TORN.value}: the recording ends without a trailer (not closed "
            "cleanly); every record before the end is readable; 'ib rec repair' makes a clean copy"
        )
    return lines


@rec_app.command("info")
def rec_info(
    ctx: typer.Context,
    file: Annotated[Path, typer.Argument(help="The recording.")],
    fmt: Annotated[Format, typer.Option("--format", help="Output format.")] = Format.LINE,
    verbose: VerboseOption = False,
) -> None:
    """Summarise a recording: session, streams, per-MID counts, gaps, clean or torn."""

    def work(ledger: Ledger, console: Console, run: _Run) -> int:
        try:
            report = rec_inspect.info(file)
        except IronbirdError as exc:
            return _rec_failure(ledger, console, run, exc)
        ledger.record(
            "action",
            "rec.info",
            file=file,
            status=report.status,
            frames=report.frames,
            source=report.source,
        )
        if fmt is Format.JSON:
            console.out(info_json(report))
        else:
            for line in info_lines(report):
                console.out(line)
        if report.source == "scan" and report.index != "ok":
            fix = (
                ""  # a recording being written has no index yet
                if report.status == "recording"
                else " ('ib rec repair' writes a fresh index)"
            )
            _coded_line(
                ledger,
                console,
                Level.INFO,
                Code.REC_INDEX,
                f"no usable index ({report.index_note}); every record was read instead{fix}",
            )
        return 0

    _run(ctx, None, verbose, None, "rec.info", offline=work)


@rec_app.command("check")
def rec_check(
    ctx: typer.Context,
    file: Annotated[Path, typer.Argument(help="The recording.")],
    strict: Annotated[
        bool, typer.Option("--strict", help="A recording not closed cleanly also fails (exit 1).")
    ] = False,
    verbose: VerboseOption = False,
) -> None:
    """Read every record, check every CRC and rule; exit 1 if the file is damaged."""

    def work(ledger: Ledger, console: Console, run: _Run) -> int:
        try:
            report = rec_inspect.scan(file)
        except IronbirdError as exc:
            return _rec_failure(ledger, console, run, exc)
        unclosed = report.status in ("torn", "unclosed", "recording")
        bad = bool(report.mid_file_damage or report.findings_total or report.hole_frames)
        failed = bad or (strict and unclosed)
        ledger.record(
            "action",
            "rec.check",
            file=file,
            status=report.status,
            frames=report.frames,
            damage_total=report.damage_total,
            damage_bytes=report.damage_bytes,
            damage=[f"{d.offset}+{d.span}: {d.reason}" for d in report.damage],
            findings=report.findings_total,
            holes=report.hole_frames,
            ok=not failed,
        )
        console.out(
            f"{term(str(file), 400)}: {report.status}, {report.frames} frame(s) in "
            f"{report.chunks} chunk(s), {report.gap_total} gap record(s)"
        )
        for line in _damage_lines(report, verbose=run.verbose):
            console.err(term(line, 1000, err=True))
        if report.index != "ok" and report.trailer is not None:
            _coded_line(
                ledger,
                console,
                Level.INFO,
                Code.REC_INDEX,
                f"the index is unusable ({report.index_note}); 'ib rec repair' writes a fresh one",
            )
        return 1 if failed else 0

    _run(ctx, None, verbose, None, "rec.check", offline=work)


@rec_app.command("repair")
def rec_repair(
    ctx: typer.Context,
    source: Annotated[Path, typer.Argument(metavar="IN", help="The damaged recording.")],
    output: Annotated[Path, typer.Argument(metavar="OUT", help="The repaired copy to create.")],
    force: Annotated[
        bool, typer.Option("--force", help="Replace OUT if it exists (never IN itself).")
    ] = False,
    verbose: VerboseOption = False,
) -> None:
    """Copy the valid prefix of IN plus a fresh index and trailer to a new file OUT."""

    def work(ledger: Ledger, console: Console, run: _Run) -> int:
        # Begun by the publish of the repaired file and released as this block ends, after the
        # repair is recorded and reported (as for ib export).
        with Hold() as hold:
            return work_holding(ledger, console, run, hold)

    def work_holding(ledger: Ledger, console: Console, run: _Run, hold: Hold) -> int:
        ledger.record("action", "rec.repair.start", source=source, output=output, force=force)
        try:
            result = rec_inspect.repair(source, output, force=force, hold=hold)
        except IronbirdError as exc:
            return _rec_failure(ledger, console, run, exc)
        # a signal acted on from here finds the repaired file whole; the notice says so
        named = term(str(result.output), 300, err=True)
        run.wrote = f"the repaired recording was written to {named}"
        ledger.record(
            "action",
            "rec.repair.done",
            source=source,
            output=output,
            frames=result.frames,
            bytes_kept=result.bytes_copied,
            bytes_dropped=result.dropped_bytes,
            damage=result.damage.reason if result.damage else None,
            frames_beyond_damage=result.frames_beyond,
        )
        partial = result.frames_beyond > 0  # valid frames exist that the copy does not hold
        console.out(
            f"{'partial repair' if partial else 'repaired'} {term(str(source), 400)} -> "
            f"{term(str(result.output), 400)}: kept {result.frames} frame(s)"
            + (
                f", {result.frames_beyond} more valid frame(s) are only in the original"
                if partial
                else ""
            )
            + f", {size_text(result.size)}; the original is unchanged"
        )
        if result.sync_warning is not None:
            warning = (
                f"the directory of {term(str(result.output), 400, err=True)} could not be synced "
                f"({term(result.sync_warning, 200, err=True)}); the repaired file exists, but its "
                "name may not survive a power loss"
            )
            sync_warning = IronbirdError(Code.REC_DIRSYNC, warning)
            ledger.record_error(sync_warning, output=result.output)
            console.err(sync_warning.user_line())
        if result.leftover is not None:
            left = IronbirdError(
                Code.REC_LEFTOVER,
                f"the repaired file {term(str(result.output), 400, err=True)} was written, but "
                f"the temporary file {term(result.leftover, 200, err=True)} beside it could not "
                "be removed; remove it by hand",
            )
            ledger.record_error(left, output=result.output)
            console.err(left.user_line())
        damage = result.damage
        if damage is None:
            return 0
        error = damage.to_error()
        console.err(
            f"{'warning' if damage.torn else 'error'} {error.code.value}: "
            f"{term(error.summary, 600, err=True)}; {result.dropped_bytes} byte(s) were not copied"
        )
        if result.frames_beyond:
            left = IronbirdError(
                Code.REC_UNCOPIED,
                f"{result.frames_beyond} valid frame(s) after the damage are in the original "
                "only; read them with 'ib replay --skip-damage "
                f"{term(shlex.quote(str(source)), 200, err=True)}'",
            )
            ledger.record_error(left, source=source, frames=result.frames_beyond)
            console.err(left.user_line())
        return 0 if damage.torn else EXIT_DAMAGED_INPUT

    _run(ctx, None, verbose, None, "rec.repair", offline=work)


# -- retention: prune ---------------------------------------------------------------------------

OlderThanOption = Annotated[
    str | None,
    typer.Option(
        "--older-than", help="Delete sessions older than this (default: retention.max_age)."
    ),
]
UntilUnderOption = Annotated[
    str | None,
    typer.Option(
        "--until-under",
        help="Also delete the oldest sessions until this directory is at or under this size.",
    ),
]
KeepOption = Annotated[
    str | None,
    typer.Option("--keep", help="Keep this many recent sessions (default: retention.keep_recent)."),
]
DryRunOption = Annotated[bool, typer.Option("--dry-run", help="List what would be deleted.")]
YesOption = Annotated[
    bool, typer.Option("--yes", help="Confirm the deletion without asking (needed in scripts).")
]


def _prune_command(
    ctx: typer.Context,
    kind: str,
    older_than: str | None,
    until_under: str | None,
    keep: str | None,
    dry_run: bool,
    yes: bool,
    fmt: Format,
    verbose: bool,
) -> None:
    def work(ledger: Ledger, console: Console, run: _Run) -> int:
        try:
            flags = prunecmd.parse_flags(
                older_than, until_under, keep, dry_run=dry_run, yes=yes, fmt_json=fmt is Format.JSON
            )
        except IronbirdError as exc:
            ledger.record_error(exc)
            _print_error(console, exc, run.verbose)
            return exc.exit_code
        return prunecmd.work(
            kind,
            flags,
            run.config,
            ledger,
            console,
            verbose=run.verbose,
            fs=LEDGER_OPTIONS.get("fs", REAL_FS),
        )

    _run(ctx, None, verbose, None, f"{kind}.prune", offline=work, scan=False)


@ledger_app.command("prune")
def ledger_prune(
    ctx: typer.Context,
    older_than: OlderThanOption = None,
    until_under: UntilUnderOption = None,
    keep: KeepOption = None,
    dry_run: DryRunOption = False,
    yes: YesOption = False,
    fmt: Annotated[Format, typer.Option("--format", help="Output format.")] = Format.LINE,
    verbose: VerboseOption = False,
) -> None:
    """List old ledger sessions and delete them after confirmation (never one still in use)."""
    _prune_command(ctx, "ledger", older_than, until_under, keep, dry_run, yes, fmt, verbose)


@rec_app.command("prune")
def rec_prune(
    ctx: typer.Context,
    older_than: OlderThanOption = None,
    until_under: UntilUnderOption = None,
    keep: KeepOption = None,
    dry_run: DryRunOption = False,
    yes: YesOption = False,
    fmt: Annotated[Format, typer.Option("--format", help="Output format.")] = Format.LINE,
    verbose: VerboseOption = False,
) -> None:
    """List old recordings and delete them after confirmation (never one being written)."""
    _prune_command(ctx, "recording", older_than, until_under, keep, dry_run, yes, fmt, verbose)


# -- replay -------------------------------------------------------------------------------------

MAX_DAMAGE_SHOWN: Final = 3  # damage lines printed by one replay; the summary counts the rest
MAX_DAMAGE_LEDGERED: Final = 100
REPLAY_OUTPUT_POLL_S: Final = 0.05


def _config_for_defs(glob: Globals) -> SystemConfig:
    return load_config(find_config(glob.config))


_REPLAY_DEFS_RECORDS: Final = (
    "replay.no_definitions",
    "replay.defs_compare_skipped",
    "replay.defs_differ",
)
_EXPORT_DEFS_RECORDS: Final = (
    "export.no_definitions",
    "export.defs_compare_skipped",
    "export.defs_differ",
)


def _replay_definitions(
    glob: Globals,
    replay: Replay,
    defs: DefsSource,
    needed: bool,
    lenient: bool,
    ledger: Ledger,
    console: Console,
    *,
    command: str = "replay",
    records: tuple[str, str, str] = _REPLAY_DEFS_RECORDS,
    config: SystemConfig | None = None,
    undecoded_ok: bool = False,
) -> tuple[dict[str, Codec], dict[str, str] | None, IronbirdError | None]:
    """The codecs frames are decoded with, the node aliases a filter may use, and why there are
    no codecs when ``lenient`` let that pass.

    ``--defs recording`` (the default) builds them from the definitions the recording embeds
    (``IB-REC-009`` when they cannot be used) and says once, as information, when the current
    configuration's files differ; ``--defs config`` uses the configuration's files with the
    recording's packet cap. Nothing is built when ``needed`` is false (hex output, no filter);
    ``lenient`` (hex output) carries on without codecs when they cannot be had. ``config`` is the
    configuration ``--defs config`` uses when the caller has loaded it already. With
    ``undecoded_ok`` (a read that skips damage), definitions that damage took do not end the
    command: the frames are shown undecoded, with one line that says why."""
    if not needed:
        return {}, None, None
    try:
        if defs is DefsSource.CONFIG:
            config = config if config is not None else _config_for_defs(glob)
            codecs = config_codecs(config, replay.nodes, replay.max_packet_bytes, command)
            lost = lost_definitions(replay.head, replay.nodes, replay.meta.data)
            if lost:
                console.err(
                    f"info {Code.REC_DEFS.value}: the recording's embedded definitions are "
                    f"damaged; decoding with {term(str(config.path), 200, err=True)} "
                    "(--defs config)"
                )
                ledger.record("state", records[2], lost=lost[:64], config=str(config.path))
            return codecs, {n.alias: n.name for n in config.nodes.values()}, None
        codecs = embedded_codecs(
            replay.parts[0],
            replay.head,
            replay.nodes,
            replay.meta.data,
            replay.max_packet_bytes,
            REPLAY_HINT if command == "replay" else EXPORT_HINT,
        )
    except IronbirdError as exc:
        lost = lost_definitions(replay.head, replay.nodes, replay.meta.data)
        salvage = undecoded_ok and exc.code is Code.REC_DEFS and bool(lost)
        if not lenient and not salvage:
            raise
        ledger.record("state", records[0], code=exc.code.value, summary=exc.summary, lost=lost[:64])
        if salvage and not lenient:
            console.err(
                f"warning {Code.REC_DEFS.value}: damage took the recording's embedded "
                "definitions, so its frames are shown undecoded (hex); "
                "--defs config decodes them with the current configuration"
            )
        return {}, None, exc
    try:
        current = load_config(find_config(glob.config))
    except IronbirdError as exc:
        # No configuration to compare with is the normal case on a machine that only reads
        # recordings; it is in the ledger, not the user's way.
        ledger.record("state", records[1], code=exc.code.value)
        return codecs, None, None
    differing = differences_from_config(replay.head, current)
    if differing:
        shown = ", ".join(differing[:6]) + (", ..." if len(differing) > 6 else "")
        console.err(
            f"info {Code.REC_DEFS.value}: the recording's definitions differ from the current "
            f"configuration ({term(shown, 300, err=True)}); decoding with the recording's "
            "(--defs config uses the current ones)"
        )
        ledger.record("state", records[2], differing=differing[:64])
    return codecs, None, None


def _damage_reporter(
    ledger: Ledger, console: Console, *, skip_damage: bool, command: str = "replay"
) -> Callable[[Damage, Path], None]:
    """The ``on_damage`` of a read of a recording: at most :data:`MAX_DAMAGE_SHOWN` lines, the
    first :data:`MAX_DAMAGE_LEDGERED` in the ledger; the stop record carries the total."""
    damage_shown = 0

    def on_damage(damage: Damage, path: Path) -> None:
        nonlocal damage_shown
        error = damage.to_error()
        where_ = f"{term(path.name, 200, err=True)}: "
        damage_shown += 1
        if damage_shown <= MAX_DAMAGE_LEDGERED:  # the stop record carries the total
            if damage.torn:
                ledger.record("warning", error.code.value, summary=error.summary, file=path)
            else:
                ledger.record_error(error, file=path)
        if damage_shown <= MAX_DAMAGE_SHOWN:
            kind = "warning" if damage.torn else "error"
            hint = (
                ""
                if damage.torn or skip_damage
                else f"; {command} stopped there (--skip-damage resumes after it)"
            )
            console.err(
                f"{kind} {error.code.value}: {where_}{term(error.summary, 600, err=True)}{hint}"
            )
        elif damage_shown == MAX_DAMAGE_SHOWN + 1:
            console.err("further damage is counted in the summary and the ledger")

    return on_damage


def _note_reporter(ledger: Ledger, console: Console, record: str) -> Callable[[Code, str], None]:
    def on_note(code: Code, text: str) -> None:
        console.err(f"info {code.value}: {term(text, 400, err=True)}")
        ledger.record("state", record, code=code.value, text=text)

    return on_note


def _report_missing_parts(replay: Replay, ledger: Ledger, console: Console) -> None:
    numbers = replay.stats.missing_parts
    if not numbers:
        return
    listed = ", ".join(str(n) for n in numbers[:8]) + (", ..." if len(numbers) > 8 else "")
    miss = IronbirdError(
        Code.REC_DAMAGED,
        f"{'part' if len(numbers) == 1 else 'parts'} {listed} of the split recording "
        f"{'is' if len(numbers) == 1 else 'are'} missing"
        f"{f' ({len(numbers)} in all)' if len(numbers) > 1 else ''}; "
        f"{'its frames are' if len(numbers) == 1 else 'their frames are'} not in the output",
    )
    ledger.record_error(miss, parts=numbers[:64])
    console.err(miss.user_line())


def _report_unclosed(replay: Replay, ledger: Ledger, console: Console, what: str) -> None:
    """The warning for a recording that ends without a trailer (``what``: the command's past
    tense, for the sentence)."""
    stats = replay.stats
    if not stats.unclosed:
        return
    warn = IronbirdError(
        Code.REC_TORN,
        "the recording ends without a trailer (not closed cleanly); every record "
        f"before the end was {what}",
    )
    ledger.record("warning", warn.code.value, summary=warn.summary, files=stats.unclosed)
    console.err(f"warning {warn.code.value}: {warn.summary}")


def _replay_summary(
    replay: Replay, shown: int, malformed: int, unknown: int, garbage: int, undecoded: int
) -> str:
    stats = replay.stats
    parts = [
        f"replay: read {stats.frames_read} frame(s) of {stats.parts} file(s)",
        f"{stats.frames_in_range} in range" if stats.frames_in_range != stats.frames_read else "",
        f"{shown} shown",
    ]
    for count, what in ((malformed, "malformed"), (unknown, "unknown"), (garbage, "garbage")):
        if count:
            parts.append(f"{count} {what}")
    if undecoded:
        parts.append(f"{undecoded} without definitions")
    if stats.chunks_skipped:
        parts.append(f"{stats.chunks_skipped} chunk(s) the index ruled out were not read")
    if stats.gaps:
        parts.append(
            f"{stats.gaps} gap(s)"
            + (f" ({stats.gap_frames} frame(s) lost)" if stats.gap_frames else "")
        )
    if stats.damage:
        parts.append(f"{stats.damage} damaged stretch(es), {stats.damage_bytes} byte(s)")
    return ", ".join(part for part in parts if part)


@app.command()
def replay(
    ctx: typer.Context,
    files: Annotated[
        list[Path],
        typer.Argument(
            metavar="FILE...",
            help=(
                "The recording. Part 1 of a split recording plays all its parts; several files "
                "play as given, in part order."
            ),
        ),
    ],
    where: Annotated[
        str | None,
        typer.Option(
            "--where",
            help=(
                "Only frames matching this filter expression, compiled against the recording's "
                "definitions, e.g. 'msg == SAMPLE_APP_HK and CommandCounter > 0' or "
                "'status != ok'."
            ),
        ),
    ] = None,
    from_: Annotated[
        str | None,
        typer.Option(
            "--from",
            help=(
                "Start here: ISO 8601 UTC (2026-10-30T12:00:00Z) or +90s, +1m30s from the "
                "first frame."
            ),
        ),
    ] = None,
    to: Annotated[
        str | None,
        typer.Option("--to", help="Stop before this time (same forms as --from)."),
    ] = None,
    speed: Annotated[
        float,
        typer.Option(
            "--speed",
            help="0 = as fast as possible (default); 1 = the recorded pace; 2 = twice as fast.",
        ),
    ] = 0.0,
    follow: Annotated[
        bool,
        typer.Option("--follow", help="Keep reading a recording that is being written."),
    ] = False,
    follow_idle: Annotated[
        float | None,
        typer.Option(
            "--follow-idle",
            callback=_check_timeout,
            help=(
                "With --follow: end after this many seconds without growth (for file systems "
                "without usable locks, where a dead recorder cannot be told from a quiet one)."
            ),
        ),
    ] = None,
    fmt: Annotated[
        OutputFormat, typer.Option("--format", help="line, json, or hex (undecoded bytes).")
    ] = OutputFormat.LINE,
    defs: Annotated[
        DefsSource,
        typer.Option(
            "--defs",
            help=(
                "Decode with the definitions the recording embeds (default), or the current "
                "configuration's."
            ),
        ),
    ] = DefsSource.RECORDING,
    skip_damage: Annotated[
        bool,
        typer.Option(
            "--skip-damage", help="Resume at the next valid record after mid-file damage."
        ),
    ] = False,
    count: Annotated[
        int | None, typer.Option("--count", min=1, help="Stop after N frames are shown.")
    ] = None,
    verbose: VerboseOption = False,
) -> None:
    """Replay a recording: decoded like `listen`, plus the frames `listen` hides.

    Nothing is sent anywhere. Malformed, unknown and garbage frames are shown flagged, with
    their bytes in hex. Exit 5: the recording is damaged mid-file (a part is missing, or replay
    stopped at the damage, or with --skip-damage went past it).
    """
    base: Globals = ctx.obj

    def work(ledger: Ledger, console: Console, run: _Run) -> int:
        replaying: Replay | None = None
        ending = "interrupted"
        shown = 0
        try:
            check_speed(speed)
            start = parse_time_spec(from_, "--from") if from_ is not None else None
            end = parse_time_spec(to, "--to") if to is not None else None
            check_range(start, end)
            if follow_idle is not None and not follow:
                raise IronbirdError(Code.CLI_USAGE, "--follow-idle needs --follow")
            ledger.record(
                "action",
                "replay.start",
                files=[str(f) for f in files],
                where=where,
                time_from=from_,
                time_to=to,
                speed=speed,
                follow=follow,
                follow_idle=follow_idle,
                format=fmt.value,
                defs=defs.value,
                skip_damage=skip_damage,
                count=count,
            )

            def stdout_gone() -> bool:
                return console.stdout.reader_gone or console.stdout.unavailable

            on_damage = _damage_reporter(ledger, console, skip_damage=skip_damage)
            on_note = _note_reporter(ledger, console, "replay.note")

            replaying = Replay(
                files,
                skip_damage=skip_damage,
                follow=follow,
                follow_idle_s=follow_idle,
                start=start,
                end=end,
                on_damage=on_damage,
                on_note=on_note,
                stop=stdout_gone,
            )
            stats = replaying.stats
            _report_missing_parts(replaying, ledger, console)
            needed = fmt is not OutputFormat.HEX or where is not None
            codecs, aliases, degraded = _replay_definitions(
                base,
                replaying,
                defs,
                needed,
                fmt is OutputFormat.HEX,
                ledger,
                console,
                undecoded_ok=skip_damage,
            )
            flt: Filter | None = None
            if where is not None:
                flt = compile_where(replaying, where, codecs, aliases=aliases, degraded=degraded)
                _filter_warnings(flt, ledger, console)
            pacer = Pacer(speed) if speed > 0 else None
            result = play(
                replaying,
                codecs,
                out=console.stdout.write_wait,
                fmt=fmt,
                where=flt,
                pacer=pacer,
                count=count,
                stop=stdout_gone,
            )
            shown = result.shown
            ending = result.ending.value
            _report_unclosed(replaying, ledger, console, "replayed")
            if replaying.follow_ended == "idle":
                console.err(
                    f"info {Code.REC_TORN.value}: --follow ended after {follow_idle:g} s without "
                    "growth; the recorder may still be writing"
                )
            if stats.live_end:
                console.err(
                    f"info {Code.REC_TORN.value}: the recording is still being written; "
                    "--follow keeps reading as it grows"
                )
            console.err(
                _replay_summary(
                    replaying,
                    result.shown,
                    result.malformed,
                    result.unknown,
                    result.garbage,
                    result.undecoded,
                )
            )
            if result.skipped_no_definitions:
                console.err(
                    f"warning {Code.REC_DEFS.value}: {result.skipped_no_definitions} frame(s) "
                    "of a node with no definitions were not tested by the filter"
                )
            ledger.record(
                "state",
                "replay.stop",
                reason=ending,
                live_end=stats.live_end,
                shown=result.shown,
                read=stats.frames_read,
                in_range=stats.frames_in_range,
                malformed=result.malformed,
                unknown=result.unknown,
                garbage=result.garbage,
                undecoded=result.undecoded,
                gaps=stats.gaps,
                gap_frames=stats.gap_frames,
                damage=stats.damage,
                damage_bytes=stats.damage_bytes,
                chunks_skipped=stats.chunks_skipped,
                rejected=dict(result.rejected),
            )
            counted = result.ending is Ending.COUNT
            damaged = stats.mid_file_damage or (bool(stats.missing_parts) and not counted)
            return EXIT_DAMAGED_INPUT if damaged else 0
        except IronbirdError as exc:
            ending = "error"
            return _rec_failure(ledger, console, run, exc)
        finally:
            if replaying is not None:
                replaying.close()
            if ending in ("interrupted", "error"):
                ledger.record("state", "replay.stop", reason=ending, shown=shown)

    _run(ctx, None, verbose, None, "replay", offline=work)


# -- export -------------------------------------------------------------------------------------


def _default_export_format(
    output: Path | None, message: list[str] | None, csv_only_option: bool
) -> ExportFormat:
    """The format when ``--format`` is not given: CSV wherever it has a place to go (a file or
    directory, one message to stdout, or an option only CSV has), else the ``listen`` lines on
    stdout, which is what a bare ``ib export FILE`` can always show. An ``-o`` ending in ``.txt``
    or ``.jsonl`` picks that format."""
    if output is not None and not csv_only_option:
        by_suffix = {".txt": ExportFormat.TEXT, ".jsonl": ExportFormat.JSONL}
        inferred = by_suffix.get(output.suffix.casefold())
        if inferred is not None:
            return inferred
    if output is not None or csv_only_option or len(set(message or [])) == 1:
        return ExportFormat.CSV
    return ExportFormat.TEXT


def _export_summary(replay: Replay, result: ExportResult, where: str) -> str:
    stats = replay.stats
    parts = [
        f"export: read {stats.frames_read} frame(s) of {stats.parts} file(s)",
        f"{stats.frames_in_range} in range" if stats.frames_in_range != stats.frames_read else "",
        f"wrote {result.rows} row(s) to {where}"
        + (f" ({result.files} files)" if result.files > 1 else ""),
    ]
    for count, what in (
        (result.malformed, "malformed"),
        (result.unknown, "unknown"),
        (result.garbage, "garbage"),
    ):
        if count:
            parts.append(f"{count} {what}")
    if result.undecoded:
        parts.append(f"{result.undecoded} without definitions")
    if stats.chunks_skipped:
        parts.append(f"{stats.chunks_skipped} chunk(s) the index ruled out were not read")
    if stats.gaps:
        parts.append(
            f"{stats.gaps} gap(s)"
            + (f" ({stats.gap_frames} frame(s) lost)" if stats.gap_frames else "")
        )
    if stats.damage:
        parts.append(f"{stats.damage} damaged stretch(es), {stats.damage_bytes} byte(s)")
    return ", ".join(part for part in parts if part)


def _warn_stale_temporaries(output: Path, ledger: Ledger, console: Console) -> None:
    """One warning when an export of ``output`` was killed earlier and left its temporary file or
    directory beside it. They are never removed here: a live export may own one."""
    found, truncated = stale_temporaries(output)
    if not found:
        return
    shown = ", ".join(term(name, 120, err=True) for name in found[:3])
    more = f" and {len(found) - 3} more" if len(found) > 3 else ""
    warning = (
        f"{len(found)} temporary file(s) of an earlier export of "
        f"{term(output.name, 120, err=True)} remain in "
        f"{term(str(output.parent), 200, err=True)} ({shown}{more}); they are not removed "
        "(a killed export leaves them); delete them if no export is running"
        + ("; the directory is large and only part of it was searched" if truncated else "")
    )
    ledger.record("warning", Code.EXP_WRITE.value, summary=warning, output=output, stale=found[:20])
    console.err(f"warning {Code.EXP_WRITE.value}: {warning}")


def _managed_directories(run: _Run) -> tuple[list[Path], list[Path]]:
    """``(state directories, recording directories)``: nothing may be exported into the state
    directory, and in the recording directory an export must not take a name retention manages
    (a ledger part, a reserve, a recording)."""
    states: list[Path] = []
    with contextlib.suppress(IronbirdError):
        states.append(default_state_dir())
    recordings = _recording_dir(run.config)
    return states, [recordings] if recordings is not None else []


@app.command("export")
def export_command(
    ctx: typer.Context,
    files: Annotated[
        list[Path],
        typer.Argument(
            metavar="FILE...",
            help=(
                "The recording. Part 1 of a split recording exports all its parts; several "
                "files are exported as given, in part order."
            ),
        ),
    ],
    fmt_option: Annotated[
        ExportFormat | None,
        typer.Option(
            "--format",
            help=(
                "csv (one table per message), text (the `listen` lines) or jsonl (the "
                "`listen --format json` records). Default: csv when -o, one --message, "
                "--header-fields or --raw-enums is given, else text on stdout."
            ),
        ),
    ] = None,
    output: Annotated[
        Path | None,
        typer.Option(
            "-o",
            "--output",
            help=(
                "Where to write: a file, or for CSV of several messages a new directory. "
                "Default: stdout (not for a CSV directory)."
            ),
        ),
    ] = None,
    message: Annotated[
        list[str] | None,
        typer.Option(
            "--message",
            help=(
                "Only this message (repeat for several). One message makes a single CSV file; "
                "otherwise CSV is a directory with a file per message and malformed.csv."
            ),
        ),
    ] = None,
    where: Annotated[
        str | None,
        typer.Option(
            "--where",
            help="Only frames matching this filter expression (as for `ib replay`).",
        ),
    ] = None,
    from_: Annotated[
        str | None,
        typer.Option(
            "--from",
            help=(
                "Start here: ISO 8601 UTC (2026-10-30T12:00:00Z) or +90s, +1m30s from the "
                "first frame."
            ),
        ),
    ] = None,
    to: Annotated[
        str | None,
        typer.Option("--to", help="Stop before this time (same forms as --from)."),
    ] = None,
    header_fields: Annotated[
        bool,
        typer.Option("--header-fields", help="CSV: also write the header fields (hdr.NAME)."),
    ] = False,
    raw_enums: Annotated[
        bool,
        typer.Option("--raw-enums", help="CSV: write enum fields as numbers, not labels."),
    ] = False,
    defs: Annotated[
        DefsSource,
        typer.Option(
            "--defs",
            help=(
                "Decode with the definitions the recording embeds (default), or the current "
                "configuration's."
            ),
        ),
    ] = DefsSource.RECORDING,
    skip_damage: Annotated[
        bool,
        typer.Option(
            "--skip-damage", help="Resume at the next valid record after mid-file damage."
        ),
    ] = False,
    force: Annotated[
        bool,
        typer.Option(
            "--force",
            help=(
                "Replace an existing output file (never a directory, the recording itself, or "
                "a file named like a ledger part or recording)."
            ),
        ),
    ] = False,
    jobs: Annotated[
        int | None,
        typer.Option(
            "--jobs",
            min=1,
            max=MAX_EXPORT_JOBS,
            help=(
                "Worker processes for a large recording (default: [export] jobs, else one per "
                "core). 1 decodes in this process. The output is the same either way."
            ),
        ),
    ] = None,
    verbose: VerboseOption = False,
) -> None:
    """Export a recording to CSV, text or JSON Lines.

    Decoded like `ib replay` (same --where, --from, --to, --defs, --skip-damage); the output is
    written to a temporary file beside OUT and renamed into place only when complete, so a
    failed export leaves nothing behind. Frames that did not decode go to malformed.csv.
    Exit 5: the recording is damaged mid-file (the export ends at the damage, or with
    --skip-damage goes past it) or a part of a split recording is missing.
    """
    base: Globals = ctx.obj
    fmt = (
        fmt_option
        if fmt_option is not None
        else _default_export_format(output, message, header_fields or raw_enums)
    )

    def work(ledger: Ledger, console: Console, run: _Run) -> int:
        # Begun by the publish of the output and released as this block ends, after the export
        # is recorded and summarised: a signal cannot cut that short; it is acted on then.
        with Hold() as hold:
            return work_holding(ledger, console, run, hold)

    def work_holding(ledger: Ledger, console: Console, run: _Run, hold: Hold) -> int:
        replaying: Replay | None = None
        ending = "interrupted"
        rows = 0
        stopped = False  # export.stop is in the ledger
        directory = False  # the output is a directory of tables
        progress = WriteProgress()
        try:
            start = parse_time_spec(from_, "--from") if from_ is not None else None
            end = parse_time_spec(to, "--to") if to is not None else None
            check_range(start, end)
            names = list(dict.fromkeys(message or []))
            as_csv = fmt is ExportFormat.CSV
            if not as_csv and (header_fields or raw_enums):
                raise IronbirdError(
                    Code.CLI_USAGE, "--header-fields and --raw-enums apply to --format csv only"
                )
            single = as_csv and len(names) == 1
            directory = as_csv and not single
            if directory and output is None:
                raise IronbirdError(
                    Code.CLI_USAGE,
                    "a CSV export of several messages is a directory of files: pass -o DIR, "
                    "name exactly one --message to write one table to stdout or a file, "
                    "or use --format text",
                )
            if directory and output is not None and output.suffix.lower() == ".csv":
                raise IronbirdError(
                    Code.CLI_USAGE,
                    f"-o {term(output.name, 80, err=True)} would be a directory of tables, one "
                    "CSV per message: name exactly one --message to write one CSV file, or "
                    "give -o a directory name",
                )
            if force and output is None:
                raise IronbirdError(Code.CLI_USAGE, "--force needs -o")
            state_dirs, recording_dirs = _managed_directories(run)
            if output is not None:
                refuse_unsafe_output(
                    output,
                    files,
                    state_dirs=state_dirs,
                    managed_dirs=recording_dirs,
                    force=force,
                    directory=directory,
                )
            export_config = run.config.export if run.config is not None else ExportConfig()
            workers = jobs if jobs is not None else export_config.jobs or default_jobs()
            ledger.record(
                "action",
                "export.start",
                files=[str(f) for f in files],
                output=output,
                format=fmt.value,
                where=where,
                messages=names,
                time_from=from_,
                time_to=to,
                header_fields=header_fields,
                raw_enums=raw_enums,
                defs=defs.value,
                skip_damage=skip_damage,
                force=force,
                jobs=workers,
            )
            replaying = Replay(
                files,
                skip_damage=skip_damage,
                start=start,
                end=end,
                on_damage=_damage_reporter(
                    ledger, console, skip_damage=skip_damage, command="export"
                ),
                on_note=_note_reporter(ledger, console, "export.note"),
            )
            if output is not None:  # the parts found by name are inputs too
                refuse_unsafe_output(
                    output,
                    replaying.parts,
                    state_dirs=state_dirs,
                    managed_dirs=recording_dirs,
                    force=force,
                    directory=directory,
                )
            _report_missing_parts(replaying, ledger, console)
            if output is not None:
                _warn_stale_temporaries(output, ledger, console)
            loaded = _config_for_defs(base) if defs is DefsSource.CONFIG else None
            codecs, aliases, _ = _replay_definitions(
                base,
                replaying,
                defs,
                True,
                False,
                ledger,
                console,
                command="export",
                records=_EXPORT_DEFS_RECORDS,
                config=loaded,
            )
            flt: Filter | None = None
            if where is not None:
                flt = compile_where(replaying, where, codecs, aliases=aliases)
                _filter_warnings(flt, ledger, console)
            selection: Selection | None = None
            if names:
                check_messages(names, codecs)
                selection = Selection(names, codecs)
            if single:  # before the first row, to stdout or to a file
                check_single_layout(
                    names[0],
                    codecs,
                    replaying.nodes,
                    header_fields=header_fields,
                    selected=flt.nodes if flt is not None else None,
                )
            candidates = [
                m
                for m in (flt.mids if flt else None, selection.mids if selection else None)
                if m is not None
            ]
            if candidates:
                replaying.select_mids(frozenset.intersection(*candidates))

            pool: ParallelOptions | None = None
            if workers > 1:
                recipe: Definitions
                if loaded is not None:
                    recipe = ConfigDefinitions.of(
                        loaded.path,
                        loaded.sha256,
                        loaded.nodes,
                        tuple(replaying.nodes),
                        replaying.max_packet_bytes,
                        "export",
                    )
                else:
                    recipe = EmbeddedDefinitions.of(replaying, EXPORT_HINT)
                pool = make_options(
                    replaying,
                    recipe,
                    fmt,
                    jobs=workers,
                    where=where,
                    aliases=aliases,
                    messages=tuple(names),
                    header_fields=header_fields,
                    raw_enums=raw_enums,
                    directory=directory,
                    min_bytes=export_config.pool_min_bytes,
                    range_bytes=export_config.range_bytes,
                    codecs=codecs,
                    stall_s=export_config.worker_stall_s,
                )

            def run_it(dest: Destination) -> ExportResult:
                return run_export(
                    replaying,
                    codecs,
                    dest,
                    fmt,
                    where=flt,
                    selection=selection,
                    header_fields=header_fields,
                    raw_enums=raw_enums,
                    single=single,
                    directory=directory,
                    parallel=pool,
                )

            sync: str | None = None
            if output is None:
                result = run_it(StdoutDestination(console.stdout.write_wait))
                target = "stdout"
            else:
                guard = input_guard(output, replaying)
                if directory:
                    target = f"directory {term(str(output), 300, err=True)}"
                    result, sync = write_to_directory(
                        output, run=run_it, before_publish=guard, hold=hold, progress=progress
                    )
                else:
                    target = term(str(output), 300, err=True)
                    result, sync = write_to_file(
                        output,
                        force=force,
                        run=run_it,
                        before_publish=guard,
                        hold=hold,
                        progress=progress,
                    )
            ending = result.ending.value
            rows = result.rows
            if pool is not None and pool.report.workers:
                ledger.record("state", "export.pool", **dataclasses.asdict(pool.report))
            if sync is not None:
                warning = term(sync, 600, err=True)
                ledger.record("warning", Code.EXP_WRITE.value, summary=warning, output=output)
                console.err(f"warning {Code.EXP_WRITE.value}: {warning}")
            _report_unclosed(replaying, ledger, console, "exported")
            stats = replaying.stats
            if stats.live_end:
                console.err(
                    f"info {Code.REC_TORN.value}: the recording is still being written; the "
                    "export holds the frames written so far (export again once it is closed)"
                )
            console.err(_export_summary(replaying, result, target))
            if result.not_written:
                _coded_line(
                    ledger,
                    console,
                    Level.WARNING,
                    Code.EXP_OMITTED,
                    f"{result.not_written} frame(s) that did not decode were left out of "
                    f"{target} (a single-file CSV has no place for them); export to a directory "
                    "to get malformed.csv, or use --format text",
                )
            if result.skipped_no_definitions:
                console.err(
                    f"warning {Code.REC_DEFS.value}: {result.skipped_no_definitions} frame(s) "
                    "of a node with no definitions were not tested by the filter"
                )
            ledger.record(
                "state",
                "export.stop",
                reason=ending,
                live_end=stats.live_end,
                rows=result.rows,
                committed=progress.committed,
                output=output,
                files=result.files,
                tables=dict(list(result.per_table.items())[:64]),
                decoded=result.decoded,
                malformed=result.malformed,
                unknown=result.unknown,
                garbage=result.garbage,
                undecoded=result.undecoded,
                not_written=result.not_written,
                read=stats.frames_read,
                in_range=stats.frames_in_range,
                gaps=stats.gaps,
                gap_frames=stats.gap_frames,
                damage=stats.damage,
                damage_bytes=stats.damage_bytes,
                chunks_skipped=stats.chunks_skipped,
                rejected=dict(result.rejected),
            )
            stopped = True
            damaged = stats.mid_file_damage or bool(stats.missing_parts)
            return EXIT_DAMAGED_INPUT if damaged else 0
        except IronbirdError as exc:
            ending = "error"
            return _rec_failure(ledger, console, run, exc)
        except Interrupted as stop:
            if _shown_replacement(stop) is not None:
                ending = "error"  # a failure the signal replaced; _run reports it
            raise
        finally:
            if replaying is not None:
                replaying.close()
            if progress.committed:
                # A signal acted on after the commit finds the export whole under its final
                # name; the notice says so.
                assert output is not None
                named = f"{'directory ' if directory else ''}{term(str(output), 300, err=True)}"
                run.wrote = f"the export was written to {named}"
            if not stopped:
                if progress.result is not None:
                    rows = progress.result.rows
                ledger.record(
                    "state",
                    "export.stop",
                    reason=ending,
                    rows=rows,
                    committed=progress.committed,
                    output=output,
                )

    _run(ctx, None, verbose, None, "export", offline=work)


# -- entry point ----------------------------------------------------------------------------


def _stderr_line(text: str) -> None:
    """Line on stderr for errors raised outside a command run. The handlers stay installed here
    and never kill the process, so a stderr nobody reads (a stalled terminal, a pipe that is
    never drained) must not be able to block it: the wait is bounded by :data:`CLOSE_WAIT_S`,
    and a line that finds no room in that time is dropped.

    The line is cut to :data:`WRITE_SLICE` bytes (a pipe takes that much whole or not at all),
    ending in a marker when cut, at a character boundary. A :class:`BoundedWriter` writes it
    from a thread, so the process never waits on the descriptor; a process that cannot start a
    thread still says what failed, through :func:`~ironbird.cli.output.write_within`, which waits
    on a separate non-blocking file description instead. Stderr is line-buffered, so no earlier
    text waits in the stream (``main`` flushed both standard streams before any command ran),
    and the writer does not flush it (a flush into a full pipe has no bound)."""
    stream = sys.stderr
    if stream is None:  # closed with ``2>&-``; there is nobody to tell
        return
    codec = line_codec(getattr(stream, "encoding", None))
    fitted = fit_line(term(text, 1000, err=True), codec, WRITE_SLICE)
    try:
        fd = stream.fileno()
    except (AttributeError, OSError, ValueError):  # not a descriptor (an in-process capture)
        with contextlib.suppress(OSError, ValueError):
            stream.write(encode_line(fitted, codec).decode(codec, "replace"))
            stream.flush()
        return
    try:
        writer = BoundedWriter(stream)
    except (RuntimeError, OSError):  # no thread could be started
        write_within(fd, encode_line(fitted, codec), CLOSE_WAIT_S)
        return
    writer.write(fitted)
    writer.close(CLOSE_WAIT_S)


def _fill_standard_descriptors() -> None:
    """Point any closed descriptor 0-2 at ``/dev/null``.

    Otherwise the next file the process opens (the ledger, a socket) would take descriptor 1 or
    2 and receive whatever a library later writes to "standard output".
    """
    for fd in range(3):  # ascending: ``open`` returns the lowest free descriptor
        try:
            os.fstat(fd)
            continue
        except OSError as exc:
            if exc.errno != errno.EBADF:
                continue
        try:
            opened = os.open(os.devnull, os.O_RDWR)
        except OSError:
            return  # no descriptors left; _check_descriptors reports it
        if opened != fd:
            with contextlib.suppress(OSError):
                os.dup2(opened, fd)
            os.close(opened)


def _ledger_usage_error(message: str) -> None:
    """Ledger a command line that failed to parse (no command ran, so no ledger was open): a
    short session with the arguments, the error and the closing ``session.end``. Whatever goes
    wrong here is said on stderr; it never changes the exit code."""
    try:
        # No config: the command line did not parse, so which config it names is unknown, and a
        # session of three records cannot reach any [ledger] size limit.
        ledger = Ledger(
            default_state_dir(), session_class="short", command="usage", **LEDGER_OPTIONS
        )
        ledger.open()
        ledger.record("action", "cli.invoke", command="usage", argv=sys.argv[1:])
        ledger.record_error(IronbirdError(Code.CLI_USAGE, message))
        closing = ledger.close(_session_end(2))
        for notice in closing.notices:
            _stderr_line(notice.line())
    except IronbirdError as exc:
        _stderr_line(exc.user_line())
    except (OSError, RuntimeError) as exc:  # RuntimeError: the writer thread cannot be started
        _stderr_line(f"warning {Code.LED_WRITE.value}: the usage error was not ledgered: {exc}")


def main() -> int:
    """Console-script entry. Usage errors become coded one-liners (exit 2).

    Signals are handled from here on: during a command they unwind it orderly (ledger flushed,
    exit 128+n); one that arrives outside a command (while the arguments are parsed, or with
    ``--help``) ends the process the same way, unannounced. Typer's bundled click moved between
    releases, so exceptions are recognised by shape (``format_message``) rather than by
    importing click classes.
    """
    try:
        _STATE.install()
        _fill_standard_descriptors()
        for stream in (sys.stdout, sys.stderr):
            with contextlib.suppress(AttributeError, OSError, ValueError):
                stream.reconfigure(errors="backslashreplace")  # type: ignore[union-attr]
            # Nothing is buffered in a standard stream once the command begins, and the console
            # is their only writer from then on (see ironbird.cli.output): text from before
            # this point goes out here, where nothing else is waiting on the stream.
            with contextlib.suppress(AttributeError, OSError, ValueError):
                stream.flush()
        result: Any = app(standalone_mode=False)
    except Interrupted as stop:  # before any command could announce it (a configuration read)
        if not _STATE.announced:
            _STATE.announced = True
            _stderr_line(f"interrupted ({signal.Signals(stop.signum).name})")
        return 128 + stop.signum
    except KeyboardInterrupt:  # SIGINT's default handler, before ours was in place
        return 128 + int(signal.SIGINT)
    except Exception as exc:
        format_message = getattr(exc, "format_message", None)
        if callable(format_message):
            message = str(format_message())
            if message:  # no message: the help was shown instead (a group without a subcommand)
                _stderr_line(f"error {Code.CLI_USAGE.value}: {message}")
                _ledger_usage_error(message)
            result = 2
        else:
            _stderr_line(f"error {Code.INTERNAL.value}: unexpected {type(exc).__name__}: {exc}")
            result = 1
    finally:
        _STATE.restore_default()  # a no-op once a command's exit did it
    if signum := _STATE.unannounced():  # recorded where no command could act on it
        return 128 + signum
    return result if isinstance(result, int) else 0


if __name__ == "__main__":  # pragma: no cover
    sys.exit(main())
