# ironbird - staged design, Stage 1 and Stage 2 plans

## Context

ironbird is a terminal tool (CLI + TUI) for integrated cFS vehicle testing, run over SSH
on a server wired to flight hardware (UDP, serial; 1553 later), with no extra privileges.
We build in small stages, each one usable
on its own. This plan fixes the architecture that all stages share and spells
out Stage 1 in detail; later stages are outlined only, and will each get their own
plan when we reach them.

Decisions so far: Python 3.11 + Textual, plain pip/venv (via `pyenv`), no `uv`;
ironbird can act as any node of the system (usually ground); CCDD pipeline is "CSV -> JSON -> headers" but the
exact format is unknown, so ironbird reads a placeholder JSON behind an adapter;
Stage 1 is CLI send + receive.

## Architecture (all stages)

- **Python 3.11** (no 3.12+ syntax/stdlib), `pyenv virtualenv` + `pip install -e .[dev]`,
  setuptools `pyproject.toml`, `src/` layout, package `ironbird`, console scripts
  `ironbird` and `ib`. Dependencies kept few and stock (Typer and pyserial;
  Textual with the Stage 3 TUI, openpyxl later); `tomllib` from the stdlib. CLI via Typer;
  TUI via Textual (Stage 3). Core is `asyncio`.
  Front-ends are thin: all behavior lives in the core, so CLI and TUI cannot drift.
- **Layers** (`src/ironbird/`):
  - `errors.py` - `IronbirdError(code, summary, details, cause)`; stable codes like
    `IB-CFG-001`, `IB-TX-003`. One-line summary for the user, details for the ledger.
    A code in `WARNING_CODES` (`Code.is_warning`) is a non-fatal condition: the work
    continues, it is never raised (so it never decides an exit code), the user line starts
    `warning` instead of `error`, and its ledger record has kind `warning` instead of `error`.
    `Session.report` and `Ledger.record_error` take the level from the code unless the caller
    passes one; an explicit level wins and sets the ledger kind (so a code outside
    `WARNING_CODES` reported at `Level.WARNING` is ledgered as `warning`, and the reverse).
  - `ledger.py` - action ledger: JSON Lines, one record per action/state change/error,
    UTC ISO 8601 with microseconds, session id. Default `$XDG_STATE_HOME/ironbird/`.
  - `config.py` - `ironbird.toml` describing the **system as a set of nodes** (ground,
    flight computer, payload, simulators...), each with an alias, its CCDD source,
    header profiles, and network/serial endpoints; plus **links** between nodes
    (UDP host:port pairs, serial device + baud). Validated up front with clear errors.
  - **Roles ("acting as")**: ironbird runs *as* one node (`--as ground` default, set
    in config). Its role decides direction: as ground it encodes commands and decodes
    telemetry; as a flight-side node it decodes incoming commands and emits telemetry
    (canned, scripted, or replayed). The codec is symmetric, so this costs no special
    code paths, and the same session API serves both roles.
  - `header.py` - **user-defined header profiles** (the answer to "custom headers"):
    a TOML file declaring header fields in order with bit widths, endianness, fixed
    values or computed values (`length`, `sequence`, `apid_from_mid`, `crc`), plus the
    CRC algorithm/span/placement. A generic bitfield codec packs/unpacks it. Ships with
    `ccsds_v1_cfs_cmd.toml` / `ccsds_v1_cfs_tlm.toml` (primary + cFS secondary header).
    Proprietary extensions are edits to a profile, not to code (and from Stage 4 a TUI
    header-profile editor that writes the same TOML); an escape hatch
    (`computed = "python:module.func"`) covers anything the declarative form cannot.
  - `ccdd/` - `model.py` (Message, Field, Enum; command vs telemetry; telemetry category
    and event mapping; fixed and variable-length fields), `loader.py` with a pluggable `Adapter` protocol and a
    placeholder JSON adapter. When your real JSON format is known, we write one adapter.
  - `codec.py` - encode command (header + args + CRC), decode telemetry into fields
    using `struct`-precompiled layouts per message (fast path).
  - `transport/` - `Transport` protocol (`open`, `send`, `receive` async iterator,
    `close`); `udp.py` now, `serial.py` (pyserial; user must already be in `dialout`),
    `mil1553.py` later.
  - `session.py` - wires target(s) + codec + ledger; the single API both front-ends use.
  - `cli/`, `tui/` - front-ends.
- **Recording format** (Stage 2, specified in "Stage 2" S3): append-only, CRC-checked
  records of *raw* frames (seq, ns timestamp, stream, source, MID, flags, length, bytes),
  decoded lazily on replay/export. Raw capture is the cheapest write path and never loses data to a
  decode bug. Exports (CSV, text, xlsx) decode from it.
- **Error UX**: one line, stable code, repeats coalesced (`x37 in 10 s`), rate-limited
  per code; full detail via `--verbose`/ledger (CLI) or a details pane (TUI).

## Telemetry categories and events

Not all telemetry is equally important, and cFS events are the most important: the
operator's first question after any action is "what did the vehicle say about it?".
Every telemetry message therefore has a **category**, declared in the CCDD
(`"category"`, default `other`), and the category's **priority** (1 = most important)
is the one ordering every view and alert path shares:

| Priority | Category (`category`) | Meaning |
|----------|-----------------------|---------|
| 1 | `event` | cFS events (EVS long/short event packets) and project equivalents |
| 2 | `command_response` | telemetry sent as the direct answer to a command |
| 3 | `housekeeping` | periodic HK packets |
| 4 | `status` | other periodic status telemetry |
| 5 | `commanded` | sent only in response to a request (diagnostics, dumps, registry reports) |
| 6 | `other` | anything else |

- **Model.** `ccdd.model.Category` is an ordered enum (declaration order = priority,
  `Category.priority`); commands have no category. The category is validated strictly:
  an unknown value, a category on a command, or `event` without a mapping is a coded
  CCDD error, not a silent default.
- **Event mapping.** An event message also carries
  `"event": {"app": <field>, "id": <field>, "type": <field>, "message": <field>}` naming
  the fields that hold the app name, event id, event type and text (`id` and `type`
  required; `app` and `message` optional, short-format events have no text). The
  `type` field has an enum whose labels map onto the normalised severities
  `DEBUG < INFO < WARNING < ERROR < CRITICAL` (case-insensitive, `INFORMATION` counts as
  `INFO`), so `--min-type` and severity colouring work for any project's wire format.
  Events render identically everywhere whatever the layout: `events.extract_event()` is
  the one place that reads the mapping.
- **Use.** Priority is the default sort, emphasis and filter-preset key in all views
  (packet views, replay, exports; "events only", "events + command responses",
  "housekeeping"), and orders alert prioritisation: an event outranks a decode warning
  about housekeeping. `ib listen` lines and JSON records carry the category.
- **Events page (TUI, Stage 3).** Besides appearing in the packet views like any packet,
  events get their own **Events** page: one row per event received from *all* cFS
  instances (all nodes), with node, time, app, event id, type/severity and message,
  newest last, severity-coloured, filterable by node / app / minimum type, with the raw
  packet one keypress away. It is fed by the same event extraction as the CLI.
- **CLI (Stage 1).** `ib events [--node X ...] [--min-type debug|info|warning|error|critical]
  [--format line|json]` listens on all telemetry links of all (or the selected) nodes at
  once and prints only events, one line each: time, node, app, type, id, sanitized
  message. The ledger records every received event in full (app, id, type, text, raw
  packet), including those `--min-type` hides: events are rare and valuable, so they are
  never sampled or truncated there.

## Execution model and performance

Budgets: design target 10k packets/s aggregate with zero capture loss; hard floor
1k packets/s; packets <= 1500 B, ~200 B average (2 MB/s at target, 200 KB/s at floor). TUI redraw at
15-20 Hz, keystroke latency under 50 ms.

**What this means.** At 2 MB/s, raw capture and recording are cheap; decoding every packet
costs roughly 5-20 us each in Python, i.e. 5-20% of a core at 10k/s, which is why the
UI decodes only what is visible. The
risk is not throughput but *interference*: a heavy redraw, a big filter, or an export
must never delay a socket read, and a stalled UI must never lose capture. So the design
isolates capture from everything else, and keeps it simple.

**The GIL.** Decode is pure-Python CPU work, so a thread pool does not decode in
parallel; it only contends with the UI thread. Threads are used only where they
release the GIL (blocking serial reads, file writes). Parallelism, where it pays, is
processes with batched transfer. The biggest win is still not doing work: decode
lazily, only what is looked at.

Processes:
1. **Engine** (owns the hardware): one `asyncio` loop, UDP and serial both driven by the
   loop's selector (Stage 2 2k; a reader thread only for a device that cannot be polled, none was needed).
   Per packet it does only cheap work:
   `time.time_ns()` timestamp, peek MID at a fixed header offset, append the raw frame
   to the recording buffer (flushed by size or every ~250 ms on a writer thread - the
   one path that must never drop), and append to an outbound batch. It keeps
   `latest[mid]` and per-MID counts/rates. No full decode.
2. **UI** (Textual, its own loop): never touches sockets on the hot path.
   - **Data plane = shared-memory ring** (`multiprocessing.shared_memory`): one writer
     (engine), any number of readers (UI, CLI consumers). Fixed-size slots (1536 B
     payload + header: sequence, `time_ns`, MID, length, direction, node), sized for
     >= 30 s at 10k/s (~470 MB; configurable, default smaller). The writer never
     blocks; a reader that falls behind detects overrun via sequence numbers and
     reports it as one coalesced error, then resyncs. A per-slot sequence written
     last (seqlock pattern) makes torn reads detectable without locks.
   - **Control plane = Unix domain socket**: send command, pause, stop, filter and
     status messages; low rate, so simplicity wins.
   - On each ~15-20 Hz tick the UI reads new slots and decodes **only visible rows**,
     cached by (sequence, MID). MID filters run on the slot's MID field; field filters
     decode only candidates. **Hold** = UI stops advancing its view (it keeps reading
     into its scroll-back, engine continues); **pause** = engine stops recording;
     **stop** = engine closes the session.
3. **Decode workers** (spawned processes, one pipe each; see 2m) only for bulk jobs: replay with field
   filters, exports, search over large recordings. Jobs are chunked by file offset;
   workers read the recording themselves, so only offsets go in and compact results
   come out. At these rates most recordings decode fast enough in one process, so the
   pool is created lazily and only for jobs over a size threshold. Built for `ib export`
   in step 2m (below); replay with field filters and search over large recordings reuse
   the same ranges later.

**How processes are launched.** Everything is started by ironbird itself as the
invoking user: no daemons installed, no services, no root, no setuid.
- Start method is `spawn` everywhere (`multiprocessing.get_context("spawn")`): `fork`
  is unsafe with threads (serial reader, writers) and copies the UI state for nothing.
- `ib tui` (default, attached): the TUI starts the engine as a child process,
  connected by a `socketpair` (control) and a named shared-memory ring (data); the
engine unlinks the segment on exit, and stale segments from a crash are cleaned up
on next start by pidfile check. If the TUI exits or crashes, the engine sees EOF,
  flushes the recording and ledger, and exits; if the engine dies, the TUI shows a
  one-line coded error with details and offers restart. Children ignore SIGINT
  (the parent coordinates shutdown) and the parent handles SIGHUP (SSH drop) as an
  orderly shutdown.
- `ib engine start` (detached, for long captures over flaky SSH): the engine
  double-forks into the background (`os.setsid`, stdio to the log), listens on
  `$XDG_RUNTIME_DIR/ironbird/<session>.sock` (mode 0600, falls back to `~/.cache`),
  creates its ring under `/dev/shm` (user-owned, 0600), and writes a pidfile. `ib tui --attach [session]` and CLI commands
  (`ib send`, `ib listen`) connect to it; `ib engine ls|stop` manage it. Closing the
  SSH session no longer ends the capture, much like tmux. Plain `tmux`/`screen`
  around `ib tui` also works and needs nothing from us.
- Headless CLI without a running engine (`ib send`, `ib listen` in Stage 1): the engine
  runs in-process in the same `asyncio` loop; no child at all. Stage 1 builds the
  engine with the same message API it will later expose over the socket, so Stages 3+
  add hosting, not redesign.
- Worker pool: created on demand by whichever process runs a bulk job, same `spawn`
  context, torn down when the job finishes.

Decode fast path: per-message layouts compiled once at CCDD load into a
`struct.Struct` plus a small tuple of bitfield/enum post-processors; `unpack_from` on a
`memoryview` (no slicing copies); scaling/enum lookup only for displayed fields.

**Ledger = lowest priority.** Producers call `ledger.record(...)`, which only appends a
tuple to a `collections.deque` (no formatting, no I/O). An idle-priority writer drains
it: in each process, an `asyncio` task that wakes when the loop has been idle (no
pending packet batches or redraws) and formats/writes in small slices, so it can never
steal a frame. Bounded staleness so it cannot fall behind forever: forced drain at
>= 1 s age or >= 10k entries, and synchronous flush on error, shutdown, and fatal signals
(so the trace leading to a crash is on disk).

Benchmarks are part of each stage (`pytest-benchmark`): decode packets/s per message
shape, engine ingest packets/s on loopback, ledger record cost. Regressions are caught
like failing tests.

## Stage 0 - publish existing work

Attach `memphis242/ironbird`, add it as `origin` of the local checkout, and push the
three existing config commits (branch per CLAUDE.md; nothing merged to `main` without
your go-ahead). Commit this plan as `docs/plan.md`.
Add a short "untrusted input" rule to CLAUDE.md pointing at the practices below, so
every agent applies them.

## Stage 1 - CLI send + receive (this plan's implementation scope)

Deliverables:
1. Project scaffold: `pyproject.toml` (setuptools, ruff, pyright strict-ish, pytest + xdist),
   `src/ironbird/`, `tests/`, `examples/` (sample `ironbird.toml` with ground + flight computer nodes, header profiles,
   sample CCDD JSON with a no-arg command, an arg command, and telemetry packets of several
   categories including an event).
2. `errors.py`, `ledger.py`, `config.py`, `header.py`, `ccdd/`, `codec.py`,
   `transport/udp.py`, `session.py`.
3. CLI commands:
   - `ib nodes` - list configured nodes, aliases, links, and which node we act as.
   - Global `--as <node>` to pick the role for this invocation.
   - `ib find <query>` - tiered lookup (exact name/MID, then substring, then
     description match) - the basic tiers; semantic search comes later.
   - `ib send <node> <command> [arg=value ...]` - encode, send, ledger it, print a
     one-line confirmation with hex on `--verbose`.
   - `ib listen <node> [--mid ...] [--format line|json]` - decode and print
     incoming packets (telemetry as ground; commands when acting as a flight node);
     unknown MIDs reported once (coalesced), not per packet.
   - `ib events [--node X ...] [--min-type ...] [--format line|json]` - listen on all
     telemetry links of all (or selected) nodes concurrently and print only events (see
     "Telemetry categories and events"); `ib listen` lines carry the category.
   - `ib respond --as <node>` - act as a flight-side node: decode received commands
     and answer with configured telemetry (e.g. a command-accepted HK packet).
4. No separate simulator: ironbird acting as the vehicle node over loopback UDP is the
   test target, so everything is testable without hardware.

Out of Stage 1: TUI, recording, serial, variable-length payloads, scheduling/repeat.

## Untrusted input and malformed data

Every byte that enters ironbird is untrusted: network and serial packets, recording
files, and imported CCDD/config/header files. Python removes memory-corruption bugs,
but parsers still fail through crashes, hangs, resource exhaustion, wrong decodes, and
injection into whatever renders the output.

Practices (enforced in review and by tests):
- **Validate before you use.** Check every length before every unpack: datagram size
  vs. header length field vs. CCDD message size; variable-length fields checked
  against the bytes remaining *and* the CCDD maximum; reject above a global cap (MTU
  plus margin, configurable). No length taken from the wire ever sizes an allocation or
  a loop unchecked.
- **One decode boundary.** All parsing goes through `codec.decode()` and
  `header.unpack()`, which return a result or a typed `DecodeError` (code, offset,
  reason). Nothing else catches `struct.error`/`IndexError`, and no malformed packet
  can stop the engine: it is counted per MID/reason, kept raw in the recording,
  flagged in views, and reported as one coalesced line.
- **Preserve the evidence.** Malformed packets are recorded raw and shown as hex with
  the failing offset highlighted; they are never silently dropped or "repaired".
- **No code from data.** No `pickle`, `marshal`, `eval`, `exec`, or YAML object loading on
  anything read from files, the wire, shared memory or another process. The ring moves raw bytes
  and offsets only. The export worker pool (2m) talks to its own spawned workers in a fixed,
  versioned binary framing (`recording/poolframe.py`), in both directions; a worker's replies are
  untrusted (it decodes untrusted recordings) and are read through one decode function and checked
  against the job before use. The header-profile `python:` escape hatch is trusted local
  configuration and is documented as such.
- **Bounded resources.** Caps on per-MID caches, scroll-back, unknown-MID tables, and
  ledger queue; a flood of unique garbage MIDs cannot exhaust memory.
- **Output injection.** Strings from packets are sanitized before display: control
  characters and terminal escape sequences stripped/escaped, and Textual/Rich markup
  escaped, so telemetry cannot drive the user's terminal. CSV/xlsx exports neutralize
  formula-leading cells (`=`, `+`, `-`, `@`) in string fields.
- **Strict file parsing.** Config, CCDD, and header files are schema-validated with
  every error reported with file:line and a code; recordings carry a magic, version,
  and per-frame length, and a truncated or corrupt file plays back up to the damage
  and reports where it stopped.

Tests:
- Property-based tests (Hypothesis) on `header.unpack`, `codec.decode`, the CCDD
  loader, and the recording reader: arbitrary bytes, truncation at every offset,
  oversize, bit flips, length fields that lie in both directions, invalid enum values,
  variable-length counts beyond the buffer. Invariants: never an uncaught exception,
  never a hang, decode/encode round-trips for valid input.
- A checked-in corpus `tests/corpus/malformed/` of minimized bad inputs; every bug
  found adds one (the E2E regression rule).
- Coverage-guided fuzzing (`atheris`) of every parser of untrusted input as a scheduled CI job, one
  runner per harness (`tools/fuzz/fuzz_<name>.py`, a matrix in `.github/workflows/ci.yml`; a test
  fails if a harness is missing from it): packets (`decode`, `framer`), recordings (`recording`,
  `replay`, `export`), the filter language (`filter`), config TOML (`config`), header-profile TOML
  (`header_profile`), the CCDD loader and the codec built from it (`ccdd`), structure-aware edits of
  parsed CCDD/config/profile documents (`schema`), what retention reads from
  disk (`retention`: notices file, ledger heads, reserves, names), the ledger's record formatting
  (`ledger`), terminal/JSON/spreadsheet output (`render`) and the CLI text grammars (`grammar`).
  Each has a timeout (a hang is a finding) and an RSS limit (unbounded memory is a finding), seeds
  from `tests/corpus/malformed`, and a corpus that persists between nights. A crash is minimized
  into `tests/corpus/malformed` with a regression test; `tests/test_parser_properties.py` holds the
  matching quick Hypothesis properties for PR CI and `tests/test_fuzz_harnesses.py` smoke-runs every
  harness.
  - Deferred: deleting superseded `fuzz-corpus-*` cache keys (`gh cache delete`) - the nightly merge
    keeps each key small and GitHub evicts least-recently-used keys; revisit if pip caches get evicted.
  - Deferred: a `keep_recent` survival invariant in `fuzz_retention.py`'s recovering scan - which parts
    recovery may legitimately remove (reserves, damaged parts) needs a retention-owner decision first.
- Branch coverage of `src/ironbird` gates CI: the `coverage` job runs `tools/coverage.sh -n auto` (real-cFS tests skipped) and fails under `fail_under` in `pyproject.toml`.
  - Deferred: pytest keeps a predictable `/tmp/pytest-of-USER` base dir even after 9.0.3 (symlinks are
    refused, but another user can pre-create it and make `tmp_path` tests fail). On shared SSH hosts run
    tests with `--basetemp` or a private `TMPDIR`.
- E2E: the mock flight node is sent malformed commands, and the ground side is sent
  malformed telemetry, at rate, asserting the engine keeps capturing and the errors
  coalesce.
- Terminal-injection test: a telemetry string with escape sequences and markup
  renders inert.

## Verification against real cFS (every stage)

A mock (ironbird acting as the vehicle node) serves quick development checks; the
acceptance gate for each stage is a real cFS instance.
- Build public NASA cFS (`nasa/cFS` bundle, native `pc-linux` / simulation target)
  out-of-tree (`../build/cfs` or scratch), as the normal user. It runs without root
  (OSAL permissive mode). Script it as `tools/cfs/build.sh` + `run.sh` and add a CI job
  that builds (cached) and runs it.
- Messaging path: commands over UDP to `ci_lab` (default port 1234); telemetry from
  `to_lab` (port 2234) after sending its enable-output command with our host address.
- CCDD for the test set: hand-authored placeholder CCDD JSON from the cFS headers for
  `sample_app`, `ci_lab`, `to_lab`, cFE `TIME` and cFE `ES`. Command/function codes and
  layouts are taken from the checked-out source, not memory.
- Header profiles: `ccsds_v1_cfs_cmd.toml` must reproduce cFE's command secondary
  header (function code + checksum) and its checksum algorithm exactly. The native
  build does not validate command checksums (`tools/cfs/NOTES.md`), so a successful
  command does not prove the checksum; unit tests against the algorithm cover it.
- Stage 1 acceptance cases:
  - `TO_LAB` enable output -> telemetry starts flowing; `ib listen` decodes cFE ES and
    TIME housekeeping fields to sane values.
  - `SAMPLE_APP` NOOP and reset counters -> command counters in its HK telemetry
    change as expected; an arg-bearing command (e.g. TIME set/add clock adjustment,
    or a `sample_app` command with a payload) is accepted and reflected in TIME HK/
    diag telemetry.
  - cFE TIME NOOP and HK/diag decode (clock state, MET, STCF).
  - Events: `SAMPLE_APP` NOOP -> `ib events` shows the `SAMPLE_APP` information event
    (id 3) with the right app, id, type and text and the ledger holds it in full;
    `--min-type error` shows a TIME invalid-STCF error event and hides the information
    event; events also appear in the `ib listen` stream with their category; EVS, SB and
    TBL housekeeping decode.
  - cFE ES write-system-log-to-file command (the on-demand syslog dump; exact
    command name/code confirmed from source): command accepted, the file appears in
    the cFS filesystem path, ES HK counters reflect it.
  - Deliberately malformed commands, ledgered with the exact bytes sent: a header length
    shorter than the command the app expects -> that app's (ES/TIME/SAMPLE_APP) command
    error counter increments; a header length larger than the datagram -> CI_LAB
    `IngestErrors` increments; a bad checksum is accepted by this build (pinned as a
    characterization test).
  - Automated as `tests/cfs/test_acceptance.py` (marker `cfs`, opt-in: `IRONBIRD_CFS=1`
    or `-m cfs`), driving the `ib` CLI against a cFS started by `tools/cfs/run.sh`.

## Stage 2 - recording, replay, filters, serial, variable-length payloads

Stage 2 makes captures durable and reviewable from the CLI: every frame that crosses a
link is recorded raw, replayed and exported through one filter language, over UDP or
serial, with variable-length payloads decoded. It also pays down the Stage 1 carry-over
list (outline item 2 below), mostly as the foundation the features need.

Out of Stage 2: TUI and its shared-memory ring (Stage 3; the frame encoding below is
designed so the ring can carry it), detached engine and control socket (Stage 3),
replay-to-wire (Stage 5 send modes), xlsx (Stage 6), arrays of structs in the CCDD.

**Delivery rule.** Each sub-step is one short-lived branch and PR off `main`, merged on its
own, with Stage 1 behaviour intact: the full Stage 1 suite and the real-cFS acceptance
suite stay green at every merge. Each sub-step lands its own error codes, corpus entries,
tests, README section and benchmark. Where the design below fixes a format or an
interface, later sub-steps build on it unchanged.

### Sub-step map

| Step | Title | Depends on | User-visible result |
|------|-------|-----------|---------------------|
| 2a | Structured notices, immutable shared data | - | `--verbose` notices point at their ledger record |
| 2b | Frame-yielding engine, transport factory | 2a | none (refactor); malformed frames reach consumers |
| 2c | Byte-bounded memory, receive errors | 2b | oversize floods cannot exhaust memory; `IB-TX-003`, `IB-ENG-001` |
| 2d | Ledger under floods, disk full, retention | 2c | bounded ledger growth, disk-full reserve, exit code 6, retention warnings, `ib ledger prune`, `ib rec prune`; `[ledger]`, `[retention]` config |
| 2e | Recording format and writer | 2b | `ib record`, `--record`, `ib rec info/check` |
| 2f | Filter language, live `--where` | 2b | `ib listen/events --where EXPR` |
| 2g | Replay | 2e, 2f | `ib replay`, `--follow`, `ib rec repair` |
| 2h | Export CSV / text | 2g | `ib export` |
| 2i | Header profile flexibility | 2b | per-field endianness, trailer CRC, msgid_v2, epochs, `--header` |
| 2j | Variable-length payloads | 2i (codec overlap), 2h | counted and tail arrays in CCDD, encode and decode |
| 2k | Serial transport | 2b, 2c, 2i | `transport = "serial"` links with resync and reconnect |
| 2l | Stage 2 acceptance, throughput gate, docs | all | end-to-end cFS scenario, 10k pkt/s gate |
| 2m | Parallel export decode | export | worker pool by file offset (built); one-hour export re-measured with 200-byte frames: 199-217 s -> 55-70 s at the floor |

Parallel lanes once 2b is merged: {2c -> 2d}, {2e}, {2f}, {2i}; then 2g, 2h, 2j, 2k.

### S1. Frame and stream (fixed in 2b, used everywhere)

The unit the engine produces, the recorder writes, replay reads, filters test and (in
Stage 3) the ring carries. Built only by the engine's ingest path and the recording
reader, after validation, so its invariants are asserted, not checked.

```python
class Direction(StrEnum):
    RX = "rx"
    TX = "tx"


class FrameFlag(IntFlag):
    NONE = 0
    HAS_MID = 0x01  # mid was peeked from the profile's MID window
    TRUNCATED = 0x02  # data cut at max_packet_bytes; orig_len is the size on the wire
    GARBAGE = 0x04  # serial: bytes skipped while resynchronising, not a packet
    STALE = 0x08  # serial: partial packet flushed by the inter-byte timeout


@dataclass(frozen=True, slots=True)
class Stream:  # one direction of one link, as seen by this process
    id: int  # u16, unique within a session and its recording
    link: str
    node: str  # node whose CCDD and profiles decode it (link.destination)
    kind: MessageKind  # what the bytes are: command or telemetry
    direction: Direction
    transport: str  # "udp" | "serial"
    endpoint: str  # sanitized display text: "udp 0.0.0.0:2234", "serial /dev/ttyUSB0"


@dataclass(frozen=True, slots=True)
class Frame:
    seq: int  # u64, session-wide, strictly increasing from 1, assigned at ingest
    time_ns: int  # CLOCK_REALTIME taken in the transport callback (receive or send)
    stream: Stream
    source: str  # interned peer text ("" for serial)
    mid: int | None  # peeked, used only for routing and filtering, never trusted
    flags: FrameFlag
    orig_len: int  # == len(data) unless TRUNCATED
    data: bytes  # len(data) <= max_packet_bytes
    # __post_init__ asserts: HAS_MID iff mid is not None; TRUNCATED iff orig_len > len(data);
    # the flag-combination rules of S3 "Reading"; len(data) <= max_packet_bytes
```

- `seq` gives total order across links and makes loss visible. It is session-wide, so a
  recording that excludes a stream (`--link` subset, a stream with no recorder) is not
  contiguous: within a recording, seq is contiguous except where a GAP record says why,
  and the writer emits a GAP with reason `not_recorded` (stream, count, seq range) for
  frames of streams it was not given, so a hole is never unexplained.
- MIDs are limited to 32 bits: the codec rejects a profile whose `mid_bits` exceeds 32
  at load (`IB-HDR-002`), matching the CCDD's existing 32-bit MID cap.
- Decoded results pair with their frame: `Decoded(frame, packet)` replaces Stage 1's
  `Received`, so live and replay share one render and filter path.

### S2. Engine data flow (2b, bounded in 2c)

```
transport callback (loop thread)        engine ingest (cheap, per frame)              consumers
recvmsg_into / os.read + framer  --->   seq, Frame, peek MID, Codec.check()  --->  sinks: Recorder, stats
                                         malformed -> report (coalesced)     \-->  per-consumer queue (bytes-bounded)
                                                                                    -> filter -> decode -> render
```

- **Push ingest.** Transports call a receiver callback from the loop's reader callback;
  the engine builds the frame and hands it to *sinks* synchronously (recorder, stats)
  before any consumer queue. A slow consumer (a stalled stdout) can then never cost a
  recorded frame: its own bounded queue overflows instead, counted as `IB-ENG-001`
  ("N frames not shown; still recorded").
- **Validation at ingest, decode in the consumer.** `Codec.check(kind, data)` is the
  cheap part of the decode boundary: size bounds, MID known, header length field, fixed
  fields (one precompiled mask compare over the header word), payload size range, and
  the checksum if the profile has one. It reports malformed frames at ingest whatever
  the consumer filters, keeping Stage 1's semantics. `Codec.decode` calls `check` first,
  then unpacks fields; the consumer's decoder reports only what `check` did not
  (variable-length counts), so nothing is reported twice. Replay has no ingest and
  reports everything at decode.
- **Interfaces.**

```python
class Receiver(Protocol):
    def __call__(self, data: bytes, time_ns: int, source: str,
                 orig_len: int, flags: FrameFlag) -> None: ...

class Transport(Protocol):
    @property
    def description(self) -> str: ...
    async def open(self, receiver: Receiver | None) -> None: ...  # None: send-only
    async def send(self, data: bytes, *, confirm: bool = False) -> None: ...
    def stats(self) -> TransportStats: ...       # frozen snapshot
    async def close(self) -> None: ...

TRANSPORTS: Final[Mapping[str, TransportFactory]]  # MappingProxyType({"udp": ..., "serial": ...})
def open_transport(link: Link, end: LinkEnd, framing: Framing | None) -> Transport

class FrameSink(Protocol):
    def append(self, frame: Frame) -> None: ...  # synchronous, cheap, never raises

class Session:
    async def capture(self, routes: Sequence[Route], *, sinks: Sequence[FrameSink] = (),
                      queue_bytes: int = CONSUMER_QUEUE_BYTES) -> Capture: ...
    def decoder(self, *, report_checked: bool) -> FrameDecoder: ...

class Capture:   # async iterator of every frame: valid, malformed, unknown, garbage
    streams: tuple[Stream, ...]
    def __aiter__(self) -> AsyncIterator[Frame]: ...
    def stats(self) -> CaptureStats: ...
    async def close(self) -> None: ...
```

`transport/__init__.py` asserts at import that the keys of `TRANSPORTS` equal
`config.SUPPORTED_TRANSPORTS` (config cannot import the transports without a cycle), so
config validation and the factory cannot disagree. A transport that is open for a link is owned by the
session and shared by its sends and receives (a serial device can be opened once).

### S3. Recording file format `.ibrec` v1 (fixed in 2e)

All integers little-endian, explicit (`<` structs), independent of host. The file is a
24-byte preamble followed by records; everything after the preamble is CRC-checked.

**Preamble (24 bytes):** magic `89 49 42 52 0D 0A 1A 0A` (`\x89IBR\r\n\x1a\n`: high bit,
CR-LF and ^Z catch text-mode and 7-bit transfer damage), `u16 major = 1`, `u16 minor = 0`,
`u32 flags = 0`, `u64 nonce` (from `os.urandom` when the file is created; each split part
has its own).

**Why a nonce.** Frame data comes from the wire, so a packet can contain bytes that look
like a record, and a resync scan over a damaged file could lock onto it. The nonce
(chosen after the traffic it will hold is unknowable) seeds every CRC, so bytes forged
before the file existed cannot carry a valid CRC.

**Record envelope (12 bytes)**, record start 8-byte aligned, zero padding after the body:

| Offset | Type | Field |
|--------|------|-------|
| 0 | u32 | `body_len` (bytes after the envelope, padding excluded) |
| 4 | u8 | `type` |
| 5 | u8 | `flags` (0 in v1) |
| 6 | u16 | reserved (0) |
| 8 | u32 | `crc32`: `zlib.crc32(envelope[0:8] + body, nonce32)` (`nonce32` = low 32 bits of the preamble nonce as the CRC seed) |

**Record types.** Types below 0x80 are *critical* (a reader that does not know one stops
with `IB-REC-005`); 0x80 and above are *skippable* extensions, so a minor version can add
them without breaking old readers.

| Type | Name | Body | Max body |
|------|------|------|----------|
| 0x01 | META | JSON (`ironbird-rec-meta/1`): created UTC, session id, ironbird version, host, user, pid, sanitized command line, acts-as node, config path + SHA-256, `max_packet_bytes`, per-node adapter, whether its definitions are embedded (`embedded`), and definition hashes, part number | 1 MiB |
| 0x02 | BLOB | embedded definition: `u8 kind` (1 CCDD, 2 command profile, 3 telemetry profile), node name, adapter name, SHA-256, content | 8 MiB + 1 KiB |
| 0x03 | STREAM | stream definition (S1 fields), before the stream's first frame | 4 KiB |
| 0x04 | SOURCE | `u16 id` + peer text, before first use; table capped at 4096, overflow uses id 0xFFFF "(other)" | 256 B |
| 0x05 | FRAME | frame (below) | 32 + `max_packet_bytes` |
| 0x06 | GAP | stream, reason (kernel drop, queue drop, recorder overrun, link down, not recorded), count, first/last time, seq range | 64 B |
| 0x07 | CHUNK | chunk summary (below) | 2.2 KiB |
| 0x08 | MARK | session events (start, stop, signal, link up/down) and, later, user notes | 4 KiB |
| 0x09 | INDEX | `u32 n` + n x `u64` offsets of CHUNK records | 16 MiB |
| 0x0A | TRAILER | `u64 index_offset`, `u64 frame_count`, `u64 last_seq`; always the last record | 24 B |

**FRAME body (32-byte fixed part + data):**

| Offset | Type | Field |
|--------|------|-------|
| 0 | u64 | `seq` |
| 8 | u64 | `time_ns` |
| 16 | u16 | `stream` id |
| 18 | u16 | `source` id |
| 20 | u16 | `flags` (FrameFlag; unknown bits are corruption) |
| 22 | u16 | reserved (0) |
| 24 | u32 | `mid` (0 unless HAS_MID) |
| 28 | u32 | `orig_len` |
| 32 | bytes | `data`, `body_len - 32` bytes |

**CHUNK summary.** The writer closes a chunk every 1 MiB or 1 s, whichever comes first:
`u64 chunk_start` (offset of the chunk's first record), first/last seq, **min/max**
`time_ns` over the chunk's frames (CLOCK_REALTIME can step backwards, so first/last are not
bounds; a step is also a MARK record), first/last `mono_ns` (CLOCK_MONOTONIC read with the
frame's `time_ns`, for pacing and for ordering across a clock step), `u32 frames`, `u32 bytes`, `u32 frames_without_mid`, `u16 flags` (bit 0:
MID table overflowed), `u16 n`, then n x (`u32 mid`, `u32 count`) sorted by MID, n <= 256.
Summaries let replay and export skip chunks by time range or MID set, give `ib rec info`
per-MID counts without reading frames, and are the work units for a decode worker pool.

**Writing and crash safety.**
- Create with `O_CREAT | O_EXCL`, mode 0600, directory 0700; never overwrite. The writer
  holds `flock(LOCK_EX)` on the file until it closes or dies (the kernel drops it), which
  lets `replay --follow` tell a live writer from a dead one (2g). Order on
  open: preamble, META, BLOBs (definitions, see decision D1), STREAMs, then `fsync` the
  file and its directory so the file survives a crash from the first frame on.
- `Recorder.append(frame)` (a sink) encodes into a `bytearray` with precompiled structs;
  at 256 KiB or every 250 ms the buffer goes to a writer thread (`os.write`, releases the
  GIL, handles partial writes). `fdatasync` once per chunk by default
  (`recording.fsync = "chunk" | "always" | "never"`): a power loss loses at most about
  1 s, a crash at most what was not yet handed to the disk (the 250 ms flush interval plus up
  to one timer tick, about 500 ms at the worst), a clean stop or signal nothing.
- Back-pressure is bounded: in-memory plus queued bytes are capped
  (`recording.max_buffer_bytes`, default 256 MiB, about 2 minutes at the 10k pkt/s
  target). Above it, frames are dropped and counted, and a GAP record (reason
  `recorder_overrun`, seq range) is written once there is room; `IB-REC-003` is an
  error-level notice, never coalesced away into silence.
- Transport drops (kernel, queue) never received a seq; the engine turns their counter
  deltas into GAP records on its 1 Hz tick, so a replay shows every loss and where.
- Close: final CHUNK, INDEX, TRAILER, `fdatasync`, close. On SIGINT/SIGTERM/SIGHUP the
  close runs in the cancellation path; it ends when the writer makes no progress for 5 s
  (a draining backlog is waited for), leaving a readable file without a trailer.
- Write failure (ENOSPC, EIO): `IB-REC-002`, recorder stops, capture goes on;
  `ib record` exits 1 at once, other commands with `--record` finish and exit 1. Free
  space: refuse to start below `recording.min_free_bytes` (default 1 GiB), check every
  10 s, warn (`IB-REC-010`) when the projected time to full drops under 10 minutes.
- Optional split (`--split 1GiB` / `--split 1h`): each part is a complete file
  (`<name>.p0002.ibrec`), its META naming the session, the part number and the previous
  part's last seq.

**Reading (untrusted input).**
- Plain buffered `os.pread` of 1 MiB blocks; no `mmap` (a file truncated or rewritten
  under the reader, e.g. by `--follow` or NFS, would raise SIGBUS).
- Per record, in order: envelope present (else torn), `body_len` within that type's
  maximum and minimum, body present (else torn), CRC (else damaged), type known or
  skippable, then type rules: FRAME stream and source ids already defined, data length
  <= META `max_packet_bytes` <= 65535, only known flag bits, seq strictly increasing,
  and the frame consistency rules below; BLOB SHA-256 matches its content; INDEX offsets increasing
  and inside the file. Every yielded frame passed its CRC.
- **Frame consistency (so `Frame` asserts are unreachable from a file).** `TRUNCATED` is set
  iff `orig_len > len(data)` (`orig_len < len(data)` is damage); `mid == 0` when `HAS_MID`
  is clear (the reader then yields `mid=None`); meaningless flag combinations are damage:
  `GARBAGE` with `STALE`, `GARBAGE` with `HAS_MID` or `TRUNCATED`, `GARBAGE` or `STALE` on a
  stream whose transport is not serial. Reserved fields and padding bytes must be zero.
- **Resync is conservative (untrusted).** After damage the scan to the next valid record
  accepts a candidate only if it passes every record rule above with the nonce-seeded CRC,
  its `seq` (FRAME) is greater than the last good `seq`, its padding is zero, **and** it is
  followed by a second valid record at the offset its length implies (two chained valid
  records). A lone plausible record never ends damage.
- **Torn vs. damaged.** Damage reaching end of file with no valid record after it is a
  *torn tail* (the normal result of a crash): warning `IB-REC-007`, playback complete up
  to it. Damage followed by a valid record (found by scanning 8-byte aligned offsets) is
  *mid-file damage*: `IB-REC-006` with the offset and span; playback stops there unless
  `--skip-damage` resumes at the next valid record (lost frames show as a seq gap).
- **Index is a hint, never trusted.** A valid TRAILER leads to the INDEX; every CHUNK it
  points at is checked (envelope, CRC, type) when used. A missing or bad index falls
  back to a forward scan (`IB-REC-008`, info level), which `ib rec repair` makes
  permanent by copying the valid prefix plus a fresh index into a new file. The original
  is never modified (evidence).
- Embedded definitions load through the same strict loaders, from bytes, labelled
  `FILE#ccdd/<node>` in errors; header profiles from a recording are untrusted
  configuration and refuse the `python:` escape hatch.
- Strings from META, STREAM and SOURCE records are sanitized before display.

### S4. Filter language (fixed in 2f, used by live, replay, export)

A small expression language compiled to a closure tree. No `eval`, no regular
expressions; parsing and evaluation are linear in the input.

```
expr      = term { "or" term }          (parsed to one n-ary OR node)
term      = factor { "and" factor }     (parsed to one n-ary AND node)
factor    = "not" factor | "(" expr ")" | predicate
predicate = name cmp literal
          | name "in" "[" literal { "," literal } "]"
          | name "contains" STRING
cmp       = "==" | "!=" | "<" | "<=" | ">" | ">="
name      = IDENT { "." IDENT }
literal   = INT | HEX | FLOAT | STRING | IDENT | TIME
INT       = [ "-" ] digits              (the sign belongs to the literal; there is no unary
FLOAT     = [ "-" ] digits "." digits    minus, so `x == -1` and `x >= -0.5` work)
```

`TIME` is ISO 8601 UTC with `Z` or an offset (`2026-10-29T12:00:00.5Z`); naive local
times are rejected. `IDENT` literals are resolved by the left-hand name: message names,
category names, enum labels, node and link names, severities.

| Level | Names | Cost |
|-------|-------|------|
| frame | `seq`, `time`, `len`, `node`, `link`, `dir` (rx, tx), `kind` (command, telemetry), `source`, `mid`, `truncated`, `garbage` | none |
| model | `category`, `msg` (telemetry, by MID) | dict lookup |
| check | `status` (ok, malformed, unknown) | `Codec.check` |
| decode | `msg` (commands), `fc`, `hdr.<field>`, `htime` (header time, 2i), `<MSG>.<field>`, bare `<field>` (any message that has it), `event.app`, `event.id`, `event.type` (DEBUG..CRITICAL, ordered), `event.text` | full decode |

- **Names.** `hdr.` and `event.` are reserved namespaces, as are the frame, model, check and
  decode names in the table. Reserved names always win: a bare `mid`, `seq` or `status` is the
  frame's whatever a CCDD calls its fields, so a CCDD update can never change what a script
  means. A CCDD field with a reserved name is reached as `MSG.field` (`TLM_A.mid`); a message
  called like a reserved word has its fields reached by their bare names (`hdr.x` and
  `event.x` always mean the namespaces). A bare namespace (`hdr == 1`) is `IB-FLT-002`, with
  the `MSG.field` spelling of a CCDD field of that name in the details.
- **Semantics.** A predicate on something a frame does not have (a field of another
  message, a decode-level name on a malformed frame) is false; `not` inverts that, so
  `not X.f == 1` matches other messages. A `GARBAGE` frame (serial bytes skipped while
  resynchronising) is malformed whatever its bytes would decode to: `status` is `malformed`,
  it is never decoded and nothing that needs a decode matches it. `in [a, b]` is `== a or
  == b`: each item is judged against each field on its own, an item a field cannot hold
  (a label its enum lacks, a number for text) is simply never equal there, and a message
  is out only when no item fits it. `x != L` is `not (x == L)` for every message that has
  the field, including those whose field cannot hold `L` (`mode != SCIENCE` is true for a
  message whose `mode` has no `SCIENCE`); a message without the field is false, as above.
  A float literal is rounded to the width of the field it is compared with (a float32
  field holds float32 values, so `ratio == 0.1` is true for a stored 0.1f); a decimal
  compared with an integer field is exact (`big > 18446744073709551614.5`). Precedence:
  `not` > `and` > `or`.
- **Compilation** against the CCDD models in use (recording or config):
  `compile_filter(text, models) -> Filter(source, mids, needs_decode, match)`. `mids` is
  the candidate MID set derived from the tree (`and` intersects, `or` unites, `not` makes
  it unknown), applied to `frame.mid` before anything is decoded; `needs_decode` decides
  whether non-candidates are decoded at all. Names, types and literals are checked at
  compile time (`IB-FLT-002/003`), so a typo fails before any packet is read. A filter that
  can never match (an `and` whose operands share no MID) is `IB-FLT-003` too, as is one
  whose candidates share no MID with the run's `--mid` or with the MIDs of event messages.
- **Limits** (`IB-FLT-004`): 4096 characters, 1024 tokens outside the brackets of `in` lists,
  depth 32, 1024 `in` items (counted by the parser, not as tokens, so the limit is the one in
  force), numeric literals of at most 40 characters (sign included). Depth counts every nested `not`
  and every parenthesis; flat `and`/`or` chains are n-ary nodes evaluated iteratively, so
  they add no depth and cannot recurse deeply. Non-ASCII is allowed only inside strings.
- **Errors** are one line with the column and a short excerpt; the details carry the
  expression with a caret line and up to three close-match suggestions (`difflib`). The
  query is clipped to 64 characters; every candidate name is checked against the cheap
  similarity bounds (length, letter counts) and the 256 best by that bound are compared in
  full, so a hostile CCDD or expression cannot make suggestion matching expensive and a name
  that sorts late is as findable as one that sorts first. In the echo, characters that are
  not printable or that reorder text (right-to-left letters, Arabic digits, bidi controls)
  are shown as `?`, one for one, and the caret is placed by display width (wide characters
  take two columns, combining marks none). `IB-FLT-*` codes exit 2 like other usage errors.
- `--mid` stays as sugar for `mid in [...]`; `--where` combines with it by `and`.

### S5. Notice (fixed in 2a)

```python
class Level(IntEnum):
    INFO = 1
    WARNING = 2
    ERROR = 3


@dataclass(frozen=True, slots=True)
class Notice:
    code: Code
    level: Level
    key: str  # coalescing key: code + MID + stream/context
    summary: str  # sanitized, one line, no count suffix
    count: int = 1  # occurrences this notice stands for (1 = first)
    window_s: float = 0.0  # span the count covers (0.0 for the first)
    ledger_n: int | None = None  # record number queued for the latest occurrence, if any

    def line(self, *, verbose: bool = False) -> str:
        """'error IB-DEC-005: ... (x37 in 10 s)'; verbose appends ' [ledger n=1234]'."""
```

The coalescer emits `Notice` values instead of strings; front-ends render them.
`Ledger.record` returns the record number so a notice can point at its full record
(`--verbose` appends `[ledger n=1234]` to every notice that has one and prints the ledger
file path once at start; the TUI details pane opens that record).
- `ledger_n` is the record number **queued** for the latest occurrence that had one. It is
  written unless the ledger is still stalled when the process ends (2d; reported as
  `IB-LED-001`) or the process is killed before the queue drains. `record` returns
  `None`, and the occurrence has no pointer, when the ledger is disabled (`IB-LED-002`),
  the queue was full and the record was refused (counted by `ledger.dropped`), evidence
  sampling (2d) skipped that occurrence, or the record's tier is counted only (over its
  allowance, writing into the reserve, or stalled; 2d). The coalescer keeps the last
  non-`None` pointer of a window.
- After rotation (2d) `n` stays session-wide, but finding it would mean scanning parts, so
  the pointer then names the part too: `Notice` gains `ledger_part: int = 1` and the
  verbose suffix becomes `[ledger n=1234 file=<stamp>-<session>.p0003]` (no `file=` for
  part 1). A record written into the active reserve names the part number the reserve
  takes when it retires; until then the file is `<stamp>-<session>.rNNNN.reserve`.

### S6. Ring compatibility (decided now, built in Stage 3)

The Stage 3 ring carries the S3 envelope plus FRAME body unchanged, with STREAM and
SOURCE records travelling the same way, so ring readers, recording readers and worker
pools share one decoder (`frame_codec.py`). Frames are self-delimiting, position
independent, CRC-checked and at most `12 + 32 + max_packet_bytes` bytes (`44 + max_packet_bytes`), so they fit
either a fixed-slot ring (slot = `round_up(44 + max_packet_bytes, 8)`) or a variable-length
byte ring. Which shape is Stage 3's call (decision D9); Stage 2 only guarantees the encoding.
A reader that attaches late has missed the STREAM and SOURCE records it needs to interpret
FRAMEs, so Stage 3 must give the ring either a side table of live STREAM/SOURCE definitions
that attachers read first, or periodic re-emission of them in the ring itself (a frame
whose ids are undefined is skipped and counted, never guessed).

### 2a - Structured notices, immutable shared data

Deliverables
- `notice.py` (S5); `Coalescer` emits `Notice`; CLI renders `Notice.line()`, output text
  unchanged from Stage 1 at default verbosity.
- `Ledger.record` returns its record number, or `None` when no record was queued
  (disabled, failed, or queue full: the new record is refused and counted, never an older
  one evicted; evidence-tier records, including wire-origin errors, have a capped slice of
  the queue so a flood is unlikely to crowd out essential records, but capture of an
  essential record is not guaranteed when the queue is full). `record_error` also returns `None` when its prompt flush failed.
- Immutability: `Header.values`, `checksum.REGISTRY`, codec profile and layout tables
  as `MappingProxyType`; `Session.stats` becomes private with
  `stats_snapshot() -> Mapping[int, MidStatSnapshot]` (frozen); public collections
  returned as tuples (`find()`); `Session.config`, `node`, `ledger` read-only properties.

Verification: unit tests that notices coalesce exactly as Stage 1 lines did (counts,
windows, group fold-in); a light test that shared tables reject mutation; Stage 1 E2E
and cFS acceptance unchanged.

### 2b - Frame-yielding engine and transport factory

Deliverables
- `frame.py` (S1), `engine.py` (ingest, `Capture`, sinks, consumer queues) split out of
  `session.py`; `Listener`, `EventStream` and `Responder` rebuilt as capture consumers
  that decode. Malformed and unknown-MID frames are yielded to consumers (and to sinks).
- `Transport` protocol with `open(receiver)`, `send(data, confirm=)`, `stats()` (S2);
  `TRANSPORTS` registry and `open_transport()`; UDP ported to push ingest.
- `Codec.check()` as the first half of `Codec.decode()`; the header gets a precompiled
  fixed-field mask/value pair so the check is one integer compare.
- Link config takes a transport-specific shape: UDP keeps `command_endpoint` /
  `telemetry_endpoint` at the link level (Stage 1 configs load unchanged); 2k adds a
  `serial = {...}` table. `Link` holds `udp: UdpLinkSpec | None` and
  `serial: SerialLinkSpec | None`, exactly one set (asserted after validation).
- TX frames: `send_command` and responder replies pass through ingest as `Direction.TX`
  frames, so a process that records also records what it sent.

Decisions
- Push ingest over a per-transport queue and pump: one fewer hop, and the recorder is
  ahead of every consumer by construction.
- Validation at ingest is header and size only; field unpacking stays in consumers.

Verification: Stage 1 suite unchanged in behaviour; new unit tests of ingest ordering
(sinks see every frame even when a consumer queue is full), seq monotonicity across two
links, malformed frames yielded with flags; ingest-only benchmark (frames/s on loopback) as a
baseline for the 10k gate; cFS acceptance unchanged.

As built (where the build differs from, or settles, the text above)
- `engine.py` holds `Engine` (ingest, sinks, per-link-end transports), `Capture`, `FrameDecoder`;
  `Session` wraps it (`capture()`, `decoder()`, `add_sink()`) and keeps `listen()`, `events()`,
  `respond()`, whose `Listener`, `EventStream` and `Responder` are capture consumers. `Received`
  is replaced by `frame.Decoded(frame, packet)`.
- A transport is one *link end* (`LinkEnd.SOURCE` receives telemetry and sends commands,
  `DESTINATION` the reverse), shared by that end's sends and receives; `open_transport(link,
  end, report)` builds it unopened (no `framing` argument until 2k). The UDP transport owns up to
  two sockets (a bound receive socket, a connected send socket opened by the first send so a
  listener does not need the command host to resolve). Beyond S2, the protocol has
  `local_address`, `facts()` (ledgered once after open, e.g. the receive buffer granted),
  `poll()` (1 Hz, off-loop counter refresh) and `send(..., handed_off=)`: the callback runs the
  moment the bytes leave the process, which `ib send` needs to tell "sent" from "not sent" while
  `confirm` still waits for an ICMP refusal. `Receiver` is a plain `Callable` alias.
- Sinks are session-wide: they see every frame the session ingests or sends from the capture's
  open to its close. Consumers receive RX frames only; TX frames (`send_command`, responder
  replies) reach sinks, so a recorder sees both directions.
- `Frame` cannot know `max_packet_bytes`, so it asserts the global 65535 cap; ingest enforces the
  configured cap by cutting longer data and setting TRUNCATED (the copy of the whole datagram
  before the cut is what 2c removes). A truncated frame is reported as `IB-DEC-002` at ingest.
- Consumer queues are bounded by frame count in 2b (`queue_frames`, default 16384, newest
  dropped); 2c adds the byte bound and `IB-ENG-001`. Until then an overflow keeps Stage 1's code
  `IB-TX-004`, worded as frames dropped from the consumer view. No recorder exists in 2b, so
  the notice says "still reached a sink" only for the frames a sink had received when they were
  dropped (counted per subscription), never "captured" unconditionally. A capture has one
  reader: a second reader that waits while the first is waiting raises `IB-INT-001` (the waiting
  reader is never the one refused). Ownership is not bound to the first reading task: on
  Python 3.11 `asyncio.wait_for(it.__anext__(), t)` runs each call in a new task, so a per-task
  owner would refuse that idiom; deferred to 2c with the byte bound if a real case appears.
- `Codec.classify`/`DatagramClass` are gone: `Codec.check` does their job and the rest of the
  boundary. Errors come in a fixed order: over the cap, shorter than the header, MID not in the
  CCDD, length field, fixed fields (`HeaderProfile.fixed_mask`/`fixed_value`, one compare),
  checksum, function code, payload size. `decode` accepts exactly what `check` accepts and
  returns the same error otherwise. `FrameDecoder(report_checked=False)` never re-reports a
  failure `check` already reported at ingest; 2j must report the errors only its decode can
  produce (variable-length counts) in both modes.
- The profile-load check that MIDs fit 32 bits is in `Codec` (`IB-HDR-002`, corpus
  `codec-hdr-mid-wider-than-32.toml`). `SerialLinkSpec` exists as a placeholder dataclass; the
  config still refuses `transport = "serial"` until 2k parses it.
- `Frame` and `Decoded` are `NamedTuple`s (`Frame` subclasses one to add the invariant asserts
  in a `__new__` that exists only when `__debug__`), `FrameFlag` stays an `IntFlag` for
  consumers while ingest works on plain-int `FLAG_*` constants and picks the `FrameFlag` from
  `FLAGS_BY_BITS`. A frame has a ninth field, `checked`: the `Codec.Resolved` token (message, header
  word, plus the codec, kind and `bytes` it was made from) of a frame that passed `Codec.check`
  at live ingest, `None` for a failed check and for any frame not built by live ingest.
  `FrameDecoder.decode` uses it to call `Codec.decode_resolved` (the second half of `decode`)
  instead of checking the packet again; a frame without it takes the whole `Codec.decode`.
  `decode_resolved` believes a token only when `token.codec is self`, the kind matches and
  `token.data is data` (a real check, also under `-O`), else it runs the whole `decode`; it never
  raises. `checked` is a cache, not identity: `Frame` equality, hashing, `copy` and pickling use
  the eight packet fields only (live frames are hashable and picklable and equal their
  replay-built twins), and `_replace`/`_make` rebuild through the constructor's invariant
  checks and drop the token. `Codec.resolve` is the one place the check
  runs, so the decode boundary stays single.
- The capture's queue owns every unread frame: iterating takes one frame as it is yielded, and
  `Capture.wait_frames()` hands the consumer the live deque to `popleft` from (`Listener` does
  so, so the receive-to-print path is one async generator, not a chain of them), so breaking out
  of an iteration and iterating again loses nothing. `Capture.next_batch()` (at most 512 frames)
  transfers what it returns to the caller.
  `BoundedWriter` writes whole chunks to a regular file or a terminal and `PIPE_BUF` slices only
  to pipes and sockets, where atomicity matters. Neither constructing one nor its thread ever
  waits on the stream: nothing flushes the stream's own buffer (a flush into a full pipe has no
  bound and holds the buffer's lock). That rests on one invariant: `Console` is the only writer
  of standard output and standard error once a command has begun (the confirmation question of
  `prune` aside, which is written and flushed on its own), and `main()` flushes both streams
  once, synchronously, before any console exists, so no text waits in their buffers. A line is
  encoded in one call with the stream's codec, without the mark that codec itself puts at the
  start (`"".encode(codec)`, cached per codec; a line that begins with U+FEFF keeps it), and with
  UTF-8 when that codec does not write a newline as the single byte `\n` (UTF-16 and UTF-32 would
  put a mark and two-byte newlines into every line) or cannot encode a sample line with the
  backslash escape (`idna`).
- Sinks are attached once however many holders ask (reference counted by identity), so one sink
  on two captures sees each frame once. A sink that raises is detached on its first failure and
  reported and ledgered once (`sink.detached`), never once per frame; its holders stay counted,
  so asking for it again re-attaches it and an old holder's release cannot detach it from a
  newer one.
- A UDP receiving transport stops at one synchronous instant: its close hands the receiver what
  the socket already holds (one read batch, as a wakeup would), stops reading, and reads,
  discards and counts what is still buffered (`TransportStats.unread_at_close`, ledger
  `rx.unread_at_close`, a `kernel_drop` GAP for a recorder). Only then does it read the kernel's
  drop counter, off the loop; a datagram arriving during that read came after the stop and is
  neither delivered nor counted. A capture stays subscribed until its link end's transport is
  closed (by `Capture.close` or `Engine.close`), so what the close hands over is queued for it
  and reaches the sinks: a recorder stopped under ordinary traffic records a clean tail. On a
  link end that was already losing frames the unread count is reported (`IB-TX-004`), and
  `Listener.close` reports the frames left unread in the queue, so a SIGTERM under overload
  accounts for every frame: `sent == shown + kernel drops + unread in the socket + unread in the
  queue`. Deferred: under overload, a kernel drop that happens during that final drop-counter
  read (after the stop) is still counted, which needs the just-emptied receive buffer to refill
  within milliseconds. `Engine.close` closes every link end's transport first and only then ends
  the captures, because a multi-end capture shares one queue and ending it after the first end
  would refuse what the next end's close hands over. Consumers therefore end after all link ends'
  transports have closed, so a hung transport close delays them (a signal still ends the
  process). A frame that does reach a link end whose capture queue is already closed (the other
  end of a capture that failed) is counted per subscription (`CaptureStats.after_close`) and
  ledgered, coalesced per poll, as `rx.closed_drops`; it still reaches the sinks. Frames a serial
  close flushes (a partial packet cut by the close) now reach the consumer queue as well as the
  sinks. A serial close likewise first hands over what the device already holds (one wakeup's
  reads) and counts the bytes left beyond that (`TransportStats.unread_bytes_at_close`, ledger
  `rx.unread_at_close` with `bytes`, one `kernel_drop` GAP of 1, since how many packets they held
  is unknown).
- Per-MID statistics count only frames that pass `Codec.check`.
- A link end's transport is opened, joined and closed under the end's lock: a capture subscribes
  inside the lock, the closer re-checks the subscribers inside it, and the end's state changes
  only after the close completes, so a close and an open of the same end cannot race for the
  port. A send that finds its transport closed under it is made again on the one that replaces
  it (`TransportClosed`, never reported as a link failure); a send after `Engine.close` is an
  `IB-TX-002` "not sent: the session is closing". `Engine.close` ends every capture's iteration. A transport open is bounded
  (`OPEN_TIMEOUT_S`, 5 s, `IB-TX-001`) and cut short by `Engine.close`, so a resolver that does
  not answer cannot hold the link end's lock. The timeout text names the step it was stuck on
  (`Transport.opening_step`, e.g. "resolve host of udp name:port", which for a send-only source
  is the command endpoint, not the telemetry one). Name lookups and `/proc` drop scans run in
  daemon threads (`ironbird.offloop`, signals blocked), never on the loop's default executor,
  which Python 3.11's `asyncio.run` joins with no time limit: a lookup that never answers is
  abandoned with its thread, so neither the exit nor a signal waits for it, and at most
  `RESOLVER_THREADS` (8) such threads are kept (past that an open of a name is refused,
  `IB-TX-001`; a numeric host is resolved on the loop with `AI_NUMERICHOST` and never waits). Every
  step of the 1 Hz tick is guarded: one that fails is reported (`IB-INT-001`, coalesced per step)
  and the ticking goes on, and one transport's failed `poll` does not skip the drop accounting of
  the others. `Session.__aexit__` closes the engine even when it is cancelled while it collects
  its background tasks. Deferred (PR #35 review): `/proc` scans start one short daemon thread per
  tick (about 100 us/s); a long-lived scanner worker is not worth its lifecycle code yet.
  Declined: clearing `opening_step` at `open()` start, since a transport is opened at most once
  (asserted). `EventStream` ends its iteration when its capture ends, cleanly or not,
  once the queued events are read; `_attach` re-checks `closed` under the lock, so a
  capture opened across a close raises (`IB-INT-001`, "the session is closed") and its transport
  is closed, never an iteration that does not end. A send made twice on a closed transport says
  whether the session is closing or another consumer closed the end twice.
- Ingest-only benchmarks (`tests/test_benchmarks.py`, names `*ingest_only*`): they time the
  receive side alone (a 200-byte valid telemetry packet from a separate sender process into a
  capture with a draining consumer that discards, 4-core dev host): one frame through ingest
  about 4 us; 73k packets/s saturated; 10k packets/s paced with zero loss. They say nothing
  about what a front-end sustains. The end-to-end guards are the `listen` ones:
  `test_listen_cli_at_the_target_rate_loses_no_output` (a separate `ib listen --format json`
  writing to a file, a separate sender at 10k packets/s of the large `MOCK_HK` packet: 30000 of
  30000 lines, no `IB-OUT-*`; the guard allows 5% host-side datagram loss) and
  `test_listen_path_costs_little_over_decode_and_render` (receive, queue, decode and JSON
  render at about 21 us per packet against 17.5 us for the bare decode and render; the guard is
  a 1.5x ratio so it holds on any host).

### 2c - Byte-bounded memory and receive-side errors

Deliverables
- UDP receive into a `max_packet_bytes` buffer with `MSG_TRUNC`, so the kernel reports
  the true size: over-cap datagrams become TRUNCATED frames with `orig_len`, decoded as
  `IB-DEC-002` (oversize) and recorded truncated.
- Consumer queues bounded by bytes (default 32 MiB) and count; overflow drops the
  newest frame for that consumer only, reported as `IB-ENG-001` (coalesced).
- Ledger: bytes-like fields truncated when the record is *created* (`raw` plus
  `raw_len`), and the queue bounded by bytes (64 MiB) as well as by count.
- `IB-TX-003`: listener socket errors in the read callback (anything but EAGAIN/EINTR)
  are counted, ledgered and reported coalesced; a persistent error (EBADF) ends the
  capture with that error.

Untrusted input: a flood of 64 KiB datagrams with a stalled consumer must keep process
memory bounded. Verification: E2E flood test with a paused stdout asserting a bounded RSS
(measured from `/proc/self/status`) and exact drop accounting (`sent == recorded ==
shown + not_shown`); unit test of the `MSG_TRUNC` path on loopback; corpus entry for an
oversize datagram.

As built (where the build differs from, or settles, the text above)
- **Edge cap.** `UdpTransport` reads into a `bytearray(max_packet_bytes)` with
  `recvmsg_into(..., MSG_TRUNC)`; on Linux the returned size is the datagram's true length even
  when it is longer than the buffer, so the kernel copies at most `max_packet_bytes` and a longer
  datagram becomes one `TRUNCATED` frame with `orig_len` = the wire size (`IB-DEC-002`). The
  receiver is called with data already cut. The cut in `Engine._ingest` stays as a backstop for a
  transport that does not cut (the serial transport of 2k will cut at its own framer); the
  `MSG_TRUNC` size semantics are Linux's, the only supported platform. The connected send socket's
  drain (`_on_tx_readable`) reads into a 1-byte buffer, so a peer that sends to the ephemeral port
  of our send socket costs no copy. `open_transport(link, end, report, *, failed=None,
  max_packet_bytes=DEFAULT_MAX_PACKET_BYTES)` and `TransportFactory` carry the cap and the failure
  callback; `TransportStats.rx_errors` counts failed reads; `facts()` ledgers `max_packet_bytes`.
- **Consumer queue.** Bounded by frames (`queue_frames`, default 16384) and bytes (`queue_bytes`,
  `CONSUMER_QUEUE_BYTES` = 32 MiB, on `Engine.open_capture` and `Session.capture`). A frame is
  charged `len(data) + FRAME_OVERHEAD_BYTES` (320: the `Frame` tuple, the bytes header, the check
  token), so tiny frames cannot dodge the bound through overhead; `queue_bytes` must admit one
  largest frame (`max_packet_bytes + 320`, asserted). A frame the consumer pops off the live deque
  (`wait_frames`, iteration) stops counting when the queue next reconciles its charge list with
  `items`: when the bound would be passed and every 64 offers, so the figure is never below the
  truth and the hot path pays no per-pop work. `next_batch` charges its batch until the consumer
  asks again (`wait`), so a consumer sitting on batches cannot exceed the bound. `CaptureStats`
  gains `queued_bytes`, `peak_bytes` (an upper bound on what the queue ever held) and
  `not_shown_bytes`. The queue is closed with an optional error: once drained, every read raises it.
- **Worst-case memory per hop** (default `max_packet_bytes` 2048; at the 65535 maximum only the
  per-frame figures change): UDP read buffer 1 x `max_packet_bytes`; one consumer queue
  `queue_bytes` (32 MiB) plus one frame being handled; the ledger queue 64 MiB estimated
  (48 MiB of it evidence), each record at most `max_raw_bytes` of raw bytes. A flood of 64 KiB
  datagrams therefore costs at most 32 MiB x captures + 64 MiB + buffers, whatever the rate and
  however stalled the consumer or the disk. Measured (flood test, `max_packet_bytes` 65535, 4000 x
  60000 B, queue_bytes 4 MiB, consumer never reading): RSS grew 4.2 MiB; the same flood on `main`
  grew it 235 MiB with every frame unread.
- **IB-ENG-001 replaces IB-TX-004 for consumer lag**: the consumer-queue overflow notice and the
  "listening ended with N frame(s) received but not shown" notice are now `IB-ENG-001`
  ("consumer fell behind, N frame(s) not shown so far; K of them still reached a sink"; no
  recorder exists before 2e, so the notice does not say "recorded"). `IB-TX-004` is left for the
  kernel's drops and for datagrams unread in the socket at close. The ledger's `rx.queue_drops`
  record gains `queue_dropped_bytes` and `queue_peak_bytes`.
- **Ledger.** `Ledger.record` cuts every top-level bytes-like field to `max_raw_bytes` and turns
  `bytearray`/`memoryview` into `bytes` when the record is created (a reused buffer cannot change
  a queued record), adding `<field>_len` (`raw_len`) with the full length. The written text is
  unchanged (`hex ...(+NB)`); `_Cut` carries the head and the omitted count so it survives to the
  formatter. Each record is charged `ENTRY_OVERHEAD_BYTES` (512) plus its str and bytes-like field
  sizes against `max_queue_bytes` (64 MiB) and, for evidence, `max_evidence_queue_bytes` (48 MiB);
  a record over either bound is refused and counted like one over the count bounds (the count
  bounds stay). `Ledger.pending_bytes` exposes the figure. Only top-level fields are scanned
  (nested containers are not; no caller nests bytes), and strings are charged, not cut. The
  `rx.malformed` record gains `wire_len` (the size on the wire, which differs from `raw_len` only
  past the cap).
- **IB-TX-003.** A failed `recvmsg` on the receive socket (anything but EAGAIN/EINTR) was held in
  the transport's pending send error; it is now counted (`rx_errors`) and reported through the
  transport's `report` callback, coalesced per link end like any notice, with the running count in
  the text. It is permanent, and ends the transport (reader removed, nothing spins), when the errno
  is EBADF, ENOTSOCK or EINVAL, or when reads have been failing with no good read in between for
  `RECV_FAIL_WINDOW_S` (5 s, by the transport's monotonic clock) or for `RECV_FAIL_BACKSTOP`
  (100000) reads, whichever comes first. The clock decides, so a burst of any number of failures
  inside the window never ends a capture; the count is only a backstop, because a failing read
  leaves its datagram queued and the loop retries at once (the dev host managed about 69000
  failed reads in the 5 s with the ledger on, so there the window ends it; a host failing faster
  than 20000 reads/s reaches the backstop first). A good
  read ends the failing episode, and two failures a window or more apart are separate episodes
  (nothing arrived in between to prove either way, and an error that clears itself must not
  accumulate toward a fatal one). A permanent failure calls the engine's `failed` callback, which ledgers
  `rx.failed`, flushes the drop accounting and closes the queues of every capture fed from that
  link end with the error: each consumer reads what was received before the failure, then its
  read raises the `IB-TX-003` error, which the CLI prints and exits 1 on like any coded error. No
  separate notice is shown for a permanent failure (the raised error is the report, so the user is
  not told twice), and the coalescer window still open for the failures that led up to it is
  dropped (`Coalescer.discard`, reached through `Session.withdraw_notices`), so no
  "(xN in T s)" summary of them can print after the fatal line; the count is in the fatal error
  and every occurrence is in the ledger. A capture opened on a failed link end is refused with the same error until the
  last capture of the end closes and the transport is replaced. A closed queue is offered
  nothing, so a link end that failed does not make its siblings count lag.
- **The closing notice** ("listening ended with N frame(s) received but not shown") is given only
  when the consumer queue itself refused frames (`CaptureStats.not_shown`), so what is left
  unread was behind because of lag. Frames merely in flight at SIGTERM, or lost to the kernel
  (`IB-TX-004` says so), no longer produce an `IB-ENG-001` they do not deserve.
- **Not done.** Reader ownership by task (2b's deferral) stays deferred: no real case appeared.
  The ledger still writes a malformed 64 KiB packet as ~190 KB of JSON (hex plus separators);
  bounding what a flood writes is the evidence sampling of 2d.
- **Deferred (PR #6 review).**
  - A link end whose receive failed keeps its socket open (reader removed) until every capture
    on the end has closed, because the transport is replaced only then. A CLI run ends at once,
    so it is harmless; the TUI and library (a long-lived session) should close the socket at the
    failure so the port is free and no kernel buffer fills behind a dead reader. Stage 3 (TUI),
    with the first long-lived consumer.
  - Nested bytes in the `args` or `tamper` of a ledger record (and of any record with a
    container-valued field) are not cut, charged or copied at creation: only top-level fields are
    scanned. No caller nests bytes today; 2d's ledger bounds revisit this when evidence sampling
    lands (a recursive walk would cost the hot path, so it needs a schema for which fields can
    carry bytes).
  - Ingest-only saturation knee: about 4% lower at 25k packets/s than on `main` (the per-frame
    byte charge in the consumer queue), within the host's run-to-run noise; the 1.5x guard and
    the 30000-of-30000-lines check at 10k packets/s hold. Revisit if a profile of 2d shows it.
- **Tests.** `tests/test_bounded_memory.py`: the edge for sizes 0..65507 and the whole corpus
  (Hypothesis over sizes and caps, buffer reuse), receive errors (transient, each fatal errno,
  the failing window, the count backstop, episode reset on a good read or a long gap, the fatal
  line being the last word, through `Listener` and `EventStream`), the queue (model-based Hypothesis
  over put/pop/take, held batch, closed with error), the ledger (cut at creation, buffer
  isolation, wide and strided memoryviews, byte bounds, Hypothesis over record sizes) and the
  flood end to end with exact accounting (`sent == received + kernel_dropped`, `offered == shown +
  not_shown`). Corpus: `packet-tlm-oversize-by-one.bin` (cap + 1 bytes, replayed through the UDP
  edge and the decoder).
- **Cost** (4-core dev host, best of several runs). `_FrameQueue.put` 160 -> 380 ns per frame;
  `Ledger.record` of a 200-byte raw packet record 0.95 -> 1.65 us, of a one-field state record
  0.83 -> 1.05 us. The ingest-only, `listen` path and end-to-end guards are unchanged within the
  host's run-to-run noise (the ingest-only saturation rate is about 70k packets/s, the listen
  path about 1.1-1.3x the bare decode and render against a 1.5x guard, 30000 of 30000 lines at
  10k packets/s).

### 2d - Ledger under floods, disk full, retention

Deliverables
- **Evidence sampling** per key (code, MID, stream) and 10 s window: every occurrence
  counted; the first 8 kept in full with raw bytes, then one sample per second; the rest
  summarised by one `rx.malformed.summary` record at window close (count, bytes,
  first/last time, first/last seq). A global raw-evidence budget
  (`evidence_raw_bytes_per_second`, default 256 KiB/s, token bucket) drops raw bytes, not
  records, beyond it. The key table holds at most 1024 keys per window (a key and its
  `|error` companion count as one, so a malformed frame costs one slot): a new key past
  that folds into one `other` key until the window closes, and the table is cleared at
  each window close. Nothing is evicted mid-window, so no key's count is split across
  two entries. Malformed records carry the frame `seq`, so with a recording running the
  full evidence is one lookup away.
- **Tiers, by who controls the rate.** Every record belongs to one tier:
  - *essential*: a rate bounded by the user's own actions or by ironbird's fixed timers:
    actions, commands the user sends (`tx.command`), responder replies within the reply
    rate (below), state changes ironbird makes, errors not caused by received data
    (config, transport open and send, I/O, internal), `ledger.*`, `retention.*` and
    `prune.*` records, periodic summaries. Never sampled, never subject to an allowance.
  - *evidence*: a rate the remote side or the environment drives: packet records, `rx.*`
    state records (`rx.first` per MID), malformed samples and summaries, a responder's
    received commands (`rx.command`, sampled per command name exactly like malformed
    records: the commanding peer sets their rate), wire-origin decode errors (`IB-DEC-*`
    from received bytes), errors a received command causes (`IB-RSP-*`), receive-side
    transport errors (`IB-TX-003`, `IB-TX-004`).
  - *events*: received cFS events, never sampled (decision D3), in a tier of their own.
  The tier is an explicit parameter of `record` and `record_error` (default by kind); a
  test checks every record name in `src/` against a tier table, so a new record cannot
  land in the wrong tier unnoticed.
- **Responder replies.** A reply is a transmission, but the peer's commands set its rate.
  Its `tx.telemetry` record is essential while within a fixed reply rate (token bucket,
  10 records/s, burst 600; not configurable). Beyond it the reply is still sent and is
  counted into one essential `respond.replies` record per 10 s window (count, bytes,
  counts per reply message, first and last time and sequence), so every reply has a
  trace, individual or counted, and a peer commanding at 10k/s grows the essential tier
  by at most about 14 MiB/h (10/s at about 400 B per reply record) plus the summaries.
  For `IB-LED-004` and exit 6 a counted reply is logged once its `respond.replies` record
  is written.
- **Allowances (decision D2).** The event and evidence tiers each have an allowance that
  grows with the session's run time: `allowance(t) = bytes_per_hour x max(1 h, t)`, `t` on
  the monotonic clock since session start, compared with the tier's bytes on disk. The
  first hour's worth is a floor that absorbs bursts at start, quiet seconds bank credit
  for later bursts, and only a rate sustained above `bytes_per_hour` reaches the cap.
  - Over its allowance a tier is *counted only*: `Ledger.record` returns `None` and the
    record is counted (records and raw-field bytes, per tier).
  - Recovery has hysteresis: writing resumes once the tier's bytes are at most
    `allowance - h`, `h = min(max(1 MiB, 1 % of allowance), bytes_per_hour / 60)`, so it
    does not flap per record and never waits longer than about 60 s of the allowance's
    growth (without the cap, 1 % of a 12 h event allowance is about 7 min). The bound
    holds once the allowance is growing, after the first hour: during the first-hour
    floor the allowance is constant and the tier's bytes on disk never shrink, so a tier
    that reached the floor stays counted only until the hour ends (and then up to about
    60 s more). That is intended: the floor is the budget for the hour. The first
    record written after resuming is preceded by a gap marker, `ledger.tier_gap` (tier,
    records and bytes counted, first and last time).
  - One `IB-LED-003` per episode per tier, displayed at most once per 10 min per tier
    (later episodes fold into the next line's count, e.g. `(x26 in 10 min)`); every
    episode is ledgered.
  - While the ledger writes into its reserve or is stalled (below), both tiers are counted
    only, whatever their allowance. `"unlimited"` removes a tier's allowance, never that
    rule.
- **Record size (measured).** An event record is the `rx.event` record that
  `EventStream._pump` queues, raw packet included as spaced hex. Method: encode a cFS
  long-format event (`EVS_LONG_EVENT` of `examples/ccdd/cfs.json`, 168 B on the wire with
  the cFS v1 telemetry header) and format its `rx.event` fields through `Ledger._format`,
  counting the line plus its newline: 856 B with a short message, 947 B with the full
  122-character text. Sizing below uses 947 B. Short-format events are smaller. A command
  record (`tx.command`) is 293 B for 8 command bytes, 462 B for 64 and 1039 B for 256;
  about 500 B is typical.
  - *Worst case.* Text fields decode as ASCII with `errors="replace"` and the ledger writes
    `ensure_ascii`, so every byte of `AppName` (20) and `Message` (122) that is 0x80 or
    above becomes `�` and every control byte `\u00XX`: 6 B per byte instead of 1. An
    event with every text byte 0xFF (raw bytes all 0xFF) is about 1.67 KB, 1.76 x the
    full-text record (an estimate through `Ledger._format` with representative envelope
    values; the sizing guard measures it exactly). Real cFS text is printable ASCII, so
    the sizing below keeps 947 B; the allowance bounds the disk whatever the record size
    (worst-case 12 h totals are unchanged), and only the time to reach it shortens: 30/s
    of all-0xFF events (about 172 MiB/h) reaches 160 MiB/h after about 56 min and is then
    counted only, with `IB-LED-003`. The margin is kept: raising the allowance for
    hostile text would only let a hostile source write more.
- **Sizing** (defaults; MiB = 2^20 B; events at 947 B). Events: 160 MiB/h (1920 MiB =
  1.875 GiB at 12 h). Evidence: 32 MiB/h (384 MiB at 12 h). The event allowance is sized
  so that 30/s sustained never reaches it and a 100/s burst of 15 min (up to 16 min)
  from a cold start, followed by 30/s sustained, stays under it: 154.4 of 160 MiB at the
  end of the first hour, after which 30/s (97.5 MiB/h) stays below the allowance's growth.

  | Event rate | Bytes/h | 12 h | Against 160 MiB/h |
  |------------|---------|------|-------------------|
  | 10/s (average) | 32.5 MiB | 390 MiB | never reached |
  | about 12/s (the test profile below) | 38.2 MiB | 458 MiB | never reached |
  | 30/s (typical active), sustained | 97.5 MiB | 1.14 GiB | never reached |
  | 100/s (burst) | 325 MiB | - | reached only if sustained 29.5 min from a cold start, 23 min after a first hour at 30/s, 46 min after a first hour at 10/s, about 4.6 h after six hours at 10/s |
  | 1000/s (runaway) | 3.2 GiB | bounded at 1.875 GiB | reached after 3 min; counted only beyond 160 MiB per hour of run time |

  Evidence is near zero in a healthy run; under a flood, sampling and the raw budget bound
  it to about 1 MB/s, so it reaches the first-hour floor within a minute and is then
  counted, with a trickle of samples as the allowance grows.

  12 h totals for one session, ledger plus recording. Telemetry belongs in recordings, not
  the ledger: at 100 pkt/s x 200 B a FRAME record is 248 B (12 B envelope, 32 B fixed
  part, 200 B data, 8-byte alignment), plus about 0.25 KiB of CHUNK per second: 86 MiB/h,
  1.01 GiB per 12 h. Essential records add little (10 000 commands are about 5 MiB).

  | Case | Events | Evidence | Recording | Total |
  |------|--------|----------|-----------|-------|
  | Expected (test profile, healthy wire) | 458 MiB | about 0 | 1.01 GiB | 1.46 GiB |
  | Active (30/s sustained) | 1.14 GiB | about 0 | 1.01 GiB | 2.15 GiB |
  | Worst case (both tiers at their allowance) | 1.875 GiB | 384 MiB | 1.01 GiB | 3.26 GiB |

  Against `retention.max_total_bytes` (8 GiB, decision D2): an expected 12 h run (1.46
  GiB) or an active one (2.15 GiB) fits several times over, so the warning appears only
  after several overnight runs. `IB-RET-002` is then shown during the run (the projection, once
  per process) and at the start of later sessions, at most once per `warn_interval` (24 h)
  until the user prunes or raises the cap.
- **Writer.** The ledger writes through a raw descriptor (`os.open` and `os.write`, no
  buffered text file) on one writer thread fed by the drain task; formatting stays on the
  loop at idle priority, so a slow or hung disk never blocks the loop or capture.
  - The writer is a daemon thread. Every file system call of the ledger runs on it: the
    open steps, writes, syncs, rotation, reserve allocation and retirement, and the
    heartbeat (`os.utime` on the active part's fd), so the heartbeat stops when the writer
    hangs and a hung writer cannot be mistaken for a live, idle one.
  - The writer loops on partial writes and tracks the offset of the last complete line, so
    it always knows exactly what reached the file.
  - `fdatasync` runs at most once per second when something was written, and at rotation
    and close, so a deferred error (NFS reports ENOSPC or EIO at sync or close, not at
    write) surfaces within about a second; the records written since the last good sync
    are then counted as possibly lost. A transmission record among them counts as
    unlogged (`IB-LED-004`, exit 6), whether the error came at a periodic sync, at
    rotation or at close: `ib send` syncs at close, so a deferred error on its one
    `tx.command` record gives exit 6, never a silent 0.
  - A write or sync still outstanding after 5 s is a stall, handled like a failed one
    (hung NFS server). The thread is never abandoned mid-line while the process runs: when
    the call returns, its result is handled like any other.
  - At exit the main thread waits for the writer (the last write attempt below) and for a
    retention scan still running, all drawing on one budget of 5 s (not 5 s per step), in
    slices that notice a signal: a signal ends the wait at once and takes its usual exit.
    A writer still blocked then is left to die with the process (daemon). Every record it
    had not confirmed counts as not written: a line the writer holds or has not taken yet,
    and a transmission written but not yet covered by a successful sync, each counted once
    by record number; a record that was written and synced is never among them. The exit line
    and exit 6 report them, naming the hung disk or file server and the remedy for it (not
    "free space"), and a hung disk cannot hold the process past the bound. A bug in the
    writer thread (an exception that is not an I/O error) puts the batch it held back,
    stalls the store and is reported (`IB-INT-001`), so the batch is retried and, if never
    written, counted at exit like any other.
- **Opening, and what refuses a transmission (decision D-b).** The ledger opens at command
  start: resolve the state directory, `mkdir` (0700), create part 1 with
  `O_WRONLY | O_CREAT | O_EXCL | O_APPEND | O_NOFOLLOW | O_CLOEXEC` (0600; `EEXIST` draws
  a new session id, three tries), take the lock, then write the first record,
  `ledger.open` (class `long` or `short`, command, ironbird version, pid, host). The steps
  run on the writer thread and the command waits for them at most 5 s; past that the
  open counts as a stall (transient, below), so a hung `mkdir` on a dead NFS server
  cannot hang the command.
  - *The lock* is `flock(LOCK_EX | LOCK_NB)`, retried for up to 1 s (every 20 ms) on
    `EWOULDBLOCK`: on a file just created `O_EXCL` only a checker probing liveness (which
    releases at once) or a reader can hold it, and a blocking `LOCK_EX` would hang behind
    a reader. Still refused after 1 s, or `ENOLCK`, `EINVAL` or `EOPNOTSUPP` (no lock
    support: NFS without a lock daemon, some FUSE file systems), and the session runs
    unlocked: never refused for it, one `IB-LED-009` warning (displayed at most once per
    `warn_interval` per directory, always ledgered with the errno), and its liveness
    rests on freshness alone (heartbeat, below). The unsupported-lock part of the rule
    (never refuse, warn once, fall back to freshness) applies to every lock 2d takes:
    reserves, the notices file, and retention's liveness test and prune's per-session
    lock (prune then relies on freshness and its `fstat` checks, as under the NFS caveat).
    The notices file is read and rewritten without its lock, so the cross-process rate
    limits keep working (Rate limits and the notices file, below). Reserve recovery is the
    exception: it rewrites files, so without locks it is not done.
  - A failure in any other step is one of the two classes below.
  - *Configuration* (`IB-LED-002`): the location is wrong and only the user can fix it.
    `default_state_dir()` refusals (relative `IRONBIRD_STATE_DIR`; `HOME` empty, relative,
    or unset with no passwd entry), and `OSError` with `EACCES`, `EPERM`, `EROFS`,
    `ENOTDIR`, `ENOENT`, `ELOOP`, `ENAMETOOLONG`, `EISDIR`, `EEXIST` on a directory of the
    path, or any errno not listed as transient. Transmitting commands (`send`, `respond`)
    refuse to run (exit 1, nothing sent), as in Stage 1; read-only commands run without a
    ledger. The Stage 1 fail-closed tests (a relative `IRONBIRD_STATE_DIR`, a path through
    a regular file: `ENOTDIR`) are configuration cases and pass unchanged.
  - *Transient*: `ENOSPC`, `EDQUOT`, `EIO`, `EMFILE`, `ENFILE`, `ENOMEM`, `ESTALE`,
    `ETIMEDOUT`, or a stall over 5 s: the location is right, the disk or the system is
    not. The session starts with the ledger stalled and transmissions follow `on_full`.
    **This changes Stage 1's contract**: Stage 1 refuses to send on any failure to create
    the ledger (README: "`send` and `respond` refuse to run (`IB-LED-002`, nothing sent)
    when it cannot be created"), while 2d, under the default `on_full = "continue"`, sends
    with a warning when the failure is transient (the README change is under Docs).
  - Once `ledger.open` is written, every failure (any errno, including `EACCES` on a new
    part after a permission change) is transient: the location has proven usable. A stall
    retry after a transient open failure repeats every open step from `mkdir` (the
    directory may have been removed meanwhile), and at a retry every errno is transient:
    the command is already running, so there is nothing left to refuse.
- **Disk full and the essential reserve (decision D-d).** The same whether tiers are
  capped or unlimited.
  - *Allocation.* Long sessions (class `long`: `listen`, `events`, `respond`, `record`,
    `replay`; the Stage 3 engine) create `<stamp>-<session>.r0001.reserve`
    (`O_RDWR | O_CREAT | O_EXCL | O_NOFOLLOW | O_CLOEXEC`, 0600) right after part 1, take
    the lock on it (the opening rule) for the session's life before writing to it, write a
    `ledger.reserve` header record at offset 0 (the one line a reserve always holds), then
    `posix_fallocate` it to `essential_reserve_bytes` (32 MiB). A reserve is never opened
    with `O_APPEND`: on Linux `pwrite` on an `O_APPEND` descriptor ignores its offset and
    appends past the allocated extent, which needs new blocks. `EEXIST` takes the next
    free reserve number (the naming rule under Rotation). The file system check below runs
    first: outside the allowlist, no file is created.
  - *Verification.* The file system must be one where `posix_fallocate` really reserves
    blocks, decided before the reserve is created by `f_type` from `fstatfs` on the
    directory fd (through `ctypes`; `f_type` is the first member of `struct statfs` on
    64-bit Linux, asserted at import) against an allowlist: ext2/3/4 (`0xEF53`), XFS
    (`0x58465342`), tmpfs (`0x01021994`). Anything else (btrfs, ZFS, overlayfs, NFS, CIFS,
    FUSE, an unknown type) or a `fstatfs` failure is not guaranteed, and no reserve is
    created (`IB-LED-006`): a file that cannot be trusted to hold its blocks would only
    hide the problem and use space. An allowlist fails safe where a list of bad types
    would miss a new one. The check is one `fstatfs`, repeated once a minute. On an
    allowed file system, after the allocation `fstat().st_blocks x 512` must cover the
    size; a failed or short allocation is truncated back to the header (shrinking needs
    no space) and retried once a minute. Each of these cases gives one `IB-LED-006`
    warning (displayed at most once per `warn_interval` per directory across processes,
    always ledgered): the session runs, but a full disk stalls the ledger at once. Short
    commands (`send`, `nodes`, `find`, ...) hold no reserve.
  - *Use.* A ledger write failing with `ENOSPC` or `EDQUOT` (whatever filled the disk:
    recordings, other sessions, other programs) truncates the active part back to its last
    complete line (shrinking needs no space, so no line is left torn short of a crash) and
    makes the reserve the active part: a `ledger.part` record naming the previous part and
    the reason, then the interrupted essential records, each written with `pwrite` at the
    offset after the last complete record, inside the allocated extent, so no new blocks
    are needed. Event and evidence tiers become counted only; one `IB-LED-005` warning per
    episode, displayed at most once per 10 min (later episodes fold into its count), every
    episode ledgered. At about 500 B per command record, 32 MiB holds about 65 000
    commands.
  - *Used up.* A record that would cross the end of the reserve is not written; the
    ledger stalls (below).
  - *Retirement.* A reserve stops being the active part when space returns (allocating
    the next reserve, `.r0002.reserve`, succeeds: tried by each stall retry, and once a
    minute while writing into the reserve) and at close. Retiring: `ftruncate` to the end
    of its last record, `fdatasync`, then a non-replacing rename (below) to the session's
    next part name `<stamp>-<session>.pNNNN.jsonl`. `EEXIST` there takes the next free
    part number (the naming rule under Rotation); when no number is free, or the rename
    fails otherwise, the file keeps its reserve name (cut and synced, so it holds only
    complete records), the failure is ledgered, and the next scan after the session ends
    retries it as a recovery. Writing then continues in a new part. An unused reserve
    retires at close holding the session's closing records, so a long session ends with
    one small final part made from it.
  - *Non-replacing rename.* Every rename 2d makes (retirement, recovery) and the temporary
    commit of 2g and 2h go through one helper, `rename_noreplace(dir_fd, old, new, fd)`,
    so an existing file is never replaced:
    1. `fstatat(dir_fd, old)` without following symlinks must match `fstat(fd)` (device
       and inode) of the open, locked descriptor: the name still denotes the file this
       process checked.
    2. `renameat2(dir_fd, old, dir_fd, new, RENAME_NOREPLACE)` through `ctypes` (Linux
       3.15, glibc 2.28); `EEXIST` is a collision. It is *unavailable* when the `ctypes`
       lookup of the symbol fails (`AttributeError`, an older glibc) or the call returns
       `ENOSYS`, `EOPNOTSUPP` or `EINVAL` (the file system does not take the flag).
    3. Unavailable, and the file is a regular file: `link` old to new relative to the
       directory fd without following symlinks. `EEXIST` is a collision, except that the
       `EEXIST` of an NFSv3 retransmission (the first `link` went through, its reply was
       lost) counts as success when `fstatat(new)` matches `fd`. `EPERM`, `EOPNOTSUPP`,
       `ENOSYS` and `EXDEV` mean hard links are unavailable here (FAT, some FUSE and
       network file systems, protected links): go to step 4. After a `link`, check that
       `fstatat(new)` and `fstatat(old)` both match `fd`, then unlink old. A crash between
       the two steps leaves two names on one inode, and recovery completes it (below).
    4. Last fallback for regular files, and the only path for directories (which cannot be
       hard linked): create a placeholder at the final name, then rename onto it. A
       regular file's placeholder is created `O_CREAT | O_EXCL | O_NOFOLLOW` (0600), a
       directory's with `mkdir`; `EEXIST` is a collision. Then `rename(old, new)` over the
       placeholder (a directory replaces only an empty directory: `ENOTEMPTY` or `EEXIST`
       is a collision). Any failure after the placeholder exists removes the placeholder
       this process created, after `fstatat` matches its own open descriptor (or, for a
       directory, `fstatat` matches what `mkdir` left). A crash between the two steps
       leaves an empty placeholder at the final name: for a ledger part, a harmless empty
       part that later part numbers skip and prune removes with its session; for an
       export or repair output, an existing OUT that the next run refuses without
       `--force`.
    5. On a collision nothing is changed and the caller decides: retirement takes the next
       number, recovery leaves the file and reports `IB-RET-004`, export and repair report
       that the output exists.
    6. After a committed rename (any path) the helper `fsync`s the directory fd, so the
       new name survives a crash. An `fsync` failure does not undo the rename; it is
       reported like a sync error (retirement: ledgered and handled as a write error;
       export and repair: `IB-EXP-001` or `IB-REC-002`).
  - *After a crash.* A leftover reserve of a non-live session (liveness below) is
    recovered by the next scan, never deleted:
    1. The scan takes `LOCK_EX | LOCK_NB` on the session's ledger part 1 and holds it
       through the session's recovery. That proves no writer holds the session (a writer
       holds part 1 for its life) and serialises two scans recovering the same session. A
       session without part 1, or where locks are not supported (the opening rule), is not
       recovered: left untouched and reported (`IB-RET-004`). `EWOULDBLOCK` on part 1 (a
       writer, or another scan recovering the session, holds it) is not a failure: the
       session is skipped this scan, nothing is reported, and the next scan retries. With the
       lock held, the session's files are listed again, since the scan's listing may be older
       than another scan's recovery: a reserve that is gone is not an error and not reported.
    2. Its reserves are handled in `rNNNN` order. That order is the order they were
       allocated, which is not always the order they were written (a reserve whose
       retirement rename failed keeps its name while later parts are written), so the
       authoritative part order is the `ledger.part` chain, not the number: each part's
       opening record names the part before it, and `ledger.recovered` names the old and
       new file. Each reserve is opened
       `O_RDWR | O_NOFOLLOW | O_NONBLOCK | O_NOCTTY | O_CLOEXEC` (never `O_APPEND`),
       checked by `fstat` (regular, ours, at most 1 GiB) and locked `LOCK_EX | LOCK_NB`
       (`EWOULDBLOCK` here skips the session for this scan, as for part 1); its first line
       must be a `ledger.reserve` record of that session (strict JSON, at most 4 KiB).
    3. A reserve that shares its device and inode with a part of the same session is an
       interrupted rename (the `link` path of the helper): its reserve name is unlinked
       after `fstatat` matches, completing the rename.
    4. The content after the header must have one of two shapes: complete lines followed
       by at most one partial line (no newline, no NUL) and then only NUL bytes to the end
       of the file (written into the reserve, then a crash), or complete lines ending in a
       newline with no NUL (retired but not renamed). Records never contain NUL
       (`ensure_ascii`). The file is cut after its last newline, synced, and renamed
       (non-replacing) to the session's next part name, one more than the highest part
       number of the session in the listing.
    5. A valid prefix followed by damage (a good `ledger.reserve` header and complete lines,
       then a non-NUL byte after the first NUL, a NUL inside a line, or two partial lines)
       is salvaged in this order, so that it can run only once and a crash at any point loses
       nothing: (a) the damaged file is set aside byte-identical under the name
       `<reserve name>.damaged` by the non-replacing rename (one atomic step; a taken name leaves
       everything as it was and is reported, so nothing is copied twice). That name is outside the
       retention patterns, so it is never counted, recovered again or pruned, and the user decides
       what to do with it. (b) The header's following complete lines, up to the last newline before
       the first byte that breaks the layout, are copied from the descriptor still held on the
       file into `.<part name>.<16 hex>.tmp` (`O_EXCL`), synced, and committed to the session's
       next free part name by `rename_noreplace` (directory synced). A crash, or a full disk, in
       (b) leaves the intact `.damaged` file and at most a dot-temporary file, which no pattern
       matches: never a torn part and never a duplicate. A prefix with no record after the header
       is not salvaged (treated as below). The step that ends it writes its record, from the scan's
       own thread when the step ends (not when someone collects the result): `ledger.recovered`
       (old name, new part, bytes kept and cut, the `.damaged` name) when the part is committed,
       `ledger.recovery_incomplete` (the same, with the error) when it is not or when the exit
       gave up waiting for it (`abandoned`; the clean reserve's truncate-and-rename is a step the
       exit waits for in the same way, and abandoned the same way), and `IB-RET-004` is shown once:
       `warning IB-RET-004: reserve 20261030T120000Z-0123456789ab.r0001.reserve was damaged: 812 KiB saved as part p0004, the rest kept as r0001.reserve.damaged; inspect or delete that file`.
       When (b) fails, the line says the records could not be saved and that the whole file is kept
       as `.damaged`. A `.damaged` file, and a salvage's dot-temporary file, are states every scan
       recognises: both are listed with their session, their bytes count in the usage figures, and
       the session is protected (`unrecoverable reserve` while the records are in no part,
       `damaged reserve kept` once a part holds exactly the prefix; the file is never deleted, so
       the session stays until the user deletes or moves it). While the records are in no part,
       every scan re-reports `IB-RET-004` naming the file and the action (shown at most once per
       `warn_interval`), and the next long session or `ib ledger prune` finishes the copy from the
       `.damaged` file under the session's lock: a leftover temporary of that session and part
       that is a regular file of the user, with one link, whose bytes are exactly the start of the
       source is continued and committed; any other file is left alone and reported. A scan
       reads at most 256 MiB to tell whether a salvage ended, charged before each read. The copy
       is resumed only when the comparison ran to its end and found no part holding the prefix;
       a budget that ran out, a part that could not be opened or read, or more than 8 parts of
       the prefix's size leave the file `unverified` (protected and reported like a pending
       one, never copied), so a repeated scan cannot write a second part of records already
       saved.
    6. Anything else (another session's header, no valid header, larger than 1 GiB, not
       ours, a collision, a salvage that fails) is left untouched and reported
       (`IB-RET-004`) with a message that names the file and the action:
       `warning IB-RET-004: reserve 20261030T120000Z-0123456789ab.r0001.reserve not recovered (header is another session's); inspect it and move it away, or keep it; its session is protected`.
       Its session is protected (never proposed, reason `unrecoverable reserve`) so prune
       cannot delete the rest of a session whose records are still in an unrecovered
       file.
    `ledger.recovered` (old name, new name, bytes kept, bytes cut) goes to the recovering
    process's ledger; nothing is displayed for a recovery, since there is nothing to act
    on.
- **Retention warns; nothing is deleted automatically.** No ironbird code path deletes a
  ledger part, a reserve or a recording on its own. The one removal without a prune
  confirmation is a process's own temporary file on the failure path of the operation that
  created it, for later steps that write through a temporary name (2g repair, 2h export):
  a file this process created with `O_EXCL` as `.<final name>.<16 hex>.tmp` (16 hex from
  `os.urandom(8)`, in the final name's directory) and never renamed, removed by directory
  fd and name only after `fstatat` (no symlink following) matches the still-open
  descriptor's device and inode. 2d builds the two helpers both steps use: the
  temporary-file failure helper and the temporary commit (`fdatasync`, then
  `rename_noreplace` to the final name, or `os.replace` only when the caller passed
  `--force` and the final name is an existing regular file of ours that no other process
  holds under `flock` (a `LOCK_EX | LOCK_NB` probe; a held file is refused, `Locked`), and
  whose name is not one retention manages: `ib rec repair --force` and the export of 2h refuse
  an OUT named like a ledger part, a reserve or a recording of ironbird's own). A temporary file
  left by a crash stays: its leading dot keeps it outside the retention patterns, so it
  is neither counted nor pruned. 2d itself writes no temporary file: the notices file is
  rewritten in place.
- **Stall (decisions D-b, D-c).** When an essential record cannot be written (reserve used
  up; no reserve; a transient open failure; any write or sync error; a stall over 5 s) the
  ledger is *stalled*: essential records stay queued (bounded by the queue rule), event
  and evidence tiers are counted only, and a retry runs every 5 s. Stage 1's `_fail()`
  (ledger disabled for good, `IB-LED-001`) becomes stall entry; only `IB-LED-002` leaves a
  process without a ledger, and `record` keeps returning record numbers while stalled
  (queued, written if a retry succeeds).
  - *Stall entry, long sessions (with or without commands):* one line per episode,
    `warning IB-LED-001: ledger not writable (No space left on device): records queued, retrying every 5 s; free space in <dir> or set IRONBIRD_STATE_DIR`,
    displayed at most once per 10 min (later episodes fold into its count); every episode
    is ledgered once writing resumes.
  - *Resume:* a successful retry writes `ledger.resumed`: stall start and duration;
    `delayed`, queued records now written (with their original timestamps); `lost`,
    records refused by the full queue or counted only during the stall; `possibly_lost`,
    records written after the last good sync when the error was deferred; `unlogged_sent`,
    transmissions whose record was delayed or possibly lost. In a long session one info
    line says so, displayed at most once per 10 min (later resumes fold into its count):
    `IB-LED-007: ledger writing again after 42 s; 1203 delayed records written, 17 lost`.
  - *At exit while stalled:* one last synchronous write attempt (the writer join, 5 s
    bound). If it fails, one line,
    `warning IB-LED-001: ledger stalled at exit; 1203 records not written`, and with
    `--verbose` the unwritten transmission records are printed to stderr as JSON lines, so
    their trace survives in the terminal or CI log. When transmissions are among them, the
    `IB-LED-004` summary below replaces this line (it names the stall and the count).
  - *Short commands* (class `short`: `send`, `nodes`, `find`, prune, ...) display at most
    one stall line (`IB-LED-001/004/007`), at exit, after the last write attempt (the
    start-of-session warnings `IB-LED-006/008/009` and `IB-RET-*` are separate lines, each
    rate-limited by the notices file): nothing when everything was
    written by then (the stall and its resume are ledgered, `ledger.resumed` counting the
    delayed records; nothing is left to act on), else exactly one line that folds the
    stall into it: the `IB-LED-004` line for a transmitting command, else the
    `IB-LED-001` exit line. No separate stall-entry or resume line is displayed.
  - *Transmissions* (commands and responder replies) follow `on_full`:
    - `"continue"` (default, Stage 1 behaviour): the transmission goes out and its record
      is queued; if a retry succeeds before exit it is written late (delayed, not lost).
      In a long session, one line per transmission, coalesced by code only (not by command
      or MID), each naming the latest:
      `warning IB-LED-004: SET_MODE sent to fc but not logged (ledger stalled) (x12 in 10 s)`.
      `ib send` prints its one line at exit, and only when the record is still unwritten:
      `warning IB-LED-004: NOOP sent to fc but not logged (ledger not writable: No space left on device); free space in <dir> or set IRONBIRD_STATE_DIR`.
      When more than one transmission is still unwritten at exit (or was possibly lost to
      a deferred sync or close error), one summary line, also on the signal path (printed
      before the 128+n exit, which still takes precedence):
      `warning IB-LED-004: 37 commands sent but not logged (first NOOP to fc at 12:00:01.123Z, last SET_MODE to fc at 12:04:10.456Z)`.
      The process exits 6 when at least one transmission's record was never written or
      was possibly lost. Separate `ib send` processes do not coalesce with each other:
      each sends one command and prints at most its own single line.
    - `"refuse_commands"` (opt-in, stricter): transmissions are refused, nothing sent.
      `ib send` prints one line folding in the stall,
      `error IB-LED-004: NOOP to fc refused: ledger not writable (No space left on device); free space in <dir> or set IRONBIRD_STATE_DIR`,
      and exits 1. A long session coalesces its refusals the same way as the sent
      warnings. `respond` stays up, counts the replies it withheld, prints one line at
      exit (`error IB-LED-004: 12 replies withheld: ledger not writable`) and exits 1.
  - Capture and recording never stop for ledger reasons; the recorder has its own ENOSPC
    path (`IB-REC-002`).
- **Exit code 6 (decision D12)** always comes with its line (`IB-LED-004`, also when the
  failure surfaces at the final close, after the exit lines were printed): a transmission went
  out but its ledger record was never written, or was written after the last good sync and then possibly lost to a deferred
  sync or close error (6 covers both: never written, or possibly lost). Same tier as 4:
  an error (1, 2), 3 or a signal (128+n) takes precedence; between 4 and 6, 6 wins (the
  `IB-OUT-002` line still reports the lost output); between 5 (decision D8, damaged input recording) and 6, 6 wins (no Stage 2
  command both replays and transmits, D5, so this only fixes the order for later
  stages). The precedence of 3 over 6 means `ib respond --count N --timeout T` that times
  out exits 3 even with unlogged replies; the `IB-LED-004` summary line is printed either
  way, so a script that needs both checks stderr or the ledger. `respond` withholding
  replies under `"refuse_commands"` exits 1 (an error), above 3, 4, 5 and 6. 2d adds the
  row to the README's exit table.
- **Queue.** The in-memory queue follows the same rule: when full, the new record is dropped
  (`Ledger.record` returns `None`, counted and summarised by `ledger.dropped`), and a
  queued essential record is never evicted. Each tier has its own capped slice: evidence
  (packets, wire-origin errors and the other evidence kinds, via the explicit tier
  parameter of `record` and `record_error`) and events each get a slice, and the two
  caps sum to less than the queue size, so neither a wire flood nor an event storm can
  take the other's room or the essential room (by count, and by bytes as 2c bounds the
  queue). This is a code change in 2d: today `_EVIDENCE_KINDS` puts events and packets in
  one shared evidence slice. When the queue is full a new record is refused and counted,
  essential or not: this bounds memory, it is not a guarantee that every essential record
  is captured.
- **Summary record.** `ledger.summary` every 60 s when any tier counted, sampled or dropped
  records in that minute, and once at close: per-tier records and bytes written, counted
  only, sampled away and dropped.
- **Rotation**: at `max_file_bytes` the ledger continues in `<stamp>-<session>.pNNNN.jsonl`
  (created `O_EXCL`), each part opening with a `ledger.part` record naming the previous
  one. Part numbers increase through the session; a reserve takes the next number when it
  retires.
  - *Naming rule* (parts, reserves and retirement renames): the number is the next one
    after the highest this session has used. On `EEXIST` (a foreign file holds the name)
    the writer moves to the next number, ledgers `ledger.name_taken` (name, device and
    inode of the file found) and tries again, at most 16 numbers per attempt. When all 16
    are taken the attempt fails, and what that means depends on what was being created:
    for a rotation, the ledger is still writable, so it keeps writing the current part
    past `max_file_bytes` (one coded warning, `IB-LED-010`, displayed at most once per
    10 min, always ledgered) instead of stalling, and retries the rotation once a minute,
    continuing from the next number; for a reserve, no reserve is created (`IB-LED-006`),
    retried once a minute likewise; for a retirement rename, the file keeps its reserve
    name (above). A taken name is never retried with the same number, so `EEXIST` cannot
    loop.
  - Part order is the `ledger.part` chain, not the number alone: a reserve whose
    retirement rename failed keeps its reserve name while later parts are written, and
    takes a higher number when it is finally renamed. Each part opens with a record
    naming the part before it (for a reserve not yet renamed, by its reserve name).
  - Numbers are written with at least 4 digits (`p0001`) and widen past 9999 (`p10000`),
    up to 9 digits; a name with a leading zero beyond the 4-digit padding (`p00001`) is not
    canonical and does not match. At the default 32 MiB per part 9999 parts are about
    312 GiB, at the 1 MiB minimum about 10 GiB, so widening is reachable; 999 999 999 is
    not (about 950 TiB at 1 MiB per part). Should it be reached anyway, the ledger keeps
    writing the current part with `IB-LED-010` (reason `part numbers exhausted`) rather
    than reuse a name.
- **Names and scope.** Retention covers files matching the anchored name patterns, from
  `^[0-9]{8}T[0-9]{6}Z-[0-9a-f]{12}` then `(\.pN)?\.jsonl` or `\.rN\.reserve` in the state
  directory, and `(\.pN)?\.ibrec` in the recording directory (2e), `N` being
  `(?:[0-9]{4}|[1-9][0-9]{4,8})` (the naming rule above), with a stamp that is a valid UTC
  time (else ignored, counted as `unparseable`). Files
  group into sessions by session id. A file counts by its name and location, however it
  was created; a recording written elsewhere or under another name (`-o`) is outside
  retention entirely (not counted, warned about, projected or pruned; only
  `recording.min_free_bytes` guards its disk), and the ledger records its path.
- **Directory hygiene.** Retention (scan, recovery, prune) opens each directory once
  (`O_RDONLY | O_DIRECTORY | O_CLOEXEC`) and does everything relative to that fd: listing
  (`os.scandir(fd)`), `stat` without following symlinks, opens, renames and unlinks.
  - Each file is opened `O_RDONLY | O_NOFOLLOW | O_NONBLOCK | O_NOCTTY | O_CLOEXEC` (a FIFO
    or device with a matching name cannot block or become a terminal; recovery opens
    reserves `O_RDWR` with the same other flags) and checked with `fstat`: a regular file
    with `st_uid == getuid()`, else ignored and counted as `foreign`.
  - Hard links: bytes are counted once per (device, inode); a file with `st_nlink > 1` is
    never proposed (someone linked it elsewhere on purpose, and unlinking one name would
    free nothing).
  - A directory writable by group or others without the sticky bit is scanned but never
    pruned and its reserves never recovered (another user could swap names between check
    and unlink or rename): `IB-RET-006` with the remedy (`chmod +t DIR` or
    `chmod go-w DIR`) when prune is asked to act there; a scan only ledgers it.
- **Liveness, not by lock alone.** A session is *live* if any of these holds:
  - *a lock the checker cannot take*: the checker tries `LOCK_EX | LOCK_NB` on each of the
    session's part 1 files (ledger `.jsonl`, recording `.ibrec`) and reserves, releasing
    at once. Writers take `LOCK_EX` (the opening rule: non-blocking, retried for up to
    1 s) on part 1 and on the reserve right after the `O_EXCL` create, before the first
    write, and hold it for the session's life. Readers (replay, export, `rec info`,
    `rec check`; 2e to 2h) take `LOCK_SH | LOCK_NB` on part 1 of what they read; when a
    writer holds it, the session is live and protected anyway, and a follower retries once
    the writer is gone. Where locks are not supported (`ENOLCK`, `EINVAL`, `EOPNOTSUPP`),
    or the probe fails with `EBADF`, the test proves nothing, and liveness rests on
    freshness and incompleteness. The checker never probes its own session's files: it
    holds them itself (a probe through a second descriptor would be refused by its own
    lock, or fail), so its own session id is live by definition and skipped.
  - *freshness*: the newest mtime among its files is within 10 min of now, or in the
    future. Writers heartbeat: the ledger and the recorder (2e) `os.utime` their active
    file every 60 s when nothing was written meanwhile, so an idle live session stays
    fresh, and a just-created file is fresh, which covers the moment between create and
    lock. The heartbeat runs on the writer thread, so a writer hung on its disk stops
    heartbeating. A backward clock step (or a file from a host with a clock ahead) leaves
    future mtimes: such a session is live (reason `future mtime`) until the clock passes
    them. A forward step makes sessions look older; live ones still hold their locks and
    heartbeat, so only `IB-RET-001` can come early.
  - *incomplete*: it has no part 1 (possibly a live session whose part 1 lock is not
    visible here). Such a group is never proposed, only counted.
  - NFS caveat: on NFS a lock can be local to one host (mount option `local_lock`) or lost
    across a server restart, and mtimes come from the server's clock, so liveness there
    rests on the freshness window: a session whose host has been suspended for longer
    than the window can be proposed by prune. The README says to keep the state and
    recording directories on a local filesystem, or to prune only from the host that
    writes them.
  - Stage 1 processes: a Stage 1 `ib` still running after the upgrade takes no lock and
    writes no heartbeat, so once idle for longer than the freshness window (a `listen` on
    a quiet link) its session can be proposed. The README says to end or restart Stage 1
    processes before the first prune after upgrading.
- **Session class and protection.** A session's class comes from the first record of its
  ledger part 1, `ledger.open` (a bounded head read: at most 4 KiB, a strict JSON object
  whose `session` equals the name's id). Stage 1 ledgers start with `cli.invoke` and are
  classed by its `command`; an unreadable or invalid head counts as `long`, so it is
  protected rather than spent. Recordings are long. A session is *protected* (never
  proposed, left out of `IB-RET-001`) when it is live (including `future mtime`),
  incomplete, hard-linked or holds an unrecoverable reserve, or:
  - it is among the `keep_recent` most recent long sessions of its directory, or among
    the `keep_recent` most recent of any class: a run of short `ib send` invocations
    cannot push the last overnight run out of the kept set, and a directory of short
    sessions only still keeps its newest. "Most recent" orders by the earlier of the start
    stamp and the newest file time, and a session with a future mtime (already protected)
    takes no slot, so files written while a clock ran ahead cannot push the real recent
    sessions out of the kept set;
  - it is a short session that started while *any* protected long session ran (between
    that session's start stamp and its newest mtime): the `ib send` commands of an overnight
    run (decision D4) are kept with it, whichever rule protects the long session (live,
    recording present, `keep_recent`), however old. The class of every protected session
    is read for this (one bounded head read each, at most 10 000 per scan, beyond which a
    session counts as long);
  - for ledgers: its recording (same session id) is present in the recording directory
    and not itself proposed. Pruning the recording first releases the ledger.
- **Scan.** One `retention.scan` record per scan (per directory: sessions, bytes,
  protected bytes by reason, oldest; counts of foreign, unparseable, incomplete and
  hard-linked files and of recovered and unrecoverable reserves). Leftover reserves are
  recovered as part of it.
  - *Who scans*: a long session at start and then every `scan_interval` (10 min) while it
    runs (the projection needs other sessions' growth); a short command only when the last
    scan by any process is older than `scan_interval` (its time is kept in the notices
    file, below), so a script of a thousand `ib send` runs scans about once per 10 min.
    *Who recovers*: long sessions and prune. A short command only looks (it warns): it takes
    no lock on a reserve and reads none a writer may hold (`.reserve`), since it is about to exit
    and a recovery rewrites files; it pays for the liveness probe, the listing and the check of
    the `.damaged` originals of earlier salvages (one 4 KiB head each, and at most
    `MAX_DAMAGED_CHECK_BYTES`, 256 MiB, of further reads per scan). A long session's exit gives a step under
    way (a salvage copy) the exit's waiting budget instead of cutting it off, and starts no
    further step. The scan and the notices file are used on worker threads only: neither
    the main thread nor the event loop ever waits for the state directory, so a hung one
    cannot delay `ib send` or a `listen` loop (the start-of-session warnings are decided on
    a worker and displayed when its answer is in, at the latest at exit; a scan that dies
    of an unexpected error is reported as one coalesced `IB-RET-004`, its traceback goes to
    the ledger, and the next scan runs).
  - *Cost*: in a worker thread, at most 100 000 directory entries per directory; head reads
    newest first and only as far as the protection rules and the candidates need, at most
    one 4 KiB read per session. A short command's scan reads no `.reserve` (it only looks) but
    checks each `.damaged` original within the bound above; the whole-reserve read of a
    recovery, and the check-only pass that makes the same reads, belong to a long session and
    to prune. Beyond the bound, or with a
    directory unreadable, the figures are partial: `IB-RET-004`, displayed at most once per
    `warn_interval` per directory.
- *Age warning* `IB-RET-001`: non-protected sessions whose newest file's mtime is older
  than `max_age`, so the warning names only what prune would propose. One line per
  directory, e.g.
  `warning IB-RET-001: 23 ledger sessions older than 7d (180 MiB; 40 MiB more protected); review with 'ib ledger prune'`.
- *Total warning* `IB-RET-002`, on both directories' pattern files: (a) at session start if
  usage is already past `max_total_bytes`; (b) in a long-running session, every 10 s, when
  `usage + rate x horizon` passes it, `rate` being this process's ledger and recording
  bytes/s over the last 60 s and `horizon` the remaining `--duration`, else 1 h; usage is
  re-scanned every `scan_interval`. Shown once per process when the projection first
  crosses and once when usage itself crosses. The line names the protected bytes and
  suggests the prune for the directory holding the most selectable bytes, with a target
  for that directory that would bring the combined total under the cap, e.g.
  `warning IB-RET-002: ledger 0.4 GiB + recordings 1.4 GiB (0.6 GiB protected), projected past 8 GiB within 1 h; run 'ib rec prune --until-under 1GiB' or raise retention.max_total_bytes`.
- *Rate limits and the notices file*: every check is ledgered in full; display goes
  through the coalescer, and the start-of-session warnings (`IB-RET-001`, `IB-RET-002`
  past the total at start, `IB-RET-004`, `IB-LED-006`, `IB-LED-008`, `IB-LED-009`) are
  displayed at most
  once per `warn_interval` per code and directory across processes. The times live in
  `retention-notices.json` in the state directory, with the last scan time:
  - opened `O_RDWR | O_CREAT | O_NOFOLLOW | O_NONBLOCK | O_NOCTTY | O_CLOEXEC` (0600) and
    checked with `fstat` (regular, ours, one link; else ignored and not written);
  - `flock(LOCK_EX | LOCK_NB)` on it, retried for at most 200 ms on `EWOULDBLOCK`; on
    timeout the warning is displayed (a lock never causes silence) and the file is not
    written. Where the lock cannot be taken for any other reason (`ENOLCK`, `EINVAL`,
    `EOPNOTSUPP`, and any other errno a file system answers; the same file systems that
    give `IB-LED-009`), the file is read and rewritten without the
    lock (and not rewritten at all when the answer changed nothing): a race between two processes can at worst repeat one warning or one scan, while
    the cross-process rate limits (`IB-LED-009` itself, `IB-LED-006`, `IB-RET-*`, the scan
    interval) keep working, so a thousand `ib send` runs on such a file system still
    show `IB-LED-009` once per `warn_interval`. "Displayed, file not written" applies
    only to the 200 ms timeout;
  - untrusted on read: at most 4 KiB, strict schema, timestamps not in the future;
    anything else is ignored and rewritten;
  - rewritten in place under the lock (`pwrite` at 0, then `ftruncate`), so no temporary
    file exists; a rewrite torn by a crash reads as invalid and is rewritten, at worst
    repeating one warning;
  - every record is exactly 4 KiB, so the `ftruncate` cuts nothing and a lockless reader
    between the two calls reads a whole record. A lockless `pread` inside the `pwrite` can
    still be torn: without a lock, a read that does not parse is repeated up to 3 times; if
    none parses and the reads differ, the answer is given from an empty state and the file is
    not rewritten (a torn read never erases other processes' timestamps); if all agree, the
    file is invalid and is repaired as above.
- `max_age = "unlimited"` or `max_total_bytes = "unlimited"` turns that warning off.
- **Prune: deletion only on explicit confirmation.** `ib ledger prune` and `ib rec prune`
  share `retention.py` (2d builds both; 2e only feeds the recorder's byte rate):
  `ib ledger prune [--older-than AGE] [--until-under SIZE] [--keep N] [--dry-run] [--yes] [--format line|json]`.
  - *Needs a ledger*: a deletion must leave a trace, so with `IB-LED-002` (configuration)
    prune refuses to delete (exit 1, nothing deleted), as transmitting commands do;
    `--dry-run` still lists, but recovers no leftover reserve (a recovery renames files and must
    leave a trace): a warning with `IB-LED-002` says how many files a recovery would have
    handled (the leftover reserves of non-live sessions that no other process holds, and the
    `.damaged` originals whose records are in no part, a file with two names counted once;
    none, no warning; the message says "leftover reserve(s) or set-aside original(s)"). The scan
    still runs every check a recovery makes before it changes a file (`full_scan(check_only=True)`,
    which only this dry run asks for, and `recover_directory(check_only=True)`: the reserve opens,
    is a regular file of the user, locks, carries its session's header and a complete record, and
    its target name is free), so the sessions a real prune protects as `unrecoverable reserve` or
    as holding a `.damaged` original are protected in the listing too, and nothing is renamed,
    truncated or unlinked. A recovery keeps the times of what it cuts or copies (`utime` with
    the reserve's original nanosecond times after the `ftruncate`, before the sync and rename;
    a salvaged part gets the original's, taken before the reserve is read; a `utime` that fails
    does not stop the recovery: the part then looks fresh, which only protects it, and the
    `ledger.recovered` record carries `utime_error`), so a session just recovered is judged by
    its true age. The check-only listing is a projection of what a recovery leaves: a clean
    reserve at the size of its records (the cut drops the preallocated tail, so
    `--until-under`, the totals and `IB-RET-005` do not count it), a damaged one with the part
    saved from it, a pending `.damaged` original with the part its copy would add (the session
    kept as `damaged reserve kept`, as after the copy) only where a recovery would reach the
    session's salvages (`DirScan.would_resume`: not live or future-dated, not held by another
    process, with a part 1 and usable locks); any other session keeps the original as an
    `unrecoverable reserve`, as after a real run. The scan is marked `projected` and
    `execute_plan` raises `IB-INT-001` if given one (an explicit raise, so `-O` keeps it). The check-only listing and a real prune's agree
    on the sessions listed, the totals and the protected-bytes line (tested over 19 states,
    with a 32 MiB reserve, and over a pending `.damaged` original under a future mtime, no part 1,
    no locks, a part 1 lock held at the probe and one taken after it). The one divergence is accepted: an interrupted rename or set-aside
    (a reserve name that is a second name of a part or of its `.damaged` file) is protected as
    hard-linked by the check-only pass, while a real recovery unlinks the name and may list the
    session (or, for a set-aside, keep it as `damaged reserve kept`); it errs on the safe side
    (never lists what a real prune keeps). In both modes a
    session whose part 1 or reserve lock is held by another process is protected for the pass
    (`locked by another process`), so a prune that cannot recover it never lists it. Every `IB-RET-004` line the scan
    shows is also a `retention.warning` record in the ledger, in full, with `shown` true
    (`Ledger.warn(shown=)` sets it for a warning the caller displayed itself). A stalled ledger (transient, such as the full disk prune is
    run to fix) does not refuse: the `prune.*` records are queued, the deletions usually
    free the space to write them, and the short-command exit line reports any left
    unwritten.
  - *Flags* take the config grammars below (`AGE` a duration, `SIZE` a size, `N` matching
    `^(0|[1-9][0-9]{0,3})$` up to 1000), never `"unlimited"`; anything else is
    `IB-CLI-001` (exit 2).
  - *Proposes*, in this command's directory only: non-protected sessions older than AGE
    (default `max_age`), plus with `--until-under`, oldest first until this directory's
    total would be at or under SIZE (`--until-under` is per directory; the combined cap is
    only for the warning). `--keep N` replaces `keep_recent` in the protection rules.
    Never a protected session or a file outside the name patterns. Nothing selectable
    (e.g. `max_age = "unlimited"` and no flag): says so, exits 0. Prune runs a scan first
    (reserve recovery included), whatever `scan_interval` says.
  - *Lists* every session it would delete: start (UTC), session id, parts, size, age,
    reason (`age` or `size`), then the total and one line with the protected bytes by
    reason. Names come from the directory and are sanitized before display.
  - *Unreachable target*: when deleting everything selectable still leaves the directory
    over SIZE, `warning IB-RET-005: cannot get recordings under 1 GiB: 1.4 GiB protected (live 0.2, future mtime 0.1, keep_recent 0.8, incomplete or hard-linked 0.3)`;
    it still proposes what it can, and exits 1 after acting (0 with `--dry-run`). Every
    protection reason with bytes is named, `future mtime` (clock steps) and
    `unrecoverable reserve` included, so the user sees why the target is out of reach.
  - *Confirms*: interactive (stdin and stderr are terminals) asks
    `delete 14 sessions (310 MiB)? [y/N]`; only `y` or `yes` (any case) confirms;
    anything else or EOF declines (nothing deleted, exit 0). Non-interactive needs
    `--yes`; without it the list is printed, then `IB-CLI-001` (exit 2), nothing deleted.
    `--dry-run` lists and exits 0.
  - *Deletes exactly what was listed*: per session, take `LOCK_EX | LOCK_NB` on part 1,
    check every file still matches the listing (device, inode, size, mtime, one link,
    owner) with `fstat` relative to the directory fd and no symlink following, then
    `unlink` relative to that fd, higher parts first and part 1 last under the lock. A
    session that became live or changed, or a file that fails to unlink, is skipped and
    reported (`IB-RET-003`, coalesced; exit 1). `ENOENT` means already gone: reported in
    the totals, not an error.
  - *Ledgered*: `prune.plan` (the full list), `prune.confirmed` or `prune.declined`, one
    `prune.delete` per file, `prune.gone` and `prune.skip` with their reasons.
- **Docs.** README: exit code 6; `IB-LED-001` now means stalled, not disabled; `[ledger]`
  and `[retention]`; prune; the NFS caveat; the Stage 1 processes note (Liveness). The
  fail-closed sentence changes, since transient open failures no longer refuse. Stage 1:
  "`send` and `respond` refuse to run (`IB-LED-002`, nothing sent) when it cannot be
  created." 2d: "`send` and `respond` refuse to run (`IB-LED-002`, nothing sent) when the
  state directory is unusable: a relative path, no home, no permission, a read-only file
  system, a path through a file. When the directory is usable but the disk or the system
  fails (disk or quota full, I/O error, out of descriptors, a hung file server), they
  send and warn (`IB-LED-004`, exit 6 if the record is never written) under the default
  `on_full = "continue"`, or refuse (exit 1) under `on_full = "refuse_commands"`." The
  ledger paragraph's "unless the ledger fails (`IB-LED-001`)" becomes "unless the ledger
  is still stalled at exit (`IB-LED-001`)".
- Config `[ledger]`: `event_bytes_per_hour` (160 MiB), `evidence_bytes_per_hour` (32 MiB),
  `evidence_raw_bytes_per_second` (256 KiB), `essential_reserve_bytes` (32 MiB),
  `max_file_bytes` (32 MiB), `on_full = "continue" | "refuse_commands"` (default
  `"continue"`: transmissions are sent with a coded warning when the ledger cannot record
  them; `"refuse_commands"` refuses them instead).
  Config `[retention]`: `max_age` (`"7d"`), `max_total_bytes` (`"8GiB"`), `keep_recent`
  (10), `warn_interval` (`"24h"`), `scan_interval` (`"10min"`).
  - Sizes are TOML integers (bytes) or strings matching
    `^[1-9][0-9]{0,11}(B|KiB|MiB|GiB|TiB)$` and under 2^53 bytes (`8192TiB`, so a size is
    exact as a float and as a JSON number); durations are strings matching
    `^[1-9][0-9]{0,5}(s|min|h|d)$`; `keep_recent` is a TOML integer. Booleans (`true` is
    an `int` in Python, so it is rejected explicitly), floats, other units (`"64MB"`),
    leading zeros, signs and whitespace are `IB-CFG-003`, naming the key and its accepted
    forms. The key names carry the rate unit; values never do.
  - The exact lowercase string `"unlimited"` is the one spelling of "no limit", accepted
    by exactly four keys: `event_bytes_per_hour`, `evidence_bytes_per_hour`, `max_age`
    and `max_total_bytes`. Zero, negatives, `"inf"`, `"none"`, `"Unlimited"` and any other
    spelling are `IB-CFG-003`. `evidence_bytes_per_hour = "unlimited"` lets a flood of
    malformed packets fill the disk, so loading it gives one `IB-LED-008` warning
    (displayed at most once per `warn_interval`, always ledgered).
  - Ranges: `event_bytes_per_hour` and `evidence_bytes_per_hour` 1 MiB to 1 TiB,
    `evidence_raw_bytes_per_second` 1 KiB to 64 MiB, `essential_reserve_bytes` and
    `max_file_bytes` 1 MiB to 1 GiB, `max_total_bytes` 1 MiB to 1024 TiB, `keep_recent` 0
    to 1000, `max_age` 1 min to 100 000 d, `warn_interval` 1 min to 30 d,
    `scan_interval` 1 min to 1 d.

Verification
- Test mechanics, shared by the cases below:
  - *Fault seam*: every file system call of the ledger and of retention (open, write,
    pwrite, fdatasync, fsync of a directory, ftruncate, flock, posix_fallocate, fstat,
    fstatfs, utime, mkdir, `rename_noreplace` and its steps (the `renameat2` lookup and
    call, link, placeholder create, rename), unlink, rmdir) goes through one injectable
    object
    that the writer and retention receive at construction; production passes the real
    one. In-process tests (the Session API, `CliRunner`) inject a scripted fake; subprocess
    tests load the fake through a test-only wrapper module under `tests/support/` that
    installs it before calling the CLI entry point. `src/` reads no environment variable
    or file to enable faults.
  - *Barrier*: a hung write or sync is a seam call blocked on a `threading.Event`, released
    by the test; the 5 s thresholds read an injected monotonic clock, so a stall is
    reached by advancing the clock, not by sleeping, and the blocked call returns when the
    test releases it.
  - *Retry*: a stall retry after a transient open failure repeats every step from `mkdir`;
    a test removes the state directory during the stall and checks the retry recreates it.
- Sampler unit tests with an injected clock (counts exact, samples where expected,
  summary per window); 1025 distinct keys in one window: the last one folds into `other`,
  counts stay exact, the table is empty after the window closes.
- Record sizes in every sizing test are measured from the real formatter, never a
  constant: event records are built by encoding `EVS_LONG_EVENT` with the example CCDD
  (short and full-length text, and text bytes all 0xFF) and formatting the `rx.event`
  fields through `Ledger._format`. A sizing guard asserts that the documented scenarios
  stay under the default allowance with the measured maximum of the ASCII cases, and
  fails if that maximum leaves 856-947 B, or the all-0xFF record leaves about 1.67 KB, by
  more than 5 %, so the tables and the worst-case figures above are re-derived whenever
  the record changes. It also asserts the all-0xFF case at 30/s reaches the allowance
  later than 50 min (the worst-case note above).
- 12 h event-rate arithmetic, time-compressed: the tier allowance as a pure object with an
  injected clock, fed a synthetic 12 h profile (each hour: 45 min at about 1/s with idle
  seconds, 12 min at 30/s, 3 min at 100/s; about 12/s average), 30/s for 12 h, and a run
  that opens with a 15 min burst at 100/s followed by 30/s sustained: never counted only.
  A runaway at 1000/s reaches the allowance at the predicted time within 1 %, then
  produces episodes with `ledger.tier_gap` markers and at most one displayed
  `IB-LED-003` per 10 min. Under 1 s, no I/O. The real `Ledger` with the same injected
  clock, rates and allowance scaled 1:64 and record bytes real (about 8 MB on disk): no
  `IB-LED-003`, on-disk tier bytes within the allowance at every simulated minute.
- E2E garbage flood at 10k pkt/s for 30 s of unique MIDs: ledger growth stays within the
  evidence allowance, notices coalesce, every datagram is counted; an event storm and a
  wire-error storm alone never refuse a command.
- Disk full through the writer's write seam (fault injection of ENOSPC and EDQUOT; no
  privileges needed), each case also with both tiers `"unlimited"`:
  - with a reserve: the active part is cut back to its last complete line (also after a
    partial write), the reserve becomes the active part with a `ledger.part` record, one
    `IB-LED-005`, essential records continue (the seam fails every write except
    `pwrite` into the reserve), every line parses;
  - reserve used up, default `on_full = "continue"`, in a long session: one `IB-LED-001`
    per episode, sends go out with coalesced `IB-LED-004` lines, and when the seam
    recovers one `IB-LED-007` and `ledger.resumed` counting the delayed records;
  - ledger stalled, `ib send` (short): it still reaches the wire (the mock responder
    counts it), its stderr holds exactly one stall line, the `IB-LED-004` line naming the
    stall's cause and remedy (no `IB-LED-001` line), and it exits 6; when the seam
    recovers before exit instead, the record is written late, `ledger.resumed` counts it
    as delayed, no ledger line is displayed, exit 0;
  - in one process (the Session API with an injected clock), 50 transmissions produce a
    bounded number of `IB-LED-004` lines, each naming the latest command, then one
    summary with the count and the first and last command; separate `ib send` processes
    print one line each and exit 6 each;
  - `on_full = "refuse_commands"`: one `IB-LED-004` line, `ib send` exits 1 with nothing
    on the wire (the responder counts zero); the seam recovers: sends accepted; `respond`
    under a stall withholds replies, prints one count line at exit and exits 1;
  - deferred ENOSPC or EIO at `fdatasync`: the records since the last good sync are
    counted as possibly lost; when a `tx.command` is among them (at a periodic sync, at
    rotation, and at close for `ib send`), `IB-LED-004` and exit 6; the same at `close`;
  - a write that blocks (barrier) past 5 s of injected clock: stall, the loop keeps
    running (the mock responder's telemetry is still counted) and `ib send` sends with
    the warning; a writer still blocked at exit: the process exits within the 5 s join
    bound, with the exit line and exit 6;
  - the open boundary, table-driven per errno at each open step (`mkdir`, create, lock,
    first write): configuration errnos refuse (exit 1, nothing on the wire), transient
    ones send and exit 6 when never written, an open step blocked past 5 s is transient;
    the Stage 1 fail-closed tests pass unchanged;
  - locks: `EWOULDBLOCK` on the lock for 0.5 s (a probing checker) is retried and the
    session locks; `EWOULDBLOCK` past 1 s and `ENOLCK`, `EINVAL`, `EOPNOTSUPP` run
    unlocked with one `IB-LED-009` within `warn_interval`, `ib send` still sends, and a
    scan of such a session judges liveness by freshness alone; `EBADF` from a liveness
    probe (seam) proves nothing and the scan never probes its own session id;
  - no-lock file system (seam: every `flock` fails `ENOLCK`, including on the notices
    file): 1000 `ib send` runs, sequential and 8 in parallel, show `IB-LED-009` once
    per `warn_interval` (and `IB-LED-006` likewise), scan once per `scan_interval`
    (a race may repeat one line, never one per run), all sends reach the wire; only a
    200 ms `EWOULDBLOCK` timeout on the notices file (a lock held by a subprocess)
    displays the warning and leaves the file unwritten;
  - hysteresis: a tier over its allowance during the first hour stays counted only until
    the hour ends, then resumes within about 60 s of the allowance's growth (injected
    clock);
  - a stalled `listen` with no command shows `IB-LED-001` once per episode and the exit
    line when still stalled at exit; a signal while transmissions are unwritten prints the
    `IB-LED-004` summary and exits 128+n;
  - `IB-LED-005` and `IB-LED-007` episodes repeated within 10 min are displayed once, with
    the later episodes folded into the count, and every episode is ledgered;
  - names taken: a foreign file at the next part name and at the next reserve name: the
    writer takes the next number and ledgers `ledger.name_taken`; 16 taken names in a
    row: for a part, no stall - the current part keeps growing past `max_file_bytes`
    with one `IB-LED-010`, and a retry once a minute rotates past them; `IB-LED-006` for
    a reserve, and the next retry continues past them; rotation from `p9999` writes
    `p10000`, which the scan matches and orders after `p9999`.
- Reserve allocation: an `f_type` outside the allowlist (btrfs, NFS, overlayfs, an unknown
  value) and a failing `fstatfs` from the seam: one `IB-LED-006` within `warn_interval`,
  no reserve file created (the seam sees no create and the directory listing is
  unchanged), the check retried once a minute. Short `st_blocks` (seam) and
  `posix_fallocate` failing with ENOSPC or EOPNOTSUPP on an allowed type: one
  `IB-LED-006` within `warn_interval`, the file cut back to its header, retried once a
  minute. The reserve's open flags (seam) hold
  `O_RDWR` and never `O_APPEND`, and a `pwrite` into a real reserve lands at its offset,
  leaving `st_size` and `st_blocks` unchanged.
- Crash recovery: `kill -9` a long session (subprocess) while writing into its reserve and
  while not: the next scan, once the freshness window has passed (injected clock), cuts
  the reserve at its last complete record and renames it to the next part; every line of
  the result parses; `ledger.recovered` is in the recovering ledger. Two reserves of one
  session are recovered in `rNNNN` order into consecutive parts. `rename_noreplace`,
  table-driven over the seam: `renameat2` available; unavailable by a missing symbol
  (`AttributeError`), `ENOSYS`, `EOPNOTSUPP` and `EINVAL`, so the link-then-unlink path
  runs; link unavailable by `EPERM`, `EOPNOTSUPP`, `ENOSYS` and `EXDEV`, so the
  placeholder path runs, for a file and for a directory (the only path for one); a
  collision in each path (`EEXIST` from `renameat2`, from `link`, from the placeholder
  create; `ENOTEMPTY` from the rename onto a placeholder) changes nothing, and a
  placeholder this process created is removed on a failure; an NFSv3 `link` retransmit
  (`EEXIST` with `fstatat(new)` matching `fd`) succeeds; the directory is `fsync`ed after
  each commit, and an `fsync` failure is reported without undoing the rename. A crash
  between link and unlink (seam) is completed by the next scan, leaving one name; a crash
  after the placeholder leaves an empty part that the next number skips.
  Two scans racing on one session (two subprocesses released by a barrier) recover it
  once, and `EWOULDBLOCK` on part 1 skips the session without `IB-RET-004` and the next
  scan recovers it. A valid prefix followed by damage (a non-NUL byte after the first
  NUL, a NUL inside a line, two partial lines) is salvaged: the prefix lines parse in the
  next part, the original is kept byte-identical as `.damaged` (outside the retention
  patterns for reserves but listed with the session), one `IB-RET-004` names both files, and a
  second scan does nothing; a salvage cut short after the set-aside (write error, process
  ended) is finished by the next long scan from the `.damaged` file, once, continuing an
  own temporary and leaving any other file alone. Left
  untouched and reported (`IB-RET-004`) with a message naming the file and the action,
  the session then protected: a foreign file already at the next part name (it stays
  byte-identical), a header with no records and damage after it, a session without part
  1, locks unsupported (seam).
  Left untouched: a live session's reserve (lock held by a subprocess), a fresh one
  (mtime now, no lock), a symlink, a foreign owner (through the `fstat` seam), a lookalike
  name, another session's header, a file over 1 GiB (sparse). Retirement in a live
  session with a foreign file at the next part name takes the following number.
- Liveness: lock held; no visible lock but a fresh mtime; a future mtime (reported as
  `future mtime` by `IB-RET-005`); an idle session kept fresh by its heartbeat (injected
  clock); a writer blocked on the barrier stops heartbeating; a group without part 1
  never proposed.
- Responder under a command flood (mock peer at 1k commands/s for 30 s): `rx.command`
  sampled per command name with exact counts in the summaries; reply records written
  individually up to the reply rate and counted in `respond.replies` beyond it (sum of
  individual and counted replies equals replies sent); the essential tier grows by at
  most the reply rate's bound.
- Queue slices: an event storm and a garbage flood together, with the drain paused, fill
  their own slices only; essential records are still accepted.
- No automatic deletion: state and recording directories with sessions past `max_age`
  and past `max_total_bytes`; start-up checks, a long session whose projection crosses,
  and three consecutive processes leave every file present and byte-identical (hashes),
  apart from reserve recovery (cut and renamed, or salvaged and renamed to `.damaged`,
  content otherwise identical);
  `IB-RET-001` and `IB-RET-002` are displayed once within `warn_interval` and ledgered
  every run. A static guard (AST scan of `src/`, import aliases resolved: `import os as
  o`, `from os import unlink as u`) allows:
  - file removal (`os.unlink`, `os.remove`, `os.rmdir`, `os.removedirs`, `Path.unlink`,
    `Path.rmdir`, `shutil.rmtree`) only in the prune delete path, the temporary-file
    failure helper, the second step of `rename_noreplace` (the `link` path's unlink and the
    placeholder cleanup's unlink or rmdir) and the interrupted-rename completion of
    recovery;
  - renames and links (`os.rename`, `os.renames`, `os.replace`, `os.link`, `Path.rename`,
    `Path.replace`, `Path.hardlink_to`, `shutil.move`) only in `rename_noreplace` and the
    temporary commit (the one `os.replace`, behind `--force`);
  - truncation (`os.truncate`, `os.ftruncate`, `O_TRUNC`, opens with a `"w"` mode,
    `Path.write_text`, `Path.write_bytes`) only in the line cut-back, reserve cut and
    notices rewrite helpers;
  - `ctypes` only in `rename_noreplace` (`renameat2`) and the `fstatfs` helper, and
    `tempfile` deleting helpers (`NamedTemporaryFile`, `TemporaryDirectory`) nowhere in
    `src/`.
  Its known gaps, reviewed by hand instead: a function passed in as a value, C extensions and third-party code (pyserial in 2k),
  and child processes (`src/` runs none that touch files). A change that adds any of
  these to `src/` names it in its review.
- Prune with `IB-LED-002` (state directory through a regular file; `ib rec prune` with a
  usable recording directory): refuses, exit 1, nothing deleted; `--dry-run` lists.
  With the ledger stalled on ENOSPC (seam): deletes as confirmed and the `prune.*` records
  are written once space is freed.
- Prune: the list is exactly the expected set (age, `--until-under`, `--keep`, default
  `keep_recent` 10); protection: 30 short sends after one overnight long session keep the
  long session, a short session inside a protected long session's span is kept, a ledger
  whose recording is present is kept; never a live session (lock held by a subprocess), a
  symlink, a foreign file, a hard-linked file (counted once), a FIFO with a matching name
  (no blocking) or a lookalike (`.jsonl.bak`, uppercase hex, 13-digit id, an invalid
  stamp, a directory with a matching name); a group-writable directory without the sticky
  bit is refused with `IB-RET-006`; `--until-under` acts per directory and an unreachable
  target gives `IB-RET-005` with protected bytes and exit 1; interactive `y`, `N`, EOF
  and `yes ` through a pty; non-interactive without `--yes` exits 2 with nothing deleted;
  `--yes` deletes exactly the listed set; a file removed between listing and deletion is
  "already gone" (exit 0); a session that changes between listing and deletion (grown,
  replaced by a symlink, inode swapped, became live) is skipped with `IB-RET-003` and exit
  1; every step ledgered.
- Scan cost: short commands within `scan_interval` do not scan, and two processes racing
  on the notices file scan once; a 100 000-entry directory stays within the bound and
  `IB-RET-004` is displayed once within `warn_interval`.
- Config: `"unlimited"` accepted by exactly the four keys; `0`, `-1`, `true`, `1.5`,
  `1e6`, `"64MB"`, `"010MiB"`, `"inf"`, `"none"`, `"Unlimited"`, `" unlimited"`, `""`
  rejected with `IB-CFG-003`; range edges; unlimited tiers are never counted only (until
  the disk fills); unlimited age and total emit no warnings; unlimited evidence gives one
  `IB-LED-008` within `warn_interval`; prune flags with the same bad values exit 2.
- Untrusted input: corpus `ret-*` of directory names (control characters, escape
  sequences, overlong, invalid UTF-8) shown inert by prune and the warnings; malformed
  `retention-notices.json` (oversize, wrong types, future timestamps, torn) ignored and
  rewritten; `led-head-*` (malformed `ledger.open` heads: oversize line, not an object,
  other session) classed `long`; `led-reserve-*` (NUL mid-line, no newline, oversize first
  line, other session's header, a non-NUL byte after the NUL run, two partial lines)
  recovered when valid, salvaged when a valid prefix is followed by damage, else left
  untouched and its session protected; export `OUT` equal to the input, and `OUT` named
  like a ledger or recording file in the state or recording directory (through a
  symlinked directory, a relative path, a `..` path), refused even with `--force`.

Deferred from the 2d plan review (each revisited at the step named)
- Coalescing `IB-LED-004` across separate `ib send` processes: one line per process by
  design; the Stage 3 engine, one process sending many commands, coalesces them.
- State or recording directories on NFS and other network filesystems: best effort
  through the freshness window, with the README caveat; revisit when a deployment needs
  them.
- A guaranteed reserve on copy-on-write filesystems (btrfs, ZFS): warned (`IB-LED-006`),
  not solved; revisit with the Stage 3 engine.
- Finding a record by `n` across parts and reading ledgers back (`ib ledger show`):
  Stage 3, with the TUI details pane.
- Re-writing possibly lost records after a deferred sync error (keeping the lines since
  the last good sync to write them again): 2d counts them, and transmissions among them
  give `IB-LED-004` and exit 6; revisit with the Stage 3 engine if deferred errors show up
  in practice.
- A reserve guaranteed on file systems outside the `f_type` allowlist that do honour
  `posix_fallocate` (f2fs, others): added to the allowlist when a deployment needs one and
  a test shows `st_blocks` holds under a full disk.
- A temporary file of 2g or 2h left by a crash: kept, outside retention (leading dot),
  since removing it on a later run would be an automatic deletion; no cleanup command in
  Stage 2, revisit on request.
- Exit-code precedence of 3 over 6: kept (Stage 1 orders 3 above 4, and 6 shares 4's
  tier); the `IB-LED-004` line is printed either way. Revisit if scripts need 6 to win.

As built (where the build differs from, or settles, the text above)
- **Modules.** `fsops.py` (the seam: `FileSystem`, one system call per method, `REAL_FS`; `fstatfs`
  and `renameat2` via `ctypes` live only here), `atomicfile.py` (2e's helper, extended: every step
  through the seam, a directory placeholder, `SyncAfterCommit` for a failed directory sync after a
  committed rename), `ledgertiers.py` (`Tier`, `TierBudget`, `EvidenceSampler`, `TokenBucket`; pure,
  injected clock), `ledgerstore.py` (`LedgerStore`: the on-disk state machine, and `LedgerWriter`, the
  writer thread; the thread blocks the shutdown signals), `ledger.py` (the producer side: queue,
  tiers, transmissions, `ExitReport`), `units.py` (the size and duration grammars), `retention.py`
  (scan, liveness, protection, reserve recovery), `retnotices.py` (the notices file), `retservice.py`
  (scheduling and the `IB-RET-*` warnings), `prune.py` and `cli/prunecmd.py` (the only deletion).
- **Test seam.** `Ledger(..., fs=, clock=, ...)` and `Notices`/`Retention` take the `FileSystem` and
  clock; the CLI reads `ironbird.cli.main.LEDGER_OPTIONS` (empty in production), which
  `tests/support/faulty_main.py` fills before calling `main()`. `src/` reads no environment variable
  or file to enable faults. `tests/support/faultfs.py` scripts errno failures, partial writes and
  blocked calls.
- **Record zero, numbering, ownership.** `ledger.open` is record `n=0`; records the writer thread
  makes (`ledger.part`, `ledger.reserve`, `ledger.resumed`, `ledger.name_taken`) take numbers from the
  same counter, so `n` is unique but not strictly increasing in file order across them.
  `Ledger.record` returns the number of a record that was queued; while the ledger is stalled it
  keeps returning numbers. `record_tx` is the one entry for a transmission (a command or a reply);
  `Session.send_command` checks `on_full` before sending (`check_transmit`), the responder asks
  `withhold_reply` and records replies through `record_reply` (10/s, burst 600, counted into
  `respond.replies` per 10 s beyond it).
- **Tier table.** `ledger.RECORD_TIERS` lists every record name `src/` writes; a test parses `src/`
  and fails on a name that is missing. Errors take their tier from the code (`IB-DEC-*`,
  `IB-RSP-*`, `IB-TX-003/004`, `IB-ENG-001` are evidence). `rx.unread_at_close` and `rx.failed` are
  essential (once per close or failure); `rx.first`, `rx.queue_drops`, `rx.closed_drops`, `rx.kernel_drops`
  are evidence. The queue slices are 100 000 evidence and 50 000 event records (32 and 16 MiB) of
  200 000 (64 MiB).
- **Sampling keys.** `rx.malformed` records and their error records sample under separate keys
  (`CODE:MID:stream` and the same with `|error`), the responder's received commands under
  `rx.command:NAME`; a key and its `|`-suffixed companions share one of the 1024 slots (at most
  four entries per slot), and the 1025th slot of a window folds into one `other|<record name>`
  entry (one per record name, so a summary never mixes two kinds). `Session.__aexit__` calls `Ledger.settle()` so the
  open window's summary is written even when the process is not closing the ledger.
- **Allowance accounting.** The tier's "bytes on disk" are the bytes the writer confirmed, so the
  figure lags the producer by what is queued (at most about a second; the allowance is re-judged at
  the end of every drain, every 256th record of a capped tier and every tick). `ledger.tier_over` is
  written when an episode starts and `ledger.tier_gap` when it ends. A tier over its allowance, or a
  ledger stalled or writing into its reserve, counts records and raw-field bytes per tier.
- **Writer and stall.** The retry interval, the 5 s hang threshold and the 1 s sync read the
  injected clock; a call that runs more than 5 s makes `Ledger.stalled` true on the loop side
  (watchdog in `tick`) while the thread stays in the call, and when it returns its result is handled
  like any other. `finish()` is the last write attempt plus a sync and the account, `close()` the
  final close (an unused reserve takes the closing records and retires as the last part, never left
  behind); records made after `close()` (a signal announced while it ran) are appended best effort to
  the file the session ended in. `ib` calls `finish()` before the last stderr drain, so the exit
  lines print, and `close()` after. A short command that was refused (`IB-LED-004` error) prints no
  extra `IB-LED-001` exit line (the error line already names the stall).
- **Reserve.** Allocation checks `f_type` (ext2/3/4, XFS, tmpfs), creates `rNNNN.reserve`
  (`O_RDWR|O_CREAT|O_EXCL`, never `O_APPEND`), locks it, `pwrite`s the header, `posix_fallocate`s and
  verifies `st_blocks`; a failed allocation is cut back to the header and retried each minute. A
  reserve takes its part number when it becomes the active file, so the number in its records is the
  one it will retire under. Only ENOSPC or EDQUOT on a write switches to the reserve; a deferred
  error at `fdatasync` is "possibly lost" and stalls.
- **Retention.** The scan runs in a worker thread; liveness is the lock probe, a newest mtime within
  10 minutes or in the future, and "no part 1"; the checker's own session is live and never probed.
  Classes are read from part 1's head: newest first as far as the keep rules need, then for every
  protected session and for every other session that started inside a protected long span. "Its
  recording is present and not itself proposed" is read as: the recording exists and is protected or
  not old enough to be selected under the same age; a recording that `ib rec prune` would propose does
  not hold its ledger back. The notices file keeps at most 32 entries.
- **Interpretations to review.** (1) The `keep_recent` order is the earlier of the session start stamp and its newest file time. (2) The
  age used for a ledger's "recording not proposed" test is the prune's own `--older-than`/`max_age`.
  (3) `IB-RET-002` suggests the prune target as the directory's bytes minus the excess over the cap
  (minus 5 % of the cap for a projection). (4) A notice pointer's part is the part current when the
  record was queued, so across a rotation the record may be in the next part.
- **Deviations.** `ib record` and the other recorders still run unlocked without saying so when the
  file system has no locks (`IB-LED-009` covers the ledger only; the recorder's silent fallback is
  2e's deferred item and remains). The recorder's `_discard_partial` (a failed start removes the
  partial recording it just created with `O_EXCL`) is on the static guard's allowlist as the one
  other removal of a file the process itself created; it is not a temporary-name file. The guard
  checks references as well as calls, so a function passed as a value (`self._call(fs.ftruncate,
  ...)`) is seen.
- **Verification.** `test_ledger_tiers.py` (allowance arithmetic over 12 simulated hours, the 1:64
  real-ledger run, sampler, sizing guard measured through the real formatter: 819/935/1656 B against
  the documented 856/947/1670 B), `test_ledger_store.py` (open boundary per errno and step, locks,
  stall and resume, exit lines and exit 6, deferred sync errors, hung writer, rotation and names
  taken, reserve allocation, verification, use, retirement and close), `test_ledger_cli.py`,
  `test_ledger_floods.py`, `test_retention*.py`, `test_ledger_recovery.py` (every recovery rule plus
  the `led-reserve-*` corpus and a real `kill -9`), `test_retention_untrusted.py` (config grammar,
  notices file, ledger heads, hostile names; corpus `cfg-ledger-*`, `cfg-retention-*`,
  `ret-notices-*`, `led-head-*`, `led-reserve-*`), `test_no_automatic_deletion.py` (the static guard
  and its mutation cases).
- **PR #10 review (fixed).** Reserve salvage sets the original aside first and copies through a
  dot-temporary file (rule 5 above); recovery re-lists after taking the lock, completes an
  interrupted rename only when the inode really has two links, and runs in long sessions and
  prune only; protection reads the class of every protected session and checks every short
  session against every protected long span, and sessions stamped by a clock that ran ahead take
  no `keep_recent` slot; `--force` of `TempOutput` refuses managed names and locked files, and a
  directory sync failing after the rename is success with `IB-REC-011`; the static guard also
  flags `Path.replace`, `Path.open('w')`, computed or `+` modes, write flags without `O_EXCL`,
  `pwrite`, copies onto an existing file, rotating handlers, subprocesses and computed attribute
  lookups (`tests/guard.py`; the allowlist names each in-place writer); the notices file and the
  scans run on worker threads only (`ledgergate.py`: `GateWorker`, `WaitBudget`); the writer's
  catch-all stalls and reports instead of noting; the exit account counts by record number from
  one consistent snapshot of the store (`LedgerStore.unconfirmed`); a second prune of an already
  deleted session counts its files as gone; the first-hour `IB-LED-009` rate limit holds for any
  lock errno.
- **PR #10 review, round 2 (fixed).** A cut-short salvage (exit budget, kill after the set-aside,
  a failing disk) is finished by a later long session or prune (rule 5): `.damaged` and the
  salvage's dot-temporary file are listed, counted, protect their session and are re-reported;
  `ledger.recovered` / `ledger.recovery_incomplete` are posted by the scan thread through
  `Ledger.post` (a mailbox taken by the owner, or an append to the final file after the close);
  a file that fails `fstat` with a transient error marks its session unreadable and the listing
  partial instead of counting it foreign. The exit budget keeps half of itself for the ledger's
  last write and close (retention may not spend it), the rate limit of gated warnings has its own
  cap (a tenth of the budget, at most 0.5 s) and its warnings are ledgered when raised, a close
  that did not finish prints its line, one signal ends every wait of the exit, a non-`OSError`
  from `fdatasync` leaves the written transmissions unconfirmed (exit 6, with a remedy that
  names a bug), the dropped-records marker handed over by `flush` is in the exit account, and a
  `listen` / `events` usage error is reported before the ledger, reserve or scan is opened. The
  guard also flags star imports, `os.__dict__`, `sys.modules`, `eval` / `exec`, computed or
  removal-named `getattr` on any object, the asyncio subprocess calls, `multiprocessing`, `pty`,
  `exec*` / `spawn*` / `posix_spawn*`, `copy_file_range`, `sendfile`, `mmap`, `builtins.open`
  and `os.fdopen` write modes, and no longer flags a `.rename` that is not called.
- **PR #10 review, round 3 (fixed).** The salvage check resumes a copy only when its comparison
  finished (rule 5: `unverified` otherwise, the budget charged before reading, the layout read
  bounded by it); `listen` and `events` answer early only with `IB-CLI-`, `IB-FLT-` and `IB-EVT-`
  errors, so a configuration, CCDD or header file that fails to load is ledgered like any other
  command's; the guard flags `.rename` whenever it is referenced through `os`, `shutil`,
  `pathlib` or an `fs` (passed as a value or bound to a name), not only when called; after a
  signal the ledger's last write and close may still wait 0.2 s and the line they print names
  the signal, not the disk; the append to the final file after the close checks that the name
  still holds a regular file of the user with the closed file's device and inode, else skips
  and counts (`Ledger.late_skipped`, and a transmission among them as lost); the in-place flags
  of an adopted temporary file sit in `TempOutput._adopt`, which the guard's allowlist names;
  an abandoned salvage record has the same `kept` + `cut` = size as the others, and the close
  never prints a second stall or unlogged line with other figures than the first.
- **PR #16 review (fixed).** (The code came from Stage 2d; this entry was labelled "PR #10
  review, round 4".) The last-resort stderr line is bounded on a stalled
  terminal (a `BoundedWriter` thread, or `write_within` when no thread starts); its encoding is
  one call, without the codec's own byte order mark, UTF-8 for a codec with a wide newline or
  one that cannot escape (`idna`), and a cut line ends in a marker at a character boundary. A
  `BoundedWriter` never flushes the stream (not in its constructor, and not on its thread: a
  flush into a full pipe holds the buffer's lock for good); `Console` is the only writer of the
  standard streams and `main()` flushes both once before any console exists. A dry run without
  a usable ledger runs the checks of a recovery without changing a file (`check_only`, asked
  for by that dry run alone; a short command's scan only looks), so it protects the sessions a
  real prune protects; its `IB-LED-002` warning counts the non-live leftover reserves and the
  pending `.damaged` originals, and is silent when there are none. A recovery keeps the
  original's modification time on the part it commits (and on a salvaged part), and a lock
  held elsewhere protects its session for the pass. The `retention.warning` records of the scan warnings a prune
  displays say `shown` true (`Ledger.warn(shown=)`). A clean reserve's truncate, sync and
  rename are the `stepping` window of the exit's wait and nothing more (the signals-held scope
  encloses it), so the window has closed before the `ledger.recovered` record is handed out and
  an exit that gives up on the wait cannot also write `ledger.recovery_incomplete` for a rename
  that was done and recorded.
- **PR #16 review, round 6 (fixed).** The check-only listing projects what a recovery leaves
  (sizes, saved parts, `projected`), so `--until-under`, the totals, `IB-RET-005` and the
  protected-bytes line agree with a real prune; a short command's scan reads no `.reserve` but
  does check `.damaged` originals within `MAX_DAMAGED_CHECK_BYTES` plus a 4 KiB head each; a
  failing `utime` is recorded (`utime_error`) and the recovery goes on; a salvaged part takes
  the original's access time from before the read; the `IB-LED-002` count says "leftover
  reserve(s) or set-aside original(s)" and leaves out sessions another process holds.
- **PR #18 review (fixed).** A lockless `pread` can see a torn 4 KiB image inside one `pwrite`
  (about 0.3-0.6% of reads in a two-writer probe): the notices file is read again up to 3 times
  where there is no lock, and a read that stays torn is answered without rewriting the file. The
  retention CLI test of `ib rec prune` no longer depends on the umask (it sets the mode of the
  recording directory it makes).
- **Deferred.** The stderr line for exit 6 found only at the final close is written through a
  bounded late writer. `write_within` on a terminal or FIFO whose reopen through
  `/proc/self/fd` is refused (`EACCES`, `ENOENT`, `EBUSY`; a terminal handed to another user by
  `su`) has no bounded wait: it is reachable only when no thread can start and the reopen is
  refused at once, and the line is dropped (the call returns `False`) rather than risking a
  blocking write; no timer is armed for it. Accepted gap. Check-only over-protects an
  interrupted rename (see Prune). A `.damaged` file keeps its session protected until the user deletes it:
  there is no command that does that for them. The 1000-run `ib send` loops against a no-lock file system are covered by the
  in-process 1000-caller test of the notices file and the per-process warnings, not by 1000
  subprocesses. The `IB-RET-002` projection is tested with an injected clock and rate source, not
  against a real recorder. A 100 000-entry directory is tested at a lowered bound.

### 2e - Recording format and writer

Deliverables
- `recording/format.py` (S3 structs and limits; module-level asserts on struct sizes),
  `recording/writer.py` (`Recorder` sink plus writer thread), `recording/reader.py`.
- `ib record [NODE ...] [--link L] [-o PATH] [--duration S] [--count N] [--split SIZE|TIME]
  [--quiet]`: capture-only on all (or the selected) links of the acting node, no decode
  beyond `check`; a status line on stderr every 5 s (frames, bytes, rate, drops).
- `--record PATH` on `listen`, `events` and `respond`.
- `ib rec info FILE [--format line|json]` (META, streams, duration, per-MID counts from
  chunk summaries, gaps, clean or torn) and `ib rec check FILE` (full CRC and rule pass,
  exit 1 on damage).
- Default location: `[recording] dir`, else `$IRONBIRD_RECORD_DIR`, else
  `$XDG_DATA_HOME/ironbird/recordings`, else `~/.local/share/ironbird/recordings`; name
  `<UTC stamp>-<session>.ibrec`; the path is printed and ledgered at start.
- Config `[recording]`: `dir`, `fsync`, `max_buffer_bytes`, `min_free_bytes`,
  `embed_definitions` (default true, D1).
- Disk use (D2): recordings are never deleted automatically. Default-named recordings in
  the recording directory count toward `retention.max_total_bytes` and are removed only by
  `ib rec prune` (2d); the recorder feeds its byte rate into the `IB-RET-002` projection. A
  split recording keeps part 1 open and locked until the session ends, so retention sees
  the whole session as live. The recorder takes its lock before the first write and
  heartbeats its active file every 60 s while idle (2d liveness).

Untrusted input: the reader is a decode boundary of its own and gets the full treatment.
It validates before it builds a `Frame`, because `Frame` asserts its invariants rather than
checking them: `orig_len >= len(data)` and `TRUNCATED` iff `orig_len > len(data)`, and
`len(data)` against the `max_packet_bytes` the recording declares (the `oversize_error`
assertion in the codec fires on a lying `orig_len`), the flag-combination rules, and every
stream id against the stream table (`Engine._labels[frame.stream.id]` is indexed by it when
a frame is rejected). A record that fails any of these is damage (`IB-REC-*`), never a
`Frame`. Its frames carry no `checked` token (the field is `None`), so replay decodes through
the whole `Codec.decode`; the reader never copies a token from anywhere. Tests:
Hypothesis round trip (arbitrary frame sequences written then read are equal),
truncation at every offset (yields a prefix, reports torn tail at a record boundary,
never raises), bit flips (never yields a frame that was not written), lying `body_len`
both ways, undefined stream ids, bad BLOB hashes, oversize META, and forged records: a
frame whose data is a complete, well-formed record (even with a correct CRC for another
nonce) never ends damage and is never yielded as a record. Corpus
`tests/corpus/malformed/rec-*`; an `atheris` target for the reader.

Verification
- Unit: struct layouts, chunk closing by size and time, GAP on overrun (slow writer
  injected), fsync policy calls (mocked), signal-path close.
- Crash test: `kill -9` the recorder mid-capture; `ib rec info` reports a torn tail and
  every frame flushed before the kill is readable.
- Retention: with a fake clock, a recording whose rate crosses the projected total raises
  `IB-RET-002` once, at the predicted time; a split recording is skipped whole by
  `ib rec prune` while running.
- Benchmark: writer throughput (MB/s, frames/s) and per-frame `append` cost.
- Real cFS: record 60 s after TO_LAB enable; `rec info` shows each HK MID at its
  SCH_LAB period (`tools/cfs/NOTES.md`: ES 4.0 s, EVS 4.2 s, ...) within one packet, seq
  contiguous, no gaps, clean close.

As built (where the build differs from, or settles, the text above)
- Modules: `recording/format.py` (layouts, limits, pure record codecs), `reader.py`, `writer.py`,
  `inspect.py` (`scan` for `check`, `info`, `repair`), `render.py` (info text and JSON),
  `session.py` (location, embedded definitions, META, `recording_for`); `atomicfile.py` holds the
  non-replacing temporary commit (see below). The reader's checks live in `RecordingReader`;
  `recutil`/`rec_corpus` build crafted files for the tests, `tools/fuzz/fuzz_recording.py` is the
  `atheris` target (added to the nightly fuzz job; atheris is not installed on the dev host, so
  the target has not been run here).
- Layout details the plan left open. Chunk 0 starts at offset 24, so META, BLOBs and the declared
  STREAMs are the head of the first chunk. Non-frame records (STREAM, SOURCE, GAP, MARK) only appear
  at the start of a chunk: one needed while a chunk holds frames closes the chunk first, which is
  what lets `info` list gaps, marks and streams from chunk heads without reading frames. STREAM and
  SOURCE definitions are repeated every 60 s at a chunk start, so one damaged definition cannot make
  the rest of a stream unreadable (the reader requires every frame's stream and source to be
  defined, and a redefinition must be identical). Bodies: STREAM `u16 id, u8 kind (1 command,
  2 telemetry), u8 direction (1 rx, 2 tx)`, then u8-prefixed link, node and transport and a
  u16-prefixed endpoint; link and node follow the config name pattern, BLOB node and adapter the
  config identifier pattern (anything else is damage); BLOB `u8 kind, u8-prefixed node, u8-prefixed
  adapter, 32-byte SHA-256, content`; SOURCE `u16 id (below 4096) + UTF-8`, frames use 0xFFFF for
  "(other)"; GAP is a fixed 48-byte body `u16 stream, u8 reason, 0, u32 0, u64 lost, first_ns,
  last_ns, first_seq, last_seq`; MARK `u64 time_ns, u8 kind, 3 zero bytes, text`; CHUNK `bytes` is
  the file bytes of the chunk's FRAME records. TRAILER `index_offset` 0 means no index (more than
  2 M chunks); the trailer is the last record and bytes after it are damage (`trailing`).
- Stricter than the text: a TRUNCATED frame needs `orig_len` above both `len(data)` and META
  `max_packet_bytes` (the codec's `oversize_error` assertion), an unknown GAP reason or MARK
  reserved byte is damage, and the envelope `flags`/reserved bytes are checked before the CRC.
- Resync scans for the envelope shape with a regex over 1 MiB windows, at 8-byte aligned offsets,
  and validates a candidate plus its successor with the state (streams, sources, sequence) a
  real read would have. One work budget per pass (4 MiB plus 4 times the file size, charged for
  bytes read and CRC-checked and 64 per candidate looked at, never reset by a new damaged stretch)
  bounds hostile files; a record whose declared length runs past the end of the file is refused
  without reading it (a torn tail), and a scan that exhausts the budget ends the file as mid-file
  damage "the scan gave up", not as a torn tail.
  A reader takes `LOCK_SH | LOCK_NB` on the file; a writer's `LOCK_EX` shows as `writer_active`
  (`info` reports "recording" rather than torn).
- GAP reasons emitted: `kernel_drop` (the engine bracket: `first_seq`/`last_seq` are the engine's
  sequence numbers at the previous and the current 1 Hz poll, since a dropped datagram never had
  one; delivered to sinks that have a `gap` method, the new optional `GapSink` protocol),
  `recorder_overrun` and `not_recorded` (seq ranges of the frames not written, per stream).
  `queue_drop` and `link_down` are defined for 2k; a consumer queue overflow is not a recording gap
  because the sinks already have the frame.
- Decision: `link_down` is emitted in 2k with serial reconnect (unplug/EIO to reopen), not for UDP,
  which has no link to lose.
- Writer: `Recorder.open` writes preamble, META, BLOBs and the declared streams synchronously and
  syncs file and directory before returning; the 250 ms flush, the 1 s chunk close, the end of an
  overrun (hysteresis at half the cap), the 10 s free-space projection (`IB-REC-010` warning under
  10 minutes) and the rate samples run on a loop timer; `fdatasync` and the 60 s heartbeat
  (`os.utime` of the active file) run on the writer thread, which holds the shutdown signals
  blocked. The close always syncs, even with `fsync = "never"`. A wall-clock step of 250 ms or more
  against the monotonic clock is a MARK. `Recorder.rate_bytes_per_s()` (bytes encoded over the last
  minute) feeds 2d's `IB-RET-002` projection (the CLI registers it with
  `Retention.add_rate_source`). A split keeps part
  1 open and locked, and every part repeats META, BLOBs and definitions. A signal that lands inside
  the close (a cancellation of its caller) does not cut it short either, though it then waits at most
  `CLOSE_STALL_S` more even on a disk still making progress: the close finishes, is ledgered
  and its summary line is printed, then the cancellation goes on. A second signal does not
  abandon the close (the CLI ignores repeated signals); the close gives up only when the writer makes no
  progress for 5 s, writes the GAP for dropped frames and the trailer first when the disk is
  merely slow, and says how many frames were not written when it does give up.
- Commands: `ib record` (exit 0 on `--duration`, `--count` or a signal's 128+n; `--count` stops at
  the first batch past N, so it records at least N), `--record PATH|auto` on `listen`, `events`
  and `respond`, `ib rec info [--format line|json]`, `ib rec check [--strict]` (exit 1 on mid-file
  damage, a summary that disagrees with its records or an unexplained sequence hole; a torn tail
  is a warning unless `--strict`), `ib rec repair IN OUT [--force]` (exit 5 when valid frames
  after mid-file damage were left out; the synthesised closing chunk has no monotonic times; a clean
  recording repairs to identical bytes). `info` answers from the index and chunk summaries, so it
  does not notice a damaged frame; `check` does. The CLI gained an `offline` runner (no session; a
  configuration only if one is found, see 2m) for the `rec` commands, and `Session.record_routes`, `event_routes`, `respond_route`
  and `streams_for`.
- Config `[recording]`: `dir`, `fsync`, `max_buffer_bytes` (1 MiB to 64 GiB), `min_free_bytes`,
  `embed_definitions`; definition files above 8 MiB (64 KiB for profiles) refuse the recording
  with a hint to turn embedding off. META names every node's definition digests either way.
- `atomicfile.py` implements what 2d's plan assigns to 2d for the temporary commit, because
  `rec repair` needs it now: `TempOutput` (`.<name>.<16 hex>.tmp` created `O_EXCL`, removed on
  failure only after `fstatat` matches its descriptor) and `rename_noreplace` (`renameat2`
  `RENAME_NOREPLACE`, then `link` with the NFSv3 retransmission case, then a placeholder rename;
  directory sync after the commit; regular files only, the directory placeholder of the 2h export
  is not built). 2d should extend or adopt it rather than write a second one.
- Not done here: replay and `--follow` (2g), retention and prune (2d: the recording name matches
  its patterns, the heartbeat and lock exist, the rate hook is unwired), `IB-LED-009` for a file
  system without locks (the recorder runs unlocked and ledgers nothing), `IB-REC-009` (2g).
- PR #7 review fixes (reader and tools). The reader does no unbounded work on a hostile file: one work
  budget per pass (above), and a body that runs past the end of the file is never read. `Damage`
  objects kept are capped (1000; the count and byte total cover all), `rec check` and the ledger
  report damage as one coalesced line (`--verbose` lists the kept stretches). The reader no longer
  retains BLOB contents; `info` lists distinct definitions (set) with a capped output. Holes in the
  sequence are explained by a bounded merged set of GAP intervals over every GAP (so neither a
  false failure nor a false pass past the listing cap) and `lost_by_reason` sums all gaps. `rec
  repair` and `check` treat bytes after the valid prefix as damage: a stale INDEX, a TRAILER in
  mid-file, or a concatenated file; `repair` exits 5 and names how many bytes and valid frames
  were left only in the original. Stricter rules the mutation run showed untested are now pinned:
  nonzero padding, envelope flags, an INDEX that is not increasing or does not end at the trailer,
  a GAP naming an undefined stream, chunk time bounds and MID order, the trailer's last sequence, a
  MARK reserved byte, CHUNK `chunk_start` bounds. STREAM id 0xFFFF is reserved (it means "no stream"
  in a GAP). META nesting is capped at 16 levels (iterative check) and `info --format json` is
  strict JSON (no NaN or Infinity; nested META values pass through the same sanitizer). A complete
  final record that fails its CRC is reported as a damaged record, not an incomplete one. An empty
  split part (a recorder killed just after creating it) reports "the file is empty" with a hint that
  the earlier parts are complete; every non-first part's head is written and synced before the part
  takes frames, so the only residue of a crash is that empty or head-less last part.
- PR #7 review fixes (writer and commands). Statistics count frames when the write completed
  (`RecorderStats.frames`, `file_bytes`); the rest are `unwritten_frames` (encoded, never written),
  `after_stop_frames` and `overrun_frames`, and `lost_frames` sums them. A write failure says
  "recording stopped after N frame(s), M not recorded" in the notice, the CLI summary and the
  ledger, and words whether the capture goes on (`ib record` ends, `--record` commands continue).
  Close: no overall limit but "no writer progress for 5 s"; the overrun hysteresis does not fire
  during a close, so there is no second `IB-REC-003`. `Recorder.append`, `gap` and `mark` never
  raise: a failure stops the recorder through the internal-failure path (`IB-INT-001`). `--record`
  creates its file only after the arguments validated and the transport opened (frames are staged,
  bounded at 65536 events then counted as a `recorder_overrun` GAP, and handed over in one loop
  turn); a start that fails after the `O_EXCL` create removes its own partial file, or names it
  when it cannot. Datagrams unread at close become a `kernel_drop` GAP. A directory that cannot be
  synced (`EINVAL`, `ENOSYS`, `EOPNOTSUPP`) is tolerated with one `IB-REC-011` warning.
- Deferred (documented, not fixed): an `atheris` run of the recording target (not installed on
  the dev host); `IB-LED-009`; a crash in the microseconds between creating a non-first split part
  and writing its head can still leave that one part empty (reported with a hint, not repaired).
- Verification numbers (4-core dev host): `Recorder.append` of a 200-byte frame about 3-4 us; the
  writer sustains about 210-270k frames/s (52-66 MB/s) to a closed, synced file; the reader reads
  about 105-130k frames/s with every CRC and rule checked; `ib record` at 10k pkt/s of 200-byte
  packets for 3 s records 30000 of 30000 with no kernel drop, about 56 us of CPU per frame for the
  whole process, and the `ib listen` guards are unchanged. Tests: `test_recording.py` (writer,
  reader, engine sink), `test_recording_malformed.py` (truncation at every offset, every third
  bit flip, Hypothesis corruption and arbitrary records with valid CRCs, crafted frames, forged
  records, bounded resync, the 69-file corpus `tests/corpus/malformed/rec-*.ibrec` (each with an expected outcome asserted in
  `tests/rec_corpus.py`)),
  `test_recording_tools.py` (commit paths, repair), `test_recording_cli.py` (record, `--record`,
  SIGTERM and `kill -9`, `rec` tools, config) and benchmarks; `tests/cfs/test_acceptance.py` has
  a live-session recording case for CI (not run on the dev host: it needs the fixed cFS ports).

### 2f - Filter language and live `--where`

Deliverables: `filter/` (lexer, recursive-descent parser with a depth counter, compiler,
MID-set analysis) per S4; `--where` on `listen` and `events`; non-candidate frames are
never decoded.

Untrusted input: filter text is user input, CCDD names it resolves against are untrusted
files; both are bounded. Hypothesis: arbitrary text raises only `IB-FLT-*` within a time
bound; compiled filters agree with a naive reference evaluator on random frames and
expressions; MID-set analysis never excludes a frame the full evaluation would match.
Corpus `flt-*` (deep nesting, huge `in` list, unterminated string, control characters).
`atheris` target for the parser.

Verification: benchmark of filter evaluation (frame-level and decode-level, frames/s);
real cFS: `ib listen fc --where 'msg == SAMPLE_APP_HK and CommandCounter > 0'` after a
NOOP prints only that HK, and `ib events --where 'event.type >= error'` matches
`--min-type error`.

As built (where the build differs from, or settles, the text above)
- Package `ironbird.filter`: `lexer.py` (linear scan, anchored fixed patterns only), `parser.py`
  (recursive descent; only `not` and parentheses recurse, each counted before it does; `and`/`or`
  chains, also across parentheses of the same kind, are flat n-ary nodes), `compiler.py` (names,
  types, closure tree, candidate MIDs), `matcher.py` (`Filter`, `Matcher`, `Cost`), `diag.py`
  (limits, `FilterError`, suggestions). Public API: `compile_filter(text, codecs, *, links=None, aliases=None) ->
  Filter(source, mids, needs_decode, match, cost)`; `Filter.bind(decode, codec_for) -> Matcher`;
  `Matcher.__call__(frame) -> bool`, `Matcher.decoded(frame)` (the decode the filter made, or
  one on demand: made at most once per frame, so a consumer never decodes a matching frame
  twice), `Matcher.resolved(frame)`, `Matcher.decodes`. 2g builds its matcher the same way with its
  own decoder and the codecs of the recording's definitions; the filter is valid only for frames
  decoded with those same definitions. `Session.compile_filter(text, nodes)` and
  `Session.matcher(flt, decoder)` wrap it for live use.
- Deviation: `compile_filter` takes the nodes' **codecs** (node name to `Codec`), not bare CCDD
  models, because `hdr.<field>` names live in the header profiles. `links` (the config's link
  names) validates `link == ...`; `None` accepts any name. `aliases` (alias to node name) lets
  `node == flight` mean `node == fc`; an alias of a node not in use is unknown and a node name
  wins over an alias spelled the same. `Session.compile_filter` passes the config's aliases.
- Grammar as in S4, plus: strings are `"..."` or `'...'` (escapes `\\ \" \'` only; every
  character printable); keywords (`and or not in contains`) are lower case and cannot be bare
  literals (quote them); a bare word and a quoted string are interchangeable wherever a name is
  expected (message, category, enum label, node, link, severity, `dir`, `kind`, `status`,
  `true`/`false`); `event.app`, `event.text`, `source` and char fields take quoted text only;
  bytes fields take quoted hex (`==`, `!=`, `in`, `contains`); `HEX` is `[-]0x...`; `TIME` needs
  seconds (`...T12:00:00[.f]` and `Z`, `+HH`, `+HHMM` or `+HH:MM`), a zone is mandatory.
- Meaning of the names: `len` is `orig_len` (size on the wire); `msg` and `category` of a telemetry
  frame come from `frame.mid` alone (so a malformed frame of a known MID still has them); `msg`
  of a command frame costs a header check (`Codec.resolve`, or the ingest token), not a full
  decode, so `msg` is MODEL level; `status` is `unknown` when the check says `IB-DEC-006`,
  `malformed` for every other failure (truncated and garbage frames included), else `ok`;
  a `GARBAGE` frame is malformed by definition (`frame.garbage_error`, `IB-DEC-004`) in
  `Matcher.resolved`/`decoded` and in `FrameDecoder.decode`: it is never handed to the decoder
  and `hdr.*` and field names are not evaluated on it;
  `fc` is the decoded command's function code; `event.type` takes severity names
  (`debug info information warn warning error critical`, case-insensitive). An event whose type
  value maps to no severity is unranked: `>=` and `>` let it through (`ccdd.model.meets_floor`,
  the rule `--min-type` uses, so `event.type >= error` and `--min-type error` show the same
  events), `!=` is true as `not ==` is, and every other operator is false; `htime` is the header
  time (2i), refused (`IB-FLT-002`) when no header profile in use has a time field.
- Field predicates (`MSG.f`, bare `f`): a message is a candidate when it has the field. `in` is an
  `or` of `==`: every item is converted for every field on its own and the items a field cannot
  take (a label its enum lacks, wrong kind, bytes of the wrong size) are dropped for that
  message; a message is left out only when no item fits it. A single literal a field cannot take
  leaves the message out for `==`, the orderings and `contains`, and makes `!=` true for it
  (`x != L` is `not (x == L)` wherever the field exists; the message without the field stays
  false). An operator the type lacks leaves the message out. The filter is `IB-FLT-003` when no
  message takes the operator, when an item (or the single literal) fits no message at all (a
  typo), or when the integer is outside every qualifying field's range for `==`, `!=` or `in`
  (`counter == 300` on a uint8 is an error; next to a uint16 `counter` it selects that one, and
  `counter != 300` on the uint8 is plainly true). Ordering allows a decimal on an integer field
  (`x > 1.5`), equality does not. Decimals are lexed to `Decimal` and turned into the integer
  bound that orders every integer the same way (`x > 1.5` is `x > 1`, `x >= 1.5` is `x >= 2`), so
  no precision is lost at 2**64; a float field gets the literal as float, rounded to float32 for
  a `float32` field (through float64: a literal within 2**-53 relative of a float32 rounding
  boundary can land on the other side) and to the infinity it overflows to.
- Work is grouped, not repeated: the messages that have a field of a name are grouped by wire
  type and enum once, a predicate is judged once per group, and identical predicates are
  compiled once. A 2048-message CCDD with a 256-way `or` compiles in about 30 ms (3 s before).
- Reserved names win (S4): a bare reserved name is the frame's, `hdr.x` and `event.x` are the
  namespaces even if a message has that name, and a CCDD field with a reserved name is
  `MSG.field`. `MSG.x` for a message named like a reserved word is `IB-FLT-002`; a bare namespace
  (`hdr == 1`) is `IB-FLT-002` with the CCDD spelling in the details. There is no collision error,
  so a CCDD update cannot break a script.
- A filter that can never match is refused (`IB-FLT-003`): an `and` whose operands' candidate MIDs
  do not overlap (also inside a `not`), `Session.listen` when the filter's candidates share no MID
  with `--mid`, `Session.events` when they share none with the nodes' event MIDs.
- Evaluation: `and`/`or` children are sorted by cost (frame, model, check, decode; stable), the
  root rejects a frame whose MID is outside the candidate set before anything runs, and every
  decode-level predicate checks its own messages' MIDs (per node) before it asks for a decode, so
  a frame is decoded only when some message can match, also under an `or` with an unbounded
  operand. A predicate on `mid` itself sets candidates only for `==`/`in`. No candidate message
  at all for `msg`, `category`, `fc`, `event.*` is `IB-FLT-003`/`-002` (the filter could never match).
- Live: `Session.listen(..., where=)` and `Session.events(..., where=)` compile before anything is
  opened. `ib listen`/`ib events --where EXPR` (`--mid` and `--where` combine by and). `events`
  decodes every event MID frame for the ledger first and tests the filter on that frame after
  `--min-type`, so a hidden event is still ledgered in full. `listen` yields decoded packets only
  (as before): frames a `status` filter selects that do not decode are counted in the
  `listen.stop` ledger record (`where_undecodable`), not shown; replay/export (2g, 2h) show them.
  `listen.start` and `events.start` record the expression (`where`) only when there is one;
  `listen.start` adds the candidate count (`where_mid_count`) and the first 32 MIDs (`where_mids`),
  and `listen.stop` adds `where_undecodable` only for a filtered listener.
- With `--record` (2e) the filter only limits what is shown: the recorder is a sink that sees every
  frame of the link before any consumer queue, so a filtered `listen`/`events` still records every
  frame (malformed and filtered-out ones included). A bad `--where` is `IB-FLT-*` (exit 2) raised
  before the capture opens, so no recording file is created.
- `IB-FLT-*` is usage (exit 2). One-line message with column and (for names and literals) the best
  suggestion; `--verbose` and the ledger get the expression window, a caret line and up to three
  close names. Non-printable and right-to-left or bidi characters in the shown expression are `?`,
  one for one, and the caret sits at the display width of what precedes it.
  `RecursionError` cannot occur at the limits and is reported as `IB-FLT-004` if a caller is
  already deep in the stack. The `in` list limit (1024 items) is checked by the parser; the lexer
  does not count the tokens inside the brackets of a list against the 1024-token limit.
- Tests: `tests/test_filter.py` (lexer, parser, limits, names, types, mids, semantics, cost
  ordering, errors, corpus), `tests/test_filter_fuzz.py` (Hypothesis: arbitrary text, token soup and
  deep nesting raise only `FilterError` within a time bound; compiled filters equal a naive reference
  evaluator, `tests/filter_defs.py`, on random expressions and random valid, mutated, truncated,
  garbage and live-token frames over two nodes with clashing MIDs and names; the candidate set never
  excludes a match; no frame outside it is decoded), `tests/test_filter_diff.py` (seeded random
  expressions and frames against a second, independently written reference,
  `tests/filter_ref_independent.py`, written from the documented semantics alone), `tests/test_filter_live.py`
  (loopback sessions and CLI processes on ports from `free_udp_ports`), corpus `tests/corpus/malformed/flt-*.txt`
  and `frame-garbage-flagged-valid-looking-tlm.bin` (a valid packet flagged garbage),
  `tools/fuzz/fuzz_filter.py` (atheris), two `cfs` acceptance cases.
- Test UDP ports (`tests/conftest.py` `free_udp_ports`, the only port helper): a window below the
  kernel's ephemeral range, `[20000, 32768)` by default or `IRONBIRD_TEST_PORT_BASE`/`_END`, split
  into one block per xdist worker (`PYTEST_XDIST_WORKER_COUNT`), each port probed free before it is
  handed out. A window that overlaps `net.ipv4.ip_local_port_range`, or blocks smaller than one
  test's ports, stops the session with a message naming the setting. Deferred: a worker that xdist
  restarts after a crash gets a number past the count and fails its block lookup (after the crash
  itself is reported).
- Benchmarks (`tests/test_benchmarks.py`, 4-core dev host): per frame, frame-level
  `seq > 0 and node == fc and dir == rx and len >= 16` 1.4-1.6 us (about 650k frames/s); model-level
  (`msg == MOCK_HK and category == housekeeping`) 0.9-1.0 us (1.1M/s); check-level 0.5-0.8 us; decode-level
  (`msg == MOCK_HK and cmd_counter >= 0 and mode in [...]`) 7-11 us including the one decode (90-140k/s);
  a frame outside the candidate MIDs about 0.3 us. Whole listen path with a decode-level filter 22-25 us
  against 17-21 us for the bare decode and render (guard 1.8x; 1.5x without a filter). End to end
  `ib listen --where ...` at 10k pkt/s: 30000 of 30000 lines, no `IB-OUT-*`. Marginal cost of one
  more predicate in a chain of true ones: 0.13 us (frame), 0.3 us (model), 0.25 us (check), 0.17 us
  (decoded field) - guarded at 3 us and 6 us per predicate. Compile time of a 256-way `or`, a
  500-item `in` and a 256-way `and` over a 2048-message CCDD: 30-110 ms, guarded at 0.5 s.

### 2g - Replay

Deliverables
- Frames come from the 2e reader, which validates `orig_len`, the data length against the
  recording's `max_packet_bytes`, the flag rules and the stream ids before it builds one (see
  2e), so nothing replayed can trip `Frame`'s asserts, `oversize_error`'s assert or the
  `Engine._labels` index. Replay decodes through `FrameDecoder(report_checked=True)` and
  `Codec.decode` (no `checked` token), and its own reject path needs the stream table of the
  recording rather than the engine's `_labels`.
- `ib replay FILE [--where EXPR] [--from T] [--to T] [--speed X] [--follow]
  [--format line|json|hex] [--defs recording|config] [--skip-damage] [--count N]`.
  `T` is ISO 8601 UTC or `+offset` from the first frame (`+90s`, `+1m30s`). `--speed 0`
  (default) runs as fast as possible; `1` paces by recorded `time_ns` deltas (each negative
  delta from a clock step clamps to zero, so the frames after a step keep their own spacing).
- Chunk selection by time range and candidate MID set from the index or chunk
  summaries; frames decoded with the recording's embedded definitions by default
  (`IB-REC-009` info when they differ from the current config, error when an adapter is
  unknown).
- `--follow` tails a recording being written: at end of file it polls (100 ms) and
  treats a partial last record as pending, not torn; it ends at the TRAILER or a signal.
  A writer that died without a TRAILER would otherwise keep it waiting forever, so when a
  poll finds no new bytes it probes the writer's lock (`flock(LOCK_SH | LOCK_NB)`): if it
  is acquired, the writer is gone; the reader reads to the end once more, reports the
  partial record as a torn tail (`IB-REC-007`) and ends. Where the filesystem has no
  reliable `flock` (NFS), `--follow-idle S` (default off) ends after S seconds of no growth.
- `ib rec repair IN OUT [--force]`: valid prefix plus a fresh index and trailer into a new
  file, through the 2d temporary-file helpers as in 2h: an existing OUT is refused
  without `--force` (`IB-REC-001`), output goes to `.<OUT name>.<16 hex>.tmp` created
  `O_EXCL`, synced and committed by the non-replacing temporary commit (`--force`:
  `os.replace` of an existing regular file of ours); OUT equal to IN (same device and
  inode) is refused even with `--force`; a failure removes the temporary file.
- End-of-run summary on stderr: frames read, matched, malformed, gaps, damage.

Verification: E2E mock round trip (`ib respond` + `ib record`, then replay output equals
what `ib listen` printed live, by record not by text); damaged-file E2E (torn,
mid-file, bad index) with expected codes and exit codes; benchmark of replay frames/s
with and without field filters; real cFS: replay the 2e recording with
`--where 'event.app == "SAMPLE_APP" and event.id == 3'` yields exactly the K NOOP events
sent during the capture.

As built (where the build differs from, or settles, the text above)
- Modules: `recording/replay.py` (`Replay`: the frames of a file or split set, ranges, chunk
  selection, damage, `Follower`, `Pacer`, `parse_time_spec`), `recording/defs.py` (the head of a
  recording, codecs from embedded BLOBs or the configuration, comparison with the configuration),
  `recording/player.py` (`play`: pace, filter, decode, render; `compile_where`), the renderers in
  `render.py` (`undecoded_line/record`, `hex_line/record`), `ib replay` in `cli/main.py`. Shared
  pieces gained entry points: `ccdd.loader.load_ccdd_bytes` and `header.load_profile_bytes` (the
  on-disk loaders now read the file and call the same code), `filter.lexer.parse_time`,
  `RecordingReader.items(skip=, wait=)` and `skip_chunk`, `BoundedWriter.write_wait`, and
  `FrameDecoder(codec_for, reject, report_checked=)` (it no longer needs an `Engine`;
  `Engine.decoder()` builds the live one, so replay needs no `_labels`). `ib rec repair` was
  already done in 2e.
- Command: `ib replay FILE... [--where] [--from] [--to] [--speed] [--follow] [--follow-idle S]
  [--format line|json|hex] [--defs recording|config] [--skip-damage] [--count N]`. Runs offline
  (no session, no sockets, no ledger requirement beyond the usual); `-c PATH` is read only for
  `--defs config` and for the one-line comparison below. A decoded frame prints exactly as `listen`
  does (line and JSON), so replay output equals a live `listen` of the same traffic by record
  (the E2E test compares them without the receive times). A frame that does not decode prints
  `MALFORMED`, `UNKNOWN`, `GARBAGE` or `UNDECODED` with its code, the failing byte in brackets,
  `frame=` (the recording's seq; `seq=` is the packet's), its flags and its hex (256 bytes in
  lines, 1024 in JSON, which has `status`, `error`, `hex_truncated`); `--format hex` dumps every
  frame undecoded and, if the recording has no usable definitions, still works, with a `--where`
  made of frame-level names (a name it cannot check says `IB-REC-009` is why).
- Definitions: the BLOBs at the head are read with `head_records` (at most 4096 records besides SOURCEs, 4096 SOURCEs, 64 MiB,
  256 nodes), each digest must equal the one META names (`IB-REC-009` if not; a META digest that
  is not text is ignored), a repeated definition that differs, or a head longer than those limits,
  is a problem recorded in the head (so streams and definitions past a cut are never taken for
  frames of a node the recording lacks) and refused when definitions are needed, never at open. Loading goes through the strict loaders
  with the recording's `max_packet_bytes`, and the `python:` header escape hatch is refused in
  `load_profile_bytes`. Every failure there (any loader, `Codec`, adapter, missing definition) is
  `IB-REC-009`, exit 1 (a bad file, not the user's configuration), naming `--defs config` and
  `--format hex`. `--defs config` uses the configuration's files with the recording's cap and its
  aliases (a node it lacks is `IB-REC-009`; a message that does not fit the recording's cap is
  `IB-ENC-004` saying the cap is the recording's). With the default, when a configuration is found and a
  file's digest differs from the embedded one, one `info IB-REC-009` line lists `node:kind`s and the
  ledger records them; no configuration is not mentioned (ledger only).
- Ranges and chunk selection: `--from/--to` are ISO 8601 with a zone or `+<n>h|m|s|ms` offsets
  (decimals allowed, at most 100 years) from the first frame of the first part actually read (after
  damage that `--skip-damage` goes past; damage that ends the replay before any frame is reported
  as usual and nothing is selected); half open on `time_ns`. `--from` not earlier than `--to` is
  `IB-CLI-001` (two times or two offsets before the file is opened; a time against an offset once
  the first frame is known). With a closed file whose index checks out (`read_trailer`, `read_chunks`), a chunk is
  skipped when its summary shows no time in range, no frames, or (summary not overflowed) none of
  the filter's candidate MIDs; the reader jumps to the next chunk after learning the skipped chunk's
  stream and source definitions from its head and restarting the sequence check, because a chunk's
  frames may use definitions made in an earlier one. The index stays a hint: damage inside a
  skipped chunk is not seen (the summary counts the chunks skipped unchecked), the GAP records at
  a skipped chunk's head are still counted when they overlap the range, and a bad index is
  `IB-REC-008` (info) and a full read.
- Pace: `Pacer` anchors a schedule at the first frame and sleeps in 100 ms slices (a closed output
  ends it within a slice, a signal within 50 ms: the sleep is a `sigmask.sleep`); the schedule advances by `max(0, t - previous t)` for each frame, so
  every backward step counts as zero and the frames after it keep their spacing (a step back by an
  hour does not leave the next hour unpaced); a late consumer is not waited for,
  `--speed` is 0 or 1e-6..1e9. Frames outside the filter still count for time. A forward clock step
  is not corrected (no `--max-gap`): a recorded hour of silence is an hour.
- Sets: one file that is part 1 plays `name.p0002.ibrec`, ... in order (found by name; the
  parts' META must give the same session and cap, part numbers ascending, else `IB-CLI-001`); the
  search for names goes on past a missing number until 8 names in a row are absent. A part that is
  missing (a later one exists, or the named parts skip a number) is reported once, listing the
  numbers, as `IB-REC-006` (error line, exit 5); every later part that exists still plays. Several FILEs play as given. Mid-file damage without
  `--skip-damage` ends the whole replay; a torn tail ends only its part.
- Damage and exit codes: 0 normal (including `--count` reached, a closed pipe, a torn tail or a
  recording never closed: `warning IB-REC-007`; a file a recorder holds open is not torn, it says
  `--follow` keeps reading); 5 mid-file damage seen (`IB-REC-006`, at most 3 lines printed and 100
  ledgered, the stop record and the summary count all) or a missing part (not when `--count` ended
  the run first); 1 `IB-REC-004..009` and `IB-REC-014`; 2 usage and `IB-FLT-*`; 4 stdout closed from the start or
  failing (a reader that goes away, as `| head` does, is a normal end: 0); 128+n a signal. 5 wins
  over 4 (4 only replaces an exit of 0; the `IB-OUT-002` line still reports the loss). 6 (2d) is
  not produced here. "Shown" (the summary, `--count`) means accepted by the output queue.
- Follow: `Follower` probes `flock(LOCK_SH | LOCK_NB)` on part 1 (the lock the writer holds for the
  whole session), `Replay` polls every 100 ms for growth, treats an incomplete last record or a bad
  record with no valid chain yet as pending (`items(wait=)`), reads once more when the probe says
  the writer is gone, and moves on to the next part when the file ends at its trailer and the writer
  is still alive. No lock support (probe `ENOLCK`/`EINVAL`/`EOPNOTSUPP`) without `--follow-idle` is
  `IB-CLI-001` before anything is read; `--follow-idle S` ends after S seconds without growth. A
  recorder that ran unlocked (`IB-LED-009`, 2d) looks dead to the probe. Following a later part
  probes part 1's lock (found by name), and a part that appears while following goes through the
  same session, order and cap check as the parts named at the start. The "not closed cleanly"
  warning (`IB-REC-007`) is given only when the probe found the writer gone (or no follow was
  asked for); a follow that ended on `--follow-idle`, or because the output went away, says why it
  stopped instead and does not claim the recorder left the file unclosed.
- Output: replay writes with `write_wait`, so a reader that stops reading stops replay and nothing
  is dropped (`IB-OUT-001` cannot occur); a signal ends the wait, and whatever was queued is
  abandoned and counted by the existing `IB-OUT-002` path. Per frame costs the ledger nothing; the
  ledger gets `replay.start`, `replay.stop` (reason, counts, rejects by code, chunks skipped), the
  first 100 damage records and any definition note.
- Tests: `test_replay.py` (67: records equal `listen`'s, flagged frames, ranges, chunk skipping
  against a straight read, pacing with a fake clock, count, split sets, damage, definitions,
  filter compilation, follow with a partial record, a dead writer, idle and a lockless file system,
  `write_wait`), `test_replay_malformed.py` (31: the 20-file corpus `rpl-*.ibrec` built by
  `tests/replay_corpus.py` and run through the CLI, Hypothesis over mutated and arbitrary BLOB
  contents, over bit flips and cuts of a file with embedded definitions in every format, over any
  payload in any frame, and over ranges with clock steps equal to a frame-by-frame selection, plus
  a flip of every 97th bit and a cut every 37 bytes of the head), `test_replay_cli.py` (41 over
  loopback on ports from `free_udp_ports`: the `respond` + `listen --record` round trip against replay by
  record, nothing sent, exit codes, SIGTERM during pacing and while blocked, closed and slow
  readers, following a real `ib record` to a clean close and to `kill -9`), a `cfs` acceptance
  case (record a session with K NOOPs; `--where 'event.app == "SAMPLE_APP" and event.id == 3'`
  yields K, the last SAMPLE_APP_HK counts K; not run on the dev host), `tools/fuzz/fuzz_replay.py`
  (atheris, in the nightly fuzz job; atheris is not installed on the dev host, so the target ran
  only against a stub). A 100 s bit-flip hunt (10270 corrupted files, each in every format and with three filters)
  and 198610 mutated definition sets in 60 s found nothing beyond coded errors.
- Benchmarks (4-core dev host, 60k frames of 28 bytes, to a null output): replay as lines 21.8k
  frames/s (the bare reader + decode + render is 24.0k/s; 5 us decode, 22 us the shared
  `render.line`, 7 us read), as JSON 30.7k/s, as hex 48k/s; `ib replay` to a file 18.8k lines/s
  end to end; filtered: `seq > 59990` (no decode) 158k/s, `msg == MOCK_HK and cmd_counter > 250`
  96k/s with 40k frames read of 60k, `msg == MOCK_STATUS` 64k/s with 20k read; a 500-frame range of
  60k reads under 10 percent of it. Guards (`needs_a_quiet_host`): at least 15k frames/s, at most
  1.5x the bare path, a filter that selects little at 0.9x of the unfiltered time or better.
- Deferred: the index of a recording is read whole for a selection (memory grows with the chunk
  count, as `rec info`'s does); no `--max-gap` for pacing; `--mid` is not offered (use
  `--where 'mid in [...]'`); the atheris target has not run on a real fuzzer. The `rpl-defs-*`
  corpus entries carry the META digests of their own content so each reaches its loader (the test
  asserts the loader's reason for every entry).
- Deferred (PR 34 review): an internal failure outside `append` (chunk close, rotation, redefinition) still drops the records buffered since the last flush, because no record boundary is tracked there; the stop notice and `unwritten_frames` count them. A reader retries its shared lock 3 times 10 ms apart so a retention or prune probe does not read as a writer; a probe held longer than that still does.

### 2h - Export CSV and text

Deliverables
- `ib export FILE --format csv|text|jsonl [-o PATH] [--message NAME ...] [--where EXPR]
  [--from T] [--to T] [--header-fields] [--raw-enums] [--force]`.
- CSV is per message (columns differ by message): with one `--message` a single file,
  otherwise a directory with `<message>.csv` per message plus `malformed.csv` (seq, time,
  stream, MID, code, offset, reason, hex), so malformed evidence is exported too.
  Columns: `rx_time_utc` (ISO 8601, microseconds), `rx_time_ns`, `seq`, `node`, `link`,
  `mid`, optional header fields (a `pkt_time_utc` column is not implemented, see Deferred
  below), then payload
  fields in CCDD order. Enum fields export labels (`--raw-enums` for numbers); floats
  use shortest round-trip `repr`; arrays (2j) are one cell `[1 2 3]`.
- `text` is the `listen` line format; `jsonl` is the `listen --format json` record.
- Output goes through the 2d temporary-file helpers: an existing OUT is refused up front
  without `--force` (`IB-EXP-002`); output is written to `.<final name>.<16 hex>.tmp`,
  created `O_EXCL` in OUT's directory, synced and committed by the temporary commit, a
  non-replacing rename, so an OUT that appeared meanwhile is refused too (`IB-EXP-002`)
  rather than overwritten; `--force` replaces an existing regular file of ours
  (`os.replace`). For the per-message directory the temporary is a directory of the same
  form, its files created `O_EXCL`; an existing OUT directory is refused even with
  `--force`, since replacing a directory would delete files ironbird did not write.
  Two refusals no `--force` overrides (`IB-EXP-002`): OUT is the input (same device and
  inode, checked after resolving symlinks and `..`), and OUT names a file retention
  manages, that is, its directory is the state or the recording directory (same device
  and inode as the directory) and its name matches a retention pattern, since pruning
  would later delete an export as if it were a ledger part or a recording. Write
  errors are `IB-EXP-001` and remove the temporary file (or the files this process
  created in the temporary directory, then the directory) through the failure helper.
- Single process, streaming, constant memory. The decode worker pool stayed unbuilt until a 2l
  benchmark showed a one-hour recording exporting in over 60 s (2l measured 99 s at the 1k packets/s
  floor and 987 s at the 10k target); it was built in 2m, and a recording under 8 MiB is still
  exported in this one process.

Untrusted input: string cells sanitized (control characters escaped) and formula-leading
cells (`=`, `+`, `-`, `@`, every character NFKC folds to one of them, tab, CR, LF, behind any leading whitespace)
prefixed with `'`, string fields only (numbers are typed); `csv` module quoting (RFC 4180). Test: a telemetry string starting with `=` and
holding a newline and an escape sequence exports inert.

Verification: unit tests per column type; real cFS: export the 2e recording's
`SAMPLE_APP_HK`: `CommandCounter` rises by exactly K across the NOOPs and returns to 0
after RESET_COUNTERS, and the row count equals the MID's count in `ib rec info`.

As built (where the build differs from, or settles, the text above)
- Modules: `recording/export.py` (cells, tables, the export loop, the destinations, `refuse_unsafe_output`,
  `write_to_file`, `write_to_directory`), `atomicfile.TempDirOutput` (the directory form of
  `TempOutput`), `ib export` in `cli/main.py`. The replay command's pieces that export shares moved into
  helpers (`_damage_reporter`, `_note_reporter`, `_report_missing_parts`, `_report_unclosed`,
  `_replay_definitions(command=, records=)`), and `embedded_codecs(hint=)` / `config_codecs(command=)`
  word their advice for the command that failed (`export with --defs config ...`, no `--format hex`).
  New codes `IB-EXP-001` (`EXP_WRITE`) and `IB-EXP-002` (`EXP_EXISTS`); ledger records `export.start`,
  `export.stop` (counts per table, how it ended), `export.note`, `export.no_definitions`,
  `export.defs_compare_skipped`, `export.defs_differ`, all essential tier.
- Command: `ib export FILE... [--format csv|text|jsonl] [-o OUT] [--message NAME]... [--where] [--from]
  [--to] [--header-fields] [--raw-enums] [--defs recording|config] [--skip-damage] [--force]`. Runs offline
  like `replay` (no session, no sockets), always needs definitions (an unusable embedded set is
  `IB-REC-009`, exit 1, with `--defs config` as the way out), reads one file or a split set exactly as
  replay does (a missing part is `IB-REC-006`, exit 5; several files as given), and shares replay's
  damage reporting (3 lines shown, 100 ledgered, the total in the stop record). Without `-o`, text,
  jsonl and a one-message CSV go to stdout through `write_wait` (a reader that goes away ends the
  export quietly); a CSV directory needs `-o`. `--header-fields` and `--raw-enums` with another format,
  and `--force` without `-o`, are `IB-CLI-001` (exit 2), so no option is silently ignored. There is
  no `--count`.
- Tables. The first column group is `rx_time_utc` (the second's date and time are cached, the text
  equals `ledger.format_ts`), `rx_time_ns`, `seq`, `node`, `link`, `mid`; then `hdr.<name>` for every
  field of the message kind's header profile in profile order (`--header-fields`; `pkt_time_utc` is
  not implemented, see Deferred below), then the payload fields in CCDD order. `seq` is the recording's frame
  number (it joins to `malformed.csv` and to `replay`'s `frame=`); the packet's own sequence counter
  is the header field `hdr.sequence` of the shipped profiles. A payload field named like a column
  already taken becomes `<MESSAGE>.<field>`. Cells: ints as numbers; enum fields their label, or the
  number when the enum lacks the value or with `--raw-enums`; floats `repr` of the decoded double
  (a float32 shows its exact value, e.g. 0.10000000149011612, as `listen` does); a non-finite float is
  a text cell (`nan`, `inf`, `'-inf`); `char` text; `bytes` hex with a `0x` prefix. Lines end in LF (cells never hold a
  newline), quoting is the `csv` module's `QUOTE_MINIMAL`.
- Files. One distinct `--message` is one table (file or stdout); otherwise a directory with the
  `malformed` table opened first and a table per (message name, column list) the first time the
  message appears. The same name with another column list (another node's CCDD) is `<NAME>.2.csv`; a
  message called `malformed` is `malformed.1.csv`; stems that differ only by case are told apart, so no
  two files of a directory collide on a case-insensitive file system. A single-file CSV
  (stdout or `-o`) of a message with more than one layout across the recording's nodes is refused
  with `IB-CLI-001` before the first row is written (`check_single_layout`: `table_columns` over
  `replay.nodes`; a `--where` that pins the node, through `Filter.nodes`, narrows the nodes compared,
  so `node == fc` leaves one layout; `node ==`, `node in`, `node !=`, `and` and `or` are understood,
  `not` or a non-node expression leaves every node in). The loop keeps the same check as a backstop. `malformed.csv`
  holds `rx_time_utc, rx_time_ns, seq, node, link, dir, mid, status, code, offset, reason, len,
  orig_len, flags, hex` (the whole frame as hex; a recording with a large `max_packet_bytes` can
  exceed a spreadsheet's cell limit, which truncates on load; the file is not cut). A single-file CSV
  has no malformed table: those frames are counted in `ExportResult.not_written` and a warning says
  so. text and jsonl show them flagged, exactly as replay prints them. `--message` is checked against
  the definitions of the recording (`IB-CLI-001` with close names), narrows the chunk selection to the
  MIDs of the named messages together with `--where`'s candidates, and selects decoded frames by
  message name; a frame that did not decode is kept when it is telemetry with the MID of a named
  message (so it reaches `malformed.csv` or the flagged text line), never by guessing otherwise.
  A frame of a node with no definitions is `undecoded` (a malformed row) unless the filter itself
  needs the definitions, when it is counted and warned about as replay does.
- Cells are untrusted (decision on top of the plan text): `safe_cell` escapes with `sanitize.clean` (no
  truncation; an all-printable-ASCII string takes a fast path), then prefixes `'` when the first
  character that is not whitespace (`str.isspace`; NBSP, U+3000 and the like are escaped by `clean`
  already, the ASCII space and the fullwidth forms are not) is `=`, `+`, `-`, `@`, a character NFKC folds to one of them (the fullwidth
  `\uff1d \uff0b \uff0d \uff20`, the small `\ufe62 \ufe63 \ufe66 \ufe6b`, super/subscript and the like), tab, CR or LF (the last three cannot survive the escaping; the rule
  is kept anyway). A LibreOffice integration test (skipped without `soffice`) imports hostile cells
  with trimming and formula evaluation on and checks that none is evaluated. Every string cell goes through it: names, links, labels, text, hex, the code, reason
  and flags of the malformed table, and the column names. Hypothesis over arbitrary strings pins that a
  cell is one inert line that no spreadsheet reads as a formula and that parses back.
- Output (as the text says, with these settlements). `refuse_unsafe_output` runs before anything is
  read and again after the set's parts are known: OUT the same device and inode as any input part
  (`os.stat` follows symbolic links and `..`; a hard link counts), OUT anywhere inside the state
  directory (any name: it holds the ledger and its bookkeeping), and OUT named like a retention file
  (`retention.is_managed_name`, which includes a salvage's `.<part>.<16 hex>.tmp`) inside the
  recording directory (same device and inode as OUT's parent, so a symlinked path does not hide it)
  are `IB-EXP-002` with or without `--force` (refusing without `--force` too, because a new file
  with such a name would be pruned as if it were a ledger part or recording). `input_guard` repeats
  the input test just before the commit, against the `(device, inode)` of every part the replay
  opened and the parts' paths, for a name that became the recording during a long export; an existing OUT is refused without `--force`, and with it only a
  regular file that is not a symbolic link is replaced (`TempOutput.commit`: not one another process
  holds `flock`ed); a directory export refuses any existing OUT. The commit is the non-replacing
  rename, so an OUT that appeared while exporting is refused too (`IB-EXP-002`, the file untouched).
  `TempDirOutput` creates `.<name>.<16 hex>.tmp` (0700) and its members `O_EXCL` (0600); at most
  `default_max_open()` members hold a descriptor (64, or the soft `RLIMIT_NOFILE` less the descriptors
  in use and a margin of 48, never below 1), the least recently written one is closed and, when
  written again, reopened with `O_APPEND` after its inode is compared with the one created (a swapped
  member is an error, not a write; evicted members are compared again at the commit). On `EMFILE` or
  `ENFILE` anyway, one more descriptor is given up, the budget follows, and the open is retried;
  with none to give up the error is `IB-EXP-001` and says to raise `ulimit -n`; writes are buffered per destination (256 KiB for a file, 4 MiB across a
  directory), so memory stays constant. `commit` syncs every member, the directory, and renames. Any
  failure, `KeyboardInterrupt` or signal removes the members this process created (by name, after an
  inode check) and the directory with `rmdir`; a foreign file inside leaves the directory, named in the
  error (`TempDirOutput.leftover`). A failed directory sync after the rename is a warning
  (`IB-EXP-001`: the export exists, its name may not survive a power loss; ledgered), like repair's. Write
  errors are wrapped as `OutputError` at the destination so a read error of the recording is never
  called a write error.
- Guard. `test_no_automatic_deletion.py` gained two entries, both in `atomicfile.py`: the removal in
  `TempDirOutput._discard` (the process's own temporary members and directory, the analogue of
  `TempOutput.__exit__`) and the in-place append in `TempDirOutput._reopen` (a file created by the same
  process, inode-checked). No other deletion, rename or truncation path was added. The directory
  form of the non-replacing commit (`mkdir` placeholder, then rename) that 2e left unexercised is now
  tested through `TempDirOutput`.
- Tests. `test_export.py` (cells, Hypothesis over arbitrary strings and over payload bytes of a CCDD
  with every field type: round trip to the decoded values, enum labels and raw numbers, non-finite
  floats, header fields, naming collisions, text and jsonl equal to `replay` by line for six
  filter/range combinations, selection, hostile event text), `test_export_cli.py` (output rules:
  existing, same file by five spellings, managed names in both directories with and without
  `--force`, directories, symbolic links, locked files, races, `FaultFs` faults at every step, a
  descriptor budget of 3 for 12 members, SIGTERM leaving no temporary, damaged and torn input, a missing
  part, exit codes), `test_export_malformed.py` (both recording corpora through the exporters, arbitrary
  frames landing in exactly one row, corrupted recordings, the `exp-*` corpus built by
  `tests/export_corpus.py`: formula leads, newlines, escapes, bidi, NULs and non-finite floats in
  well-formed recordings), two benchmarks, and a `cfs` case (record a session with K NOOPs, export,
  `CommandCounter` rises by K and returns to 0, row count equals `rec info`'s; not run on the dev
  host). Export adds no parser: the reader and the definitions loaders keep their own corpora, which
  the exporters now also run through.
- Benchmarks (4-core dev host, 60k frames): 40-49k rows/s as CSV tables, 33k as JSON Lines, 23k as text
  lines (replay prints 22k lines/s); `ib export -o DIR` end to end 34k rows/s. Guards
  (`needs_a_quiet_host`): at least 15k rows/s in every format, CSV within 2.5x of the bare reader and
  decode.
- Spreadsheets (documented in the README, not fixable in a CSV). Excel and LibreOffice guess types:
  an integer over 15 significant digits (`uint64`, `rx_time_ns`) is rounded, a digit string loses
  its leading zeros, `1e30` is a number. Hex cells (`bytes` fields and the `hex` of `malformed.csv`)
  therefore carry a `0x` prefix (decision; `mid` already did), so they stay text; `text` and `jsonl`
  stay identical to `replay`. The advice for the numbers is to import the columns as text. `--force`
  detects a file in use by `flock` only (the lock `ib record` and the other tools take): a writer
  that takes no lock, or only POSIX `fcntl` locks, is not seen, and its file can be replaced.
- Smaller settlements. `IB-EXP-001` for a missing OUT directory says so and that nothing was created
  (`mkdir -p`, or another `-o`); a killed export's `.<name>.<16 hex>.tmp` siblings of OUT are warned
  about once per run (`IB-EXP-001` warning, the first three named) and never deleted; the count of
  rows (summary, `export.stop`, per table) excludes the row the output refused (a stdout reader that
  went away).
- Deferred: the `pkt_time_utc` column (the header time in UTC, `Header.time_ns` with the epochs of
  2i) is not implemented: no export writes it, and `--header-fields` gives the raw `hdr.*` fields only;
  xlsx (Stage 6, where the 32767-character cell limit and the sheet row limit matter); an `exp-*`
  entry per future export bug.

### 2i - Header profile flexibility

Deliverables (each a profile key, validated with `IB-HDR-002` and file context)
- Per-field `endian = "little"` on byte-aligned, whole-byte fields (little-endian
  bitfields are ambiguous and rejected).
- Checksum placement and span: a `[trailer]` section with the same field syntax (a CRC
  after the payload, common on serial links), and `span = "packet" | "header" |
  "payload" | { start = N, end = -M }` (negative from the packet end) for header or
  trailer checksums; the checksum field is zeroed if inside its span. Payload size
  becomes total minus header minus trailer everywhere (codec fit checks, length field).
  `crc16_ccitt` switches to `binascii.crc_hqx(data, 0xFFFF)` (same result, C speed),
  pinned by the existing check-value assert.
- Non-contiguous MID fields (cFE msgid_v2 style): `mid_fields` may list any fields in
  any position; the MID is their concatenation in list order. `peek_mid` uses a
  precompiled tuple of (byte offset, count, shift, mask, output shift) windows.
- Header values per message (CCDD `"header": {"field": N}`) and per send
  (`ib send ... --header field=N`); precedence send > message > profile default; names
  must be input fields of that profile and values must fit.
- Configurable time epoch: `[time] epoch = "1980-01-06T00:00:00Z"`, `leap_seconds = N`;
  `Header.time_ns` (UTC) on decode for filters (`htime`); the export column `pkt_time_utc` is not
  implemented (see the export deferrals of 2h).
- `HeaderProfile.length_window` and `frame_length(prefix) -> int | None` (None: need more
  bytes) for stream framing in 2k.
- Codec rejects `mid_bits > 32` (S1).

Verification: Hypothesis round trips for each new feature (pack then unpack equals, and
unpack of arbitrary bytes never raises); `frame_length` on every prefix length; corpus
`hdr-*` profiles (little-endian bitfield, span outside packet, MID window overlap).
Real cFS: Stage 1 checksum and command cases still pass; the telemetry header time of
TIME HK decodes with the epoch from the checked-out cFE mission config (read from source,
recorded in `tools/cfs/NOTES.md`). msgid_v2 and trailer CRCs have no cFS case in this
build (MsgId V1); unit tests only.

As built (where the build differs from, or settles, the text above)
- Modules: `header.py` (schema, MID windows, spans, trailer, time, `frame_length`), `checksum.py`
  (`crc16_ccitt` is `binascii.crc_hqx(data, 0xFFFF)`, pinned by the existing `0x29B1` assert),
  `codec.py` (trailer in the payload arithmetic, per-message and per-send header values),
  `ccdd/json_adapter.py` + `ccdd/model.py` (`Message.header`), `filter/compiler.py` (`htime`,
  trailer fields as `hdr.*`), `session.py` + `cli/main.py` (`ib send --header`). No new error code:
  profile problems are `IB-HDR-002` with the field path, a bad `--header` name or width
  `IB-HDR-003`, a CCDD `header` of the wrong shape `IB-CCD-002`, a CCDD message whose header values
  or checksum span do not fit its profile `IB-ENC-004` (at codec load), a received packet whose span
  does not fit it `IB-DEC-005` (offset of the checksum field), a short packet `IB-DEC-001` (the
  message names the trailer when there is one), a `--header` usage mistake `IB-CLI-001`.
- Profile schema, all optional and all validated at load (`HeaderField` and `HeaderProfile` carry the
  compiled form; a pre-2i profile loads to the same fields, masks and windows):
  - `endian = "big" | "little"` on a field. Little needs a field that starts on a byte boundary and
    fills whole bytes (any width 8..64 in whole bytes; one byte is the same either way). The profile
    level `byte_order` still accepts only `"big"` (it names the bitfield order) and says to use `endian`.
    Applies to every kind of field: fixed (checked in wire form), input, length, sequence, MID parts,
    time, checksum. `HeaderField.swap` (little and more than one byte) is the one flag the hot path
    tests; `Header.values` always holds the logical value.
  - `[trailer]` with `[[trailer.fields]]` (a table, so it has room for keys later). Trailer fields are
    fixed (checked like header fixed fields, one mask compare) or the one checksum; no inputs and no
    other computed kinds, at most 64 fields and bytes; names are unique across header and trailer.
    `HeaderField.trailer`, `HeaderProfile.trailer_size`, `min_bytes` (header plus trailer). `hdr.<name>`
    in a filter and `Header.values` include trailer fields. `Codec` checks payload as total minus
    header minus trailer (`IB-DEC-007`, offset at the header end, message says "payload is N bytes");
    the length field still counts the whole packet.
  - `span` on the checksum field: `"packet"` (default, the former behaviour), `"header"`, `"payload"`,
    `{ start = N, end = -M }` (both keys required; `start` 0..65535, `end` -65535..0, so `end = 0`
    is the packet end; start plus distance from the end at most 65535). One checksum per profile,
    in the header or the trailer, byte aligned, 8 or 16 bits (`xor8_cfs`, `crc16_ccitt`; little-endian
    allowed). The field is zeroed when it lies inside the span, left alone when outside; a span
    boundary through it is refused at load where the profile alone decides it (a header checksum with
    `start` inside it, a trailer checksum with `end` inside it) and as a coded error per packet
    otherwise (`checksum_plan`: `IB-ENC-004` at codec load for each CCDD message, `IB-DEC-005` on the
    wire, `IB-ENC-004` from `pack`). Verification works on one copy of the covered bytes with the
    field zeroed; a whole-packet `xor8_cfs` copies nothing (it XORs the stored byte back out).
  - `mid_fields` in any order and position, no repeats, header fixed/`from_mid` fields only, sum at
    most 64 bits (the codec still refuses more than 32: `IB-HDR-002` "N-bit message ID", corpus
    `codec-hdr-mid-wider-than-32*.toml`). `HeaderProfile.mid_windows` holds 6-tuples
    `(byte offset, count, shift, mask, output shift, order)`; the plan's five-tuple gained the byte
    order for little-endian parts. Wire-contiguous big-endian neighbours in list order merge into one
    window, which keeps the cFS profiles at the single window they had; `peek_mid` has three paths:
    one window (`mid_single`), several big-endian windows read through one integer (`mid_flat`), and
    the general loop. Replaces `mid_window`.
  - `[time]`: `epoch` (ISO 8601 string or TOML date-time, a zone required whose offset is a whole number of
    minutes, whole second, 1900..2200; `+00:00:30` is `IB-HDR-002`, corpus `hdr-time-epoch-offset-seconds.toml`)
    and `leap_seconds` (-1000..1000), counter = UTC - epoch + leap_seconds. It needs a
    `computed = "time_seconds"` field; `time_subseconds` is the fraction of a second in the field's
    width. A profile with a seconds field and no `[time]` counts Unix seconds (epoch 0, leap 0), the
    way `pack` always stamped it, so the shipped profiles gain `Header.time_ns` and `htime` without
    any byte changing. `Header.time_ns` is a property computed from `values` and a reference to the
    profile (no per-decode cost); `None` without a seconds field. `pack` writes the counter from the
    send time and refuses (`IB-HDR-003`) a send time before the epoch instead of wrapping.
  - `frame_length(prefix)` and `length_window` (the bytes through the end of the length field, also for
    a bit-aligned, biased or little-endian one). It returns the total the field claims (field value minus
    `bias`), which untrusted bytes can make negative (a positive `bias` with a small field), smaller than
    `min_bytes` or larger than any cap: it does not judge the value, so 2k's framer must range-check it
    (`min_bytes` .. its packet cap) before it sizes a read or a buffer; `test_frame_length_returns_negative_
    and_implausible_values_unjudged` pins that behaviour. A profile without a length field has
    `length_window = None` and `frame_length` asserts (2k validates at config load).
- Header values: `Message.header` (CCDD key `"header": {field: N}`, an object of at most 64
  non-negative integers; no schema bump, `ironbird-ccdd/0` still); `Codec` checks every name and value
  against the profile of the message's kind when it is built. A name must be an input field and not the
  function code field (it comes from the command: refused with that reason). `Codec.encode_command/
  encode_telemetry(header=)`, `Session.send_command(header=)`, `ib send --header FIELD=N` (repeatable,
  `int(x, 0)`); precedence send > message > profile default. A per-send `header` that is not a mapping,
  has a key that is not a string, or a value that is not an int is `IB-HDR-003` (never a `TypeError`).
  The ledger's `send.request` record carries `header` when one was given. Responder replies take the
  message's values.
- `htime` is live in the filter: a decode-level name that takes the same time literals as `time`
  (UTC), false for a frame that does not decode or whose profile has no seconds field, `IB-FLT-002` when
  no profile in use has one, `IB-FLT-003` for a non-time literal. The reference evaluators were not
  extended: `htime` is covered by `test_header_flex.py`.
- cFE epoch, read from the checked-out source (v7.0.1, `cfe` `c5fb2b4`) and recorded in
  `tools/cfs/NOTES.md`: 1980, day 1 = **1980-01-01T00:00:00** (not the GPS epoch 1980-01-06 of this
  section's example), `CFE_MISSION_TIME_EPOCH_SECONDS = 315532800`, TAI by default with
  `CFE_MISSION_TIME_DEF_LEAPS = 37`, so `epoch = "1980-01-01T00:00:00Z"`, `leap_seconds = 37`.
- Decision (Unix epoch versus cFE epoch): the two telemetry profiles differ in one `[time]` table and
  each system description uses the one that matches who stamps the packets. `ccsds_v1_cfs_tlm.toml`
  has no `[time]` (Unix seconds): `examples/mock.toml` uses it, because `ib respond` (the mock vehicle)
  stamps its replies with the Unix clock, and a `[time]` table there would change bytes the 2i
  acceptance rules out. `ccsds_v1_cfs_tlm_cfe_time.toml` carries the cFE epoch: `examples/ironbird.toml`
  (ground plus a real cFS, the config the `cfs` acceptance suite uses) names it, so `htime` is the right UTC
  instant for real telemetry without any user edit. A system that
  mixes a mock and a real vehicle in one file gives each node its own profile. Also new:
  `cfe_msgid_v2_{cmd,tlm}.toml` (layout from `ccsds_hdr.h` and `cfe_msg_msgid_v2.c`: `mid_fields =
  ["subsystem_lo", "packet_type", "apid_lo"]`) and `ccsds_pec_tlm.toml` (PEC trailer, span
  `{ start = 0, end = -2 }`). The MsgId V2 profiles default the extended header to what
  `CFE_MSG_SetDefaultCCSDSExt` writes (`cfe_msg_ccsdsext.c:41-54`): `eds_version = 1`
  (`CFE_PLATFORM_EDSVER`, `cfe_msg_defaults.h:56`), `endian_flag = 1` (little-endian payload:
  `CFE_PLATFORM_ENDIAN` is `CCSDS_LITTLE_ENDIAN`, `default_cfe_core_private_internal_cfg.h:44`; a
  big-endian flight CPU sends 0), `system_id = 0x42` (the spacecraft id, `sample_defs/targets.cmake:77`,
  stored by `cfe_msg_ccsdsext.c:53`), `playback = 0`; the source lines are cited in the profile files.
- Check order is now: over the cap, shorter than header plus trailer, MID not in the CCDD, length
  field, header fixed fields, trailer fixed fields, checksum, function code, payload size.
  `Resolved.word` is still the header word (wire form); the trailer word is read from the data
  when fields are unpacked. `header.read_field` applies a field's byte order (the codec uses it for the
  function code).
- Compatibility with `main` was also checked from the outside: `tests/golden_2i.py` run against
  `main`'s tree (`PYTHONPATH=<main>/src`) writes the same bytes as against this branch and as
  `pre2i_header_vectors.json`, and a differential of 20000 seeded random pre-2i-style profiles
  (pack, unpack, check and `peek_mid` of valid, truncated, extended and bit-flipped packets, 202252
  result lines on `main`) gives identical results for all 19940 profiles both trees treat alike; the other
  60 are profiles `main` refused with `IB-HDR-002` that 2i accepts (a MID over fields in another order),
  and none changed behaviour. `tools/dev/diff_vs_main.py <main checkout> [--profiles N]` repeats both
  checks (dev script, not CI).
- Proof that nothing shipped changed: `tests/golden/pre2i_header_vectors.json`, made by
  `python tests/golden_2i.py` on the tree before any 2i edit, holds the hex of every message of both
  shipped CCDD files encoded twice and a digest of 21876 result lines (decode, check, `header.unpack`,
  `header.check`, `peek_mid` of valid packets, every truncation to 40 bytes, extensions, 40 seeded
  mutants per message and the `packet-*.bin` corpus, in both directions): `test_header_flex.py` regenerates
  them and compares (equal). `tests/header_ref_pre2i.py` keeps the pre-2i `check_word`, `peek_mid` and
  `pack` as a differential oracle; Hypothesis runs it against the new code on generated profiles that use
  nothing new (`legacy=True`), on the two shipped ones, and on mutated packets.
- Tests: `test_header_flex.py` (149 cases: byte order, trailer, PEC against a bit-by-bit CRC, the CRC
  check value through a payload span, each span form, spans that cut or do not fit, MsgId V2 against
  hand-built bytes, header values and their precedence, `--header` through the CLI onto a socket, epochs
  and the cFE time, `frame_length` on every prefix, `htime`, the corpus), `test_header_props.py` (23:
  `headergen.py` builds valid profiles - bitfield groups and whole-byte fields in either order,
  trailers, every checksum span, MIDs of up to 32 bits over any fields in any order, epochs and leap
  seconds, command and telemetry - with a model of the wire that does not use the code under test; pack
  equals the model, unpack returns every field, `peek_mid` equals the MID, a bit flipped under a
  checksum is caught, arbitrary bytes and mutated packets never raise, `frame_length` is right on every
  prefix, the codec round-trips both kinds with header values, and a `find` per feature proves the
  generator reaches it), 20 `hdr-*.toml`, 1 `codec-hdr-*.toml`, 6 `ccdd-header-*.json` and 4
  `codec-ccdd-header-*.json` corpus entries (little-endian bitfield and unaligned field, bad and
  contradictory byte order, spans that cut their checksum or cannot fit, a MID field twice or in the
  trailer, trailer input and duplicate names and odd width, two checksums, `[time]` without seconds,
  naive, far and bad epochs and leap seconds, a 40-bit MID over two fields, bad `header` values), mutation
  fuzz of the four new example profiles and of arbitrary `header` values in the mock CCDD. The `cfs`
  acceptance gained two cases that run `examples/ironbird.toml` as shipped (cFE-epoch profile, no config
  rewrite): `test_listen_where_htime_selects_time_hk_in_the_cfe_epoch` (TIME HK through `htime >=
  1980-01-01 and htime < 1981-01-01`) and `test_header_time_equals_the_cfe_time_in_the_time_packets`,
  which decodes raw TO_LAB datagrams in-process and compares each TIME HK and DIAG `htime` with the
  time the same packet reports (HK: MET + STCF - leap seconds since 1980-01-01; DIAG: its own
  `CurrentUTC`) within 2 s, so the GPS epoch 1980-01-06 or 37 leap seconds missing both fail; neither
  was run on the dev host (no real cFS run in this stage's review loop).
- Benchmarks (4-core dev host, `test_benchmarks.py`; best of 7 x 200k calls against the tree before 2i):
  check of a telemetry frame 1.0-1.2 us before and after; decode of `MOCK_HK` 4.1-4.8 us before,
  4.4-4.9 us after; decode of a command with its checksum 4.8-5.4 us before, 5.3-5.8 us after (the
  checksum copied the packet once and zeroed the field in the copy; `xor8_cfs` over the whole packet now
  XORs the stored byte out of the running XOR instead, `ChecksumAlgorithm.compute_zeroed`, which
  brought the ES_NOOP `Codec.check` from 2.0-2.4 us to 1.8 us and `decode` from 4.3-4.5 us to 4.1-4.2 us
  against 1.7-2.1 us and 3.8-4.0 us on `main`, `timeit` best of 15 x 100k on the noisy 4-core host;
  CRC-16 still copies); `peek_mid` 0.24 us either way. Serial `-n0` run (best-of-rounds means): msgid-V2 telemetry decode 6.6 us, command decode with
  checksum 7.3 us, check 1.6 us, `peek_mid` of three windows 0.39 us (0.7 us before the one-integer
  path), CRC-trailer decode 5.8 us; 44 benchmarks pass.
  Ceilings are unchanged (100 us a decode or check); new: msgid-V2 telemetry and command decode, check,
  `peek_mid` (5 us) and a CRC-trailer decode, and a relative guard that a three-window MID and a CRC
  trailer check a frame in at most 2.5x the plain header's time.
- Deferred: a second checksum per profile and trailer inputs; other algorithms (CRC-32, additive sums);
  header values in `ib respond` rules (a reply takes its message's CCDD values); the filter's reference
  evaluators know no `htime`; `listen`, replay and export output do not show the header time (2h's
  `pkt_time_utc` column is not implemented; a 64-bit counter plus an epoch can pass year 9999, so
  formatting `Header.time_ns` there has to clamp); a profile whose length field is not in the first
  `length_window` bytes of a stream is 2k's concern when it validates links.

### 2j - Variable-length payloads

CCDD (placeholder schema `ironbird-ccdd/1`; `/0` still loads, decision D10):

```json
{"name": "Count",   "type": "uint16"},
{"name": "Entries", "type": "uint32[]", "count": "Count",     "max": 64},
{"name": "Text",    "type": "char[]",   "length": "remaining", "max": 122}
```

- Element types: any scalar, `char`, `bytes`. `count` names an element count,
  `length` a byte count; `"remaining"` takes the rest of the packet (from the header
  length) and is allowed only on the last field.
- Layout rules: all fixed fields first (explicit offsets only there), then up to 8
  variable fields packed in declaration order; a count/length field is an unsigned
  integer in the fixed prefix whose range can express `max`; `max` is required, `min`
  optional (default 0); `max * element size <= MAX_PAYLOAD_BYTES`. A message's
  `min_payload` / `max_payload` replace `payload_size`; the maximum must fit
  `max_packet_bytes` and the length field (load-time `IB-ENC-004`, as for fixed
  messages). An event mapping's `message` may name a `char[]` field.
- Decode (untrusted): fixed prefix as now; per variable field, count <= `max`
  (`IB-DEC-008`, offset of the count field), bytes needed <= bytes remaining
  (`IB-DEC-009`), no trailing bytes after the last field (`IB-DEC-007`). Elements via
  one precompiled single-element `Struct.iter_unpack` (no per-count struct cache).
  Values are tuples.
- Encode: `Entries=1,2,3` or `Entries=[1,2,3]`, hex for `bytes[]`; the count field is
  filled from the data when omitted and must agree when given, unless
  `--allow-count-mismatch` (fault injection, ledgered as such).
- Render: line format shows the first 16 elements and `...(+N)`; JSON full lists; CSV
  one cell (2h).

Verification: Hypothesis (counts beyond the buffer and beyond `max`, zero counts,
encode/decode round trip, truncation at every offset); corpus `ccdd-var-*` (count after
array, missing `max`, signed count field, `remaining` not last) and wire cases; mock E2E
with a variable-length command and reply through `ib respond`. Real cFS: stock cFS has no
variable-length packet as far as the Stage 1 survey shows (2j confirms it from source);
see decision D6. The `ib_test` cFS app's variable-length packet (a counted array and a tail
string) is built here, so these cFS cases run against real FSW.

As built (where the build differs from, or settles, the text above)
- Modules: `ccdd/model.py` (`TypeClass.ARRAY`, `VarUnit`, `VarSpec`, `parse_element_type`,
  `FieldDef.var`, and on `Message` the derived `fixed_extent`, `min_payload` and `is_variable`),
  `ccdd/json_adapter.py` (schema `/1`, variable fields, derived payload bounds), `codec.py`
  (`_VarSlot`, the count walk, `coerce_variable`), `render.py`, `recording/export.py`
  (`_array_cell`), `filter/compiler.py`, `session.py` + `cli/main.py` (`--allow-count-mismatch`),
  `errors.py` (`IB-DEC-008` `DEC_COUNT`, `IB-DEC-009` `DEC_OVERRUN`), `ledger.py` (both are
  evidence-tier errors like the other `IB-DEC-*`). `tools/cfs/apps/ib_test` is the cFS app.
- Schema. `ironbird-ccdd/1` is the schema the shipped files and new files use; `/0` loads as before
  and may not use `[]` types, `count`/`length`/`max`/`min` or `min_payload`/`max_payload` (a `[]` type
  in a `/0` file says which schema it needs; the rest are unknown keys). Rules beyond the text: a
  variable field takes no `offset`, `enum` or `payload_size`; exactly one of `count` and `length`
  (`"remaining"` is accepted by either, and a count field cannot be called `remaining`); `max` is
  `1..65535` elements, `min` `0..max`; the count or length field is a fixed, unsigned integer field
  that is declared before the field it sizes and whose range holds `max` (elements for `count`,
  `max * element size` bytes for `length`); one count field sizes one field; a fixed field after a
  variable one is `IB-CCD-003`, as is a ninth variable field, a `remaining` that is not last and a
  total above `MAX_PAYLOAD_BYTES`. `min_payload` and `max_payload` are derived (fixed extent plus the
  fields' minimum and maximum bytes); a file may state them and a disagreement is `IB-CCD-003`.
  `Message.payload_size` stays and is the maximum (equal to `max_payload`; the fixed messages are
  unchanged), `min_payload` is new. A variable field's `offset` is the start of the variable section
  (the end of the fixed fields), which is where it begins only when the fields before it are empty.
- Where the counts are checked. The text says decode reports `IB-DEC-008` and `IB-DEC-009`; the build
  does it in `Codec.resolve` (so `check`, which the engine runs on every frame at ingest, reports
  them) and keeps `decode` believing exactly what `check` accepts, the invariant of 2b. Reasons: a
  malformed variable-length packet is then counted, ledgered and coalesced once at ingest like any
  other (the 2b note that `FrameDecoder` must report decode-only errors in both modes has nothing to
  report, and `FrameDecoder` is unchanged), a filter or a front-end never sees a packet whose fields
  disagree with its counts, and the walk is done once: `Resolved.counts` carries each field's element
  count to `decode_resolved`. Only variable messages pay (a fixed message adds one attribute test
  to `resolve`: `check` 2.1 us on the 4-core host, noisy, 1.6-1.8 us before); `check` of a
  64-element packet is 3.1 us, its decode 17 us.
- Errors, in the order the walk meets them. The payload outside `[min_payload, max_payload]`:
  `IB-DEC-007` at the payload (the packet as a whole is checked before any count is read, so the
  count fields are always inside it). Per field in wire order: a count above `max`, or a byte
  length above `max * size`, or `remaining` above that: `IB-DEC-008` at the count field (the start of
  the data for `remaining`); a byte length or `remaining` that is not a whole number of elements, or
  fewer elements than `min`: `IB-DEC-007` at the same place; data past the end of the packet (or its
  trailer): `IB-DEC-009` at the first byte of the data; bytes left after the last field: `IB-DEC-007`
  at the first of them. Offsets are packet offsets like every `DecodeError`.
- Values. A scalar array is a tuple, `char[]` is text (up to the first NUL, like `char[N]`), `bytes[]`
  is `bytes`. `Entries` of 16 or fewer elements shows whole; more shows `[0 1 ... 15 ...(+24)]`
  and a `bytes[]` shows its first 16 bytes as hex and `...(+N)`. `--format json` carries the whole list
  (non-finite floats as text), a `bytes[]` its whole hex; a CSV cell is `[1 2 3]` (`[]` empty).
- Encode. An omitted count or length is filled from its data; one given must agree
  (`IB-ENC-002`, which names `--allow-count-mismatch`) unless the flag is given, which lets a value
  that fits the count field go out as given (the data itself must still satisfy `min`/`max`, so
  the packet fits the cap and the length field). The ledger's `send.request` carries
  `allow_count_mismatch: true` for such a send and nothing otherwise, and a `send.fault` record
  (essential) follows the encode with the `given` and `implied` value and unit of each count that went
  out wrong; a flag whose values agree with the data records no fault. `ib send --allow-count-mismatch`
  on a command with no count or length field is a usage error (like `--bad-checksum` without a checksum
  field), before anything is sent. `IB-ENC-002` names the flag only for a command; the same refusal for
  a telemetry reply (`respond`, which has no such flag) does not. `char[]` text with a NUL is refused
  (`IB-ENC-002`) since a decode ends text at a NUL and the
  tail would come back shorter. A telemetry field that is not
  given is the smallest array the CCDD allows, zero-filled; a command's is a missing argument
  (`IB-ENC-003`, the count field is not asked for). Lists are `1,2,3`, `[1, 2, 3]` or `1 2 3` (or a
  Python list or tuple), at most 1 MiB of text; an element error names the position
  (`Items[1]`); `char[]` is ASCII, `bytes[]` hex. A response rule can fill a variable field from a
  string (`fields = { Entries = "1,2,3" }`) or echo a command's; TOML arrays are not accepted in
  rules.
- Load-time fit. A message is checked at its smallest and its largest size against the cap and the
  length field, and its checksum span at every size where the span's answer can change (the two ends and
  the sizes where the span start, span end, checksum field and packet bounds cross, with their
  neighbours; `header.checksum_probe_sizes`), so a span such as `end = -10` that cuts the checksum field
  only at a size in between is `IB-ENC-004` at load, not on the wire. The probe covers every byte size
  from the smallest to the largest packet, reachable or not (conservative by design: a size the
  length field or the CCDD would never produce can still refuse the message). A fixed field named `remaining` in
  a message that uses the `"remaining"` keyword is `IB-CCD-*` (layout) at load: the name and the keyword
  cannot be told apart.
- Decode token. Only `Codec.resolve` makes a `Resolved`: construction needs a module-private key, the fields
  are read-only, and there is no `_replace`, copy or pickle. It records the issuing codec and the exact
  `bytes` object it was made from. `decode_resolved` trusts it, with no re-derivation (identity checks
  only, so the hot path costs what it did before the token had a content check), when it is a `Resolved`
  of this codec, of the same kind, for that very `bytes` object; any other pairing (another codec or
  kind, other bytes, a `bytearray` or `memoryview`, or a look-alike that is not a `Resolved`) takes the
  whole `decode`, so the answer is always `decode(kind, data)`'s and never raises. The guarantee holds
  against the public API; code that deliberately builds an instance around the private key or
  `object.__new__` is outside it.
- Filter. `char[]` and `bytes[]` filter like the fixed ones (a `bytes[]` comparison takes any length up
  to the maximum, the empty value `""` included; `contains ""` is refused); a number array has no operator and is `IB-FLT-003` ("an array of numbers cannot be
  filtered"). Event mappings may name a `char[]` field (`message`), which `events` and `listen` show.
- `ib_test` (decision D6). `tools/cfs/apps/ib_test` is a small cFS app: `IB_TEST_SET_DATA` (fc 2) carries
  `u16 Count`, `u32 Entries[Count]` and a tail string and is checked byte for byte by the flight code;
  a good one is stored and published as `IB_TEST_VAR`, `IB_TEST_SEND_VAR` republishes it,
  `IB_TEST_SEND_HK` gives counters and `hk_counter`, the HK packets sent so far (each answers one
  request), which the cFS tests use to take only a reply to a request sent after the command, never a
  late reply to an older one. The app's rejection event says `got N, limit M`, and `ib_test.h` asserts
  the header and payload sizes the CCDD relies on at compile time (a negative-size typedef: the build is
  `-std=c99 -pedantic`). `build.sh` copies each `tools/cfs/apps/*` into the checkout and
  lists it in `sample_defs/targets.cmake` once (repeatable), and fails if `cf/<app>.so` is missing
  afterwards; `run.sh` adds `ib_test` to the startup script when `CFS_APPS` names it, and `ALL` is a token of
  `CFS_APPS` (`ALL ib_test` keeps the stock script and adds `ib_test`); CI's cache key
  includes `tools/cfs/apps/**`. An existing build must run `tools/cfs/build.sh` again to get it.
  `tools/cfs/NOTES.md` section 8 records the layouts and the source check: the stock apps in the
  verification set have no variable-length packet, but the bundle's MD app does (the dwell packet:
  `ByteCount`, then that many bytes), so the claim "stock cFS has none" holds only for the verification
  set. MD needs a dwell table and `CFS_APPS=ALL`; a case against it is deferred. The throughput
  generator is 2l's (built: see 2l).
- Shipped examples. `examples/ccdd/mock.json` and `cfs.json` are `/1` and gain a variable-length command
  and reply (`MOCK_LOAD_DATA` / `MOCK_DATA`, with a response rule in `examples/mock.toml` that echoes the
  array and the string) and the `ib_test` messages. `tests/golden_2i.py` limits its model to the
  messages the golden file recorded (the new ones would shift the seeded mutants), so the 2i proof is
  unchanged; the replay corpus was rebuilt (`python tests/replay_corpus.py`) because it embeds the
  shipped mock CCDD.
- Tests: `test_variable_length.py` (96 cases: model and schema, 28 `ccdd-var-*` corpus files each
  refused with its reason, encode and every error spelling, decode of each error class with its
  offset, truncation at every offset of a packet and of its payload under a right header, Hypothesis
  (arbitrary and header-shaped payloads: no raise, `check` equals `decode`, decode-encode-decode
  agrees; counts beyond the buffer and the maximum against a model of the mock message; round trip
  of every element type), rendering, JSON, CSV cells, events, the filter, the mock end to end through
  `respond` (smallest, empty and largest packets; a malformed one counted and announced once with
  `x150`), the refusal and ledgering of `--allow-count-mismatch`, and the CLI); `var_corpus.py`
  builds the corpus (`ccdd-var-*.json`, 16 `varpacket-{cmd,tlm}-*.bin`) and a test proves the checked-in
  files are its output. The variable packets are seeds of the mutation fuzz in `test_malformed_input.py`
  and `tools/fuzz/fuzz_decode.py`. Three benchmarks (variable-length decode and check, and the
  rejection of a bad count; all far below the 100 us ceiling). `tests/cfs/test_cfs_variable_length.py`
  (6 cases against real cFS with `ib_test`: SET_DATA stored and published, the smallest and the largest
  packet, SEND_VAR, the flight code rejecting a count that disagrees with the size (counted in its
  error counter, nothing stored) for a count beyond the packet and one above the maximum, the ledger
  marking the injected fault, no `IB-DEC-*` report from the listener) pass with the 28 earlier cFS
  cases on the dev host.
- Signals around temporaries (a 2h/2e fix made in this stage), and where a signal is acted on.
  The CLI's handler for SIGINT, SIGTERM and SIGHUP never raises. While the event loop runs a
  command it cancels the main task; outside a loop (before a command, and in the commands that run
  without one: `export`, `replay`, `rec ...`, `ledger prune`, `rec prune`) it calls
  `sigmask.deliver`, which records the signal as owed, and the main thread raises the owed
  `sigmask.Interrupted` itself at defined points only, so the exception never lands where Python
  would swallow it (a weakref callback or `__del__` the garbage collector runs, an unraisable hook)
  and never between two lines that were not written to take it. The design has four parts, all in
  `sigmask.py` and `atomicfile.py`:
  1. Where a signal is acted on. `sigmask.checkpoint()` raises the owed signal; it is called once per
     record by the recording reader (every reading loop: replay, export, `rec info/check/repair`)
     and per block of a long damage scan, per block of the repair copy, per member sync of a
     directory export, and per session a prune deletes. Every wait of the main thread runs in
     slices of `sigmask.WAIT_SLICE_S` (50 ms) with a checkpoint before the first and after each:
     `sigmask.sleep` (replay pacing; `--follow`'s waits for growth, for the next part and for the
     head of a new part), `sigmask.wait_readable` (the read of every named configuration, CCDD,
     header profile and embedded definition file that is not a regular file, by
     `fsops.read_capped`, which opens it `O_NONBLOCK`, so a FIFO without a writer waits for one
     and a terminal for a line; the prune prompt, which reads its answer from the descriptor once
     it has data), and the wait for room on stdout (`write_wait`: replay and export to stdout
     behind a reader that does not read), and the ledger's own waits while no exit is under way
     (`sigmask.wait_event`: the open of the ledger directory and a `flush` end at a slice, as a
     timeout would, once a signal is owed; the ledger then starts stalled and retries, and the
     command acts on the signal at its next checkpoint, the first being right before the command
     starts). The loops of the retention recovery that the prune command runs in the main thread
     (the layout read, the prefix comparison and the copy of a reserve) take a checkpoint per
     block; an interrupted copy leaves no temporary of its own behind, and a reused temporary of
     an earlier attempt is kept. So no wait outlasts a signal by more than a slice,
     whenever it arrives: a signal whose handler runs just before a wait's system call begins
     (too late to interrupt it with `EINTR`, which Python would retry anyway) is seen as that
     slice ends. Only the first signal acts; repeats are ignored. Every thread the tool starts
     blocks the signals (`sigmask.start_thread`), so they reach the main thread only.
     `install()` sets the handlers with the signals blocked (one that arrives meanwhile waits for
     them instead of taking its default action) and runs inside `main()`'s `try`; it starts no
     thread and changes no hook. A run on the loop acts on a signal owed from before the loop as
     its main task starts.
  2. Held scopes. `signals_held()` defers the owed signal to the end of the outermost scope of the
     main thread (a depth per thread; entering a scope never raises, so a cleanup that opens one
     always runs). Every step that changes the file system and records the change runs in one:
     creating a temporary file, directory or member together with recording it for removal, the
     removal of what was created (`_discard`), and the publish below. Scopes end in the reverse
     order they began (asserted per thread; the depth is restored before the assertion).
  3. Two-phase commit. `prepare()` syncs the data (a file; every member and the temporary
     directory) and renames nothing, so it is interruptible: a signal there aborts (before the next
     member's sync), the cleanup removes the temporary, and the interruption claims no output.
     `publish(hold=)` begins at the commit point: a signal owed by then is acted on there
     (`Hold.begin`, or a `checkpoint` without a hold), so a signal that came before the commit
     publishes nothing, whatever the timing. From the rename (renameat2, link and unlink, or
     placeholder and rename, or the `--force` replacement) through the directory sync and the
     `committed` flag it is held, so a signal is acted on only once the output is durable and
     known committed. `commit()` is both. A `sigmask.Hold` is the one helper for a caller that must
     also finish its own record first: `with Hold() as hold:` around the command's work, passed
     down to `publish`, which calls `hold.begin()` right before the rename; the signal then acts as
     the block ends. `ib export` (through `write_to_file`/`write_to_directory`, whose
     `before_publish` input guard runs after the syncs) and `ib rec repair` use it identically:
     after the rename the done record (`export.stop` with `committed`, the output and the rows;
     `rec.repair.done`), the result line and any warning are written, then the signal acts, exit
     128+n, with `interrupted (SIGTERM) after the export was written to X` (or `after the repaired
     recording was written to X`), also in the `cli.signal` record. `Hold.begin` asserts that no held
     scope opened since the block began is still open, so an inner scope can never lift it.
  4. What a signal replaced. When a held scope ends while an exception leaves it (its body raised,
     or a cleanup passes `unwinding=` the exception its `__exit__` runs for), the `Interrupted`
     raised there records that exception in `replaced`. A plain step scope (a temporary
     created, a rename) raises a raw `OSError`, `Collision` or `SyncAfterCommit` that the code one
     level up maps to its error, so that code wraps itself in `sigmask.naming_replaced(mapper)`,
     which passes `replaced` through the same mapping: `write_to_file` and `write_to_directory` name
     `IB-EXP-001` or `IB-EXP-002`, `repair` `IB-REC-001`, and a committed output whose only trouble
     was the directory sync (a warning without a signal) names nothing; the recovery steps of
     retention (the prune command runs them in the main thread) handle such a failure themselves
     (the session is protected, a message says so) and name nothing more; a salvage copy's own
     failure that a signal replaced (a full disk) is the `error` of its `ledger.recovery_incomplete`
     record. Each such step, a rename
     together with its record, runs in one held scope and is ledgered as it ends (`full_scan`'s
     `on_record`; the prune command writes `ledger.recovered` and `ledger.recovery_incomplete`
     that way, not after the scan), so a signal that ends the scan leaves a record of every file
     it changed; a salvage copy a signal cuts is recorded as `ledger.recovery_incomplete` with
     `interrupted` and an `error` that tells the cases apart (the signal came before the copy
     began; it came while the copy ran; it took the place of the disk failure named in the text),
     or as `ledger.recovered` with `interrupted` when the part was committed by then, which keeps
     the leftover temporary name or the unsynced directory of that commit under `copy`, as an
     uninterrupted salvage does. `_run` ledgers and shows the
     one failure that is named besides the interruption (an `IronbirdError` as it is, anything else
     as `IB-INT-001` with its traceback) and nothing from the `__context__` chain, so an error
     handled on purpose when the signal was acted on (the `replay --follow` head-wait retry, in
     whose sleep it is) is not reported, and nothing is reported twice. `ib export`
     records `export.stop` with reason `error` whenever a failure is shown that way, `interrupted`
     otherwise.
  The exit (`_finish`) runs after `detach()`: from there a signal is only recorded (a signal still
  owed is the exit's to announce, ledgered as `cli.signal`, exit 128+n), no flush or close can be
  cut in two, every signal (repeats counted) ends the waits on a slow disk at once, and the first
  ends an unbounded drain of stdout within 20 ms. Repeats change nothing else: the handlers stay
  until the very end of `_finish`, when the default actions come back, so only a signal after that
  ends the process by the signal. The last check, the direct record of a signal that arrived while
  the ledger closed, and the return of the default actions happen together with the signals
  blocked, so a late signal is either announced and ledgered or waits and takes the default
  action as the block ends (the process ends by that signal). A `typer.Exit` raised inside `_run`
  (a usage error, the ledger being required) gives its code to `_finish`, so the exit code of a
  signal recorded meanwhile (128+n) wins. `main()` returns 128+n for a signal recorded where no
  command acted on it (argument parsing, `--help`), and prints the one-line `interrupted
  (SIGxxx)` notice for an `Interrupted` that left `_run` before any ledger existed (a signal
  during the read of a configuration that is a FIFO). A prune interrupted between two sessions
  says how many of the N it had deleted (`deleted K of N ... before the interruption`, and a
  `prune.interrupted` record) and shows the `IB-RET-` warnings of the sessions it skipped, before
  the interruption notice. Every line `main()` writes to stderr outside a command run (`_stderr_line`)
  is bounded by `CLOSE_WAIT_S` whatever stderr is (a stalled terminal, an undrained pipe, a full
  socket), since the handlers stay installed there and the process must not become killable only
  by `SIGKILL`; a line that finds no room in that time is dropped. The line is cut to `PIPE_BUF`
  bytes at a character boundary and ends in `...` when cut (an escape that stands for a
  character the codec cannot encode is never split), and is written by a `BoundedWriter` thread
  that does not flush the stream. A process that cannot start a thread still says what failed:
  `write_within` writes through a separate non-blocking file description of the same file
  (`/proc/self/fd/N` opened `O_NONBLOCK | O_NOCTTY`, so descriptor 2 itself is never made
  non-blocking and other processes sharing it are not affected), looping poll and write over
  partial writes and `EAGAIN` until the deadline; a socket, which cannot be reopened, takes
  `send(MSG_DONTWAIT)`, and a regular file or `/dev/null` a plain `write`. Polling for room alone
  is not enough: a terminal reports `POLLOUT` while its queue cannot take a whole line.
  The session facts a recording keeps are read once: `load_config` digests the bytes it parsed
  (`SystemConfig.sha256`, read-only) and `Session.codec_for` keeps the bytes of the CCDD and the
  two header profiles it built the codec from (`Session.definitions_of`); META and the embedded
  definitions use those, so nothing reopens a configuration, CCDD or header file inside the
  loop, a FIFO or `<(...)` file is digested as parsed, and the digest cannot disagree with the
  parsed content.
  On NFS, which has no `RENAME_NOREPLACE`, a regular file takes the hard-link path (link, then unlink
  of the old name); the placeholder path applies to directory exports and to file systems without
  hard links, and a held signal never leaves the empty placeholder at the final name. `ENOENT` from
  the unlink (a retransmit after a lost reply, NFSv3) is success; any other unlink error is
  `LeftoverAfterCommit` (a `SyncAfterCommit`: the name is committed and the directory still synced),
  naming the old name and carrying the sync failure if any. Every caller handles it explicitly: an
  export warns `IB-EXP-001` (the file was written, the temporary T beside it could not be removed;
  remove it by hand; exit 0); `rec repair` warns `IB-REC-012`; the ledger's reserve retirement
  records `ledger.note` `retire_leftover` (the part, the reserve name left, the reason); recovery
  records `leftover` and `leftover_error` in `ledger.recovered`, and the next scan completes the
  rename (the reserve name is unlinked once it and the part, or its own `.damaged` set-aside, are
  checked to be the same inode with two links; the completion is a `ledger.recovered` record
  with `completed` true, so a reader adding up `kept` skips it: the process that renamed and
  recorded the `leftover` already counted those bytes, while after a crash between link and
  unlink the completion is the only record; a completed set-aside has `new` null and is not
  counted as recovered); a salvage copy whose temporary name stays records it under
  `copy` and its one `IB-RET-004` line says to delete it. `export.write_to_file` and
  `write_to_directory` hold the signals across `ExitStack.enter_context` until the stack holds the
  cleanup, and fill an optional `WriteProgress` (the temporary output and the result). A member that
  `fstat` cannot identify right after its creation is removed by name at once
  (`TempDirOutput.create`, on the deletion allowlist). Tests: the signal at each window, sent to a
  real `ib export` from a hook that stops there (`test_export_cli.py`: temporary made, data sync,
  rename, link, placeholder, cleanup of a failed commit, after the commit), a signal whose handler
  runs inside a weakref callback at the first write, right before the commit point, before the
  command's work and as the command detaches (nothing waits after it: the command acts on it by
  itself), a signal while the handlers are being set (one whose own handler is not set yet, and
  one whose is), a repeated signal during the ledger's last write and its close (still 143, one
  `cli.signal`), the same for `rec repair` (rename, leftover; `test_recording_tools.py`), Ctrl-C in
  the `replay --follow` head wait, SIGTERM in the follow's waits for growth and for the next part
  and in a replay behind a reader that never reads (`test_replay_cli.py`), SIGINT and SIGTERM at
  the prune prompt (`test_retention_cli.py`), a configuration that is a FIFO nobody writes
  (`test_cli_signal_state.py`, with the handler's states: install starts no thread, delivery outside
  the loop, a cancel inside it, a record only after `detach`), the replaced, unexpected and handled
  failure under a signal in `_run`, the in-process rename with a signal and the directory sync
  after it, the lost and the failed unlink of a link commit, the leftover paths of retirement,
  recovery and salvage (`test_ledger_store.py`, `test_ledger_recovery.py`), `test_sigmask.py`
  (`replaced`, `unwinding`, `Hold` and its commit point, `naming_replaced`, the order assert,
  sleeps and FIFO reads ended by a signal, a signal recorded just before a wait's system call
  ended at its slice, a capped read of a FIFO and of a file, a signal handled inside a weakref
  callback and inside a Python unraisable hook, other threads), `test_signal_replaced.py` (the replaced failure of each step
  named as the error without a signal, for export, repair and recovery) with the CLI cases in
  `test_export_cli.py`, `test_signal_windows.py` (a FIFO configuration, the exit code of a usage
  error under a signal, the ledger's open wait, a prune recovery's copy, the loop's boundaries, the
  last window of the exit, a signal before any ledger exists, a prune interrupted between
  sessions, the configuration and definition bytes held from the load) and
  `test_harness_isolation.py` (an in-process command, or a signal left owed, in one test never
  reaches the next; no `signals_held` scope is left open).
- Deferred: arrays of structs (D11); a filter operator over number arrays (`contains`, indexing); TOML
  arrays in response rules; `--allow-count-mismatch` has no counterpart in `respond` (a reply rule with a wrong count is refused); a real-cFS case
  against MD's dwell packet; the `ib_test` gcc 8 (EL8) build is covered by CI only. Signals: the
  default executor threads of `asyncio.to_thread` (UDP drop scan) start without the signal block;
  harmless (the handler never raises, and a signal such a thread receives still runs the main
  thread's handler), and gone after `asyncio.run`. A system call of the main thread that blocks
  outside a sliced wait holds a signal until it returns: none is known in the commands that run
  without a loop besides disk I/O (a hung NFS server), and on the loop the cancel waits for such
  a call as well: a session command whose CCDD or header file is a FIFO nobody writes waits for a
  writer with the loop held up, so a signal does not end it (`kill -9` does). An `fstat`
  failure on a held temporary inside `TempOutput._discard` at `__exit__` raises a bare `OSError` and
  keeps the file unreported (`TempOutput` has no `leftover` like `TempDirOutput`).
- Deferred (signals): in the failed-cleanup case the ledger has `export.stop` with reason `error` before
  the `IB-EXP-001` record (the replaced failure is ledgered by `_run` after the command's `finally`).

### 2k - Serial transport

Config

```toml
[[links]]
name = "fc-uart"
from = "ground"
to = "fc"
transport = "serial"
serial = { device = "/dev/serial/by-id/usb-FTDI_...", baud = 115200, data_bits = 8,
           parity = "none", stop_bits = 1, flow = "none" }
framing = { kind = "header_length", sync = "", max_idle_ms = 50, require_known_mid = true }
```

Validated: absolute device path; baud 50..12000000; parity none/even/odd/mark/space;
stop bits 1, 1.5, 2; data bits 5..8; flow none/rtscts/xonxoff; `sync` hex of at most 8
bytes; `max_idle_ms` 1..10000 and at least 4 character times at the baud rate (a default
that is too short for a slow line is raised to that minimum; one the file sets is refused).
One device carries both directions of the link.

Deliverables
- `transport/serial.py`: pyserial configures the port (custom baud rates, raw mode,
  `exclusive=True` = `flock`), then the loop drives the fd with `add_reader`/`add_writer`
  and non-blocking `os.read`/`os.write`, like UDP (this replaces the reader thread the
  execution model mentions; a thread remains the fallback for a device that cannot be
  polled). TX goes through a bounded 64 KiB buffer; `send(confirm=True)` awaits
  `termios.tcdrain` in a thread with a timeout derived from bytes and baud. A packet any byte of
  which reached the device is past the point of no return: a send cancelled after that (a
  signal) is sent (`handed_off` runs, the tail follows from the buffer, and the close waits,
  bounded by the drain time, for it); one cancelled before any byte went out is taken back out
  of the buffer, so it really is not sent. A packet whose head went out and whose tail cannot
  follow (a stall past the drain timeout, a lost device, a close that could not wait) fails with
  `IB-TX-002` saying "N of M bytes ... went out ... torn packet" (reported when its sender no
  longer waits), never "not sent" and never `TransportClosed`, so `Engine.send` does not send it
  again.
- `transport/framing.py`: `Framer` protocol (`feed(chunk, time_ns)`, `expire(now_ns)`,
  `stats()`) and `HeaderLengthFramer`:
  1. Strip to `sync` if configured; bytes before it are garbage.
  2. With `length_window` bytes, `frame_length()`; candidate is sane when header size <=
     total <= `max_packet_bytes` and the fixed-field mask matches. The MID and the payload
     size (total minus header and trailer) against that MID's `[min_payload, max_payload]`
     are **supporting evidence, not a veto** (a flight software struct that grew, a CCDD
     not yet updated): a packet that disagrees is still a packet and the decode boundary
     reports it (`IB-DEC-006`/`IB-DEC-007`). A lying length is refused by the cap, the
     checksum and the confirmation below.
  3. Not sane: one byte joins the current garbage run; rescan from the next byte.
  4. Sane and complete: verify the checksum if the profile has one; failure is treated
     as a false sync (step 3). Without a checksum, a sane header proves little, so the
     candidate is **confirmed before it is emitted** by either a sane header immediately
     after it (at offset `total`) or `max_idle_ms` of silence after it (the cost is that
     the last packet before a pause waits that long). Success emits the packet. Any
     rejection, including an unconfirmed candidate, **rescans from candidate+1**, never
     from candidate+total, so the bytes a false header covered are examined again.
  5. Garbage runs are emitted as GARBAGE frames (split at `max_packet_bytes`) when a
     packet follows, at the cap, or on expiry; each resync episode is one coalesced
     `IB-TX-007` notice with a bounded byte sample in the ledger.
  6. A partial candidate idle for `max_idle_ms` is flushed as a STALE frame.
  Invariant: the concatenation of all emitted frames equals the input byte stream,
  byte for byte, for any chunking. The recording therefore holds the line exactly.
  A per-call work budget bounds rescanning so adversarial input cannot block the loop.
- Errors with remedies: missing device (`IB-TX-001`, "check the cable; list
  /dev/serial/by-id"), permission (`IB-TX-001`, names the device's own group and says to
  log in again after being added; ironbird never needs root), locked by another
  process (`IB-TX-006`), EIO/ENXIO on unplug (`IB-TX-008`, link down, reconnect with
  backoff 0.5 s to 5 s, GAP record for the down time, link up/down as MARK records and
  ledger state changes).
- Timestamps are taken when the read that completed a frame returns; USB adapters add
  their latency timer (FTDI default 16 ms). Documented, not corrected.
- `pyserial` added to dependencies (already planned).

Untrusted input: Hypothesis on the framer (the concatenation invariant; chunking
independence without expiry; packets separated by non-sane garbage all recovered; **a
false header embedded in garbage, including one whose length covers the following real
packets, does not cost any later packet**; a
lying length never swallows more than `max_packet_bytes`; adversarial input processed
within the work budget). Corpus `ser-*` streams. `atheris` target for the framer.

Verification
- Mock E2E through `tests/support/ptybridge.py`: two pty pairs and a relay that can
  inject garbage, drop or split bytes, pace at a baud rate, and "unplug" (close the
  masters). `ib respond --as fc` on one side, `ib listen` / `ib send` / `ib record` on the
  other; asserts decode continues after garbage, resync notices coalesce, the recording
  is byte-exact against the relay's log, and unplug/replug reconnects.
- Throughput through a pty (no baud limit): the 1k pkt/s floor with zero loss.
- Real cFS: `tools/cfs/serial_bridge.py` (stdlib only, its own CCSDS primary-header
  length framing as an independent oracle) joins a pty to CI_LAB/TO_LAB UDP;
  `examples/cfs-serial.toml`; the Stage 1 command and event acceptance cases pass over
  the serial link, and bridge-injected garbage yields resync notices without losing the
  packets around it.
- Real UART hardware: decision D7.

As built (where the build differs from, or settles, the text above)
- Modules: `transport/framing.py` (`Framer`, `HeaderLengthFramer`, `Emit`, `Episode`, `FramerStats`,
  `WorkBudget`, `validate_stream_profile`), `transport/serial.py` (`SerialTransport`), `config.py`
  (`SerialLinkSpec`, `FramingSpec`, `Link.framing`, `Link.command_target`/`telemetry_target`),
  `transport/__init__.py` (the factories take a `TransportParams`: report, failure handler, cap, the
  destination node's `Codec`, and the link-state handler), `codec.py` (`Codec.payload_bounds`),
  `engine.py` (serial streams, `_link_state`, `LinkSink`), `errors.py` (`IB-TX-006/007/008`),
  `recording/writer.py` (`Recorder.link_event`), `tools/cfs/serial_bridge.py`, `examples/cfs-serial.toml`,
  `tools/fuzz/fuzz_framer.py` (nightly CI, 10 min; the job's timeout is 55 min now; a second oracle takes the
  input as valid packets read in any way and asserts all are emitted with no work exhausted).
- Loop-driven, no reader thread. As the deliverables say, pyserial opens and configures the port
  (`exclusive=True` is the `flock`) and the loop owns the descriptor (`add_reader`, `add_writer`,
  `os.read`/`os.write`, non-blocking: pyserial opens with `O_NONBLOCK`). A pty and the device classes
  tried (`/dev/null`, a regular file: `ENOTTY`, refused as "not a serial device") needed no fallback, so
  the reader-thread fallback of the execution model is not built. The only helper thread is the
  `tcdrain` of `send(confirm=True)`, started with `ledgergate.start_thread` (the shutdown signals blocked),
  one per confirmed send, with a timeout from the byte count and `bits_per_char / baud` (doubled, plus
  0.5 s, at least 1 s); on a timeout the output queue is flushed (`tcflush(TCOFLUSH)`, which also wakes the
  thread) and `IB-TX-002` says the rest was discarded. The thread works on its own `dup` of the descriptor
  (closed by the thread when its drain returns), so closing the port or reusing its number under it cannot
  send a drain or a flush to another device. A drain that fails with a device-lost errno (`EIO`, `ENXIO`, ...;
  `errno_of` finds it in a `termios.error` too) puts the link down like a failed write (`IB-TX-008`,
  reconnect); any other drain failure is `IB-TX-002` and the link stays up. A read returns up to 4096 bytes
  and a wakeup takes up to 16 reads before the loop gets a turn; the idle timer is one `call_later` armed from
  the framer's deadline, re-armed in a `finally` after every wakeup however its reads ended (an `EAGAIN` after
  a full read used to leave a partial packet with no timer). An empty read is end of file only as the first
  read of a wakeup and when the line confirms a hang-up (`POLLHUP`/`POLLERR`/`POLLNVAL`, or `tcgetattr`
  failing): a tty set to return at once (`VMIN=0`) answers an empty queue with an empty read, which after a
  full 4096-byte chunk was taken for an unplug.
- `queue_drop` is not emitted. The plan defines the reason for "a transport-side queue overflowed"; with the
  loop reading the descriptor there is no such queue on the receive side (a read goes straight through the
  framer into ingest), and the TX buffer is not a loss of captured frames: a send that does not fit the 64 KiB
  buffer is refused up front (`IB-TX-002`, "refused: N byte(s) are still waiting"), one that waits longer than
  the drain timeout for the device to take its bytes fails with the unsent bytes discarded (a torn packet when
  its head had gone out, see above). A consumer queue
  overflow stays what 2e decided (not a recording gap). The reason stays defined for a transport that has a
  queue (the reader-thread fallback would). Kernel-side serial overruns (`TIOCGICOUNT` `overrun`/`buf_overrun`)
  are not counted: a pty has none and the real-hardware case is D7 (deferred).
- Config. `serial = {...}` and `framing = {...}` are parsed per link by transport: a serial link takes
  `from`, `to`, `name`, `serial` (required) and `framing` (optional, all defaults), a UDP link its two
  endpoints; a key of the other transport is refused as an unknown key. Rules beyond the text: `device` is
  an absolute path of at most 1024 characters without control characters, and one device carries one link
  (a second link naming it is `IB-CFG-003`, whichever way the path is spelled: `//`, `/./` and a trailing `/`
  are normalised before the comparison, and the transport compares device numbers when it opens);
  `max_idle_ms` must span 4 character times at the line's baud rate (`SerialLinkSpec.min_idle_ms`, the
  character being start + data + parity + stop bits): the idle time ends a partial packet, so below that the
  gap between two bytes of one packet looks like silence and every packet is cut (110 baud with the default
  50 ms, 9600 baud with 1 ms produced no packet at all). A value in the file below the minimum is refused
  naming both keys (`links[0].framing.max_idle_ms` and `links[0].serial.baud`) and the minimum in ms; a
  value left out is the default 50 ms, or the minimum where 50 ms is too short for the baud rate (364 ms at
  110, 134 at 300), so a stock configuration for a slow line loads; `baud` is an integer (a float or a bool is refused);
  `stop_bits` is 1, 1.5 or 2 in TOML as an integer or a float (kept as a float; Linux has no 1.5, pyserial
  sets two); `sync` is an even number of hex digits, at most 16, no `0x` prefix, or empty. `framing.kind` has
  one value, `header_length`. 25 corpus files `cfg-serial-*` and `cfg-udp-with-serial-table`, each checked for its
  reason in `test_serial_config.py`.
- Whether the profile can frame a stream is checked when the transport is built, not at config load
  (profiles load lazily with the CCDD): `validate_stream_profile` refuses, as `IB-CFG-005` naming the link, a
  header profile without a length field, with the field outside the header, or whose smallest packet exceeds
  `max_packet_bytes`. The end receives what the other end sends, so the source is framed with the telemetry
  profile and the destination with the command profile of the destination node.
- Framer. The rules are the plan's. What the text leaves open:
  - Sync. A configured `sync` precedes every packet and is consumed: a `PACKET` frame holds the packet
    without it. The byte invariant is therefore "the input equals, in order, `sync + data` for each
    `PACKET` frame and `data` for `GARBAGE` and `STALE`" (without a sync it is the plain statement). Garbage
    and stale runs keep any sync bytes they contain; the recording of a sync-framed line shows packets
    without their markers. A partial marker at the end of the held bytes waits for more.
  - Judging a candidate. With `length_window` bytes the claimed total must lie in `min_bytes ..
    max_packet_bytes` (rejected before the header is complete); with the whole header the fixed-field mask must
    match. A complete candidate then passes `header.check_word` (length, fixed fields in header and trailer,
    checksum), the same checks the codec makes, so a false sync is refused on the evidence the decode boundary
    would use. The MID and payload size are not part of it: review 2k found that a veto on
    `Codec.payload_bounds(kind, mid)` turned a grown payload or a MID the CCDD lacks into `IB-TX-007` garbage,
    hiding `IB-DEC-006`/`IB-DEC-007`, and (without a checksum) lost the packet before it. With
    `require_known_mid` (default) the framer is given the bounds (commands that share a MID: the widest range
    among them) and counts the packets it emitted that disagree (`stats().mismatched`, exposed as
    `TransportStats.ccdd_mismatched` and ledgered once per close as `rx.ccdd_mismatch`); without it the CCDD is
    not consulted. Either way the packet is emitted, and the decode boundary reports the mismatch like any
    other (`test_a_packet_the_ccdd_disagrees_with_reaches_the_decode_boundary_with_its_neighbours`).
    Review 2k (M1) then showed that with no CCDD limit at all a false header with an unknown MID could claim up
    to `max_packet_bytes` and, on a checksum-less profile, swallow hundreds of real packets when its end landed
    on a sane header. `require_known_mid` therefore also bounds the claim: a length above `CLAIM_MARGIN` (1.25)
    times the largest packet the CCDD defines for the link end's kind (`Codec.largest_payload(kind)` plus the
    header's `min_bytes`; never above the cap) is refused by rule 1, so slightly wrong sizes still reach decode
    as `IB-DEC-007` and huge bogus claims do not. The bound depends on the header alone, so the frames stay
    independent of the chunking. A real packet above the limit is framed as garbage (`IB-TX-007`); set
    `require_known_mid = false` for a CCDD that is known to lag the flight software by more than the margin.
    The cost, accepted: a lying length at or under the limit on a checksum-less profile can still hold the
    packets behind it until its claimed bytes arrive or the line is idle (nothing is lost: when the look-ahead
    finds no header the candidate is rescanned from the next byte), and a noise burst that holds a sane small
    header followed by silence can be framed as a packet that then fails decode (the bytes are the same either
    way). A checksum removes both. Swallow loss on a checksum-less profile (300 packets, 5% noise bursts, cap
    32768) is 5% (the damaged packets themselves) with the limit and was 12% before it
    (`test_swallow_loss_at_a_large_cap_stays_near_the_noise_baseline`).
  - Confirmation (no checksum in the profile). A sane header (after `sync`, by the mask and length alone: the
    CCDD does not enter, so packets the CCDD disagrees with may follow each other) must follow at `total`, or
    the line must be silent for `max_idle_ms`. The limit, pinned by `ser-length-lands-on-next-header.bin`: a sane
    header whose claimed end lands exactly on a real header is taken for a packet and swallows what is
    between; and a real packet followed at once by bytes that are not a header is not believed (it is
    garbage), because nothing tells it from a false header followed by noise. A checksum (`examples/headers/
    ccsds_pec_tlm.toml`) removes both. The README says so.
  - Stale. A candidate whose header is sane and whose bytes the line does not complete is a `STALE` frame
    when the idle time ends, after the bytes inside it are searched for complete packets the lying header
    covered (so a low-rate link with a lying header costs no packet); a header that cannot be judged yet
    (fewer than `size_bytes` bytes) is `GARBAGE`. `expire` and `flush` (link lost, transport closed) run the
    same final scan, so the bytes read before a loss or a close are all delivered.
  - Garbage is emitted in pieces of exactly the cap from the start of a run as soon as it holds one, and the
    rest when a packet follows or on expiry, so the frames are the same whatever the chunking (tested
    without expiry). Each emission of a run is one `Episode` (size, the first 32 bytes, time); the transport
    reports at most one `IB-TX-007` per read or expiry, with up to four samples in the details (hex).
  - Clocks. `feed(chunk, wall_ns, mono_ns)`: frames are stamped with the wall time of the read that completed
    them (the expiry time for those an expiry settles); the idle logic uses the monotonic clock, so a
    clock step cannot flush early or hang.
  - Work budget. Scanning is paid in units of about a quarter of a microsecond: 8 per candidate looked at, half
    a unit per byte checksummed (checksummed profiles only); each input byte earns 24, the balance is capped at 2^18 and starts at 2^16.
    When it runs out, the bytes not yet looked at except the last `len(sync) + header - 1` become garbage
    (`stats().work_exhausted`) and the debt is written off with a grant of `8 * (keep + 2)`, so a run's
    spending is at most what it earned plus one candidate (`work_spent <= work_earned + cap/2 + 4 * 8`,
    asserted by the tests and the fuzz target). Measured on the 4-core dev host: 32 MB/s for clean 200-byte
    checksummed packets (160k packets/s), 4 MB/s for the checksum-less mock telemetry, 0.95 MB/s for random
    noise (no header is believed), 1.4 MB/s for the hostile stream (a plausible header claiming 1000 bytes at
    every offset) with the budget exhausted every few KB. At 12 Mbaud (1.2 MB/s) random noise alone would take
    the loop's time; 115200 baud (11.5 kB/s) takes 1%.
  - Remembered candidate. A complete candidate that passed the header and trailer checks and waits for its
    confirmation is remembered (its size, at the start of the pending bytes) until the next read, so a stream
    read a byte at a time does not copy, check or charge it again for each byte of the header that confirms it.
    Before this a clean checksum-less stream read in 1 to 2 byte pieces lost 1% to 7% of its packets to the
    work budget (`work_exhausted`); now it costs one candidate judgement and one confirmation per byte, below
    what a byte earns. Only a profile with a checksum is charged per byte for the check (a checksum-less one
    does a constant amount of work beyond the copy).
  - Memory. Held bytes between two reads are at most `2 * cap + 2 * len(sync) + header`, plus the read being
    processed: a garbage run shorter than the cap stays in front of a candidate that claims up to the cap and
    is still waiting for its bytes (or, without a checksum, for the header that confirms it). An earlier text
    said `cap + header + read`; a stream of `cap - 1` bytes that hold no header followed by a header claiming
    a full cap holds 2040 bytes of a 1024 cap (`test_pending_bytes_stay_within_two_caps_plus_a_header`, which
    also checks the sync variants and 1, 7 and 100 byte reads). Noise that holds no header still holds at
    most `cap + read`.
- Ingest of `GARBAGE` and `STALE` frames. The engine does not run `Codec.check` on them and does not report
  one `IB-DEC-*` each: they are counted (`Engine.resync_frames`), recorded, delivered to consumers (which
  show them as non-packets) and announced by the transport's coalesced `IB-TX-007` (evidence tier, ledger
  details with the first bytes). A `GARBAGE` frame that happens to look like a valid packet is therefore never
  counted as one and carries no MID (`test_serial_engine.py`). Replay still reports them through
  `FrameDecoder` (2g).
- Errors. Open failures are `IB-TX-001` with the remedy in the line: missing (`ENOENT`: "check the cable, and
  list /dev/serial/by-id"), permission (`EACCES`/`EPERM`: "ask an admin to add your user to the device's group
  (usually dialout); ironbird never needs root"), not a serial device (`ENOTTY`/`EINVAL`), not responding
  (`ENODEV`/`ENXIO`/`EIO`); a device `flock`ed by another process (`EAGAIN`) or exclusively opened (`EBUSY`) is
  `IB-TX-006`. The permission line names what the device says: its own group (not a guessed `dialout`), "log in
  again" after being added (a running login keeps its old groups; "added to group G after this login" when
  `/etc/group` already lists the user), "your user is already in group G, check ACLs" when the process has it,
  and for a device whose mode gives its group no read and write (0600, 0640) that group membership cannot
  help and the permissions need changing. A device that another link of the same process holds is refused
  as `IB-CFG-005` (a configuration error, not `IB-TX-006`): "the same device as ..., fix the device paths in
  the config" - the `flock` would say another program holds it. The check compares device numbers (`st_rdev`), so a `/dev/serial/by-id/...`
  symlink and the `/dev/ttyUSB0` it points to are one device; the config check normalises the path text
  (`//`, `/./`, trailing `/`, `..`) and cannot follow symlinks. A device that cannot be opened is raised and
  nothing is retried: the reconnect loop is only for
  a link that was up. `IB-TX-007` and `IB-TX-008` are evidence-tier in the ledger (`EVIDENCE_ERRORS`: the line, not ironbird, drives their rate). The reconnect
  backoff constants are read when a transport is built (not bound as default arguments at import), so a test
  that patches `RECONNECT_MIN_S`/`RECONNECT_MAX_S` really shortens it.
- Send then capture. A serial device is locked by whoever opened it, so when a capture subscribes to a link
  end whose send-only transport is open (a command was sent first, in one process), the engine closes the
  send-only transport and then opens the receiving one; opening first (right for a UDP socket, which can share
  its port) failed `IB-TX-006` against the process's own lock.
- Link down and up. `EIO`, `ENXIO`, `ENODEV`, `EBADF`, `EPIPE` on a read or a write, or end of file (a pty
  whose master closed reads 0 bytes; its writes fail with `EIO`) make the transport flush the framer
  (the bytes read before the loss are delivered first), close the port, fail the sends waiting for the TX
  buffer and report `IB-TX-008` through the link-state handler. It reopens the device with a backoff of 0.5 s
  doubling to 5 s until it succeeds or the transport closes; a failed attempt is reported (`IB-TX-008` "still
  down after N attempt(s): <why>") for attempts 1, 2, 3 and every 12th, so a long outage is about one line a
  minute in the ledger and, coalesced, in the terminal. A `send` while down is refused with `IB-TX-008`
  (raised, so `ib send` exits 1). Send-only transports reconnect the same way (they have no reader, so a loss
  is noticed by a write).
- Engine side. `_link_state` ledgers `link.down` / `link.up` (evidence tier: a flapping cable drives the rate)
  and `link.down_at_close` (essential), shows the down as the `IB-TX-008` warning notice and the return as an
  `IB-TX-009` info notice (`Session.report` accepts `Level.INFO` and ledgers it as a `notice.info` state record, since an
  error record is a warning or an error), tells sinks that have `link_event` (the `LinkSink` protocol; the
  recorder turns it into a `link_down` / `link_up` MARK at the event time, the staging sink replays it in
  order), and, when the link is back, tells gap sinks about one `GapReason.LINK_DOWN` GAP on the receive
  stream from the down time to the up time, with the engine's sequence number at the down and now
  (`first_seq .. last_seq`, no sequence hole behind it: `info` finds no `hole_frames`). A link still down
  when its transport closes ends the gap at the close. Decision (the user's): UDP never emits it; a UDP
  transport takes no link-state handler (`test_an_udp_link_end_never_reports_a_link_state`).
- What `lost` means for `link_down`. The frames an outage cost are unknown, so the GAP counts the
  interruption (`lost = 1`, as the format needs at least 1). `ib rec info` shows it as
  `link_down: stream N down <t1> to <t2> (X s)` and `lost_by_reason` counts outages; `ib replay` and
  `ib export` count the gap but add nothing to "frame(s) lost" (`1 gap(s)`).
- One process owns the device. The `flock` makes a second `ib` on it fail with `IB-TX-006` ("close it, then
  retry"), so `ib listen` and `ib send` take turns on a serial link (`respond` on the flight side keeps its end
  open and answers on the same descriptor). A command session that sends and listens at once is the TUI's
  (Stage 3); until then a serial test drives the other direction by hand (the bridge's UDP side or the
  relay). The device may drop DTR when it closes (the Linux `HUPCL` default); documented in the README.
- CLI. `ib send` prints `via serial <device>`; `ib nodes` shows `<device> at <baud> baud`; the listen and
  respond banners name the device (`on serial <device>`); the `send.request`/`tx.command` records and
  `Stream.endpoint` carry `serial <device>`. `Link.command_target` / `telemetry_target` are the display text
  of where each direction goes (the endpoint, or the device) and replace `str(link.command_endpoint)` where
  the code did not care about the transport. `SentCommand` has a `transport` field.
- pyserial and the deletion guard. `tests/guard.py` lists third-party code among its known gaps. Reviewed by
  hand for this change: pyserial 3.5's POSIX backend (the only one imported here) opens with
  `os.open(path, O_RDWR | O_NOCTTY | O_NONBLOCK)` (no create, no truncate), `flock`s, sets termios and
  `ioctl`s modem lines, makes two `os.pipe`s for its cancel calls, and does not unlink, rename, link, spawn
  or load `ctypes`; `SerialTransport` calls only `Serial.open/fileno/close`. The dependency is
  `pyserial>=3.5,<4` (and pinned in `constraints-dev.txt`).
- Tests. `test_serial_framing.py` (271 cases as parametrized: the rules on hand-made streams; Hypothesis: every byte accounted
  for in order for any chunking, idle gaps, sync, both profiles; the same frames for any chunking; checksummed
  packets separated by headerless garbage all recovered; checksum-less packets recovered when the line
  pauses after each; a false header embedded in garbage whose length covers real packets costs none; a lying
  length never swallows more than the cap or a packet behind it; hostile input within the work budget; well-formed
  packets the CCDD disagrees with all framed, and valid packets never exhausting a small work budget however
  they are read, a byte at a time included; the held-bytes bound; clean streams read 1 to 3 bytes at a time
  with 0 to 8 byte sync markers on three profiles; the 13 corpus streams `ser-*.bin` at four chunkings, with
  the output pinned for eleven, among them `ser-payload-grown.bin` and `ser-mid-unknown.bin`), built by `ser_corpus.py`
  (`python tests/ser_corpus.py` regenerates; a test proves the files are its output). Mutants of the framer
  that rescan from the end of a rejected candidate, drop the confirmation, drop the garbage run or drop the
  cap check each fail a test. `test_serial_config.py` (82; the idle floor and the device spellings included), `test_serial_transport.py` (53, on a pty: frames,
  idle timer, garbage reports, large reads, close delivers the last bytes, send and handed_off, the TX buffer
  refusal, a stalled peer, the drain timeout, unplug and replug, bytes delivered before the down event, a stale
  frame cut by the unplug, close while down, retry reports, a raising handler, missing device, busy,
  not a serial device, `open_error` for nine errnos and for a denied device by its owner, group and mode, a device
  another link of the process holds, a drain that fails (lost device, other error) and the drain thread's own
  descriptor, an empty read after a full chunk, a hang-up, the idle timer after a full read, the backoff
  read at build time, the registry), `test_serial_engine.py` (8: a grown payload reaches the decode boundary
  with its neighbours, a send then a capture of the same end),
  `test_serial_bridge.py` (7), `test_serial_e2e.py` (9, `ib` subprocesses over two ptys and the relay in
  `tests/support/ptybridge.py`: `respond` answering a command that `listen` decodes, `send` reaching a
  `respond`, a second process refused as busy, a missing device, a profile without a length field,
  `record` byte-exact against the relay's log with 12 garbage bursts announced fewer times than they
  happened, an unplug and replug during `record` giving a `link_down` GAP, two marks, the ledger states and
  the replay and export summaries, `listen` decoding after a replug with one down notice, UDP having no link
  marks). Every wait is for a condition; the pty is read through a stable symlink the bridge repoints on a
  replug. Benchmarks in `test_benchmarks.py`: the framer on clean, noisy and hostile streams, and
  `ib record` over a pty at the 1k packets/s floor with 200-byte packets for 4 s: 4000/4000 recorded, no gap,
  the sender never held back (0.59 s CPU, 147 us a packet on the dev host); enforced in the serial run like
  the other host-timing guards.
- Real cFS (`tests/cfs/test_serial_cfs.py`, `serial_bridge.py` between a pty and CI_LAB / TO_LAB): `ib send`
  of `TO_LAB_ENABLE_OUTPUT` and `SAMPLE_APP_NOOP` over serial is accepted by cFS (the console shows the NOOP
  event) and the bridge's own header-length framing agrees with ironbird's; `ib listen` over serial decodes
  `ES_HK` and the NOOP event; with the bridge injecting 7 noise bytes after every third packet (with 120 ms of
  silence each side) all 12 requested `ES_HK` packets arrive, `IB-TX-007` is reported and no `IB-DEC-*` is.
  The 28 Stage 1 cases and these 2 pass together on the dev host (the 6 `ib_test` cases need a cFS built with
  that app, which this host's default build lacks; they passed with it in 2j).
- Deferred: real UART hardware and an FTDI latency check (D7); kernel serial overrun counters
  (`TIOCGICOUNT`); a session that sends and listens on one device at once (needs a long-lived process: the
  TUI); `sync` bytes are not kept in the recording; a serial `--follow`-style `ib send` that stays up to
  catch the reply; RS-485 direction control; a throughput gate for serial at line rates above a pty's (2l has none: it needs a UART, D7).
- Deferred (review 2k, L1): a send-only close before the capture loop loses replies during the reopen and
  drops DTR; better to attach a receiver to the transport that is already open.
- Deferred (review 2k, L2, with D7): a real UART close can block the event loop up to `closing_wait`. On
  Ctrl-C in the middle of a drain on a real UART with RTS/CTS stalled, the final close can wait up to the
  driver's `closing_wait` (30 s by default); a second signal interrupts it. Candidate fix: `tcflush(TCOFLUSH)`
  on cancellation and before the close.
- Deferred (review 2k, L3): a guard against a descriptor that reads as readable with 0 bytes and no hang-up
  (it spins the loop).
- Deferred (review 2k, L5, with D7): an FTDI's 16 ms latency timer against the idle floor.

### 2l - Stage 2 acceptance, throughput gate, docs

Built (all items below are done; the differences from the first design are stated where they occur).

- `tests/cfs/test_stage2_acceptance.py` (marker `cfs`), two scenarios against a cFS power-on that also
  runs `ib_test`.
  `test_the_whole_stage2_scenario`: `ib record --duration 60` runs while TO_LAB output is enabled, K = 3
  SAMPLE_APP NOOPs, a RESET_COUNTERS and 3 more go out (after each, the SAMPLE_APP housekeeping request is
  repeated until the live recording holds the expected counter), then TIME_NOOP and TIME_SET_STCF. Then:
  `rec check --strict` and `rec info` clean (closed, from the index, no gap, no hole, no damage), the frame
  sequence in the file exactly `first_seq..last_seq`, the count of each of the eight periodic housekeeping
  MIDs within 2 of (window / SCH_LAB period) (the housekeeping the test asked for itself is subtracted; the
  window runs from the first frame to the STOP mark), `ib replay --where` finds exactly 2K NOOP events (and
  the ledger holds 2K `SAMPLE_APP_NOOP` transmissions), `ib export` of `SAMPLE_APP_HK` shows the counter runs
  `0..K, 0..K` (rising by K, resetting, rising by K), its row count equals `rec info`'s count for the MID,
  `TIME_HK.csv` shows the commanded STCF, and every frame of the recording is in exactly one table. The
  steps take about 10 s of the 60 s recording on the development host; the test fails (it does not hang) if
  they ever outlast the recording.
  `test_a_recorder_killed_mid_capture_leaves_a_recording_that_replays_and_repairs`: a second recorder, fed by
  the `ib_test` generator at 1000 packets/s, is sent SIGKILL once 2500 frames are readable. Then: the status
  is `unclosed` or `torn`, `rec check` exits 0 with `IB-REC-007` in stderr and `rec check --strict` exits 1,
  `ib replay` plays exactly the frames `rec info` counts and reports the tail, and `ib rec repair` writes a
  closed file whose frames (and whose `replay --format hex` output) equal the readable prefix of the original,
  which is left byte-identical. Differs from the first design: SIGKILL stops the process between two writes,
  so the file ends on a record boundary (`unclosed`: no trailer, nothing cut), never inside a record; the
  same checks run on a copy with its last 100 bytes removed (`torn`: a cut inside the last record, as a power
  loss leaves it), whose prefix is one frame shorter.
- `ib_test` throughput source (D6): `GEN_START` (fc 4, `Rate` 1..10000 packets/s, `Count`, 0 = until
  stopped), `GEN_STOP` (fc 5) and `GEN_SEND_STATUS` (fc 6) drive a child task that publishes `IB_TEST_GEN`
  (MID `0x08E2`, 200 bytes: `Serial`, `Run`, `Fill[176]` with `Fill[i] = Serial + i`) on a 1 ms tick from the
  run's start time and rate, read from `CFE_PSP_GetTime` (the platform timebase, `CLOCK_MONOTONIC` on the Linux
  PSP, so a wall-clock step cannot move the schedule; a late tick catches up, at most two ticks' share of
  the rate per tick and never more than 16, so at most 2 at the 1k packets/s floor) and `IB_TEST_GEN_STATUS`
  (`0x08E3`: run, rate, target, sent, state, largest burst) when a run ends. A run is refused while another is
  on; the rate, the sizes and the state are checked like every other command, with the app's rejection event
  (`got N, limit M`). Packets go out with the generator's mutex held, so a command sees whole bursts and the
  `Sent` it reports is exact. The run's packet count is 64-bit and the packets due are computed from whole
  seconds and the sub-second remainder separately, so a `Count = 0` run cannot overflow either (the 32-bit
  count passed 2^32 after about 5 days at 10k/s, and elapsed nanoseconds times the rate passed 2^64 after about
  21 days, both found in review); `Serial` and the status `Sent` stay `uint32` and wrap to 0 by design.
  The command pipe's subscriptions use `CFE_SB_SubscribeEx` with the message limit equal to the pipe depth (32;
  the software bus default of 4 was overrun by a burst of commands while the pipe had room), asserted at
  compile time. `ib_test.h` asserts the layout at compile time (sizes, offsets, the floor's burst against the
  shallowest pipe it is designed for, catch-up at every rate, rate against the tick, the 64-bit schedule
  products, the message limit),
  `tests/cfs/test_generator_schedule.py` runs the real tick code on the host against a fake clock across both
  wraps (the harness `ib_test_schedule_harness.c` includes `ib_test.c`; it needs the cFS headers, not cFS
  running), and `tests/test_ib_test_layout.py` checks the header's topic IDs,
  function codes and sizes against `examples/ccdd/cfs.json` without building cFS. The messages were added to
  `examples/ccdd/cfs.json`, which stands in for the CCDD (this repository has no CSV sources or generator for
  it; the JSON is the maintained file). `tests/cfs/test_cfs_generator.py`: of 3000 packets at 1k/s ironbird
  loses none (no GAP of any reason, every serial once and in order, fills right, sequence counts advancing by exactly the
  serials missing), the run's largest burst fits the pipe, and a packet missing is one cFS's
  software bus dropped and counted (see the finding below); the
  commands are validated, and a GEN_START, GEN_STOP or GEN_SEND_STATUS whose header claims too few bytes is
  rejected, counted and not run; at 10k/s nothing is lost silently by ironbird (none repeated or out of order, no
  recorder-buffer or capture-queue loss, and every missing packet is accounted for by cFS's SB overflow counter or
  by a `kernel_drop` GAP record in the recording; the exact zero-kernel-drop check on an otherwise idle host is the
  throughput gate's, since a loaded CI runner can drop datagrams in the kernel). Measured finding: the stock TO_LAB asks for a
  telemetry pipe of depth 50 (`OS_QUEUE_MAX_DEPTH`, subscription limit at most 49), but the pipe it gets is
  truncated (below), and at 10k packets/s the software bus overflows a 10-deep pipe when TO_LAB's task is off-CPU
  for a millisecond or so (28,886 of 30,000 recorded on the development host); every missing packet is counted by
  SB housekeeping (`PipeOverflowErrorCounter` grew by 1,121 for the 1,114 missing), which the test uses to tell
  cFS's loss from ironbird's. With `fs.mqueue.msg_max` raised to at least 50 (`unshare --ipc`, `msg_max` 64) the
  stock 50-deep pipe was lossless at 10k packets/s in 3 of 3 runs (0 of 30,000 missing), though more runs
  later were not (see "Found later"): the stock pipe is too shallow for a strict 10k/s test, so the test build
  deepens it (below).
  Found later (a 1k/s run that lost 25 and one that lost 3 on a loaded 4-core host): the pipe is not
  50 deep on the native target. OSAL in permissive mode truncates every queue a non-root cFS creates to
  `/proc/sys/fs/mqueue/msg_max`, 10 by default on Linux (a fresh IPC namespace, such as a container's,
  starts there too; the cFS console prints `Maximum user msg queue depth = 10`), so at 1k packets/s
  TO_LAB's pipe covers 10 ms. Reproduced by descheduling one cFS thread (pinned to a CPU with a `SCHED_FIFO` busy loop, 15 ms
  every 200 ms): with the generator's thread stalled, its 16-packet catch-up burst overflowed the pipe
  while TO_LAB ran (68-70 of 3000 lost per run, `Pipe Overflow,MsgId 0x8e2,pipe TO_LAB_TLM_PIPE`, every
  one counted by SB, none lost by ironbird); with TO_LAB's thread stalled, the 15 packets due overran
  the 10 slots (67-69 lost, likewise counted). Fixed for the generator: a tick publishes at most
  `IB_TEST_GEN_CATCHUP_TICKS` (2) ticks' share of the rate (`IB_TEST_GEN_BURST_LIMIT`), which at the floor
  fits the shallowest pipe it is designed for (`IB_TEST_GEN_MIN_PIPE_DEPTH` 10, less
  `IB_TEST_GEN_PIPE_RESERVE` 2 for the other telemetry), asserted at compile time and in the host harness;
  the same generator stall then loses nothing (largest burst 2). The 1k test checks the pipe's depth
  from that console line and fails, with what to raise, below 10 (or, naming the missing line, when the cFS build prints none). TO_LAB itself off-CPU for longer than
  its pipe covers is a host-scheduling loss inside cFS that ironbird cannot prevent; the test requires
  every such packet to be counted by SB (`PipeOverflowErrorCounter`, plus `MsgLimitErrorCounter` for a packet that
  hit its subscription's limit before the pipe's depth) and keeps ironbird's side exact.
  Remedy for a source lossless under host load (1k/s with a stalled TO_LAB, and 10k/s): raise
  `fs.mqueue.msg_max` on the host to at least the depth of the pipe cFE asks for (below), so that pipe is kept
  (a host setting; alternatively a user+IPC namespace whose own `msg_max` is raised, which works unprivileged on
  recent kernels but not under Ubuntu's user-namespace restriction, Docker's default seccomp profile or an EL8
  kernel). CI sets `fs.mqueue.msg_max` to 65536 (the kernel's
  maximum, `HARD_MSGMAX`; there is no "unlimited") for every real-cFS job
  (`--sysctl fs.mqueue.msg_max=65536` in the `el8-cfs` container options, an IPC-namespaced sysctl Docker allows
  unprivileged; a `sudo sysctl -w` step with a read-back in the Ubuntu `cfs` job), and sets
  `IRONBIRD_CFS_REQUIRE_FULL_DEPTH=1` in both jobs, which makes the generator tests fail, naming
  `fs.mqueue.msg_max`, instead of running in their lenient mode when the pipe is shallower than TO_LAB asks for
  (a sysctl that silently did not take effect cannot pass). `tests/test_ci_el8.py` fails if the sysctl, its
  read-back (which must accept nothing below the pipe depth), the variable, or `-rP` on the cFS test commands (which
  puts the tests' "mode" line in the CI log) is dropped, or if the sysctl step gains an `if`, `continue-on-error`,
  `shell` or a `set +...`, or if anything else could soften the result: a container `--sysctl` or `sysctl -w` below the
  pipe depth (every one is checked, and any other line mentioning `msg_max`), a step-level or inline override of
  `IRONBIRD_CFS_REQUIRE_FULL_DEPTH` or `PYTEST_ADDOPTS`, a later `-r` option replacing `-rP` (the last one wins in
  pytest), an `if`, `continue-on-error` or `||` on the cFS test step, or a `defaults.run.shell` (workflow or job)
  without errexit; each has a mutation test.
  The build deepens the pipe: `tools/cfs/build.sh` copies `tools/cfs/sample_defs/` into the checkout's
  `sample_defs/`, the mission directory cFS reads its overrides from (never editing a stock file; it checks every name against the checkout's tracked files before copying any, and
  removes an earlier run's override that is no longer in `tools/cfs/sample_defs`, tracked in a manifest in the build
  directory, so a rebuild matches a fresh build; it refuses symlinks, control characters and paths
  leaving `sample_defs/`, and writes the manifest before copying so an interrupted copy is still
  cleaned up; deferred: the app copy into `apps/<app>` is not hardened against symlinks the same
  way). `cpu1_osconfig.cmake` sets `OSAL_CONFIG_QUEUE_MAX_DEPTH` 1000 (OSAL's cap, and so the
  deepest SB pipe), and `cpu1_to_lab_internal_cfg_values.h` sets `TO_LAB_PLATFORM_TLM_PIPE_DEPTH` 1000, checked
  against OSAL's cap at compile time. TO_LAB then asks for a pipe that holds 100 ms of 10k packets/s, and the
  generator tests read that depth from the build tree (not a constant). A subscription's own limit is a
  separate setting: `TO_LAB_ADD_PKT`'s `BufLimit` is a `uint8`, so 255 at most (25 ms of the generator's stream), which
  lost 33 of 30,000 packets in 1 of 20 strict 10k/s runs under 8 CPU burners (all `Msg Limit Err, MsgId 0x8e2`).
  The generator's two messages are therefore subscribed by a TO_LAB subscription table override,
  `tools/cfs/sample_defs/tables/cpu1_to_lab_sub.c`, with a `uint16` `BufLimit` of 1000, the pipe depth (TO_LAB's
  table validation accepts it; compile-time checks tie the two), and `cpu1_to_lab_internal_cfg_values.h` keeps
  `TO_LAB_PLATFORM_MAX_TLM_PKTS` at its stock 50 instead of the 1000 `OS_QUEUE_MAX_DEPTH` would give it, so
  TO_LAB still checks its command pipe about every 5 ms at 10k packets/s. With the console reporting a queue depth of at
  least the pipe depth, both generator tests are strict: the 1k test requires zero SB drops and zero missing
  packets, the 10k test zero SB drops and every missing packet a recorded `kernel_drop` GAP (the exact
  zero-kernel-drop check stays the throughput gate's). Below it (a developer host at the default 10) both keep the
  accounting through the SB counters, and print which mode ran. Measured on the development host (4 vCPU,
  `unshare --net --ipc`, `msg_max` 65536, depth 1000, generator `BufLimit` 1000 from the table): both tests strict,
  lossless in 10 of 10 idle runs and in 50 of 50 runs under 8 `yes` CPU burners (30,000 of 30,000 at 10k/s each, no SB
  drop, no kernel drop); the same burners with `BufLimit` 255 lost 33 packets in 1 of 20 runs. Before the deeper pipe (depth 50, `BufLimit`
  49) the 1k/s test was strict 8 of 8 and the 10k/s test lost 10 to 470 of 30,000 in 6 of 18 runs, every one counted
  by SB (`PipeOverflowErrorCounter` plus `MsgLimitErrorCounter`; the second counts the drops that hit the
  subscription's limit first, which the earlier accounting missed).
  `msg_max` only caps what OSAL truncates to; each queue is still created at the depth cFS requests, so the large
  value adds no memory, but the deeper TO_LAB pipe does cost kernel message-queue bytes. The per-user
  `RLIMIT_MSGQUEUE` (819200 bytes by default, across all of a user's queues) must still cover the requested depths.
  Measured with `prlimit --msgqueue` on `tools/cfs/run.sh` at `msg_max` 65536 (cFS with the apps the tests run):
  with the 1000-deep pipe, cFE still reaches OPERATIONAL under every limit, but at 125000 bytes and below
  apps fail to create their pipes (`OS_QueueCreate ... errno = 24`; 2 to 4 errors at 100000 to 125000), and from
  128000 up it starts clean, so the default has a margin of about 6x. With the stock 50-deep pipe the same
  measurement was 12000 bytes: CI_LAB, TO_LAB, SAMPLE_APP and IB_TEST fail (errno 24), 20000: 4 errors, 25000: 2,
  30000 clean (about 27x). The 12000/10000 figures an earlier version of this note gave were taken at `msg_max` 10, where
  every queue is 10 deep, and do not hold at 65536.
- Throughput gate (`tests/bench/`, `gate.py`, `blaster.py`, `test_throughput_gate.py`). The blaster is a
  separate process that sends 200-byte valid telemetry (`GATE_TLM`: `uint32 serial` plus a string) to the
  recorder's UDP port on an absolute schedule (a late slot is followed by catch-up bursts of at most 64
  datagrams per 1 ms tick, so a descheduled blaster cannot exceed the receive buffer;
  `tests/bench/test_blaster.py`); `ib record
  --count N` (a subprocess) records it. The checks are exact: frames recorded equal datagrams sent, the
  `serial` of every frame is the next one in order, no GAP record, the kernel's own drop counter for the
  socket (`/proc/net/udp`) and `queue_not_shown` (new ledger record `record.capture`: the frames the `--count`
  loop never read; the recorder is a sink that sees every frame, so this is not recording loss, only a check that
  the loop kept up) are zero, the recorder's buffer never refused a frame, the recording is closed, and the recorder's stderr
  holds no `IB-` line. Bounded: the recorder's buffer peak (new `peak_pending_bytes` field of the
  `recording.stop` ledger record) stays under 16 MiB (cap 256 MiB) and the process's RSS growth under 96 MiB
  (`/proc` `VmHWM`). The CPU share is the recorder's CPU between the first datagram and the blaster's end over
  the blast time (`/proc/<pid>/stat`), reported with a per-frame cost. CI runs the 1k packets/s floor for 15 s
  on any runner (new serial step `pytest tests/bench -n0 -s` in `checks` and in both EL8 jobs; the gate skips
  under xdist like the other host-timing guards, and a test fails if a parallel CI job lacks the serial step).
  The 10k target for 60 s (600,000 datagrams) runs with `IRONBIRD_BENCH_10K=1` on the development host and
  is compared with `tests/bench/baseline.json` (CPU per frame and peak RSS; more than 20% above fails; the
  comparison is skipped on a host whose CPU count and model differ from the baseline's; `IRONBIRD_BENCH_UPDATE=1`
  rewrites it). The buffer peak varies from run to run with disk flushes (0.26 to 1.4 MiB), so it is bounded
  absolutely, not tracked. `IRONBIRD_BENCH_RESULTS=<file>` collects each run's numbers as JSON. Measured on
  the development host (4 vCPU Xeon 2.1 GHz, loopback, tmpfs-class disk): floor 15,000/15,000, 10% of a core;
  target 600,000/600,000 in 60.0 s on three runs, 48-51% of a core (48-51 us per frame), RSS 31 -> 32 MiB,
  buffer peak 0.26-1.4 MiB, zero kernel drops and zero frames left unread by the `--count` loop, 141 MiB
  written (8.3 GiB/h).
- Benchmarks collected: `tests/test_benchmarks.py` already measured every item the plan lists, so none had to
  be added there; `tests/bench/test_collected.py` fails if one of them is renamed or deleted. Development host,
  `pytest tests/test_benchmarks.py -n0 -s`: ingest 243k frames/s per frame cost (73,983 packets/s saturated
  on loopback, 10k/s paced with no loss); `Recorder.append` 2.1 us (425k frames/s); writer 375k frames/s,
  93 MB/s to a closed file; reader 176k frames/s (44 MB/s); filter evaluations 0.37-1.8 M/s for frame, model
  and check predicates and 155k/s with a decode (6.5 us); framer 225k packets/s and 45 MB/s clean, 1.4 MB/s
  with line noise and with a hostile stream (inside its work budget); variable-length decode and check 76k/s;
  export 38k rows/s as CSV, 26k as JSON Lines, 19k as text (the command: 31k rows/s); `ib record` at 10k pkt/s
  36 us per frame; `ib record` over a pty at the 1k floor 95 us per packet.
- The export question of 2h ("the decode worker pool stays unbuilt until a 2l benchmark shows a one-hour
  recording exports in over 60 s"): `tests/bench/test_export_hour.py` (`IRONBIRD_BENCH_EXPORT=1`) exports a
  600,000-row recording (44 MiB) with the real command at 36,500 rows/s, no slower per row than a tenth of it
  (32,300 rows/s), so a one-hour recording takes about 99 s at the 1k floor (3.6 M rows) and about 987 s at
  the 10k target (36 M rows). The trigger is met. The pool is not built in 2l: at four cores even a perfect
  split cannot bring the target hour under 60 s, and the floor hour is within 2x of it. Caveat: the benchmark
  exports `hk_frames` (the small housekeeping message, about 75-byte frames), while the 10k target's packets are
  200 bytes with more fields per row, so the per-row rate measured here is probably optimistic for the target
  and the 987 s figure is a lower bound; re-measure with 200-byte frames before relying on it. Decided by
  the user: build the pool, in step 2m (below), before Stage 3 feature work; performance ranks right after
  correctness (CLAUDE.md). Built; the 200-byte re-measurement is in 2m.
- `[recording] max_buffer_bytes` and `min_free_bytes` take the size grammar of `[ledger]` and `[retention]` (an
  integer of bytes or a string such as `"64MiB"`), with the same range checks and `IB-CFG-003` errors (found
  in review: the README showed strings the loader refused). `min_free_bytes = 0` is the integer 0 (the string
  grammar has no zero). The README Commands table was checked against `--help` for every command and option.
- Not done: the throughput gate for serial at line rates above a pty's needs a real UART (D7). The pty is
  not rate limited, so the serial floor (4 s at 1k/s, 2k) stays the serial gate.
- README: a Commands table (every command, with the section that describes it), the configuration reference
  table (`[ironbird]`, nodes, links, `[recording]`, `[ledger]`, `[retention]`, environment variables; serial
  keys stay in Serial links), the exit-code table brought up to date (`--duration`, `rec check --strict`), a
  Throughput section (the gate commands, the measured figures, the export cost) and the Stage 2 cFS tests in
  Development; the stale "Stage 1" intro is replaced. `tools/cfs/README.md` and `NOTES.md` section 8 describe
  the generator and the TO_LAB limit.

### 2m - Parallel export decode

Built. `ib export` decodes a large recording in a pool of worker processes and writes the same bytes
the single process writes (priority order of CLAUDE.md: correctness, then performance, then error
handling and code quality). Code: `src/ironbird/recording/pexport.py` (the pool and the proof of
equality), with `RecordingReader.items(start=, stop=)` and its seeding in `reader.py`, the part-level
methods of `Replay` in `replay.py`, `make_pipeline` in `export.py` (the one place a frame becomes a
row, used by the single process and by every worker), `[export]` in `config.py`, `ib export --jobs`.

- **Ranges.** A part is cut into byte ranges of `[export] range_bytes` (4 MiB; the measured time is flat
  from 512 KiB to 8 MiB, and 16 MiB is 25% slower from tail imbalance). A range is shorter when its
  rows are so wide that 4 MiB of file would make more than a worker's share of the text budget
  (`PENDING_TEXT_BUDGET / (2 x workers)`, and under three quarters of `RESULT_TEXT_CAP`): ranges are
  planned one at a time, and the length of the next follows the largest text-per-byte ratio seen
  recently (down to 4 KiB, and to 256 KiB of text), so a result stays under the cap, the ranges
  running together and waiting fit the budget, and the pool stays parallel on wide rows. The first
  ranges, planned before any result has shown the width, are 1/32 of `range_bytes`. Job 0
  begins at the first record after META. Every other range begins at a *guess*: the first record
  boundary at or after its byte offset and before the end of its range, found with the reader's own
  resynchronisation (`RecordingReader.find_boundary(offset, limit)`: a record that passes every rule
  and is followed by a second valid record, the scan `items()` uses after damage; never a second
  parser; the scan reads no further than the end of the range, so a stretch of zeros costs its own
  length once and not the rest of the file for every range in it; a record that begins at the end of the range
  belongs to the next range, and an offset that is not aligned is rounded up, never down). A worker reads its range itself (`pread` through the same
  reader, so every length is validated before it is unpacked, and a malformed record is damage, never
  an exception) and returns the text of its rows (no header row), the tally, the damage, the
  definitions it made, which seeded entries it relied on, its first and last sequence numbers and
  where it stopped. Only offsets and a seed (the streams, sources, last sequence number) go in.
- **Why the result is the single process's result.** The walk through a part is deterministic: the
  record at an offset has a length, the next record is there, and what a record means depends on the
  streams and sources defined, the last sequence number and (for a resync) the work spent so far. The
  parent takes results strictly in file order and accepts a range read from a guess only if the range
  is clean (no damage, no reader error, no worker fault), began exactly where the previous range
  ended, relied on seeded definitions that are in force at that point as they were in the seed (the
  reader records which stream and source ids a frame or GAP found in the seed and had not defined
  itself, `Lookups`), defined nothing the walk has defined differently, and has a first sequence number
  above the last one before it. A range in which no record begins (it lies inside a longer record, or
  in zeros) holds nothing and is accepted when the walk is already past its end. A range without
  frames never changes the sequence the walk checks against. A guess meets damage and stops there
  (`items(halt_on_damage=True)`: it will be read again, so it does not scan for what follows). Anything
  else is read again as an *exact* job (start and state from the walk, and the resync work the single
  process had done at that point, META and the index included) whose result stands whatever it
  holds. So damage, a torn tail, a record of an unknown critical
  type, a sequence number that goes back, a stream defined late or twice, and a boundary found in the
  middle of a frame (a recording forged to hold a valid chain inside a payload) all end up decided by
  the exact state; a range that ends the walk early discards every range after it. The cost of
  damage is that the damaged ranges are read twice.
- **Tables and order.** CSV tables are keyed by (message name, columns). A worker opens tables in its
  own order; the parent attaches each block to its table (`Layouts.table_for`) in file order, so the
  files, stems (`<name>.2`), header rows and first-appearance order are the single process's. A single
  table that would need a second layout is `IB-CLI-001` from the parent at the same row.
- **Memory.** A result carries at most `RESULT_TEXT_CAP` (8 MiB) characters of rows and
  `MAX_RANGE_EVENTS` (1000) damage and gap notes: a worker that reaches either stops at a record
  boundary (after a frame, a gap, or damage it resumed past) and the parent submits an exact job from
  there for the rest of the range (`continued` in the report), with the state the walk has after the
  part it took. At most `2 x workers` ranges are submitted and not yet written, so the rows held (in the
  parent and in the workers, whose finished results wait in their pipes until the parent takes them)
  never pass `2 x workers x RESULT_TEXT_CAP` (64 MiB with four workers, 1 GiB at the 64-worker
  maximum). A range is submitted beyond the first one per worker only while the rows waiting plus the
  largest recent result for each range still running fit in `PENDING_TEXT_BUDGET` (32 MiB); that
  estimate follows what has come back, so the budget holds in steady state, and after a stretch of narrow rows
  followed by wide ones the ranges already submitted can all be wide and the held rows come to the
  `2 x workers x RESULT_TEXT_CAP` figure until the first wide results are seen and the next ranges
  are planned shorter. Results are written in order and dropped. The report (`export.pool` in the ledger: `max_pending`, `max_text_bytes`, `continued`)
  shows it. The parent's peak RSS is that of one process plus a small constant whatever the width of
  the rows: on the wide-row recording of the review (1000 enum fields of 64 characters, 70 KiB of text
  per 1 KiB frame, 4 MiB, 266 MiB of text, ranges of 1 MiB configured) one process peaks at 36 MiB
  in 57.7 s and four workers at 62 MiB in 17.1 s (71 ranges, none cut, 12.6 MB of text waiting at
  most); before the bounds the same export peaked at 378 MiB (144 MB waiting) in 17.6 s, and grew with
  the width of the rows and the size of the ranges. The bounds without the shorter ranges (cut and
  continued serially) kept the memory but not the speed: 56 s.
- **Scan work in the report.** `RecordingReader.scanned` counts the bytes the resync scans read
  (`find_boundary` and the search after damage; one integer add per block, never reset or seeded),
  and each `Outcome.scanned` is its range's share, the search for its first record included. The
  report's `scanned` (`export.pool` in the ledger) sums it over the outcomes the walk received
  (a range cancelled after the walk ended is not in it). It is the deterministic measure that a
  guessed range's search stops at its own end: `tests/test_export_pool_cli.py` builds a recording
  with 8 MiB of zeros in the middle, 600 frames on each side, and asserts `scanned` is at least
  the zeros and under 2.5 times them (about two times is measured: one scan of the zeros by the range
  that holds their start, and each range inside them scanning its own length); a search that ignores
  the limit reads 1.1 GB there. `scanned` leaves out the reads that validate a candidate's chain of
  records. `tests/test_export_pool.py` runs a worker on every guessed range of a zero tail at the end
  of the file (a case the walk never waits for, so it is not in the report) and asserts that each
  range scans no more than its own length and that all of them together scan about the tail once. Wall-clock ratios between a pooled and a single run are not a test of this: they
  failed on a loaded shared runner.
- **Output closing and failing.** A worker records the kind of each row it makes (one byte per row; for
  CSV, which table each line went to) and how many rows came before each damage and each GAP record. A
  range that holds damage or gaps, and every range for a destination that takes one line at a time and
  may refuse (stdout), is written row by row with the damage and gaps noted between the rows where
  they came and the tally counted as far as the output takes them (a table is opened by its first row).
  The single process stops reading at the row an output refuses and at the row whose line made a file
  flush fail (a full disk); so the damage reported, the gaps counted and the exit code and messages
  under `| head` or after `IB-EXP-001` are the single process's (found in review: the damage and gaps of
  a range were noted before its rows were written, so a failing write reported the damage that came
  after the row it failed at). A range without damage or gaps goes to a file destination in blocks, and
  the file destination flushes after the line that fills its buffer wherever in a block that line is,
  so the flush that fails is at the same row as in one process (`FileDestination.write`). What is read
  ahead of a refusal is not the single process's: `rejected`, `skipped_no_definitions`,
  `not_written` and `frames_read` cover the range being decoded.
- **The file read is the file opened.** The parent holds each part open and gives every job its
  identity (device, inode). A worker opens by name and reads nothing if the name leads elsewhere or
  nowhere (`Outcome.moved`); the parent then reads that range, and all the rest of the part, itself
  on the descriptor it holds (`report.local`), so a recording renamed, replaced or deleted during an
  export (retention, a user) is exported as the single process exports it.
- **Processes.** `spawn`, never `fork`. The pool is owned (`WorkerPool`, which a caller may keep for many
  exports; started lazily by the export that needs it, a worker at a time as jobs are submitted): one
  `multiprocessing.Process` and one duplex `multiprocessing.Pipe` per worker, the parent's copy of the
  worker's end closed after the start so that a worker that dies is an end of file on its pipe; the
  definitions, jobs and results are frames of the pool's wire format over that pipe (see Wire format,
  below), each worker
  has up to two jobs sent (one running, one ready; a job message over 16 KiB goes only to an idle worker, so
  a large job never waits in an outbox behind another message), and the parent uses the pipes on the
  calling thread only, never blocking on one: its end of each pipe is non-blocking, with an outbox
  (the definitions greeting and the jobs, queued by reference and written as far as the pipe takes
  them) and an inbox (a per-worker assembler of the length-prefixed reply). It waits for readable and
  writable pipes together (`selectors.PollSelector`, which makes no descriptor of its own, so a
  directory export that has used up the descriptor limit cannot fail in a poll) in 50 ms slices, one
  slice shared by the pipes that are ready, one share for both directions of a pipe, and moves only
  what a pipe takes or holds: each write is at most 256 KiB and each read at most 256 KiB, with the
  share's deadline looked at between two. A worker that stays alive and stops reading, or stops part
  way through a reply (stopped, wedged or hostile), therefore costs the parent nothing beyond a
  slice and cannot keep it from acting on SIGINT or SIGTERM, in either direction and for the
  greeting too. The bound is a slice plus, for each ready worker, the time of one capped write and
  one capped read (a fraction of a millisecond each) and, when a reply becomes whole in that poll,
  of decoding and checking it; it is not exactly the slice. (Measured, 8 workers that drain
  everything and flood a reply, 3 s of polls: the longest poll was 23-54 ms (174-518 ms before writes were capped and a pipe got one share), and 27-55 ms in honest runs of 1, 4 and 8 workers with greetings of 1 to 32 MiB; a host load of about 10 on 4 cores.) The length of a
  reply is checked before a body byte is held, against the cap of the job it answers (`reply_cap`: the
  job's `text_cap` at 5 bytes a character plus the row that passes it, one record per 32 bytes of
  the range for the row kinds, the `event_cap` notes and a fixed allowance for diagnostics; never
  more than the 128 MiB of any reply), so a stalled reply holds no more than the job could honestly
  have made. A worker that holds work and has been silent and idle for `[export] worker_stall`
  (5 minutes; 10 s to 24 h, or `"unlimited"`) has stalled: it has moved no byte of its pipe,
  either way, and used no CPU time. A worker decoding a range moves no byte until it replies, and
  a range may take minutes (a 256 MiB range of a filter that decodes every frame and matches almost
  none takes about 73 s on an idle core, four times that on a busy one), so the parent reads the
  worker's main-thread CPU time (`/proc/<pid>/task/<pid>/stat`, the parent's own child, no privilege; not the process's `stat`, which sums the watch thread's wakeups too, so a hung worker would look busy) once when the
  silence is half the limit and again after, and CPU time used in between counts as progress and
  starts the clock again; it counts only for a worker with nothing left unsent (one that spins
  instead of reading what it is sent is not working on it), and where `/proc` cannot be read the
  silence alone decides. The limit is on silence, not on progress toward a reply: a worker that
  trickles one byte inside every window is never stalled, nor is one that spins forever (the
  export stays interruptible, and `"unlimited"` removes the limit for a user who wants that
  everywhere). Time the parent was not watching is not silence: Ctrl-Z, `SIGSTOP`, a debugger or a
  frozen cgroup stop the parent and its workers together while the monotonic clock goes on, and the
  first poll after `fg` would find every busy worker "silent" for the whole stop. The pool notes
  when it last looked (before a wait, after it, and at the end of each poll); a gap of more than
  a second beyond the wait the caller asked for moves every worker's clock forward by it (a parent
  busy elsewhere for that long also gets the grace, which can only delay noticing a hung
  worker). The export ends with `IB-EXP-003` ("an export worker made no progress for 300 s
  ([export] worker_stall = 300 s); run the export again, or with --jobs 1 ...", or "was stopped
  and made no progress" for a worker in state `T`; the worker, its state and CPU ticks, its jobs and
  the unsent and held bytes are in the details). Until then the export waits, and a
  signal always ends the wait. There is no manager thread and no queue shared
  between workers. (Found in review: the executor this replaced had a manager thread that read the
  results; after the export terminated its workers part way through sending a result, that thread
  blocked reading a message that was never completed and the interpreter waited for it at exit, forever;
  about one run in ten with the output closing at a random row. `tests/test_export_pool_exit.py` runs
  that in a fresh process 16 times per mode and the CLI at four stops, and fails on the executor.) The
  processes and the resource tracker the first of them starts are created under `sigmask.masked()`, so
  none of them takes a shutdown signal (a hangup sent to the process group reaches the parent alone: 129 and the one
  `interrupted` line, no flood of tracker warnings). Workers set SIGINT and SIGHUP to be ignored (Ctrl-C reaches the whole
  process group, and only the parent acts on it) and SIGTERM to its default (so the parent can
  terminate them) while the mask they inherit still holds, then lift it, so a signal that came while
  a worker started is dropped, not raised in its setup (the tracker and each process are started in
  separate masked scopes, since starting the resource tracker unblocks SIGINT and SIGTERM in the thread that
  does it); a thread in each worker exits the process if the parent is
  gone (a SIGKILLed export leaves no worker behind within a second). The parent waits for results in
  50 ms slices with `checkpoint()` between, so a signal ends the export with 130/143/129 as it does
  in one process; the temporary output is removed by the same cleanup, and the workers are terminated
  (killed after 5 s) on any abnormal end; a finished export tells idle workers to go by closing their
  pipes and terminates one still holding a job nobody wants. A worker that dies, a result that cannot
  be framed or read back, a pool that cannot start (a process or file limit) and a worker fault are `IB-EXP-003` (one line: what failed and to run again or with
  `--jobs 1`; the traceback or the cause is in the ledger record). Definitions are rebuilt in each
  worker from the bytes the parent built from (`--defs recording`: the embedded blobs) or, for
  `--defs config`, from the configuration with a digest of the definition files that a worker checks
  before it decodes (a file edited during the export is `IB-EXP-003`, not a different decode). The
  parent reads a range itself (the file moved from under its name) with the codecs it decodes with,
  not codecs rebuilt from the configuration.
- **Wire format** (user decision, replacing pickle: a worker that a decoder bug compromised could
  otherwise run code in the parent by what it unpickles). `recording/poolframe.py`; the message
  types are plain data in `recording/poolmsg.py`. A frame is a 12-byte header (magic `IBPF`, version
  1, type: definitions, job, outcome, fault; a reserved zero field; the body length, which must be
  the rest of the message) and a body of the type's fields in a fixed order, little endian:
  fixed-width integers packed per group, flag bytes whose undefined bits must be zero, enums by
  explicit code tables (an error code by its stable text), and `u32`-length-prefixed blocks for
  text (UTF-8, validated), raw bytes and lists. Paths and command-line text (the filter, aliases,
  message names) travel as the operating system's bytes, as Python carries them. META travels as
  its one ASCII JSON form (it is JSON data; the canonical-form check refuses any other spelling).
  The encoding is canonical: what `decode` accepts is exactly what `encode` writes for the value
  it returns. Unknown types, versions, codes and flags, a length past the end or over its cap,
  bytes after the last field, bad UTF-8 and duplicate keys are a `FrameError` (`IB-EXP-003`).
  Bounds: a frame of each type has a cap (definitions 128 MiB, a job 64 MiB, a reply 128 MiB),
  which the receiver also passes to the pipe so a longer message is refused from its length,
  before it is read; every list has a cap; one frame makes at most 2^22 strings and list elements.
  The encoder applies the same caps, the item budget included (spent exactly as the reader
  spends it), so a value that cannot be sent is an error at the sender ("a message for the export
  pool cannot be sent: ..."), which a worker reports as a crash outcome naming the reason. A job's
  `--from`/`--to` bounds travel as signed 16-byte integers (every instant of years 1 to 9999 and
  more), not 64-bit ones. The tally's `rejected` keys are error codes (the same table as a
  failure's code, at most one entry per code), so a worker cannot grow the parent's counter.
  4 Mi items is more than any frame can reach (every list is capped far below it, and a table
  costs one item, its text), so the budget is a backstop; the tests lower it. A
  worker is spawned with only its pipe and the parent's pid; the definitions are the pipe's first
  frame (encoded once per pool). The parent reads a reply only through `read_reply`, which decodes
  it, refuses a fault or any other type, and checks it against the job (`check_reply`): the range
  asked for, a start where the job reads from and an end not before it, a cut that moves on,
  damage and gaps only with the kinds of the rows, every row kind defined, the tables the format
  has (one stream for text and JSON Lines, a malformed table only in a directory export, one block
  per table by handle and by layout, and each table named by a u32 index into the export's
  layouts (`poolframe.Layouts`: the distinct (message name, columns) keys the export's codecs
  make, sorted; the parent and every worker derive the same list from the same definitions, so no
  column name travels, the check is a bounds check, and a name from a worker never reaches the
  file system; the outcome also carries a CRC-32 of the worker's list, which must equal the
  parent's, so a worker that numbered its tables by other definitions is `IB-EXP-003`, not other
  files), and the lines of the blocks, the rows that made a line and the order of the lines in
  agreement; then the walk checks it as before. A worker answers a message it cannot read with a
  fault and ends; a result it cannot frame becomes a crash outcome. Error text sent back is made
  sendable (`diagnostic`: lone surrogates as their `\udcXX` escape, what the display shows anyway;
  at most 1 MiB, keeping the end). The definitions a range applied count against the event cap
  like its damage and gap notes, so a worker cuts a range rich in STREAM/SOURCE records at a record
  boundary instead of sending an unbounded list. The only pickle left is multiprocessing's own
  spawn bootstrap (the target function, the pipe and an int), parent to child. Tests:
  `tests/test_poolframe.py` (every sample of every type read back exactly and canonically; every
  truncation, with the header made to agree as well; every byte changed and every four bytes made a
  lying length, refused or read back exactly; unknown types and versions; six kinds of bad UTF-8; a
  frame over its cap refused unread; counts over their caps and the item budget; values the
  encoder must refuse; Hypothesis properties of the round trip and of `read_reply` on mutated
  replies; the parent's pool on a fake worker: garbage, a fault, a job, the wrong range and a
  length over the cap are `IB-EXP-003` and a truthful reply reaches its ticket; a worker answers an
  unreadable message with a fault; a worker that sends part of a reply and stops, or dies, or
  sends it in pieces, is never waited for; `tests/test_export_pool_stall.py`: the stall limit), the corpus `tests/corpus/malformed/poolframe-*.bin` (46 replies,
  built by `tests/poolframe_corpus.py`, each refused), and the nightly atheris harness
  `tools/fuzz/fuzz_poolframe.py`. Found while replacing it, each a test that fails on the code
  before: (1) a worker's crash outcome (a job that raised, or definitions a worker cannot build,
  such as a `--defs config` file edited during the export) has no start, and the walk took it for
  a range holding no record: every such range was skipped and the export succeeded without its
  rows. A crash now ends the export with `IB-EXP-003` before the start is looked at, and
  `check_reply` refuses an exact range without a start unless it crashed or its file moved
  (`test_a_worker_that_crashes_ends_the_export_instead_of_skipping_its_range`, real workers).
  (2) A reply refused after its ticket was taken off the worker's queue left that ticket without
  an answer (the parent asserted, or under `-O` polled forever); the ticket now stays queued until
  the reply is accepted. Found in the review of the replacement, each a test that fails on the
  code before: (3) a `--from`/`--to` bound past the signed 64-bit nanosecond range (`--to
  9999-12-31T23:59:59Z`) failed every pooled export with `IB-EXP-003` while one process exported
  it; (4) two GAP records in a row whose lost counts sum past 2^64 - 1 made a gap note the wire
  could not carry (a worker starts a new note instead of merging when the sum would not fit; the
  tally is the sum either way); (5) a table name in a reply reached the file system (an
  `AssertionError`, and a file outside the export under `-O`): a table is accepted only if a
  definition makes it; (6) a worker that stopped part way through a reply hung the parent in a
  blocking read that no signal ended (also true of the executor this replaced): replies are
  assembled from what the pipe holds; (7) the encoder did not spend the item budget; (8) the
  tally's `rejected` keys were free text. Found in the second review, each a test that fails on the
  code before: (9) the same hang in the other direction: a job (a seed of 60,000 sources frames to
  1.3 MB) or the definitions greeting (up to 128 MiB) sent with a blocking write to a worker that
  does not read, which no signal ended: the pipes are non-blocking with an outbox, and a poll waits
  for read and write readiness together; (10) one poll could outlast a signal by up to the number of
  ready workers times the slice: the slice is shared; (11) a stalled reply held up to 128 MiB per
  worker: the cap is the job's; (12) a stalled worker stalled the export forever, without a word:
  `[export] worker_stall` ends it with `IB-EXP-003`; (13) `layouts` defaulted to none on `submit` and
  `Ticket`, which refused every CSV reply of a caller that forgot it, blaming the worker: it is
  required. Found in the third review, each a test that fails on the code before (except (15), a throughput finding measured instead): (14) the stall
  limit ended honest exports: after Ctrl-Z (the monotonic clock ran while the parent and its
  workers were stopped; `fg` found every worker "silent" for the whole stop) and when a range took
  longer than the limit to decode (no byte moves until a range is done); the pool does not count
  time it was not watching, and a worker using CPU time is working (see above; the message names
  `[export] worker_stall`, and `"unlimited"` is accepted); (15) a CSV export of thousands of wide
  tables was about 50% slower than main (`--jobs 4`: 93-104 s against 65 s),
  99 of the parent's 182 profiled seconds in decoding each reply's table keys one column name at a
  time (26M names): a block now names its table by an index into the layouts both sides derive (the same export: the parent's own CPU 7.1-7.7 s against main's 11.1-13.0 s, wall 76-85 s against 72-97 s on a host loaded to 10-16 on 4 cores, identical output trees);
  (16) one write of a large buffer to a worker that drains could copy tens of MiB in one call and
  a pipe ready both ways was served for two shares: writes are capped at 256 KiB and a pipe gets
  one share for both; (17) every poll made an epoll descriptor: `PollSelector`.
  Found in the fourth review: (18) the probe read the process's `/proc/<pid>/stat`, which sums every
  thread, so the worker's parent-watch thread (a few tens of microseconds a second) made a hung
  worker look busy and, at the default 300 s limit, it was often never reported: the leader
  thread's own `/proc/<pid>/task/<pid>/stat` is read (a real child whose main thread sleeps while a
  side thread burns CPU must stall; a busy main thread must not); (19) an unwatched gap shifts the
  CPU baseline's time by the gap instead of discarding the baseline. Noted, not changed: (N1) a
  probe that fails on a live worker (a transient `EMFILE` at the descriptor margin of a CSV
  directory export with many workers) leaves the silence alone to decide, which can end an honest
  range longer than the limit, loudly and naming the setting; keeping the last good probe for one
  more window would close it. (N2) the layout digest's byte encoding is ambiguous
  (`("a", ("b",))` and `("a\0b", ())` hash alike); no CCDD or header name can hold a NUL and the
  digest only detects a divergence, so a length-prefixed encoding is cosmetic.
- **When the pool is used.** `--jobs N` (1..64) beats `[export] jobs`, which beats the default of one
  worker per core the process may run on (its CPU affinity and the `cpu.max` quota of its cgroup v2
  group and the groups above it, rounded up; a group that cannot be examined, such as `EACCES`, is no
  limit; the membership file is read up to 64 KiB), at most 64; 1 never uses workers. A recording whose parts together are
  under `[export] pool_min_bytes` (8 MiB, the least that is two ranges) is exported in the calling
  process, and so is each part with fewer than two ranges, a part being written (its writer holds the
  lock), a followed recording, a range that selects nothing, and a part read through the index with
  chunks skipped (`--from`/`--to`, or a `--where`/`--message` MID set that rules chunks out). The pool
  starts about a quarter of a second after the first range is submitted.
- **Configuration errors of offline commands** (since 2e, found in the second review of 2m). The
  configuration is read before the ledger opens, since its `[ledger]` table sets the ledger's allowances;
  an offline command (`export`, `replay`, `rec info|check|repair|prune`, `ledger prune`) kept the error and
  ran on defaults, so an `[export]` or `[retention]` table that did not load was ignored without a word.
  Now finding no configuration file in the search (`./ironbird.toml`, the XDG directory) is still not
  an error for these tools; a file named by `-c` or `$IRONBIRD_CONFIG` that does not exist is
  `IB-CFG-001`, and a file that is found and cannot be loaded ends the command before it does anything: the one-line coded `IB-CFG-001|002|003`
  error (`--verbose` adds the cause), exit 2, the error in full in the ledger. `tests/test_offline_config_error.py`:
  a TOML syntax error, a value of the wrong kind, an unknown `[export]` key and an unknown `[ledger]` key,
  for each of those commands.
- **Measured** (`tests/bench/test_export_pool_bench.py`, 4 vCPU Xeon 2.1 GHz, a quiet host), packets of the
  target's shape (200 bytes, one message of 62 fields, `tests/bench/targetshape.py`), CSV:

  | frames | file | one process | four workers | speedup |
  |--------|------|-------------|--------------|---------|
  | 40,000 | 9 MiB | 15,400-17,300 rows/s | 31,600-35,600 rows/s | 1.9-2.1 |
  | 400,000 | 96 MiB | 16,600-20,300 rows/s | 51,400-67,200 rows/s | 3.1-3.6 |

  (Four runs on a shared host; the ranges are the spread. The last two, after the fixes of the review
  below: 17,474 and 36,744 rows/s at 40,000 frames, 19,198 and 67,213 at 400,000 (x3.50; 188 s ->
  54 s per floor hour), with no range read again or read in the calling process.) With the owned pool of the second review (a pipe per worker in place of the executor), measured the
  same way on the same host: 17,157 and 35,482 rows/s at 40,000 frames (x2.07), 19,468 and 69,387 at 400,000
  (x3.56; 52 s per floor hour), the parent's peak RSS 145 MiB with and without workers. The executor, measured just before on the
  same host: 19,143 and 36,446 rows/s (x1.90), 20,116 and 69,578 (x3.46): no slower. A one-hour recording of such packets takes
  178-217 s at the 1k packets/s floor in one process and 55-70 s with four workers (the 60 s bar is met
  in the better run and missed by 10 s in the other; the floor hour at 200 bytes is within 2x of it, as
  2l said); at the 10k target 1,777-2,166 s and 554-700 s, so the target hour needs more cores (or the
  deferred items below) to get under a minute. The 75-byte housekeeping packets of the 2l benchmark
  export at 101,800 rows/s with four workers (28,100-36,500 in one process): 35 s per floor hour. The 2l figures (36,500
  rows/s, 99 s and 987 s) were for 75-byte housekeeping packets of 5 fields; 200-byte packets of 62
  fields cost twice as much per row, as 2l said they would. Crossover (one process / four workers,
  hk packets and target packets): below 8 MiB nothing is shared (1.0); 9 MiB 1.7; 11.6 MiB 1.9;
  13.4 MiB 2.3. Four workers use all four cores (the parent is a few percent of one).
  `test_the_pool_is_faster_and_writes_the_same_file` is the CI-sized check (40,000 frames, ranges of
  1 MiB): the same bytes, no reruns, at least 1.3x with three or more cores (0.8x with fewer).
- **Tests.** `tests/test_export_pool.py`: a differential over everything an export leaves (files and
  bytes, tally, damage reported, the replay's own counts, the error) between one process and the pool
  in 4 KiB ranges: clean recordings in every format with every option, filters, `--message`s, split
  sets, a missing part, damage in a part; recordings built record by record (a stream and a source
  defined late and used rarely, a stream defined again differently, a sequence number that goes back
  exactly at the start of a range, a record of an unknown critical type, a frame of an undefined
  stream); 36 random mutations (flips, zeroed and cut and duplicated and swapped stretches, garbage,
  truncation) with and without `--skip-damage`; damage at the edges of the first ranges; torn tails;
  the checked-in malformed corpora; the `rec_corpus` damage cases spliced into a large file; an output
  that closes; the reader's range read; the acceptance rule; workers that cannot start; the
  `[export]` table. Mutating the acceptance rule (no sequence check, damage counted as clean, no
  definition check) fails one of them each. `tests/test_export_pool_cli.py`: the CLI with
  `--jobs 1` and `--jobs 3` writes the same files and the same stderr; `--defs config`; stdout;
  damage (exit 5); `--jobs`/`[export]` precedence; a bad `--jobs` is usage; SIGINT, SIGTERM, SIGHUP
  (130/143/129) and a group-wide SIGINT at a point where the workers are up and the temporary output
  exists leave no output, no temporary file, no worker, no leaked semaphore; a SIGKILLed worker is
  `IB-EXP-003` and leaves nothing; a SIGKILLed export leaves no worker; the output is published only
  after the last range.
  Review findings of the pull request, each a test that fails on the commit reviewed
  (`tests/test_export_pool_review.py`, `tests/test_export_pool_cli.py`): a range without frames
  resetting the sequence check; the resync budget of an exact read; the boundary scan reading to the
  end of the file for every range of a zero tail (`tests/test_export_pool.py`, a worker on every guessed
  range of a zero tail at the end of the file, each scanning no more than its own length; a 384 MiB
  zero tail exports in 3.2 s with four workers and 3.1 s with one; it took 9.3 s with workers before;
  a guess also stops at its first damage); an output closing with damage and gaps further on;
  results and damage lists without a bound (caps and continuation; a window bounded in bytes as well
  as in ranges; ranges that follow the width of the rows; the wide-row recording's peak RSS); a recording moved during the export; more than 64 cores and a
  cgroup quota; a hangup to the process group. `tests/test_export_pool_fuzz.py` is the differential
  on adversarial recordings (`poolfuzz.py`: forged chains inside skippable records and payloads,
  sequence resets, runs of marks, definitions that appear and change, raw damage, bad CRCs, torn
  ends) in every format and option, with an output that closes and tiny caps; 6 seeds of each of
  three kinds in CI, `IRONBIRD_POOL_FUZZ_SEEDS=N` for N (60 seeds of each kind were run on the final code).
  Second review (`tests/test_export_pool_exit.py`, `tests/test_export_pool_review2.py`,
  `tests/test_offline_config_error.py`), each failing on the commit reviewed: the hang at exit described
  under Processes; a failing write told of the damage and gaps after the row it failed at (a disk that
  fills at a range of limits, over a damaged recording and a recording with gaps, compared with one
  process: the error, the bytes that reached the disk, the damage and the gaps); a boundary at the limit
  of the scan; a control group that cannot be examined; and a configuration that is found and cannot be
  loaded, which an offline command ignored without a word (see Configuration errors of offline commands). The caps fuzz compares the
  replay's own counts too whenever the output did not close.
- **Deferred.** (1) Chunk skipping: a part read with jumps is exported in the calling process (the jumps
  reset the sequence check and learn definitions from skipped heads; each segment between jumps could
  be a range). (2) Parts are exported one after another (the pool idles at the end of each part and
  ramps at the start of the next; one ramp costs about a range per worker). (3) The first ranges are
  seeded from the head of the file, so a stream or source defined later costs one rerun per range
  submitted before it is known (at most `2 x workers` per new definition). (4) A recording with
  damage reads the damaged ranges twice. (5) The workers do not stream a range back before it is
  complete (a range is at most a few tens of MiB of text). (6) Replay with field filters and
  search over recordings do not use the pool yet. (7) A reader that never takes stdout (`IB-OUT-*`)
  behaves as before: the writer blocks the parent. (8) A range cut at its cap is continued serially
  (the continuation is submitted when the parent reaches it); the length of the ranges follows the
  rows' width to keep that rare, but the first window of ranges is planned before any width is
  known (they are 1/32 of `range_bytes`). (9) When the walk leaves the pool because the file moved, the rest of the part is decoded
  in the calling process. (10) A resync scan over zeros runs at about 80 MB/s in every mode (the
  single process included); a faster scan would help a crash-extended file. (11) A directory export (several CSV tables, one shared
  write buffer) whose write fails in a range that holds no damage or gaps fails at the end of a
  table's block, not at the row where one process would; the damage noted may then differ by what lies
  between. A range with damage or gaps is exact.

### Error codes added in Stage 2

| Code | Name | Meaning | Step |
|------|------|---------|------|
| `IB-ENG-001` | `ENG_LAG` | a consumer fell behind; frames not shown (still captured and recorded) | 2c |
| `IB-TX-003` | `TX_RECV` | receive failed (existing code, now raised) | 2c |
| `IB-TX-005` | `TX_RCVBUF` | **warning**, not an error: the kernel granted a smaller UDP receive buffer than requested, so bursts may be lost; capture continues and exit codes are unchanged. Shown once per session, with the granted and requested sizes and the remedy (ask an admin to raise `net.core.rmem_max`); ledger kind `warning` | 2c |
| `IB-TX-006` | `TX_BUSY` | serial device locked by another process | 2k |
| `IB-TX-007` | `TX_RESYNC` | serial stream resynchronised, N bytes skipped | 2k |
| `IB-TX-008` | `TX_DOWN` | link lost, reconnecting | 2k |
| `IB-LED-001` | `LED_WRITE` | existing code, now *stalled* rather than disabled: an essential record cannot be written (write or sync error, reserve used up or none, a write hung over 5 s); records queued, retried every 5 s; in a long session one line per episode (at most once per 10 min), and one at exit if still stalled; a short command shows it only at exit | 2d |
| `IB-LED-002` | `LED_DIR` | existing code, contract narrowed from Stage 1: only a configuration-type open failure (unusable or relative state directory, no home, permission, read-only file system); transmissions and prune refused (exit 1, nothing sent or deleted), read-only commands run without a ledger. Transient open failures (disk or quota full, I/O error) no longer give it: they stall (`IB-LED-001`) and transmissions follow `on_full` | 2d |
| `IB-LED-003` | `LED_TIER` | event or evidence tier over its allowance; counted only until it is back under with hysteresis (`ledger.tier_gap` marks the gap); one per episode, displayed at most once per 10 min per tier | 2d |
| `IB-LED-004` | `LED_UNLOGGED` | a transmission while the ledger is stalled, or whose record was possibly lost to a deferred sync or close error: by default (`on_full = "continue"`) sent with a "sent but not logged" warning, coalesced by code and naming the latest command, plus a per-process summary at exit, also on the signal path (exit 6 if never written or possibly lost); a short command prints one line at exit that names the stall; with `"refuse_commands"` refused (exit 1, nothing sent) | 2d |
| `IB-LED-005` | `LED_DISK` | disk or quota full; essential records now written into the preallocated reserve, event and evidence tiers counted only; transmissions still logged; one per episode, displayed at most once per 10 min | 2d |
| `IB-LED-006` | `LED_RESERVE` | essential reserve not available or not guaranteed (allocation failed, short `st_blocks`, file system type outside the allowlist, which creates no reserve file, no free reserve name); a full disk stalls the ledger at once | 2d |
| `IB-LED-007` | `LED_RESUMED` | info: the ledger writes again after a stall (duration, delayed and lost records); long sessions only, displayed at most once per 10 min | 2d |
| `IB-LED-008` | `LED_UNBOUNDED` | `evidence_bytes_per_hour = "unlimited"`: a flood of malformed packets can fill the disk | 2d |
| `IB-LED-009` | `LED_NOLOCK` | file locks unavailable in the state or recording directory (`ENOLCK`, `EINVAL`, `EOPNOTSUPP`, or held past 1 s): the session runs unlocked and its liveness rests on freshness; displayed at most once per `warn_interval` per directory (the notices file is then used without its lock) | 2d |
| `IB-LED-010` | `LED_ROTATE` | rotation blocked: the next 16 part names are taken (or part numbers exhausted); the current part keeps growing past `max_file_bytes`, no stall; retried once a minute; displayed at most once per 10 min | 2d |
| `IB-RET-001` | `RET_AGE` | non-protected sessions older than `retention.max_age`; review with `ib ledger prune` / `ib rec prune` | 2d |
| `IB-RET-002` | `RET_TOTAL` | ledger + recordings past, or projected past, `retention.max_total_bytes` (protected bytes named); prune the named directory or raise the cap | 2d |
| `IB-RET-003` | `RET_PRUNE` | a listed session was not deleted (became live, changed since listing, unlink failed) | 2d |
| `IB-RET-004` | `RET_SCAN` | retention scan partial (directory unreadable, over 100 000 entries, a file that could not be examined; a leftover reserve that could not be recovered: no valid header, other session's header, name collision, no part 1, locks unsupported; its session is then protected; a salvage cut short, its records only in the `.damaged` original or a dot-temporary file left over, finished by the next long session or prune; the message names the file and the action) | 2d |
| `IB-RET-005` | `RET_TARGET` | `--until-under` cannot be reached in this directory: the rest is protected (bytes by reason, `future mtime` and `unrecoverable reserve` included) | 2d |
| `IB-RET-006` | `RET_UNSAFE` | directory writable by group or others without the sticky bit; prune refused there | 2d |
| `IB-REC-001` | `REC_CREATE` | cannot create the recording or the `rec repair` output (exists, permission, directory) | 2e |
| `IB-REC-002` | `REC_WRITE` | write or sync failed; recording stopped | 2e |
| `IB-REC-003` | `REC_OVERRUN` | recorder buffer full; frames dropped (GAP recorded) | 2e |
| `IB-REC-004` | `REC_FORMAT` | not an ironbird recording | 2e |
| `IB-REC-005` | `REC_VERSION` | unsupported version or unknown critical record type | 2e |
| `IB-REC-006` | `REC_DAMAGED` | damaged record mid-file (offset, span) | 2e |
| `IB-REC-007` | `REC_TORN` | recording ends in an incomplete record (not closed cleanly) | 2e |
| `IB-REC-008` | `REC_INDEX` | index missing or invalid; rebuilt by scanning | 2e |
| `IB-REC-009` | `REC_DEFS` | embedded definitions differ from config, or cannot be loaded | 2g |
| `IB-REC-010` | `REC_SPACE` | low disk space for the recording | 2e |
| `IB-REC-011` | `REC_DIRSYNC` | the recording's directory cannot be synced; its name may not survive a power loss (warning) | 2e |
| `IB-REC-012` | `REC_LEFTOVER` | `rec repair`: the repaired copy is complete under its name, but its temporary name beside it could not be removed (a hard-link commit, as on NFS); remove it by hand (warning) | 2j |
| `IB-REC-013` | `REC_UNCOPIED` | **warning**: valid frames after mid-file damage are only in the original (`rec repair`); names `ib replay --skip-damage` | error-messages |
| `IB-REC-014` | `REC_OPEN` | the recording file cannot be opened or read (missing, permission, not a regular file); `IB-REC-004` is only "opens, but is not a recording" | error-messages |
| `IB-TX-009` | `TX_UP` | info: a serial link is back after `IB-TX-008` | error-messages |
| `IB-EXP-004` | `EXP_OMITTED` | **warning**: frames left out of an export because the format has no place for them (a single-file CSV) | error-messages |
| `IB-SEQ-001` | `SEQ_RESET` | **warning**: `sequence-state.json` is invalid (not a plain file of ours, over 384 KiB, schema, a key no stream has, bounds): a send or reset moves it aside to `sequence-state.json.invalid` and rebuilds it from the live table; `ib seq show` leaves it untouched | send/sequence |
| `IB-SEQ-002` | `SEQ_UNSAVED` | **warning**: the state directory cannot hold the counts from the start (read-only, full, no file locks, a planted file, no boot id, the ledger off): counted in memory, above every stored count still readable there (from 0 only when none is); once per process | send/sequence |
| `IB-SEQ-003` | `SEQ_STATE` | `ib seq show\|reset` cannot read or replace the stored counts (exit 1) | send/sequence |
| `IB-SEQ-004` | `SEQ_LIVE` | **warning**: `sequence-live` was rebuilt (another boot or host, wrong size or version, a damaged slot, removed while in use): every stream carries on from its durable ceiling | send/sequence |
| `IB-SEQ-005` | `SEQ_FULL` | 4096 streams already have stored counts: a new stream's packet is not sent (`sequence.full`) | send/sequence |
| `IB-SEQ-006` | `SEQ_TAKE` | no count could be taken (a lock not had within 10 s, or within the window of a series, a worker that does not answer in that time, a write error, a stored count at its limit): nothing sent; never a fallback that could repeat a count | send/sequence |
| `IB-FLT-001` | `FLT_SYNTAX` | filter syntax error (column, excerpt) | 2f |
| `IB-FLT-002` | `FLT_NAME` | unknown name in a filter, or a reserved name misused | 2f |
| `IB-FLT-003` | `FLT_TYPE` | literal does not fit the name's type, or the filter can never match | 2f |
| `IB-FLT-004` | `FLT_LIMIT` | filter too long, deep or wide | 2f |
| `IB-EXP-001` | `EXP_WRITE` | cannot write export output | 2h |
| `IB-EXP-002` | `EXP_EXISTS` | export output exists (pass `--force`), is the input, or is a file retention manages (`--force` does not apply to these two) | 2h |
| `IB-EXP-003` | `EXP_WORKER` | an export worker process died (killed, out of memory), made no progress for `[export] worker_stall` (no byte moved and no CPU time used: stopped or hung), failed to return a result, or could not be started; the message says to run again or with `--jobs 1`; the cause or traceback is in the ledger | 2m |
| `IB-DEC-008` | `DEC_COUNT` | variable-length count above the CCDD maximum | 2j |
| `IB-DEC-009` | `DEC_OVERRUN` | variable-length data runs past the packet end | 2j |

`IB-FLT-` joins the usage prefixes (exit 2). Proposed exit code 5 (decision D8): output
complete up to mid-file damage in an input recording. Exit code 6 (decision D12, 2d): a
transmission went out but its ledger record was never written or was possibly lost (a
deferred sync or close error); same tier as 4, and 6 wins over 4 and over 5.

### Carry-over traceability

| Stage 1 review item | Where |
|---------------------|-------|
| Raw frozen `Frame`, decode in the consumer, malformed frames yielded | S1, S2, 2b |
| Transport factory on `link.transport`, `send(confirm=)` | S2, 2b |
| Structured `Notice` | S5, 2a |
| Byte-bounded memory (edge cap, ledger truncation at creation, byte-bounded queues) | 2c |
| Coalesced `TX_RECV` | 2c |
| Header profiles: endianness, trailer/partial checksums, msgid_v2, per-message/per-send values, epoch, `frame_length()` | 2i |
| Immutable shared data | 2a, then every step |
| Ledger growth: sampling, tier allowances, rotation, retention warnings and prune, send policy | 2d |
| Output and signals equivalence | Stage 3; Stage 2's new commands keep Stage 1's exit codes, bounded writer and signal path |

### Encode and load boundary review (`fix/codec-review`)

An antagonistic review of the encode side, the header-kind and rule checks, and the CLI integer
parsing found the following; each is fixed and covered by `tests/test_codec_review.py` unless it is
listed as deferred.

- **Sequence in the ledger and the CLI.** `EncodedPacket.sequence`, `SentCommand.sequence` and the
  ledger's `sequence` are the value in the packet's sequence field (`counter & mask`), and `None` for
  a profile with no sequence field (the `send` line then omits `seq`). The unbounded counter stays
  internal to the codec.
- **List text** is split on commas first; an empty element is `IB-ENC-002` naming `Field[i]` (one
  trailing comma is allowed); without commas it splits on whitespace. Nothing is closed up.
- **Response rules are validated at load** (`_validate_rules`): an echo must fit its target (same kind of
  data; an integer range, text size, byte size or array element count that contains the source's; a
  float no wider than its target), a count or length field is echoed only together with the data it sizes
  and only from the command argument that sizes the data echoed beside it,
  and each reply field has one source (a literal, an echo, `accepted_counter`, `rejected_counter`).
  Errors carry `nodes.<node>.responses[i]`, and a reply that still fails at run time on received data
  is reported as `IB-RSP-001 rule 'X': reply field F from command argument A: ...`.
- **A UDP link whose `command_endpoint` equals its `telemetry_endpoint`** (host compared
  after normalisation, port equal) is `IB-CFG-003`: literal IPs compare in compressed form (an IPv4-mapped
  IPv6 address as IPv4), `localhost`, `127.0.0.1` and `::1` are one loopback, and a wildcard (`0.0.0.0`, `::`)
  equals loopback. No DNS lookup is made, so other names for this host are not caught (best effort).
- **A telemetry profile may name `function_code_field`** only as an ordinary input: without a `default`
  it is refused when the codec is built (`IB-HDR-002`), and with one `--header` may set it. Only a command
  profile reserves it for the command definition.
- **A header file of the wrong kind** under `nodes.<n>.command_header` or `telemetry_header` is
  `IB-CFG-003` (exit 2) naming the key; the `Codec` constructor refuses it with `IB-HDR-002`.
- **NUL in fixed `char[N]` text** is refused like `char[]` (decode ends text at a NUL).
- **ASCII digits only** for integer and float arguments, `--header` and `--mid` (`parse_ascii_int`).
- **Underflow.** A `float32` argument that is nonzero but rounds to zero is refused like overflow, and so
  is float text such as `1e-400` that parses to 0.0 in a double.
- **Integers outside an enum in a command** are refused (`IB-ENC-002`, with the names) unless the CCDD field sets
  `"allow_raw": true` (valid only next to an `enum`; `IB-CCD-002` otherwise). Telemetry encoding (`ib respond`, tests) is not
  restricted, since a vehicle can report any value, and out-of-enum values are decoded and shown as numbers. Fault injection of an unlisted value therefore needs the flag in the CCDD.
- **Resolved (user decision, `send/sequence`): the CCSDS sequence count is shared by every process.**
  Both options were taken: a persistent counter and `--sequence`. `src/ironbird/seqstate.py`. The first
  design (64-count blocks per process, given back at exit) failed review: counts reset silently past 128
  streams, a lock timeout fell back to repeating counts, concurrent senders interleaved by block (gaps of
  63, backward steps, a 14-bit field wrapping 64 times early), and a give-back after a reset rewound a
  mark another process was using. It was replaced by a shared live counter and a durable ceiling.
    - *Key.* `<node>/<command|telemetry>/<MID in hex>`; `node` is the flight node the packets are for (the
      target of `ib send`, the node `ib respond` acts as). MID, not the profile's APID: a header layout is
      user-definable and no profile field is "the APID" (`mid_fields` lists whichever fields make up the
      MID), cFE's software bus counts per message ID, and a per-MID series is unbroken for a receiver that
      checks per MID. Two MIDs that share an APID count independently. The counter is not tied to the
      sender: every `--as` ground node sending to one flight node shares the stream, as the flight node
      sees one. Counts are stored unreduced and masked into the profile's sequence field at framing, so a
      profile change needs no migration. Keys use `[A-Za-z0-9_~/-]`, at most 64 characters (a configured
      node name is at most 32), one spelling per stream (`0x01890` is not `0x1890`).
    - *Live table* (`sequence-live`): 128-byte header (magic, version, slot count and size, boot id from
      `/proc/sys/kernel/random/boot_id`, host name, CRC-32) and 8192 slots of 88 bytes (key, next,
      ceiling, CRC-32), open addressing; about 704 KiB, in the page cache, synced by no take. A take is `flock`
      (non-blocking) on the table, `fstatat` (still the file this process opened, else reopen), and a
      `pread`/`pwrite` of one slot: exact counts in take order across processes, and a reset or seat by
      any process is seen by every process's next take. A process crash loses nothing (the page cache
      outlives it). Only a reset, and a seat that lowers a ceiling, sync the table (`fdatasync` in the
      worker, under the durable lock and after the live lock is released) before they return: the old
      slot left on the disk would come back as a floor at the rebuild after a power loss (5056 after a
      reset at 5000). The slot is lowered and synced *before* the durable file is, so a process killed
      between the two leaves the slot under the durable ceiling and never above it. The stream then
      counts on from the lowered slot and, at its next raise, skips to the old durable ceiling, however
      far above that is (a `--sequence 3` interrupted over a stream at 15000 sends 4..35, then 15065;
      after an interrupted reset `ib seq show` says 0 and the next packet can carry the old ceiling).
      Running the reset or the seat again finishes it; a reset whose sync fails finds the stream again
      when it is run again, and writes the slot again.
    - *Durable ceiling* (`sequence-state.json`, unchanged v1 format, "next" now meaning the ceiling):
      every count handed out is below it, and it is at most one step above the stream's next count. The
      step is 64 (`BLOCK`) for a single send and a responder; a series sizes it to its demand
      (`step_for`): 4 s of its rate (`STEP_WINDOW_S`), at least 64 and at most 4096 (`MAX_STEP`), a burst the
      most. Raised under `sequence-state.lock` and replaced through `TempOutput` (synced) *before* a slot
      holds the new ceiling; the live lock is never held across that sync (lock order: durable, then
      live). A table from another boot is rebuilt and each stream resumes from its ceiling: a power loss
      skips at most one step (a gap of up to 64 counts, 4096 for a series of 1000 packets a second or more
      or a long burst) and never reuses a count.
      A seat (`--sequence N`) sets the ceiling to `N + 1 + step`, lowering it too, so the bound holds
      after a backward seat. No give-back exists, so there is no reuse window at exit.
    - *Off the loop and bounded.* The take on the loop never syncs and never blocks it. A free live lock
      is taken there (non-blocking `flock`); a contended one is polled by a helper thread (50 us steps for
      5 ms, 200 us to 100 ms, then 1 ms), because a sleep on the loop lasts a millisecond at least
      (epoll's resolution) and a process taking in a tight loop re-took the lock before it ended: a paced
      take beside one waited 8-14 ms at p99, now about 1.1 ms (gated, below). A cancelled wait is
      abandoned under a mutex shared with the helper, which never touches the lock afterwards (a `flock`
      on a descriptor that already holds the lock succeeds, so a late helper would have released the next
      take's lock). Raising a ceiling, inserting a stream, rebuilding and opening run in an `OffLoop`
      worker with lock waits bounded by 10 s, and the loop stops waiting for the worker 0.25 s past that
      bound (a sync that never returns fails the take with `IB-SEQ-006`; the abandoned worker ends on its
      own and its ledger records and warnings are delivered when it does, also when the awaiting task was
      cancelled). A lock held by this process's own abandoned worker is reported as that, not as another
      process. `ib respond` and a series (`keep_ahead`) raise a ceiling in the background with half a step
      left (a series: `ahead_at`, or `MIN_LEAD_S`, 1 s, of its rate if that is more, at most three quarters
      of the step), so a take waits for a sync only when takes outrun it (a reply: one sync per 32 counts at
      most; a series: per 2000 counts at the most at 1 ms, one every 2 s), and a raise in progress is not queued again
      by the takes it covers (no second, empty raise). `ib respond` raises
      every reply message's ceiling in one sync at start (`NodeSequences.preraise`), so the first reply
      of each message waits for none. A count that cannot be taken within the bound, or a state file that
      cannot be written once the store is open, is `IB-SEQ-006`: nothing is sent. Memory counting
      (`IB-SEQ-002`) is only for a directory unusable from the start, and then starts every stream above
      the ceilings still readable there: the durable file (a refused one that parses too), the live table
      (any boot, damaged slots skipped), and what an interrupted rebuild had read; from 0 only when
      nothing is readable. Two processes in memory mode still repeat each other, as the warning says.
    - *Wire order.* A count is taken after the packet is checked (`Codec.prepare_*`) and the transport is
      open (`Engine.prepare_send`), then framed (`Codec.frame`) and committed. Over UDP the lease's lock
      spans framing and the hand-off to the kernel (released in `handed_off`), so datagrams are handed to
      the kernel in count order across processes; what a multi-queue NIC does to datagrams of different
      sockets after that is not ours. Over serial it is released at commit, since a write can wait on the
      UART; the in-process lease is held to the hand-off, so the order is exact per process (a serial
      device belongs to one process). A refused frame (a tamper value out of range) spends no count.
      Nothing that can wait on a name resolution runs under the lock: `Engine.send(reopen=False)` does
      not reopen a transport a capture closed under the send, it fails the send as "send again" (`IB-TX-002`;
      nothing left the process and the count is a gap).
    - *Measured* (ext4 on a virtio disk, 4 cores, Python 3.11): a take, commit and release costs 11 us
      median back to back (10 us with asserts off, `python -O`), 27 us with framing a telemetry
      reply; paced at 1 kHz, as a responder runs, 51 us median and 160 us p99, where the five system
      calls alone cost 19 us after each idle millisecond on this VM. Back-to-back bursts that outrun the
      background raise wait for its sync about once per 32 counts (p99 1.6 ms idle). One `ib send`'s
      store (open, one take, close) is 0.4-0.6 ms, against 3.0 ms for the block design's reservation
      and give-back. Gated by `tests/test_sequence_state.py`: one sync per 64 counts, none per take, and
      a hung sync never stops the loop; and by `tests/test_benchmarks.py` (serial CI step): a take costs
      under 100 us at the median, and a take paced at 1 kHz beside a process taking in a tight loop
      (50 us held, 30 us between) stays under 4 ms at p99 (measured 1.1 ms; 8-10 ms with the poll on the
      loop).
    - *Measured, series (round 3 of PR 40; 4 cores, ext4 on virtio, back to back with main in the same
      minutes, the host shared with other work).* With a ceiling step of 64 and a take per packet a
      series paid for the store: a UDP burst of 20000 packets ran at 2.5-3.8 k packets a second against
      8.6 k on main (480-500 raises), a serial 1 ms series skipped 12% of its slots against 2%, and a 1 ms
      UDP series beside a burst on its stream 7-11% against 1-3%. With a step sized to the rate and
      counts reserved a batch at a time: the burst 8.8 k a second against main's 8.4 k (10 raises), the
      serial 1 ms series skips 1.4% of its slots (main 1.7%), the contended UDP one 0.8% (main 1.0%), and alone 0.8% (main 1.0%). The raise itself
      was examined for a stall of the loop: its worker spends about 0.1 ms in Python and the rest in
      `fsync`, `fdatasync` and `rename` (3 to 4 ms each when the host is busy), the `pwrite` of the loop
      is not delayed by a concurrent `fsync` (0.3 ms at most), and a real raise every 20 ms delays a 1 ms
      timer of the main thread no more as a thread than as a separate process (so no more with the
      interpreter lock than without it), at the default 5 ms switch interval and at 0.2 ms alike.
      The loss measured came from the number of raises and of takes, so both are cut: a raise every
      2048 counts at the most, a take every 20 packets at 1 ms. Gated by `tests/bench/test_send_timing.py`
      (serial CI step, `needs_a_quiet_host`): a burst of 20000 at 6 k a second or more with at most 12
      raises, a serial 1 ms series skipping at most 6% of 3000 slots, and a 1 ms series beside a
      same-stream burst skipping at most 8% of 4000; each fails on a step of 64 and a take per packet
      (3.6 k a second and 472 raises; 6.8%; 8.2%).
    - *Limits.* 4096 streams in the durable file; another is refused (`IB-SEQ-005`, `sequence.full`),
      never evicted, also when a restored file of 4096 streams lacks one the live table has, or several new
      streams are raised at once (the whole raise is refused, nothing written). The live table has twice
      the slots; reset streams are dropped from it when it fills.
    - *Untrusted state.* `sequence-state.json`: `O_NOFOLLOW|O_NONBLOCK`, `fstat` (regular, ours, one link),
      at most 384 KiB, strict schema and JSON (no `NaN`), at most 4096 keys, each spelled exactly as
      `key_of` writes it (a key matching only the alphabet, such as `x` or `a/b/command/0x1890`, is no
      stream and refuses the file, so nothing unlisted counts toward the 4096), values in [0, 2^62). That
      bound is the one for every stored count, read or written: a ceiling is never raised past 2^62 - 1
      (a stream there refuses the take with `IB-SEQ-006` and `sequence.exhausted`), so the store cannot
      write what its parser refuses. An invalid file is `IB-SEQ-001`: a send or reset moves it aside to
      `sequence-state.json.invalid` (one slot, the newest kept, named in `sequence.reset`) and rebuilds it
      from the live table, and from the file's own values when only its `fstat` checks failed (a hard
      link, another user's file) and it still parses: those are a floor, so a forger can make counts skip
      but never repeat; `ib seq show` reads only and never writes. A missing file, or one with a stream
      below its slot in the table (restored from a backup), is brought up to the table's ceilings at the
      next open or raise (one table scan, 9.5 ms, only on that evidence). `sequence-live`: regular, ours,
      one link, exact size, header CRC, magic, version and boot; a slot with a bad CRC, a key that is no
      stream, nonzero padding, a ceiling at or above the bound or `next > ceiling` rebuilds the table
      (`IB-SEQ-004`, `sequence.rebuilt`), after its valid slots were read as a floor for the new file.
      A planted symbolic link or directory makes the directory unusable (`IB-SEQ-002`), never followed. A
      file deleted between its open and its check (no link left) is opened again, up to 8 times, and is
      then `IB-SEQ-006`, not memory counting.
      A same-user forger can still write plausible slots; the state directory is the user's own.
      Corpus: `tests/corpus/malformed/seqstate-*.json`, `seqlive-*.bin`, and `seqfull-*.json` (valid alone,
      refused beside a live table that has one stream more).
    - *Several hosts.* A table written on another host (an NFS-shared state directory) is rebuilt at every
      such switch: counts stay unique through the durable ceiling, with gaps of up to 64 and a warning each
      time. One state directory per host is the supported setup.
    - *`ib send --sequence N`.* Sets the sequence field of that one packet (decimal or `0x`; refused with
      `IB-ENC-002`, exit 2, nothing sent and no count taken, when it does not fit the field or the
      profile has no sequence field) and re-seats the stream for every process: the next send is N+1, so a
      script that replays an exact series works and a test of wrap-around is two commands. A concurrent
      sender's next count may precede the seated packet on the wire. `send.request` has `sequence_set`;
      `tx.command` has the count sent.
    - *`ib seq show [NODE]`, `ib seq reset NODE [MID]|--all`.* `show` prints, per stream, the value the next
      packet carries (masked by the node's profile; `-v` adds the unreduced count and the ceiling) and
      creates or changes no file. `reset` drops the chosen streams from the durable file and the live
      table at once (a running `ib respond` sees it on its next reply), sends nothing, and ledgers
      `seq.reset` with what it removed and the next count each had. Bare `ib seq reset` is a usage error
      (exit 2), as is a MID given by name for a node that is not configured (no definitions to look it
      up in); a node that is neither configured nor in the stored counts is `IB-CFG-004` (one that left the
      configuration is named as `show` lists it, its MIDs by number); `show` warns with the reason when a
      listed node's definitions do not load and its counts are shown unreduced; a MID is a number below 2^32 or a message name of the node;
      nothing stored is not an error. A failure to read or replace the files is `IB-SEQ-003`.
    - *Ledger.* `sequence.extend` (per raised ceiling: stream, from, to, next; why: need, ahead or seat),
      `sequence.forget`, `sequence.reset` (invalid durable file), `sequence.rebuilt`,
      `sequence.live_created`, `sequence.compacted`, `sequence.reopened`, `sequence.full`,
      `sequence.exhausted`, `sequence.ahead_failed`, `sequence.memory_only`; all essential.
    - *Respond.* The responder's telemetry replies count the same way, keyed by the node it acts as; the
      trial encodes made while validating the rules count in the codec's memory, so they take no count.
    - *A series of sends (`--repeat/--every/--at`, merged with PR #41).* Each packet's count comes from
      the store when the pacer's `build()` frames the packet ahead (on the loop, never in the pacer
      thread; the series' arguments are encoded and checked once by `Codec.prepare_command`, which also
      refuses a `--length-delta` the header cannot hold, so a refused series takes no count and fails
      before its `--at` wait). Counts are reserved a few at a time (`SeriesCounts`, `batch_for`: 20 ms of
      the series' rate, 1 to 32, a burst 32, never more than the packets still planned):
      `SequenceStore.reserve_now` is the existing non-blocking take (a `LOCK_NB` flock, one `fstatat`, one
      slot `pread`/`pwrite`) for `n` counts, committed and released at once, so the flock and slot traffic
      and the contention with a process taking in a tight loop are divided by `n`. When the take would wait
      (files not open yet, a ceiling to raise, a slot to insert, the lock held by another process, a send
      of this process holding its turn) `build()` returns nothing, a task takes the counts with the
      ordinary bounded `lease`, and its completion wakes the pacer (`SeriesPacer.wake`), which builds that
      slot again; the loop makes no blocking syscall for it and a slot still without a packet at its
      deadline is skipped as starved. (The worker threads that raise a ceiling do share the interpreter
      and the CPU with the loop; see "Measured" for what that costs.)
      A series asks for background ceiling raises (`keep_ahead`) by a step sized to its rate
      (`step_for`: 4 s of it, 64 to 4096, a burst 4096, and no more than the packets it plans, so a
      `--repeat 2` raises by 64), so a series syncs every few seconds and not every 32 packets, which
      cost a burst two thirds of its rate. It starts the raise (`ahead_at`) when half the step is left, or
      1 s of its rate if that is more (never over three quarters of the step), so a series has about 2 s
      of lead (at least 1 s up to a rate of 3 k a second) before a raise must be done: a raise is two
      fsyncs, which on a loaded CI disk took over 250 ms, the lead of a step of half a second of the rate
      (a 1 ms series skipped 153 of 3000 slots; with the sync delayed by 150, 300 and 600 ms, 319, 1415
      and 1956 starved). A series of 4096 packets a second or more has under a second of lead per step
      (a power loss may skip at most 4096 counts, which a longer step would raise). A series gets ready in two phases (`SeriesCounts.prime_open`,
      `prime_take`): right after the link opens it opens the store and raises the ceiling (for a start
      more than 2 s away; a failure or a lock held past the time left is a warning, shown and ledgered,
      that says the count is tried again before the start, never that nothing was sent, since the second
      phase retries), and `PRIME_TAKE_WITHIN_S` (2 s) before the start
      it seats `--sequence` and reserves the first counts (a count taken hours ahead would be passed by
      every send meanwhile); a failure then is the take's coded error, before anything is sent. That take
      waits no longer than the window of the series leaves room for a packet (`SendPlan.last_start_ns`), so
      a state locked past the window is `IB-SEQ-006` naming the lock, and the stream is not seated. A
      sync slower than the wait is `IB-SEQ-006` too, at any bound: the worker claims the seat right before
      it writes the slot and the caller withdraws it when it stops waiting, whichever is first, so the
      message says either that nothing was sent (and the seat is never made) or that `--sequence N` is set
      all the same, and a seat that was made is in the ledger (`sequence.extend`, why: seat), as a rule
      before the refusal is (see the deferrals). A
      window the link open closed is refused before any count is taken; and a window that closes after the
      seat was taken is refused (`IB-CLI-001`) saying that `--sequence N` is set. So the
      durable sync of a seat is never in the last 20 ms before the first slot. `--sequence N` is the first packet's
      count; an unusable value is refused before the series starts. Counts are unique and persistent;
      cross-process wire order is guaranteed only within one process (as for serial): two processes' series
      interleave, each in its own count order, and a single send's count can reach the kernel before a
      series' lower one: by up to the batch plus the 20 ms build-ahead (about 40 ms at 1 ms, 30 ms at
      10 ms), and by up to 2 s for the counts taken ahead of the start. A reserved or built-but-unsent count (discarded, unsent, unconfirmed,
      left over at the end or at an interrupt) is spent (a gap), and a built packet is ledgered as such
      with its sequence. An interrupted series leaves about 40 counts of gap at a 1 ms period (reserved
      plus built ahead; at most `MAX_BATCH` + 8 for a burst), so every Ctrl-C advances the stream by about
      that, besides the power-loss bound. A reset (`ib seq reset`) is seen at the series' next
      reservation, not at once: the packets already built and the counts already reserved (about 40 at
      1 ms, 20 ms to 40 ms of the series) go out with the old counts. Seeing it at once would take a table
      read per packet on the loop, which the reservation exists to avoid; a single send sees a reset at
      once. Closing the session cancels a ceiling raise in the background at once on a signal (and waits
      0.25 s at most otherwise): the worker ends on its own and at most a step is skipped, so Ctrl-C exits
      in 0.1 s even when a raise is waiting for a lock another process holds (it waited the 10 s bound
      before). Tests: `tests/test_sequence_state.py` (`SeriesCounts`, batches, steps, prime, close,
      spent counts) and `tests/test_send_modes.py` (continuing, `--sequence` with `--every`, two
      concurrent series, a reset during a series).
    - *Known limits (documented, not fixed).*
        - *Network file systems.* `$XDG_STATE_HOME` defaults under `$HOME`, which is often NFS on lab
          servers. Each take's `flock`, `fstatat`, `pread` and `pwrite` are then RPCs on the event loop (a
          hard mount that hangs freezes the capture), and `flock` emulation over NFS is untested. Set
          `IRONBIRD_STATE_DIR` to a local disk. A `fstatfs` check at open that warns (or takes counts off the
          loop) is a possible follow-up.
        - *Serial.* The in-process lease is held until the bytes reach the device, so a slow UART
          serializes a responder's replies, and a backlog of more than 10 s of line time turns replies
          into `IB-SEQ-006` where the main branch queued them.
        - *`--sequence N` races a live sender.* The seat is written by the worker before the loop takes
          the lock, so another process can send N+1 before this process sends N. The next count after
          the seat is right in every process; only the wire order of that one packet is unspecified.
        - *A refused seat above the durable ceiling whose process ends in the middle.* Its worker was in the
          sync of the raised durable file when the wait ended. It puts the ceiling back, but a process that
          exits first leaves it raised: nothing is seated, and at its next raise (or after a power loss)
          the stream skips to that ceiling, as `ib seq show -v` tells. Fix: close the store only once such a
          worker has ended, within a bound.
        - *A sync of the live table that fails* fails the reset (`IB-SEQ-003`: may be incomplete, run it
          again) or the seat (`IB-SEQ-006`: is set all the same). The seat stays in the live table, the
          durable file keeps its higher ceiling: at its next raise, or after a power loss, the stream
          skips up to it, never repeats. Fix: none needed on a disk that works; `ib seq reset` or the seat
          run again writes both.
        - *A seat whose slot write fails after it was claimed* is reported as set when it is not: the
          worker claims the seat right before it writes the slot, so a write error there (an injected EIO:
          72 of 3000 runs) still says `--sequence N` is set. The next send then counts on from the old
          value, as `ib seq show` tells. Fix: claim after the write, or say "may be set".
        - *The ledger record of a seat can follow its refusal.* `sequence.extend` (why: seat) is appended
          by the worker after the claim, and the caller can raise the refusal first (1 of about 3000 runs);
          the record is lost if ib exits in between. Fix: append the record at the claim.
        - *Tests do not pin the claim of a lowering seat or of a reset*: ignoring it there leaves
          `tests/test_sequence_state.py` passing.
        - *A seat over a state file older than the table* (restored from a backup, holding less than the
          seat's own ceiling) raises the file before it lowers the slot: killed between the two, the slot
          stays above the durable ceiling, as it was, until the next raise merges them; a power loss before
          that can repeat counts. Fix: lower the slot to the file's ceiling first.
        - *A damaged durable file, a table of an earlier boot, and a kill between the wipe of the table and
          the durable write* lose what was salvaged: the next count was 0 after 500 sent, with
          `IB-SEQ-001` shown. Fix: write the durable file before wiping the table.
        - *A rebuild that knows more than 4096 streams* (a full durable file beside a stale table that has
          others, or a damaged one) keeps the highest ceilings and drops the rest unsaid: a dropped stream
          restarts at 0. Fix: name the dropped streams in the ledger and warn, or refuse to rebuild.
        - *SIGKILL while a ceiling is raised* leaves a `.sequence-state.json.<hex>.tmp` file (at most
          384 KiB) that nothing removes. Fix: remove old ones of ours under the durable lock.
        - *A raise in the background that fails is tried again at every reservation.* A read-only directory
          gave 101 essential `sequence.ahead_failed` records, and the user hears nothing until the ceiling
          is reached (`IB-SEQ-006`). Fix: back off, ledger once per cause, warn once.
        - *A flooded `ib respond` writes `sequence.extend` records at a rate the peer drives*, in the
          essential tier, which has no cap (323 records, 65 KB, in 24 s): against that tier's rule. Fix: a
          larger step for a responder under load, or coalesced records.
        - *`respond.replies` names only the first and last count* of replies of all messages together, so
          the count of one reply beyond the reply rate cannot be told. Fix: runs per message, as in
          `tx.command.window`.
        - *A single send with `--at` leaves late when the sequence state is locked at its start* (`--at +4s`
          left 3.01 s late, exit 0; the line says how late), as after a slow link open. Fix: a bound on the
          lateness of a single timed send, beyond which it is refused.
        - *Not verified by a test or a review:* NFS, a full disk during a raise in a real run, a real power
          loss (the tests put back old bytes or a new boot id, and check that the syncs are issued), and
          sequence counts over a real serial line. Fix: a run on hardware for each.
        - A durable file restored from a backup while the table is gone (reboot, or after the table was
          wiped) cannot be recovered: its counts can repeat those sent since the backup, up to the
          backup's age. Nothing on disk records more.
    - Not done: the recorded `sequence` of old ledgers is not rewritten; a reset policy when the target
      reboots is the user's `ib seq reset`, not automatic.
- **Deferred, needs the user's decision: no `ib send --allow-raw`.** Off-nominal enum values need
  `allow_raw` in the CCDD; a per-invocation CLI override would bypass the CCDD as source of truth.
- **Deferred: an integer echoed into a float field is refused.** Conservative; allowing it needs a
  rule for exact representability (integer bits against the float's mantissa) and is not yet needed.
- **Not changed: `_rule_failure` names the first echo whose value fails to coerce.** Literals are
  encoded at load, so at run time only an echoed value can fail coerce; the attribution holds.
- **Also noted, not changed:** `--length-delta` computes the checksum over the bytes actually sent, but
  cFE's `CFE_MSG_ComputeCheckSum` covers the declared length, so a length-fault packet also fails a
  checksum-validating FSW; `ib send --help` should say the two faults are not independent.

### CI notes (EL8 jobs) and deferrals

What runs when (the comment at the top of `.github/workflows/ci.yml` gives the reasons;
`tests/test_ci_schedules.py` evaluates every job's `if:` against this table):

| Event | Jobs |
|---|---|
| push to a branch other than `main` | none |
| draft PR | `checks`, `package` |
| PR ready for review, push to `main` | full set: `checks`, `coverage`, `package`, `cfs`, `el8-checks`, `el8-cfs` |
| manual (`gh workflow run ci --ref BRANCH`) | full set, `audit`, `el8-audit`; with `-f fuzz=true` also `fuzz` |
| nightly cron | full set, `fuzz`, `report` |
| weekly cron | `audit`, `el8-audit`, `report` |

- **`gate`** needs the whole full set and fails unless every job in it succeeded. A skipped job counts
  as a failure, except on a draft, where the gate accepts the jobs a draft skips. It is the one check
  for branch protection to require: its name does not change with the jobs or the matrices. A draft or
  manual run reports it under another name, so neither can satisfy the requirement.
- **`report`** (`tools/ci/report-schedule.sh`) keeps one issue per schedule, labelled `scheduled-ci`
  and assigned to the repository owner (an owner who cannot be assigned, such as an organisation, gets
  a warning in the run): the first failure opens (or reopens) it, later ones rewrite its text without
  notifying, the next pass closes it. A pass needs at least one job that succeeded, and a re-run of a
  run older than the last one recorded in the issue changes nothing. It runs after failed, timed-out
  and cancelled jobs, so a scheduled run cancelled by hand is reported too. It cannot see a schedule
  that never ran: GitHub disables the crons of a public repository after 60 days without activity (it
  emails first).
- A new push to a PR cancels that PR's running pipeline; no other run is ever cancelled.
- **No path filters**, on purpose: `README.md` is package metadata and `examples/` is test input, so a
  "docs only" rule could let a real change past the gate, and a filtered-out workflow never reports
  its required check. The full set takes about 13 minutes with warm caches.
- **Actions are pinned to commit SHAs** with a version comment; Dependabot (`.github/dependabot.yml`)
  moves the pins in one grouped PR a month.

The EL8 container jobs (`.github/workflows/ci.yml`, `tools/ci/`) are guarded by
`tests/test_ci_el8.py` (parsed-workflow privilege checks with mutation cases, SIGPIPE static
check over scripts and workflow `run` blocks). Deferred, not done:

- **The root-only test never runs in CI.** The EL8 jobs are unprivileged on purpose and the
  Ubuntu jobs do not run the cFS root path (`run.sh` started as root dropping to
  `CFS_RUN_UID`, `clean.sh` as root). Needs a dedicated root job or a `sudo`-capable step.
- **Image digest.** The workflow cannot read the container's own digest from inside it; the
  digest is only in the runner's "Initialize containers" log. Pinning `image:` by digest would not
  make runs reproducible on its own (`el8-setup.sh` installs the current packages from the live dnf
  repositories), and the pin would need an update routine of its own.
- **EL8 kernel behaviour** (rmem_max, `/proc/net/udp`, SO_RXQ_OVFL, SELinux, PAM limits) needs
  a real EL8 host or VM runner; containers cannot cover it (README "Supported platforms").
- **`--ulimit nofile=1024:524288` is unverified in Actions**: the full non-cFS suite passes
  under a 1024 soft limit locally, but no container runtime was available to run the EL8 jobs
  or the real-cFS tests with it.
- **No security alerts for the pinned actions.** Dependabot alerts only for actions referenced by a
  semantic version, so a vulnerable SHA-pinned action is fixed only by the monthly grouped PR, once
  the fixed release is past its 14-day cooldown.
- **`actionlint-py` depends on things `constraints-dev.txt` does not pin.** It installs from an sdist,
  whose build dependencies the constraints do not cover, and which downloads the actionlint binary from
  GitHub releases (version-pinned and checksum-verified). An outage there fails `checks`, and with it
  `gate`.
- **Retargeting a PR to another base does not re-run CI.** `edited` is deliberately not in `types`,
  since it also fires on title and description edits, so branch protection should also require
  branches to be up to date.
- **`main` has no branch protection yet.** `gate` enforces nothing until it is made a required check,
  and a merge queue would need a `merge_group` trigger.
- **A re-run can report a stale failure.** Re-running an older failed scheduled run opens or reopens a
  "latest run failed" issue when the newer pass recorded nothing (no issue was open), or when the only
  issue is an older closed one with a lower recorded run. The script's own "re-run the 'report' job"
  advice can lead there (run 42 cannot open the issue, 43 passes, someone re-runs 42). The next pass of
  that schedule closes it: a day later for the nightly, up to a week for the audit.
- **Not pinned by the tests:** `if:` conditions on individual test steps (such as a `pytest -n auto`
  step limited to events other than a PR), and how often the crons fire. A change to either passes the
  tests, so only review of the workflow diff catches it.
- **A scheduled run cancelled by hand is reported as a failure.** It opens an issue titled "Scheduled
  CI is failing" whose job list says `cancelled`; the next pass of that schedule closes it.

### Decisions

Decided by the user (2026-10-30):
- **D1 Embed definitions in recordings: yes.** Each recording carries its nodes' CCDD and
  header profiles (8 MiB cap each); replay uses them by default (`--defs config`
  overrides), so a recording decodes correctly after the CCDD changes. A recording is therefore as
  sensitive as the definition files themselves (the README says so).
- **D2 Ledger budgets and retention: scale with run time, warn, never delete.** Expected
  load: events ~10/s average, ~30/s when active, bursts of 50-100/s, many seconds with
  none; most tests short, some 12 h overnight; telemetry goes to recordings, not the
  ledger.
  - Event and evidence tiers have per-hour allowances with a one-hour floor: events
    160 MiB/h (1.875 GiB at 12 h; D-a below), evidence 32 MiB/h (384 MiB at 12 h).
    Essential records are uncapped and keep a 32 MiB preallocated reserve for when the
    disk fills.
  - When an essential record cannot be written, commands are still sent by default
    (`on_full = "continue"`, Stage 1 behaviour), each with a coded "sent but not logged"
    warning that is coalesced and rate-limited, never silent. `on_full = "refuse_commands"`
    is the opt-in stricter policy (commands refused, nothing sent). Capture and recording
    never stop for ledger reasons.
  - Nothing is deleted automatically: no ledger part, reserve or recording. The one
    removal without a prune confirmation is a process's own never-renamed temporary file
    on the failure path of the operation that created it (defined narrowly in 2d; 2d
    itself creates none). Retention only warns: sessions past `max_age` (7 d), and ledger
    plus recordings past, or projected past, `max_total_bytes` (8 GiB). Deletion is only
    `ib ledger prune` / `ib rec prune` after an explicit confirmation, never of a
    protected session (live, among the `keep_recent` (10) most recent, and the other 2d
    protection rules).
  - Exactly four keys accept `"unlimited"` (the one spelling, strictly validated), for
    users who do not want to monitor: `event_bytes_per_hour`, `evidence_bytes_per_hour`,
    `max_age` and `max_total_bytes`.
- **D-a Event records keep their raw bytes; the event allowance rises instead.** Measured
  through the real formatter, an event record is 856-947 B (spaced hex of the 168 B
  packet included); 160 MiB/h keeps 30/s sustained and a 15 min burst at 100/s from a
  cold start under the allowance, at a worst case of about 1.9 GiB of events per 12 h.
- **D-b What refuses a transmission.** A configuration-type open failure (`IB-LED-002`:
  unusable or relative state directory, no home, permission) refuses to send, as in
  Stage 1; transient failures (disk or quota full with the reserve used up, I/O errors,
  stalls) send with a warning under the default `on_full = "continue"`, a change from
  Stage 1, which refuses on any failure to create the ledger (2d updates the README). The
  errno boundary is in 2d.
- **D-c Exit code 6** (recorded as D12 below) for "sent but not logged"; `IB-LED-004` is
  coalesced by code only and names the latest command, with a per-process summary at
  exit.
- **D-d The reserve holds data.** Essential records are written in place into the
  preallocated reserve file (`pwrite`), which then becomes a ledger part; after a crash
  the leftover is cut at its last complete record and kept as a ledger part, not deleted.
  Allocation is verified (`st_blocks`), with a coded warning when it fails or is not real.
- **D6 Variable-length and throughput on real cFS: add an `ib_test` cFS app** under
  `tools/cfs`, built with the pinned bundle, that emits a counted-array packet and can
  generate up to 10k pkt/s of telemetry. Used only for acceptance and the throughput gate.
  Owners: 2j builds the app with the variable-length packet, 2l adds the throughput source (done).
- **D7 Serial hardware: none yet.** The pty bridge (mock E2E and pty-to-cFS-UDP) is the
  gate; a real-UART run is added when hardware is available.

Adopted as recommended (revisit on request):
- **D3** Events are never sampled; they have a tier of their own with a per-hour allowance
  (160 MiB/h, one-hour floor; counted, not written, past it), so they cannot take the
  essential tier's space and a 12 h run at the expected rates never reaches it (2d).
- **D4** Commands from a separate `ib send` are in the ledger but not in a Stage 2
  recording; the Stage 3 engine closes the gap.
- **D5** Replay to the wire is deferred to Stage 5 send modes.
- **D8** Exit code 5 = output produced but the input recording was damaged mid-file; a
  torn tail alone is a warning with exit 0.
- **D9** Ring shape is decided at Stage 3 planning (byte ring preferred).
- **D10** CCDD placeholder schema bumps to `ironbird-ccdd/1`; `/0` keeps loading.
- **D11** Arrays of structs are a follow-up after 2j.
- **D12** Exit code 6 = a transmission went out but its ledger record was never written
  or was possibly lost to a deferred sync or close error (2d). Same tier as 4 (an error,
  3 or a signal takes precedence); 6 wins over 4 and over 5.

Decided by the user (2026-10-30, later):
- **`retention.max_total_bytes` default is 8 GiB.** An active 12 h run (about 2.15 GiB,
  worst case 3.26 GiB) fits several times over, so `IB-RET-002` warns after several
  overnight runs rather than after each one. Nothing is deleted automatically either way.

### UX probe follow-ups

Two user-probe passes over the Stage 2 CLI (a naive user and a detail-oriented one) found the
items below. Everything that was a clear defect or a documentation mismatch is fixed in
`tests/test_ux_probe.py` (one rule for exit codes, README table; `session.end` last with `exit` and
`outcome`; usage errors ledgered as short sessions with no reserve and no scan, which replaces the
"no ledger at all" behaviour of PR #10 round 2 and keeps its reason: a typo preallocates nothing;
hex of received packets under `--verbose`; coalesced lines that name only what every packet had
in common; a count that was not reached says so; `--min-type` takes the CCDD spellings; the
README says the rest). What remains needs a product decision and is **deferred**, each with
its options:

- **Serial device shared by `listen` and `send`.** One process owns the device (`IB-TX-006`), so
  the README's three-shell flow (`respond` / `listen` / `send`) works on UDP only. Options:
  (a) `ib send` hands the command to a running `ib listen` over a local Unix socket (state
  directory) and the listener writes it; (b) one long-lived `ib` session with an input prompt
  (the Stage 3 TUI's send pane, pulled earlier); (c) a small mux process that owns the device and
  re-exports it to several clients; (d) keep as is and state it in the serial README section and
  the error text (the error already points at `listen --record`).
- **JSON representation of non-finite floats and 64-bit integers.** `replay --format json` and
  `export --format jsonl` write NaN and the infinities as the strings `"nan"`, `"inf"`, `"-inf"`
  and finite values as numbers, so a float field can change JSON type between records; `uint64` and
  `int64` are JSON numbers, which tools that read doubles round above 2^53. Options: (a) keep and
  document (README now does); (b) `null` plus a sibling `<field>_special` key; (c) always write
  floats as numbers and non-finite as `null`, losing which one it was; (d) per-message type
  metadata line at the top of the output; (e) 64-bit integers as strings behind a flag.
- **`seq` means two things.** In `listen`/`replay` lines `seq=` is the CCSDS sequence count (and
  every `ib send` process continued it from the state directory since `send/sequence`); in CSV and `rec info` it is the recording's frame number.
  Options: (a) rename the frame number to `frame` everywhere it is printed; (b) rename the CCSDS one
  to `ccsds_seq`; (c) both. (The persistent per-MID counter, former option (d), is done: see the
  encode and load boundary review.)
- **Ambiguous line output.** `s=` (empty) and `s==1+1` in `listen`/text export, and a string value
  containing ` x=y`, cannot be told from a field. Options: (a) quote strings that are empty or hold
  a space, `=` or a quote; (b) always quote strings; (c) leave and point to `--format json`.
- **Flag and config names.** `ib ledger prune --keep` vs `[retention] keep_recent`; `ib record
  --split` has no `[recording]` key. Options: rename the flag to `--keep-recent`; add
  `split = "1GiB"` to `[recording]`; leave both.
- **`ib record -o NAME` without `.ibrec`.** The file is written as named, and `ib replay NAME.`
  without the extension is not found (the error now suggests `NAME.ibrec`). Options: append
  `.ibrec` when `-o` has no extension; warn at the start; leave.
- **File order vs `n` for `ledger.*` bookkeeping.** `ledger.open`, `ledger.reserve`, `ledger.part`
  and `ledger.note` are numbered when the writer thread writes them, so their `n` can be out of
  file order next to the records queued earlier (README says to read the others by `n`).
  Options: number them from a reserved range per part; assign them a number at queue time like
  every record; leave.
- **The `exit` in `session.end` is the code when the ledger closed.** A sync error at close can
  still change the process exit code to 6 afterwards. Options: record a second `session.exit`
  line best effort after the final sync (it would follow `session.end`, the opposite of what the
  probe asked for); leave.
- **Python 3.12 and later.** `requires-python = ">=3.11,<3.12"`, so pip on 3.12 prints its own
  incompatibility error. Options: test and allow 3.12 (the EL9 default); keep the pin (README now
  says 3.11 only).
- **PR #31 review: tests that still name output facts.** `tests/test_ux_probe.py` keeps
  checks for CCDD level names (`information`, `critical`) and the help phrase `hex for bytes`:
  the first are data, not wording, and the help-reflow test has no structural anchor. Deferred
  until help text gets a structural test hook.

## Later stages (outline; each gets its own plan)

2. Recording + replay with filters (CLI), serial transport, variable-length payloads,
   CSV/text export. Detailed plan: "Stage 2" above; every item below maps to a sub-step
   there ("Carry-over traceability").

   Carried over from Stage 1 review:
   - Engine yields raw frozen `Frame(seq, time_ns, direction, node, link, source, mid, data)`;
     decode happens in the consumer, and malformed frames are yielded too (recorded raw).
   - Transport factory keyed on `link.transport`, and a `Transport.send` signature that
     includes `confirm`.
   - Structured `Notice(code, key, summary, count, window_s, ledger_n)` replaces the `str`
     notify callback.
   - Byte-bounded memory: enforce `max_packet_bytes` at the transport edge, truncate raw
     data at record creation, bound the UDP queue by bytes.
   - Surface UDP receive-side socket errors as a coalesced `TX_RECV` (the effective
     `SO_RCVBUF` and kernel drops are already ledgered and reported in Stage 1).
   - Header profiles: per-field endianness, trailer and partial-span checksums,
     non-contiguous MID fields (msgid_v2), per-message and per-send header values,
     configurable time epoch, `frame_length()` for serial streams.
   - Immutable shared data: `MappingProxyType` for `Header.values`, registries and stats
     snapshots.
   - **Ledger growth under hostile or garbage floods** (a design decision, deliberately not
     implemented in Stage 1: the ledger keeps every malformed datagram in full, so a flood can
     write on the order of 1 GB in 10 s). Stage 2 decides and builds: raw-evidence sampling
     per key and window (every packet counted, the first N and a periodic sample kept raw,
     the rest reduced to a per-key count record); per-session ledger budgets with a coded
     notice when reached (and a defined "stop sending or keep going" policy for transmitting
     commands); and rotation plus retention (age and total size) of old ledger files, which
     warns and leaves deletion to a confirmed `ib ledger prune` (D2).
   - Output and signals: the bounded stdout/stderr writer, the signal-to-cancel path and the
     exit codes (0 normal, 1 error, 2 usage/config, 3 `--count` not reached before `--timeout`,
     4 command succeeded but stdout lines were lost,
     128+n signal) are Stage 1 behaviour the TUI front-end must keep equivalent (a stalled
     terminal never stalls capture; SIGHUP is an orderly shutdown).
3. TUI: latest-per-packet view and time-scrolling view (sorted and emphasised by telemetry
   category priority, with category filter presets), a dedicated **Events** page showing
   only events from all nodes (node, time, app, event id, type/severity, message), hold /
   pause / stop, error status line + details pane, ledger viewer.
   **UI design comes before feature work and is led by the user.** When Stage 3 is about
   to begin, stop and bring the UI design to the user. The process: the user proposes a
   starting point; Claude designs three variants, shown as screenshots, an HTML page or a
   Claude artifact; the user picks and refines; repeat. Order of passes: (1) base colors,
   highlights and rough layout; (2) individual UI elements and their behaviour;
   (3) navigational flow; (4) final touches. Follow the `gui-principles` skill. TUI feature
   work starts only after the user signs off the design. Screenshots are delivered as PNGs
   (readable on a phone), grouped by variant; an HTML page only as an optional extra.
   **Page structure (user, 2026-11-02):** three main pages, each with its auxiliary
   elements: the **recording page** (designed first), the **Events page** (above), and the
   **commanding page** (manual sends and sends on a schedule or in a user-specified
   pattern; Stages 4-5). Modals: a **settings modal**, which grows as options appear, and a
   **recordings browser** listing recent recordings to open and replay in the recording
   page. The ledger viewer is kept; where it sits (its own page, or a panel reached from
   the error line and details pane) is decided in the navigation pass.
   **Pass 1 decisions so far:** Bench (variant A) colors; Cockpit (variant B) layout, the
   packet list on the left and fields above bytes on the right; Bench's top and bottom
   status bars; a quiet list with no latest-values summary column by default (it can be
   enabled in configuration). **Pass 1 signed off (2026-11-02): round 2, variant V1
   "Gutter".** The list is sized to its columns and the freed width goes to the fields
   pane; a change shows as a half-cell teal mark in a one-column gutter at the row's left
   edge, in three fade steps, so change and selection never share a cell; at 80x24 one
   pane shows at a time (Enter opens a packet's detail with a breadcrumb, Esc returns);
   event rows show their severity word (the text is in the fields pane and on the Events
   page); the retuned pulse colors (step 2 `#1b9885` with dark text, step 3 `#0b6558`;
   256-color stand-ins selection 26, unfocused selection 17, step 2 30, step 3 23). The
   mockups are the reference until the TUI exists.
4. TUI command composer with tiered search and argument entry.
5. Send modes: scheduled at T, repeat N, every M ms/s until T or for duration.
   **Done for `ib send` (`send/modes`)**: `--at`, `--repeat`, `--every` with `--for`/`--until`, and
   `--raw-enum`; the flags, timing model and decisions are in the README's "Send modes" section, in
   `src/ironbird/sendmodes.py` (plan, slots) and `src/ironbird/pacer.py` (the pacer thread). Decisions:
   - Absolute monotonic deadlines (no drift); a wall-clock `--at` re-read until the last second, `--until`
     fixed on the monotonic clock at the start; zone-less times are UTC; offsets, `--for` and ends are
     bounded to a year at parse time.
   - The link is opened before the start. With `--at` the start and window are fixed before the open (an
     open that overruns T skips the slots on T's grid, counted; a non-periodic `--at` goes late and says
     so); with no `--at` the series starts when the link is open, and a `--until` window left no longer
     than the period is refused (`IB-CLI-001`, nothing sent).
   - Pacing is spin-free: a dedicated pacer thread sleeps to each deadline (`Event.wait`, then
     `time.sleep` for the last 2 ms, timer slack lowered to 1 us with `prctl(PR_SET_TIMERSLACK)`, ledgered
     when unavailable) and sends from the thread (UDP: a duplicate of the connected socket; serial:
     through the loop). Nothing spins by default (measured on a busy 4-core host: `--every 1ms` on the
     wire with a median jitter of 23 us, p99 170 us, at 26% of a core, against 185 us, 360 us and 100%
     for the spinning version; README "Send modes"); a period under `[send] spin_below_us` (0, off)
     ends each wait with a 75 us spin (median 7 us at 1 ms, for about spin / period more CPU).
     The 1 ms guard (`tests/bench/test_send_timing.py`) is measured against the host, not a fixed
     figure: a bare thread sleeping to the same 1 ms grid (`tests/hosttiming.py` `wake_reference`,
     before and after the series) gives the host's floor, which a serial run on a shared CI VM puts
     at 20-100 us by itself (a fixed 100 us mean failed there at 101.8 us, max 143.8 us); the pacer's
     mean may exceed it by under 75 us and its skips the floor's by 2% of the slots, and a host whose
     bare thread is over 250 us late on average or loses over 5% of its slots skips the guard.
     The loop builds the packets ahead (bounded queue, no earlier than 20 ms before the slot, so the
     ledger's transmit gate and a header time field are current, and only for slots the thread can still
     serve: it publishes the slot it takes before the packet leaves the queue, a timed series starts from
     the slot nearest now, and a packet not tied to a slot is built only while slots remain in the window,
     so a complete series leaves no count built and unsent, except through a skip in the last 20 ms of
     the window, which can leave up to a build-ahead's worth of packets built and unsent, each ledgered
     `unsent`; the loop reads the queue depth before the slot the thread publishes, so an interleaving
     can only defer a build, never add one) and handles the thread's reports. The loop's
     work never delays a wait or a send, but the thread shares the GIL: the switch interval is lowered
     (0.2 ms) for the life of a series and restored by the last series running in the process (a
     refcount under a lock; the interval is process-wide) (measured: 61-68 of 300 slots skipped at 10 ms under 8
     ms Python bursts, 1-5 after; 808 of 2000 at 1 ms under 3 ms bursts, about 100 after). The thread is
     started with `sigmask.start_thread`; a start that fails is `IB-SYS-001`.
   - Accounting: the thread publishes the packet in flight; a send through the loop (serial) is cancelled
     by the stop and answers whether the head of the packet is on the line; a send that ignores the stop
     for 5 s is abandoned: a coded `IB-TX-002` is ledgered and shown, its packet is ledgered `unconfirmed`,
     and a failure the abandoned thread reports later is ledgered (`late: true`), not dropped. A send
     the stop cut with only the head of its packet on the line is sent, marked `cut: true` in its
     `tx.command`, and the torn-packet error (`IB-TX-002`) names it by command and sequence count; the
     signal notice shows the series' end only when it was not the interruption itself; a UDP send buffer
     still full after the 2 s wait says so and what to do. Consecutive starved slots are one
     report; a handler error during the wind-down does not skip the rest of it. A burst on a full UDP send
     buffer waits up to 2 s for room. `send.fault` is ledgered once per series; `-v` samples a fast
     series' packets (2 a second) instead of printing each; a signal after the series ended still names
     its count (`cli.signal` `series_*`).
   - An overrunning slot is skipped (not caught up) when its send cannot start within half a period of
     its deadline; a slot with no packet built is skipped as `starved`. Lateness is measured in the
     thread when the send returns. A header that carries the send time makes each packet valid for its
     own slot only (discarded with it, its count unused and ledgered); any other packet moves to the
     next slot, so one process's counts on the wire stay consecutive.
   - A failed send stops the series (exit 1). UDP refusals of a series are never cleared by the next
     send: the next send fails with them, the loop checks within 50 ms of every send, and once after
     the last.
   - Ledger: the arguments once in `send.plan`; the first 600 packets each in a `tx.command`, then one
     `tx.command.window` per 10 s (as `respond.replies`), every failure in full; exact totals and the
     first and last count in `send.outcome`. A window names every count it stands for, per result, as
     runs of consecutive counts in the order used: `sent_seqs`, `skipped_seqs`, `unsent_seqs`, text such
     as `1272-1291,1312-1331` (absent when there is none, or the header has no sequence field), beside
     `first_seq` and `last_seq`. Counts of concurrent processes interleave, so the ends alone do not say
     who sent the ones between. A run ends where another process took counts, at a reset or a wrap of the
     field: one run per reservation at worst, 500 in 10 s at a 1 ms period. A record holds at most 512 runs
     (`MAX_WINDOW_RUNS`, about 5 KB); a packet that would begin another closes the window early and
     opens the next, so no count is lost and a contended burst writes a few records per 10 s.
   - Every packet takes its own count from the persistent counter (`send/sequence`, PR #40), when the
     builder encodes it (see "A series of sends" under the sequence counts): a seated first count
     (`--sequence N`) applies to packet 0 only (each later packet takes the next count) and is recorded in
     `send.plan.request` as `sequence_set`. Counts of packets built and never sent (the end of a series, a
     skipped timed slot) are ledgered as `unsent`/`skipped` with their sequence.

   Remaining in Stage 5: replay to the wire (`ib replay --send`, D5), the TUI commanding page and its
   scheduling UI, send modes for `ib respond`. **Deferred (PR #41 review, N7):** a distinct exit status
   or a `--max-skipped` threshold for a series whose cadence degraded (today it exits 0 and
   `send.outcome` says how many slots were skipped; the threshold wants a user decision on its form),
   and an up-front check that a serial link's baud rate carries one packet per period (framing and
   escaping make the wire size data-dependent; the lateness and skips report it today). The persistent
   sequence counter is `send/sequence` (PR #40), merged with this stage. **Deferred (PR #41 round 3, outside
   this PR, both predate it):** a SIGINT that arrives before the interpreter installs its signal
   handlers ends the process with the default action (exit -2, nothing sent); and a stdout whose read end is closed gives no `IB-OUT` output-lost notice for a single
   send or a series, which exit 0.
6. xlsx export, optional semantic search (local sentence-transformer as an extra),
   1553 transport when hardware is available.

## Verification (Stage 1)

- `pyenv virtualenv 3.11 ironbird && pip install -e .[dev]`, then `pytest -n auto`: header profile pack/unpack round-trips (incl. CRC), codec
  encode/decode against hand-built byte fixtures, config validation errors, CCDD
  loader errors.
- Real cFS: all Stage 1 acceptance cases above pass.
- Malformed-input property tests and corpus pass; `atheris` smoke run on the decode boundary.
- E2E mock on localhost: `ib respond --as fc` in one shell; `ib send fc NOOP` and
  `ib send fc SET_MODE mode=SAFE` from another are decoded correctly by the fc side,
  which answers with telemetry that `ib listen fc` decodes; a bad arg / unknown command / closed port each produce one-line coded
  errors and full ledger entries.
- `ib events` against two mock flight nodes prints events from both (and honours
  `--min-type`); category/event-mapping validation errors are coded one-liners.
- Ledger file inspected for a complete, timestamped trace of the session.

## Static analysis, security and packaging gates

CI gates beyond ruff, pyright and the tests (`.github/workflows/ci.yml`):

- **Test code is held to a lower bar than `src/`** (CLAUDE.md Testing Guidelines). The strict analyses
  apply to `src/` only: mypy strict, pyright strict, bandit and the full ruff rule set. Tests get
  pyright strict minus its style and API-hygiene rules (an `executionEnvironments` entry for `tests`
  in `[tool.pyright]` turns those off; `reportUnnecessaryComparison`, `reportUnnecessaryContains`
  and `reportUnusedVariable` stay on because they expose vacuous tests), ruff's correctness rules
  (F, B, E9, ...) with a few fixture-oriented security/style rules relaxed in `per-file-ignores`,
  and no mypy (mypy stays on `src/` only).
- **coverage** (`coverage` job): `tools/coverage.sh -n auto --ignore=tests/cfs` on a fresh venv (the
  script refuses a non-virtualenv Python and installs its per-run `.pth` hook, a single self-contained
  line with no helper module and so no bytecode, in the venv's site-packages, removing it on exit;
  the job checks nothing is left behind), branch coverage of `src/ironbird`, failing under
  `[tool.coverage.report] fail_under`. A job of its own keeps `checks` fast. The HTML and XML reports
  are uploaded as the `coverage-report` artifact. `fail_under` sits a small margin under the measured
  total (95.28% branch in CI, `fail_under = 94`), which absorbs timing-skipped paths; re-measure and
  move it when the suite changes materially.
- **mypy** (strict, `src/` only; `[tool.mypy]`) and **bandit** (`src/`; `[tool.bandit]`) run in the
  `checks` job. Every bandit skip is inline with a reason (`# nosec B104  # reason`; the only global
  skip is B101, because asserts are the assertive-programming tool).
- **packaging** (`package` job, `tools/ci/check-package.sh`): sdist and wheel build from a copy of the
  tree, `twine check --strict`, wheel contents match `src/ironbird` (plus `py.typed` and the entry
  points), the sdist carries `examples/` (the code has no built-in header profiles; a config points at
  TOML files), and the wheel installed in a clean venv runs `ib --help`, `ironbird --help` and
  `ib -c examples/mock.toml nodes`.
- **dependency audit** (weekly cron, `audit` and `el8-audit` jobs, `tools/ci/audit-deps.sh`): pip-audit on
  the pinned dev set and on the runtime set floating inside the `pyproject.toml` ranges. Accepted
  advisories live in `tools/ci/audit-ignore.txt`, each with a reason.
- **actionlint** (`checks` job, the `workflow` extra): expressions and job references of the workflow,
  and shellcheck (the step fails without it) over the `run` blocks whose shell is bash or sh. It does
  not check the inputs or outputs of the SHA-pinned actions (it knows an action by its exact
  `owner/repo@ref`), nor the steps under the EL8 jobs' `setpriv` shell;
  `tests/test_ci_schedules.py` pins action inputs and step outputs.
- Which event runs which job, the `gate` check and the report on failed scheduled runs: "CI notes (EL8
  jobs) and deferrals" above.

Deferred (decisions open):

- Authenticating the export pool's frames (an HMAC under a per-pool random key) is not done: the
  pipe is a private socketpair between the parent and its own children, so only a process of the
  same user could write to it, and such a process can already do anything the user can (ptrace,
  the files); the framing already makes every reply untrusted data. Revisit if a worker ever runs
  with less privilege than the parent (a sandbox), where a key would keep an escaped decoder from
  forging another worker's replies.
- The audit jobs do not run (even non-gating) on PRs that touch `tools/ci/audit-*`; a manual
  `workflow_dispatch` run covers them instead, and one must be triggered on such a branch before merge.

### Error-message pass (`quality/error-messages`)

An audit of every user-facing error (85 codes, about 400 sites; three axes: does the user
understand what failed, know the next action, and read one plain line) found false or silent
outcomes, codes reused for opposite situations, coalesced lines that showed the latest figure as
the total, and config errors that did not say what was written. What changed, each with a test in
`tests/test_error_messages.py` (codes, exit status and key facts only, never exact wording):

- **False or silent outcomes.** `IB-OUT-001` said the dropped lines were "still in the ledger";
  they are not (the ledger keeps `rx.first`, not output). It now says only a recording still holds
  their data, and the total of the window is shown. `ib rec info` of a closed file reads the index
  and chunk summaries, so it no longer says "closed cleanly" (it says the contents are not verified
  and names `ib rec check`). `ib rec repair` is a "partial repair" only when valid frames after the
  damage are left in the original ("kept 5 frames, 5 more valid frames are only in the original")
  and then warns `IB-REC-013` with a copy-pasteable `ib replay --skip-damage IN`; damage with
  nothing valid after it still exits 5 (data was lost to the damage) but is reported as a repair.
  A closing cut short (a trailer or index torn) is the same torn tail (`IB-REC-007`, exit 0) for
  `check` and `repair` (`repair` used to call it mid-file damage, exit 5); a recording a writer
  still holds is "still being written" (`info IB-REC-007`) to `check`, with no repair advice.
  `replay --skip-damage` after damage to the embedded definitions: the head walk resynchronises
  past the damage (`read_head(..., skip_damage=True)`), so the streams after it are found; damage
  that is followed by a FRAME ends the walk without being counted as head damage, and a record a
  writer is still on is left alone. Whether definitions were lost to damage or never embedded is
  decided from META, whose per-node entry now carries `embedded` (true when the recorder wrote
  the BLOBs, false under `embed_definitions = false`; absent in older files, which then get a
  neutral wording): with `--defs config` it decodes with the configuration and says so (`info
  IB-REC-009`) only when an embedded definition is really lost; with the embedded definitions and
  `--skip-damage` the frames are shown undecoded (hex, as before) with one `warning IB-REC-009`
  line and exit 5, so the evidence is kept; without `--skip-damage` the replay stops at the damage;
  `export` has nothing to write without definitions and is refused with `IB-REC-009`. A filter
  part that no value of a field's type can satisfy (`cmd_counter == 300` or `cmd_counter > 300`
  on a `uint8`) is refused with `IB-FLT-003` when no message can match, alike for equality and
  ordering; when only some messages cannot match it is a `warning IB-FLT-003` naming the field,
  type and message, written with the bound as the user typed it and skipped for messages the
  filter already excludes (`msg ==`, `--mid`, `node ==`, or under a `not`); `!=` outside a range
  is true of every value and says nothing; past 8 warnings one line says how many more. `IB-RET-002` only
  recommends `prune --until-under` when pruning everything that is not protected would get under
  the cap; otherwise it says how much is protected and to raise `retention.max_total_bytes`.
  `IB-TX-008` recovery no longer says "a gap is recorded" unless a sink would write it
  (`Recorder.accepts_gap`). `IB-ENG-001` names its consumer: the display (warning), the event
  stream or the responder ("commands not answered", error), and says nothing for the recorder's
  queue (its sink saw every frame). A usable-ledger failure on a transmitting command keeps its
  cause chain for `-v`, and `(more: -v)` is offered whenever `-v` would show more.
- **Split codes.** `IB-TX-009` (link restored; `IB-TX-008` is only "lost"), `IB-REC-013` (valid
  frames after damage exist only in the original; `IB-REC-006` is only "damaged"), `IB-REC-014`
  (the recording file cannot be opened or read; `IB-REC-004` is only "not a recording"),
  `IB-EXP-004` (frames left out of an export; `IB-EXP-001` is only a write failure). Two links
  naming one serial device is `IB-CFG-005` (a configuration error), not `IB-TX-006` (locked by
  another process). The engine's "too many links open" is `IB-SYS-001`, not a link config error.
  Responder `fields` values that the encoder refuses are `IB-CFG-003` with the key
  (`nodes.fc.responses[4].fields.mode`), not `IB-ENC-002` "argument".
- **Totals.** `IronbirdError.tally` / `counted()` carry an amount with a `{n}` template; a
  coalesced line shows the total of its occurrences (`IB-OUT-001`, `IB-TX-007`). The group fold
  ("more occurrences of other problems") is one line shown when its window closes, with the number
  of occurrences it stands for (not of distinct problems). A key is either counted or plain,
  asserted per entry.
- **Wording.** Config errors echo the bad value and suggest the nearest key or spelling (`'1GB' is
  not a size; write '1GiB'`, `'30 days' ... write '30d'`, `unknown key; did you mean 'alias'?`,
  `unknown node 'fcx'; did you mean 'fc'?`); CCDD and header-profile unknown keys suggest too. A
  message over the packet cap names `ironbird.max_packet_bytes` (and says a recording keeps its
  own limit). A duration whose unit can mean minutes or months (`6M`, `2 months`) gets no guessed
  suggestion: the error says it is ambiguous and lists the `min` and `d` forms. A definition file that cannot be
  read names the config key that pulled it in. Decode errors end with whose fault it likely is
  (`vehicle and CCDD disagree`, `wrong length bias`, `update the CCDD or check the sender`). Ledger
  notices lost their internal vocabulary (tiers, reserve, liveness, link end). A fatal error that
  has detail ends in `(more: -v)`. Labels follow the outcome: `IB-TX-007`, `IB-TX-008`,
  `IB-OUT-001`, `IB-ENG-001` (display only) are warnings (the run goes on), `IB-LED-002` is a
  warning on a command that only reads, `IB-RET-006` under `--dry-run` is a warning.
- **Deferred (needs a product decision).** (1) Decode errors (`IB-DEC-*`) stay `error`: they
  are the vehicle's fault, not ours, but CI and the ledger count them as errors; whether a
  malformed-packet flood should be a warning level is a decision. (2) CCDD errors name the JSON
  file; once the CSV adapter exists they should name the CSV row (the CSV is the source of truth
  and the JSON is generated). (3) `ib find zzzz` exits 1 with an uncoded line; whether "no match"
  is a failure, informational or coded is a decision. (4) Reader-level damage reasons still use
  record-type names (`FRAME`, `INDEX`, `CRC`) in `ib rec check`; only `BLOB` has a plain name,
  because the malformed-recording corpus pins the others. (5) TOML and JSON syntax errors repeat
  the parser's own text; a `file:line:col` form and the "text values need quotes" hint need the
  parsers' positions. (6) The ad-hoc `info`/`warning` lines in `cli/main.py` and `prunecmd.py` that
  bypass `Notice` (so skip coalescing) are moved to `_coded_line` only where this pass touched
  them. (7) Error text says `target mock` (the CCDD's name) where the user typed a node name.
  (8) Declined from the PR review: the longer decode reasons (advice appended at construction)
  were measured against building them lazily and cost nothing visible (an f-string with the
  advice is the same 0.25 us as one without, and the unknown-MID decode is 2.2-3.0 us either way
  on a noisy host, dominated by the error object), so they stay as they are. (9) `IB-REC-007` is
  also the code of the "still being written" info line, as in `replay --follow`; a separate
  code for it is not worth a table row. (10) A negated never-true part (`not x > 300`) is not
  warned about, and `not x == 300` on a field no message can hold is still refused; the
  analysis is per leaf, not over the whole boolean expression.
