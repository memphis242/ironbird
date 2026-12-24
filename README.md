# ironbird

Terminal integrated/system test tool for cFS flight software vehicles. The CLI sends commands and
listens, records, replays, filters and exports telemetry over UDP and serial links; the TUI is a
later stage. See `docs/plan.md` for the design and `CLAUDE.md` for project rules.

## Setup

```bash
pyenv virtualenv 3.11 ironbird      # or: python3.11 -m venv <dir>; Python 3.11 only (3.12 and later are refused by pip)
pyenv activate ironbird
pip install -e '.[dev]'
```

## Supported platforms

Target servers run RHEL 8 / Oracle Linux 8 (x86-64), as an ordinary unprivileged user.
ironbird needs the EL8 AppStream `python3.11` (`dnf install python3.11 python3.11-pip`, then
`python3.11 -m venv`); building the real-cFS target also needs `gcc make cmake git` and the
util-linux tools (`flock`, `setpriv`, `ipcrm`). No root, RT priorities or sysctl changes.

CI (`.github/workflows/ci.yml`) runs the lint, type check, tests and the real-cFS acceptance
tests twice: on Ubuntu (fast feedback, newest toolchain) and inside `oraclelinux:8`
containers (`redhat/ubi8` best effort) as a non-root user, using `tools/ci/el8-setup.sh`
to install the toolchain. What the EL8 containers match: glibc 2.28 (manylinux wheel
compatibility), gcc 8 under cFS's `-Werror`, the EL8 cmake and bash 4.4, the distro Python 3.11
and its pip/venv packaging, util-linux and coreutils versions, and running without privileges
(a non-root user with `no_new_privs`). pyright runs on the same pinned Node.js (the
`nodejs-wheel-binaries` wheel) in both families.

What they do not match: containers share the runner's Ubuntu kernel, so kernel-level behaviour
is not EL8's. That covers `net.core.rmem_max` and the UDP receive buffer the kernel grants,
`/proc/net/udp` columns, `SO_RXQ_OVFL` drop counts, `flock` and SysV IPC/mqueue limits, and
serial hardware. SELinux is not enforced in the containers (EL8 servers enforce it by default),
and `firewalld`, systemd and site-specific sysctls are absent. Resource limits differ too:
Docker's ulimits are not EL8's PAM defaults, so the EL8 jobs start the container with
`--ulimit nofile=1024:524288` to approximate the usual login limits, but other limits (for
example `nproc`, `memlock`, `rtprio`) are Docker's. Run the opt-in acceptance tests on a real
EL8 host before relying on kernel-dependent behaviour.

## Try it without hardware (ironbird as both ends)

Run these from the repository root: the `examples/` paths are relative to it (the CCDD and header
paths inside a config are relative to the config file, so a config works from any directory).

```bash
ib -c examples/mock.toml nodes
ib -c examples/mock.toml respond --as fc          # shell 1: act as the flight computer
ib -c examples/mock.toml listen fc                # shell 2: decode telemetry
ib -c examples/mock.toml send fc MOCK_NOOP        # shell 3
ib -c examples/mock.toml send fc MOCK_SET_MODE mode=SAFE pad=0 --verbose
ib -c examples/mock.toml find mode
```

Events (shell 2 instead of `listen`; the mock reports whatever event it is asked to raise):

```bash
ib -c examples/mock.toml events --min-type info
ib -c examples/mock.toml send fc MOCK_RAISE_EVENT app=DEMO event_id=7 event_type=ERROR "message=bus voltage low"
```

`ib` is a short alias of `ironbird`. Global options: `--config/-c PATH` (or `$IRONBIRD_CONFIG`),
`--as NODE`, `--verbose/-v`. Errors are one line, `error IB-XXX-NNN: summary`, on stderr; add
`--verbose` for detail: it prints the ledger file path once at start, shows the first 64 bytes in
hex of every packet a notice is about (a received packet that fails to decode, a command that could
not be sent; a good packet in `listen`; a line that stands for several packets shows the latest),
and appends `[ledger n=N]`
to every notice that has a ledger record, `N` being the record number (field `n`) in that file
holding the full detail. Every action and error is recorded as JSON Lines in
`$XDG_STATE_HOME/ironbird/` (override with `IRONBIRD_STATE_DIR`): a command line that fails to
parse or validate leaves a short session too (the arguments, the error, no reserve and no retention
scan), and a session ends with `session.end` holding the exit code and outcome, after every other
record of it (the `ledger.*` lines that head a file are numbered when written, so their `n` can
differ from file order; read the rest by `n`). When the ledger queue is full
(by count, or by a 64 MiB estimate of its size; a flood faster than the disk) a new record is
refused and counted, and queued records are never evicted; one `ledger.dropped` record in the
ledger says how many. A packet's `raw` bytes are cut to `max_packet_bytes` when the record is
created and the full length is kept as `raw_len`. Packet and wire-error records
have a capped share of the queue so a flood of them is unlikely to crowd out actions and commands,
but capture is not guaranteed when the queue is full. A `[ledger n=N]` pointer names the record
queued for the latest occurrence; it is written unless the ledger is still stalled at exit
(`IB-LED-001`) or the process is killed first. After the ledger rotates into a second part the
pointer names the part too: `[ledger n=1234 file=<stamp>-<session>.p0003]`.

## Commands

`ib` is `ironbird`. Global options: `--config/-c PATH` (or `$IRONBIRD_CONFIG`), `--as NODE`,
`--verbose/-v`. `--help` on any command lists its options.

| Command | What it does | Section |
|---------|--------------|---------|
| `ib nodes` | List nodes, aliases and links, and check every definition file | below |
| `ib find TEXT` | Search commands and telemetry by name, MID or description | below |
| `ib send NODE CMD [name=value ...] [--sequence N] [--at T] [--repeat N] [--every D (--for D\|--until T)]` | Encode and send a command: once, at a time, N times or periodically | below |
| `ib seq show [NODE]`, `ib seq reset NODE [MID]\|--all` | Show or reset the shared sequence counts | below |
| `ib listen NODE [--where EXPR] [--record PATH]` | Decode and print incoming packets | Filtering |
| `ib events [--min-type T] [--where EXPR]` | Print only cFS events from every telemetry link | below |
| `ib respond --as NODE` | Act as a flight node: answer commands with configured telemetry | below |
| `ib record [NODE ...] [--duration S] [--count N] [--split S]` | Capture every frame into a recording | Recording |
| `ib rec info\|check FILE`, `ib rec repair IN OUT` | Summarise or verify a recording, or copy its valid prefix to a new file | Recording |
| `ib rec prune`, `ib ledger prune` | Delete old recordings or ledger sessions after confirmation | The ledger under load |
| `ib replay FILE... [--where EXPR] [--from T] [--to T] [--follow]` | Play a recording back as `listen` shows it | Replay |
| `ib export FILE... [-o OUT] [--format csv\|text\|jsonl] [--jobs N]` | Export a recording to tables, text or JSON Lines | Export |

**Fault injection** (`ib send`): `--bad-checksum`, `--length-delta N`, `--allow-count-mismatch` and
`--raw-enum` send a deliberately broken packet. The confirmation line ends with `[fault injected: ...]` naming what was
done, so a "sent" line is never mistaken for a clean send; the packet's ledger record says the same.
`--length-delta` is refused (`IB-HDR-003`, exit 2, nothing sent) when the changed value would leave
the length field's range, since it would wrap to an unrelated size. `--raw-enum` lets an integer outside
a field's CCDD `enum` through for this invocation (without it the value is refused with `IB-ENC-002`,
whose message names the flag; a CCDD field with `"allow_raw": true` accepts any value, always). The
line says `[fault injected: raw enum value mode=9]` (an array element by its index, `Entries[2]=10`;
the first three values, then `+N more`), the ledger gets a `send.fault` record with
`fault = "raw_enum"` and the field and value, and in a repeat/every run it applies to every packet
(the values are in the series' `send.plan`). The flag is a usage error (`IB-CLI-001`) when no argument
is outside its enum, so it cannot be left on by habit.

### Send modes

```bash
ib send fc MOCK_NOOP --repeat 5                       # five packets back to back
ib send fc MOCK_NOOP --at +10s                        # once, ten seconds from now
ib send fc MOCK_NOOP --at 2026-11-04T12:00:00Z        # once, at a UTC time
ib send fc MOCK_NOOP --every 250ms --for 1m           # four a second for a minute
ib send fc MOCK_NOOP --every 1s --until 2026-11-04T12:05:00Z --repeat 100   # whichever ends first
ib send fc MOCK_NOOP --at +30s --every 1ms --for 10s  # a timed burst
```

- **Times** (`--at`, `--until`) are ISO 8601 with seconds, or an offset such as `+10s`, `+1m30s`,
  `+250ms` counted from the moment `ib` started (it reads the clock once its command line is parsed,
  after interpreter start-up, typically 0.3 s after Enter). **A time with no zone is UTC**, never local
  time (`2026-11-04T12:00:00` is `...Z`); write `+02:00` for another zone. The plan line and the ledger
  show the start in UTC and say when a zone was assumed. A start in the past (or `+0s`) is refused, as
  is a start, an end or an offset more than a year ahead. **Durations** (`--every`, `--for`) are `250ms`,
  `1.5s`, `2m`, `1m30s` (units `h m s ms`, largest first, each at most once: `30s1m` and `1s1s` are
  refused, as is a bare `5`, whose unit could be anything); `--for` is at most a year.
- **Combining.** `--repeat N` alone sends N packets back to back, each as soon as the previous one
  left. `--every P` sends one per period (at least 1 ms) and needs an end: `--repeat N` (a cap),
  `--for D` (counted from the first slot) or `--until T`; with several, the first reached ends the
  series. The window is half open: `--every 1s --for 3s` sends at 0, 1 and 2 s. `--at` delays the
  start of any of these. Refused with `IB-CLI-001` (exit 2), before anything is opened or sent:
  `--every` with no end, `--for`/`--until` without `--every`, `--for` with `--until`, `--repeat 1` with
  `--every`, a window not longer than the period (one packet at most), an end not after the start, more
  than 100,000,000 packets. A bad argument is refused up front too, not when a scheduled start arrives.
- **The start.** The link is opened first, then the series starts. With `--at`, the start and the window
  are fixed by the clock before the open: a link that takes longer to open than the time left makes the
  first slots late, and they are skipped and counted on T's grid (with no `--every`, the packet goes late
  and the summary says by how much); the plan line names the miss and the open time, and a window that
  passed entirely during the open is refused (`IB-CLI-001`, nothing sent). With no `--at` the series
  starts 20 ms after the link is open, so the first packet is built ahead of its slot; a `--until` window
  shrinks by the open time, and one left no longer than the period is refused the same way.
- **Timing.** One process, one open link and one codec serve the whole series. Deadlines are absolute
  points on the monotonic clock (`start + k * period`), so nothing drifts; a wall-clock `--at` is
  followed through clock steps until the last second before it, and a `--until` end is fixed on the
  monotonic clock when the series starts (a clock step during the series is not followed). The packets
  are sent by a dedicated **pacer thread**: it sleeps to each deadline (`clock_nanosleep` on the
  monotonic clock, with its timer slack lowered to 1 us by `prctl(PR_SET_TIMERSLACK)`, which needs no
  privilege) and hands the packet to the socket itself, so the event loop's work never delays the wait or
  the send. (The thread still shares the interpreter lock with the loop and the other helper threads:
  coming out of its sleep it waits for the lock while another thread runs Python code, by default up to
  5 ms, half a slot at 10 ms. For the life of a series the switch interval is lowered to 0.2 ms and then
  restored (series that overlap in one process share the lowering: the last one restores it); with a helper thread running 8 ms Python bursts against a 10 ms period, that took skipped
  slots from 61-68 of 300 to 1-5, and from 808 of 2000 to about 100 for a 1 ms period against 3 ms
  bursts. It bounds the wait, it does not remove it, and the lateness the series reports includes any
  that is left.) The loop builds the packets ahead (no earlier than 20 ms before their slots, each fully
  encoded with its own count, and only for slots that can still be served) and handles what the thread
  reports. Nothing spins by default. Measured on a busy
  4-core host (load about 4.5), by the receiver's kernel timestamps: `--every 1ms` puts packets on the
  wire with a median jitter of 23 us (99th percentile 170 us) at 26% of a core, where the spinning
  pacer this replaced showed 185 us (360 us) at 100%; at 10 ms the series costs 6% of a core (12%
  before), at 100 ms 3% (3%). A period under `[send] spin_below_us` (0, off, by default) ends each
  wait with a 75 us spin, which absorbs the thread's wake-up latency (at 1 ms: median 7 us, 99th
  percentile 110 us, 30% of a core); the wait for an `--at` start always ends that way. A UDP link is sent
  on from the thread
  (its own duplicate of the socket); a serial link is handed each packet through the event loop, which
  adds that loop's latency to it. A slot whose packet is not built in time (a loop stalled for 20 ms)
  is skipped and counted as `starved` (consecutive ones as one). A header time field (`time_seconds`, `time_subseconds`)
  carries the packet's slot time (in a burst, the time it was built, at most a few packets ahead).
- **Overruns skip, they do not catch up.** A slot whose send cannot start within half a period of its
  deadline (a slow link, a stalled host) is skipped and counted, and the series carries on at the slot
  nearest to now. Catching up would send the missed packets back to back, loading a slow link or
  vehicle further and putting packets at times nobody asked for. Consecutive sends therefore start at
  least half a period apart. A skipped slot does not count toward `--repeat` (N packets are sent) but is
  lost from a `--for`/`--until` window. A packet whose header carries its slot's time is discarded with
  its slot (its count goes unused, which its ledger record says); any other is sent in the next slot,
  so this process's counts on the wire stay consecutive. The summary says how many slots were skipped.
- **Lateness** is the time from a slot's deadline to the return of the send call that handed its
  packet to the kernel, measured in the pacer thread; the summary gives the maximum and mean (and, for
  `--at`, how late the first packet left), the ledger the same.
- **Output.** One line announces the plan (stderr). A series of at most 2 packets per second (or at most
  10 back to back) prints a line per packet (with `-v`, the hex); a faster one prints a `progress:` line
  on stderr every 5 s, so a 1 kHz series does not flood the terminal, and under `-v` also a sample of its
  packets (with the hex), at most 2 a second. The run
  ends with `complete: sent N of M ..., skipped S, lateness max ... mean ...` on stdout. The series
  exits 0 however many slots it skipped; a script that needs the cadence reads `skipped` in
  `send.outcome`.
- **A full send buffer** (a burst on a slow or shaped link) is waited out, up to 2 s, before the send
  counts as failed (`IB-TX-002`, which says it waited and to slow the series or check the link).
- **Errors.** A send that fails (`IB-TX-002`, a closed port, a ledger that refuses commands) **stops the
  series** with its coded error, exit 1, after the summary: a link that failed once will fail again, and a
  series with holes in it is harder to read than one that stopped. A UDP refusal (nothing listening) is
  reported by the OS after the send returned, one round trip later; in a series it is never cleared by
  the next send: the next send fails with it, the loop checks for one within 50 ms of every send, and
  once more 50 ms after the last, and any of these stops the series with `IB-TX-002` ("an earlier packet
  of the series was refused").
- **Signals.** Ctrl-C, SIGTERM and SIGHUP stop the series (the pacer thread is stopped and joined
  first, so the count sent is exact), print the summary and exit 128+n. Waiting for `--at` is
  interrupted at once, with nothing sent. A signal that arrives after the series ended (while the
  session closes) still reports how many were sent: the notice and the `cli.signal` record carry the
  series' count (`series_sent`, `series_planned`, `series_outcome`). A send through the event loop
  (serial) is cancelled by the stop; a packet with only its head on the line then counts as sent, its
  `tx.command` carries `cut: true`, and if the line does not take the rest, the `IB-TX-002` torn-packet
  error names it by command and sequence count. If a send cannot be stopped (the thread does not finish
  within 5 s), the pacer thread is abandoned with a coded `IB-TX-002` to the ledger and the
  console, the packet in flight is ledgered as `unconfirmed` and counted so in `send.outcome` (whether it
  left is unknown), and a failure the abandoned thread reports later is ledgered when it comes.
  A thread that cannot be started is `IB-SYS-001`.
- **Ledger.** `send.plan` (mode, start and end in UTC, period, count, the arguments, whether a zone was
  assumed, how long the link took to open), `send.fault` once for the faults the packets inject (raw enum
  values, count or length fields that disagree with the data, as for a single send), then the packets: the first 600 each get their own
  `tx.command` (as a single `send`'s, the arguments not repeated); after them, packets are counted into
  one `tx.command.window` record per 10 s (packets, bytes, results, first and last time and sequence),
  so a 1 kHz series for a day does not fill the ledger's disk (a window's first and last times are the
  times its packets were sent); a packet whose send failed or whose fate is unknown always gets its own
  record. `send.outcome` comes last (`complete`, `interrupted` or `failed`, with sent, planned,
  skipped, starved, discarded, unsent, unconfirmed, overruns, maximum and mean lateness, the `--at` start lateness,
  the longest send, elapsed time, the first and last sequence count sent, exact totals by result, and
  how the pacer ran: `timer_slack_ns`, or `timer_slack_error` when the slack could not be lowered),
  however the series ends.

**Sequence counts** (`ib send`, `ib respond`): the CCSDS sequence count of the packets ironbird
builds is shared by every ironbird process and kept between runs, per target node and message ID, in
the state directory (`IRONBIRD_STATE_DIR`, else `$XDG_STATE_HOME/ironbird`). Two `ib send` runs send
`seq 0` and `seq 1`, two concurrent `ib send` loops on one MID together send 0, 1, 2, ... with no gaps,
and the counts wrap at the width of the header profile's sequence field.

- How: a small table, `sequence-live`, holds the next count of each stream; every count is taken under a
  file lock in microseconds, so counts are exact and in take order across processes. Over UDP a single send
  (and a responder's reply) holds the lock until the packet is handed to the kernel, so those packets are
  handed to the kernel in count order (what a network does to them after that, on a multi-queue NIC for one,
  is not ours); a series reserves its counts ahead of its packets (below), so its packets are in count order
  only within their own process. Over serial the lock is released once the count is taken (a serial device is
  one process's), so the order is exact per process. `sequence-state.json` holds a synced ceiling one *step*
  ahead of the next count: 64 counts for a single send or a responder, and for a series about four seconds
  of its rate (up to 4096, which a burst uses, and no more than the packets it plans, never under 64), raised in
  the background once half of it is left (or a second of its rate, if more), so that a series syncs every few
  seconds, not every few dozen packets, and has about two seconds in hand when a raise starts (a slow disk
  does not starve it). A crashed process loses nothing, and a power loss skips at most one step of a stream (a
  gap of up to 64 counts, or 4096 for a series of 1000 packets a second or more or a long burst), never repeating a count.
- `ib send NODE CMD --sequence N` sends that one packet with count `N` (decimal or `0x`; it must fit
  the sequence field, and the profile must have one, else `IB-ENC-002`, exit 2, nothing sent) and
  continues from it: the next send, from any process, is `N+1`. In a series (`--repeat`, `--every`,
  `--at`) it is the first packet's count and the rest go on from it.
- A series reserves the counts of its packets a few at a time (about 20 ms of its rate, 20 at a 1 ms
  period, at most 32, which a burst uses) when it builds them (up to 20 ms before their slots), on the
  event loop and without waiting when it can: the same file lock and slot as a single send, held for
  microseconds and released at once. When a take would wait (a ceiling to raise, another process holding
  the lock) a task takes it and the slot is built when it is there; a slot whose packet is still missing
  at its deadline is skipped like any other. The pacer thread never takes a count. A series gets
  ready in two phases so that its first packet is not held up by a sync: at launch it opens the state and
  raises the ceiling, and 2 s before a start that is further away (at once for a nearer one) it seats
  `--sequence` and takes its first counts. A busy or failing state at launch is not fatal for a start more
  than 2 s away, since that phase is an optimization: it is ledgered as a warning (and shown) and the
  second phase tries again; a failure then is the coded error (`IB-SEQ-005`, `IB-SEQ-006`), exit 1, before
  anything is sent. The counts are never taken hours ahead, which every send meanwhile would pass. So a series continues the count of the sends
  before it and the next send continues the series. Two processes sending on one stream, series or not,
  get unique counts, but only within one process do the packets reach the kernel in count order (as with
  two processes on one serial line): their packets interleave on the wire, each process's in its own count
  order, and a single send's count can reach the kernel before a series' lower one: by up to the batch plus the
  20 ms build-ahead (about 40 ms at a 1 ms period, 30 ms at 10 ms), and by up to 2 s for the counts the
  series took ahead of its start. A count
  reserved or built and not sent (skipped, unsent, unconfirmed, a timed packet whose slot was skipped, or
  left over when the series ends or is interrupted) is spent, so the stream shows a gap there; the ledger
  record of a built packet says so. An interrupted series at 1 ms leaves a gap of up to about 40 counts
  (what it had reserved and built ahead), on top of the power-loss bound above; each Ctrl-C costs that.
  `ib seq reset` is seen by a series at its next reservation, so up to those same 40 or so of its packets
  (the first ones, up to 2 s old, for a series that has not started) can still go out with the old counts
  before it restarts at 0; a single send sees a reset at once.
- `ib seq show [NODE]` lists the value the next packet of each stream carries (`-v` adds the unreduced count
  and the stored ceiling); it only reads, so an invalid file is left as it is for you to inspect.
  `ib seq reset NODE MID` forgets one stream, `ib seq reset NODE` all streams of a node, `ib seq reset --all`
  everything, so the next send starts at 0 again (for example after the flight computer reboots), in a running
  `ib respond` too. `MID` is a number or a message name. Nothing is sent, the reset is ledgered, and bare
  `ib seq reset` is a usage error (exit 2) so nothing is wiped by accident.
- The files are treated like any input from outside. An invalid `sequence-state.json` is `warning
  IB-SEQ-001`: the next send moves it aside to `sequence-state.json.invalid` and rebuilds it from the live
  table. A damaged or foreign `sequence-live`, or one from before a reboot, is `warning IB-SEQ-004` and is
  rebuilt from the stored ceilings. Keep one state directory per host: a table written by another host is
  rebuilt each time (counts stay unique, with gaps of up to a step: 64, or 4096 for a fast series). A `sequence-state.json` that is gone, or older
  than the table beside it, is brought up to the table; one that is refused only because it is a hard link or
  another user's file still counts as a floor, so a stray copy can make counts skip but never repeat.
- A state directory that cannot hold the counts at all (read-only, full, no file locks) is one `warning
  IB-SEQ-002` per process. The process then counts in memory, above every stored count it can still read in the
  directory (it starts at 0 only when nothing is readable), and its own counts are not kept, so two processes
  in that state repeat each other. Once counting from the files, a count that cannot be taken (a lock held for
  over 10 s by a stopped process or a hung disk, a worker that does not answer in that time, a write error)
  fails the send with `IB-SEQ-006` and nothing is sent: a count is never repeated to keep going.
  Up to 4096 streams keep counts; another one is refused with `IB-SEQ-005` (reset the ones no longer used).

## The ledger under load, a full disk, and retention

The ledger writes through one writer thread, so a slow or hung disk never blocks capture.

- **Tiers.** Records are *essential* (your actions, commands, state changes: never sampled or
  capped), *evidence* (what the wire drives: malformed packets, wire-error records, a
  responder's received commands) or *events* (received cFS events). Evidence is sampled per code,
  MID and stream in 10 s windows (the first eight kept in full, then one a second, the rest
  summarised in one `...summary` record; every occurrence is counted) and raw bytes are limited
  to 256 KiB/s. Events and evidence each have an hourly allowance that grows with the run time
  (`[ledger] event_bytes_per_hour` 160 MiB, `evidence_bytes_per_hour` 32 MiB, never less than one
  hour's worth): above it a tier is *counted only* (`IB-LED-003`, one line per 10 minutes,
  `ledger.tier_gap` marks the gap) and resumes when it is back under. Telemetry belongs in
  recordings, not the ledger.
- **Rotation.** At `max_file_bytes` (32 MiB) the ledger continues in `<stamp>-<session>.pNNNN.jsonl`,
  each part opening with a `ledger.part` record naming the previous one. If the next names are
  taken it keeps writing the current part (`IB-LED-010`).
- **Disk full.** Long commands (`listen`, `events`, `respond`, `record`) preallocate a 32 MiB
  essential reserve (`<stamp>-<session>.r0001.reserve`) on ext4, XFS or tmpfs. When a write fails
  with ENOSPC or EDQUOT the ledger continues in the reserve (`IB-LED-005`), events and evidence
  are counted only, and essential records, commands included, are still written. On any other
  file system no reserve is created (`IB-LED-006`) and a full disk stalls the ledger at once.
- **Stalled ledger.** When an essential record cannot be written (reserve used up, I/O error, a
  write that hangs for 5 s) the ledger *stalls*: records stay queued and it retries every 5 s
  (`IB-LED-001`; resuming is `IB-LED-007`). Commands are still sent by default
  (`[ledger] on_full = "continue"`): each is reported as `warning IB-LED-004: NOOP sent to fc but
  not logged (...)`, a short command like `ib send` prints one such line at exit, and the process
  exits **6** if a transmission's record was never written or may have been lost to a deferred
  sync error. `on_full = "refuse_commands"` refuses them instead (exit 1, nothing sent).
- **Locks.** Every session holds `flock` on its first part for its life, which is how other
  processes tell a live session from a dead one. Where locks are unsupported (some NFS and FUSE
  mounts) the session runs unlocked and says so (`IB-LED-009`); keep the state and recording
  directories on a local file system, or prune only from the host that writes them. Without a
  lock, a session is told apart from a dead one only by how recently its files changed (it
  touches its file every minute while idle): a clock stepped forward by more than ten minutes,
  or a host suspended for longer, can make a live unlocked session look idle, and a prune may
  then propose it. A clock stepped backward leaves future file times, which count as live until
  the clock catches up. Where this matters, do not prune while such a session runs.
- **Retention only warns.** ironbird never deletes a ledger part, a reserve or a recording on its
  own. `IB-RET-001` says that sessions older than `[retention] max_age` (7d) exist, `IB-RET-002`
  that ledgers plus recordings are past, or projected past, `max_total_bytes` (8GiB), `IB-RET-004`
  that a scan was partial or a reserve could not be recovered. Warnings are shown at most once per
  `warn_interval` (24h) per code and directory across processes. A crashed session's leftover
  reserve is cut at its last complete record and renamed to the next part (or, if damaged,
  salvaged and the original kept as `*.reserve.damaged`); it is never deleted. Long sessions and
  `prune` do this recovery; a short command only warns.
- **Pruning** is explicit: `ib ledger prune` and `ib rec prune [--older-than AGE] [--until-under SIZE]
  [--keep N] [--dry-run] [--yes] [--format line|json]` list exactly what they would delete and ask
  `delete 14 sessions (310 MiB)? [y/N]` (only `y` or `yes` confirms; without a terminal pass
  `--yes`). They never touch a live session (one that holds its lock, or whose newest file changed in the last
  10 minutes, so a command that finished a moment ago is still listed as `protected: live`), one
  among the `keep_recent` (10) most recent, a
  short session that ran inside a protected long one, an incomplete or hard-linked one, or a
  ledger whose recording is still present. Flags use the config grammars (sizes `64MiB`, ages `7d`).
  Stage 1 processes still running after an upgrade take no locks and write no heartbeat: end them
  before the first prune.

```toml
[ledger]    # all optional; sizes are bytes or "64MiB", durations "10min"
event_bytes_per_hour = "160MiB"        # or exactly "unlimited"
evidence_bytes_per_hour = "32MiB"      # "unlimited" lets a garbage flood fill the disk (IB-LED-008)
evidence_raw_bytes_per_second = "256KiB"
essential_reserve_bytes = "32MiB"
max_file_bytes = "32MiB"
on_full = "continue"                   # or "refuse_commands"

[retention]
max_age = "7d"                         # or "unlimited": no age warning
max_total_bytes = "8GiB"               # or "unlimited": no size warning
keep_recent = 10
warn_interval = "24h"
scan_interval = "10min"
```

## Recording

`ib record [NODE ...] [--link L] [-o PATH] [--duration S] [--count N] [--split 1GiB|1h] [--quiet]`
captures every frame of all (or the selected) links of the acting node into an `.ibrec`
recording, decoding nothing beyond the ingest check (a status line goes to stderr every 5 s).
`--record PATH` on `listen`, `events` and `respond` records the same links while they run
(`--record auto` picks the default location and name); `respond` also records the replies it sends.
Commands sent by a separate `ib send` are in the ledger, not in the recording.

```bash
ib record -o /data/run1.ibrec --duration 600       # or: ib listen fc --record /data/run1.ibrec
ib rec info /data/run1.ibrec [--format json]       # session, streams, per-MID counts, gaps, clean/torn
ib rec check /data/run1.ibrec [--strict]           # every CRC and rule; exit 1 on damage
ib rec repair /data/run1.ibrec /data/run1.fixed.ibrec [--force]
```

- **Where.** `-o PATH` (an existing directory gets the default name inside it), else
  `[recording] dir`, `$IRONBIRD_RECORD_DIR`, `$XDG_DATA_HOME/ironbird/recordings`,
  `~/.local/share/ironbird/recordings`; the name is `<UTC stamp>-<session>.ibrec`. The path is
  printed and ledgered at start. A recording is created `O_EXCL` (mode 0600, directory 0700) and
  never overwritten or deleted by ironbird (`IB-REC-001` if it exists).
- **Durability.** The file survives a crash from the first frame on, `fdatasync` runs once per
  chunk (1 MiB or 1 s): a power loss loses about a second, `kill -9` the last 250 ms, a clean stop
  or a signal nothing. A write failure (`IB-REC-002`) stops the recorder and the capture goes on;
  the command exits 1 at the end (`ib record` at once). If the disk is slower than the traffic,
  buffered bytes are capped (`max_buffer_bytes`); frames past it are dropped, `IB-REC-003` says
  so, and a GAP record in the file says which. Frames the kernel dropped are GAP records too.
- **What is in it.** Raw frames of both directions (sequence, UTC ns time, stream, peer, MID,
  flags, bytes), chunk summaries (time and MID counts), a META record (session, host, user,
  command line, config hash) and, unless `embed_definitions = false`, the CCDD and header profiles
  of the nodes it decodes with. **A recording is as sensitive as those definition files and the
  traffic: share it accordingly.**
- **Damage.** A recording that ends in an incomplete record (a crash) is a *torn tail*: warning
  `IB-REC-007`, everything before it is readable. Damage followed by valid records is mid-file
  damage (`IB-REC-006`). `ib rec repair IN OUT` writes the valid prefix plus a fresh index and
  trailer to a new file and never modifies `IN`; it exits 5 if frames after mid-file damage were
  left out, and says so (`IB-REC-013`, with the `ib replay --skip-damage` command that reads them; a
  `repair` that left valid frames behind is reported as a partial repair, not as success; damage with
  no valid frame after it also exits 5, since data inside it is gone). A
  recording whose closing records were cut short is a torn tail to `check`, `repair` and `replay`
  alike. `ib rec info` reads the trailer, index and chunk summaries, not frames (a missing or
  bad index falls back to a full read, `IB-REC-008`), so for a closed file it says the contents
  are not verified; `ib rec check` reads everything. A recording file that cannot be opened or
  read at all (missing, no permission, not a regular file) is `IB-REC-014`; one that opens but is
  not a recording is `IB-REC-004`.
- **Config.** `[recording]`: `dir`, `fsync = "chunk" | "always" | "never"`,
  `max_buffer_bytes` (default 256 MiB, 1 MiB to 64 GiB), `min_free_bytes` (default 1 GiB, 0 to 1 PiB:
  recording refuses to start below it, `IB-REC-010`), `embed_definitions` (default true). Both sizes take
  bytes or a string such as `"64MiB"`, like the `[ledger]` and `[retention]` sizes. `ib record` warns (`IB-REC-010`)
  when the disk would fill within 10 minutes.
- **Splitting.** `--split 1GiB` or `--split 1h` starts `NAME.p0002.ibrec`, ... each a complete file
  naming the session, its part number and the previous part's last sequence number; part 1 stays
  open and locked until the session ends. A part can be about 1% over a size limit: the embedded
  definitions at its start do not count towards it. The closing line names how many parts there are.

## Replay

`ib replay FILE... [--where EXPR] [--from T] [--to T] [--speed X] [--follow] [--follow-idle S]
[--format line|json|hex] [--defs recording|config] [--skip-damage] [--count N]` reads a recording
and prints what `ib listen` would have printed for it, plus what `listen` hides. It needs no
configuration and sends nothing anywhere (replay to the wire is a later stage).

```bash
ib replay /data/run1.ibrec                                    # every frame, as fast as possible
ib replay run1.ibrec --where 'msg == SAMPLE_APP_HK and CommandCounter > 0' --format json
ib replay run1.ibrec --from +90s --to +2m --speed 1           # that minute, at the recorded pace
ib replay run1.ibrec --where 'status != ok'                   # malformed, unknown and garbage frames
ib replay run1.ibrec --follow                                 # a recording still being written
```

- **Definitions.** A recording decodes with the CCDD and header profiles it embeds (decision D1), so
  it still decodes after the CCDD changes. They are loaded through the same strict loaders as files
  on disk (labelled `FILE#ccdd/<node>` in errors; the `python:` header escape hatch is refused) with
  the recording's own packet cap, and each must match the digest its META names. One that cannot be
  used, or that the recording does not carry (`embed_definitions = false`), is `IB-REC-009` (exit 1)
  with the way out: `--defs config` decodes with the current configuration's files (`-c PATH`),
  and `--format hex` needs no definitions at all. When a configuration is found and its files differ
  from the embedded ones, one `info IB-REC-009` line says so; the recording's still win.
- **What is shown.** Every frame of both directions, in order, inside the range and the filter. A
  decoded frame prints exactly as `listen` prints it (`--format line`) or as the same JSON record
  (`--format json`). A frame that does not decode is printed flagged instead of being dropped:
  `MALFORMED`, `UNKNOWN` (a MID or function code the CCDD lacks) or `GARBAGE` (serial bytes skipped
  while resynchronising), with the error code, the failing byte in brackets, the frame number
  (`frame=`, the recording's `seq`), its flags (`truncated`, `stale`) and its bytes in hex (the first
  256 bytes; JSON carries 1024 and a `status` key that decoded records lack). `--format hex` dumps
  every frame's bytes without decoding. `--where` is the `listen` filter language compiled against
  the recording's definitions, so `status == malformed` selects what `listen` cannot show.
- **Ranges.** `--from` and `--to` take ISO 8601 with `Z` or an offset (`2026-10-30T12:00:00Z`) or
  `+90s`, `+1m30s`, `+250ms` from the first frame; the range is half open (`from <= time < to`) on
  the frames' receive times. `--from` must be earlier than `--to` (`IB-CLI-001`, also when one is an
  offset and one a time, once the first frame is known). A `+offset` counts from the first frame
  actually read, after any damage that `--skip-damage` goes past. Where the file has a usable
  index, chunks outside the range or without a message the filter can match are skipped from their
  summaries: the summary line says how many were skipped unchecked, and damage inside a skipped
  chunk is not seen (its GAP records are still counted when they overlap the range). A missing or
  bad index falls back to reading every record (`info IB-REC-008`).
- **Pace.** `--speed 0` (default) runs as fast as possible; `--speed 1` follows the recorded time
  between frames, `--speed 2` twice as fast. Each backward step of the recorded clock between two
  frames counts as zero time (the frames after it keep their own spacing); a forward step is not
  shortened, so an hour of recorded silence is an hour.
- **Split recordings.** Part 1 of a split recording plays all its parts in order; several files
  play as given (same session, ascending part numbers, else `IB-CLI-001`). A part that is missing
  is `IB-REC-006` and exit 5 (not when `--count` ended the run first); the parts that exist after
  it still play.
- **Damage.** A torn tail, or a recording that was never closed, is a warning (`IB-REC-007`) after
  everything before it was replayed (exit 0); a recording a recorder still holds open is not called
  torn. Mid-file damage is `IB-REC-006` with its offset and span: replay stops there (exit 5), or
  with `--skip-damage` goes on at the next valid record (still exit 5; the lost frames show as a
  sequence gap). Damage that took the embedded definitions leaves nothing to decode with: with
  `--skip-damage` replay still prints the frames, undecoded (hex), with one `IB-REC-009` line that
  says why (exit 5); `--defs config` decodes them with the configuration's files, with an info line
  that names the file. Damage to a frame is not damage to the definitions, and a recording made
  with `embed_definitions = false` is never said to have lost them. The end-of-run summary on stderr counts frames read, in range, shown, malformed,
  unknown and garbage, skipped chunks, GAP records (and the frames they say were lost) and damage.
- **Following.** `--follow` keeps reading a recording that is being written: at the end of the file
  it polls every 100 ms, treats a partly written last record as pending, and ends at the trailer
  (next part of a split recording first) or on a signal. A recorder that died would keep it waiting
  for ever, so when nothing new has arrived it probes the recorder's file lock
  (`flock(LOCK_SH | LOCK_NB)` on part 1, held until the session ends or the process dies): granted
  means the recorder is gone, the end of the file is read once more, and a partial record is a torn
  tail. Following a later part (`run.p0003.ibrec`) probes part 1's lock all the same, and a part that
  appears while following must belong to the same session. On a file system without usable locks
  (some NFS mounts) `--follow` needs `--follow-idle S`, which ends after S seconds without growth
  (the recorder may still be alive then, so the file is not called unclosed); a recorder that ran
  unlocked looks dead to the probe.
- **Output.** Replay blocks rather than drops: when the reader of stdout is slow, replay waits for
  room and loses no line, where `ib listen` has to keep up with the wire and drops lines with
  `IB-OUT-001` instead. A reader that goes away (`| head`) ends replay quietly (exit 0); stdout
  closed from the start (`>&-`) or failing is exit 4. "Shown" (in the summary and for `--count N`,
  which stops after N frames are shown) means accepted by the output queue; a reader that leaves
  at once may not have been handed the last of them. The ledger records the start (files, options) and the end (counts, how it
  ended); malformed frames are not ledgered one by one, the recording is their evidence.

## Export

`ib export FILE... [-o OUT] [--format csv|text|jsonl] [--message NAME ...] [--where EXPR]
[--from T] [--to T] [--header-fields] [--raw-enums] [--defs recording|config] [--skip-damage]
[--force] [--jobs N]` writes a recording to files other tools read. It decodes exactly as
`ib replay` does (same definitions, same `--where`, `--from`/`--to` and `--skip-damage`), needs no
configuration and sends nothing.

```bash
ib export run1.ibrec -o run1-csv                               # a directory: one CSV per message
ib export run1.ibrec --message SAMPLE_APP_HK -o hk.csv         # one message: one file
ib export run1.ibrec --message SAMPLE_APP_HK > hk.csv          # ... or to stdout
ib export run1.ibrec --where 'event.type >= error' --format jsonl -o errors.jsonl
ib export run1.ibrec --format text --from +90s --to +2m -o minute.txt
```

- **CSV tables.** The columns differ by message, so each message has its own table:
  `rx_time_utc` (ISO 8601, microseconds), `rx_time_ns`, `seq` (the recording's frame number),
  `node`, `link`, `mid` (hex), the header fields as `hdr.<name>` with `--header-fields`, then the
  payload fields in CCDD order (a payload field called like a fixed column is `<MESSAGE>.<field>`).
  Numbers are numbers (floats in the shortest form that round-trips, `inf`/`nan` as text);
  enum fields are their label (`--raw-enums`: the number; a value the enum lacks is its number);
  `char` fields are text; `bytes` fields are hex with a `0x` prefix (`0x00123456`; so is the `hex`
  of `malformed.csv`), which keeps a spreadsheet from reading `00123456` as the number 123456 or
  `1e300000` as a number at all. `text` and `jsonl` keep exactly what `ib replay` prints. Lines end
  in LF and cells are quoted as RFC 4180 says.
- **JSON.** `--format jsonl` (and `replay --format json`) write every field as a JSON value of its
  type, except that a float that is NaN or an infinity is the string `"nan"`, `"inf"` or `"-inf"`,
  so such a field is a string in one record and a number in the next; consumers that need one type
  must handle both. 64-bit integers are JSON numbers: exact in the file, rounded by readers that
  use doubles (JavaScript, `jq` before 1.7) above 2^53.
- **Spreadsheets reinterpret numbers.** A CSV carries no types, and Excel or LibreOffice guess: a
  number with more than 15 significant digits (a `uint64`, a nanosecond time such as `rx_time_ns`)
  is rounded to 15 and shown as `1.7E+18`, a text of digits keeps no leading zeros, and `1e30` is a
  number. The file is exact; the application's guess is not. When the values matter, import the
  columns as text (Excel: Data > From Text/CSV, set the column type to Text; LibreOffice: the
  import dialog's column type "Text"), or read the CSV with a tool that keeps types.
- **Default format.** Without `--format`, a bare `ib export FILE` prints the `ib replay` lines to
  stdout; CSV is the default wherever it has a place to go: `-o`, one `--message`, `--header-fields`
  or `--raw-enums`. `-o NAME.csv` for several tables is refused rather than made into a directory
  called `NAME.csv`.
- **Which files.** One `--message` is a single table, written to `-o FILE` or to stdout. Several
  `--message`s, or none, make a directory (`-o DIR`, required) with `<MESSAGE>.csv` for each message
  that occurs and `malformed.csv` for every frame that did not decode (`seq`, time, `node`, `link`,
  `dir`, `mid`, `status`, `code`, `offset`, `reason`, `len`, `orig_len`, `flags`, and all of the
  frame's bytes as `hex`), so the evidence is exported with the data. A single-file CSV has no place
  for frames that did not decode: they are counted in a warning, never dropped silently. A message
  that two nodes define with different layouts gets `<MESSAGE>.2.csv` for the second; a message
  called `malformed` is `malformed.1.csv`. A single table (one `--message`, to a file or stdout)
  cannot hold two layouts: when the recording's nodes define that message differently the export is
  refused (`IB-CLI-001`) before any row is written, unless a `--where` that pins the node (`node ==
  fc`, `node in [...]`, `node != gc`) leaves one layout. `--format text` and `jsonl` are one file or stdout, with
  the lines and records `ib replay` prints (frames that did not decode flagged, as replay shows them).
- **Strings are untrusted.** Every string cell (names, enum labels, `char` text, hex, the reason of a
  malformed frame) has its control characters and escape sequences escaped, so a newline or an
  escape sequence from a packet cannot add a line or drive a terminal, and a cell that starts with
  `=`, `+`, `-`, `@` (or their fullwidth forms), a tab or a carriage return gets a leading `'`, so a
  spreadsheet does not read it as a formula; leading spaces do not hide the lead (importers trim
  them), so ` =1+1` is prefixed too. Numbers are never touched.
- **The output is written whole or not at all.** The data goes to `.<name>.<16 hex>.tmp` beside OUT
  (a directory of the same form for a CSV directory), is synced, and is renamed to OUT without
  replacing anything; a failure, a signal or a full disk removes the temporary file and leaves
  nothing. An existing OUT is refused (`IB-EXP-002`) unless `--force` replaces a regular file of
  yours (not one another process holds locked, not a directory or a symbolic link); a CSV directory
  is never replaced, `--force` or not. "Holds locked" means an advisory `flock` (what `ib record`
  and the other ironbird tools take): a program that writes the file without locking it, or locks it
  with POSIX `fcntl` locks, is not detected, so `--force` over a file something else is writing
  can still replace it. Two refusals no `--force` overrides: OUT is the recording
  being exported (same file, however the path is spelled, checked again just before the rename),
  and OUT is inside the state directory (which holds the ledger only) or named like a file `ib
  ledger prune` or `ib rec prune` manages (a ledger part, a reserve, a salvage temporary or a
  recording) in the recording directory, since a prune would later delete it. A write that fails is
  `IB-EXP-001`; a missing directory for OUT says so and that nothing was created. A killed export
  can leave `.<name>.<16 hex>.tmp` beside OUT: the next export of that name warns once and does not
  delete it. A directory export keeps at most as many tables open as the descriptor limit allows
  (`ulimit -n`; if the limit is still reached the error says to raise it).
- **Exit codes.** As for `replay`: 0 normal (a torn tail or a recording never closed is a warning),
  5 when the recording was damaged mid-file (the export ends there, or with `--skip-damage` goes
  past it) or a part of a split recording is missing; the output exists and holds everything read.
  1 for `IB-REC-004..009`, `IB-REC-014`, `IB-EXP-*`; 2 for usage and `IB-FLT-*`. Frames that have no
  place in a single-file CSV are left out with a warning (`IB-EXP-004`), which is not a write
  failure (`IB-EXP-001`).
- **Cost and workers.** A recording of 8 MiB or more is decoded by a pool of worker processes, one per
  core by default (the cores this process may run on, as its CPU affinity and control-group quota say,
  at most 64; `--jobs N`, or `[export] jobs` in the configuration; `--jobs 1` decodes in the calling
  process, and so does a smaller recording, since starting the workers costs about a quarter of a
  second). The file is cut into byte ranges (`[export] range_bytes`, 4MiB); each worker reads its
  range itself through the same reader as every other command, decodes it exactly as the single
  process does and sends back only the text of the rows, which the export writes in file order.
  Memory does not grow with the recording or the width of its rows: a result carries at most 8 MiB
  of row text (a worker that reaches that stops, and the export asks for the rest of the range),
  ranges are planned shorter when the rows are wide, at most two ranges per worker are in flight, and
  the rows waiting plus those expected from the ranges still running stay within 32 MiB (each worker
  always has one range): on rows of 70 KiB from 1 KiB frames the export of four workers peaks at
  62 MiB where one process peaks at 36 MiB, and runs 3.3 times faster.
  **The files and standard output are the same bytes in every format and with every option, with one
  worker or many, and so are the tally, the damage reported and the exit code**, also when the reader
  of standard output goes away (`| head`), because a range that does not hold up (damage, a
  definition that appeared late, a sequence number that goes back, a record boundary found in the
  wrong place) is read again, with the exact state, before it is used. (After a reader went away,
  the count of frames read differs, since workers read whole ranges.) A recording that is renamed
  or replaced while it is exported is read to the end from the file the export opened, in the calling
  process, as with `--jobs 1`. A recording read through the index because `--from`/`--to` or
  `--where` rule chunks out, one still being written, and a followed one are exported in the calling
  process. The workers and the export talk in a fixed binary format, never serialized objects, and
  the export trusts nothing a worker sends until it has checked it (a worker decodes untrusted
  recordings). A worker that dies (killed, out of memory), cannot start, makes no progress for
  `[export] worker_stall` (5 minutes: a worker that moves no byte and uses no CPU time, stopped
  or hung; time the export itself was suspended, as by Ctrl-Z, does not count), or sends anything but a well-formed answer
  to the range it was given is `IB-EXP-003` (the message says to run again or
  with `--jobs 1`; the cause is in the ledger), and Ctrl-C, SIGTERM or SIGHUP
  (also one sent to the whole process group) ends the export (130/143/129), terminates the workers
  and leaves nothing: they ignore SIGINT and SIGHUP, which only the export acts on, and exit by
  themselves if the export is killed. `[export] pool_min_bytes` (8MiB; `0` for always) moves the
  size from which workers are used. The ledger records the start (options, workers), the pool
  (`export.pool`: ranges, ranges read again, ranges cut short or read in the calling process, and
  `scanned`, the bytes the resync scans read, which leaves out the per-candidate chain-validation
  reads) and the end (counts per table, how it ended). Measured on the development host (4 vCPU): 62-field,
  200-byte packets as CSV, 18,100 rows/s in one process and 51,000 to 67,000 rows/s with four workers
  (the host is shared; two runs).

## Exit codes

One rule: **2 means "fix the command line or your files", 1 means "something failed while it ran"**, so
a script can tell a typo from an outage. Every exit, usage errors included, is a ledger session that
ends with a `session.end` record holding `exit` (the code) and `outcome` (`ok`, `usage`, `error`,
`count_not_reached`, `output_lost`, `input_damaged`, `unlogged` or `signal`, with `signal` named).

| Code | Meaning |
|------|---------|
| 0 | Normal end: done, `--count` reached, `--timeout` elapsed without `--count` (`ib record --duration` elapsed), or the reader of stdout went away (`\| head -1`); `ib rec check` of a recording that is clean, or only torn at its tail |
| 1 | A failure while running: transport, ledger, recording or export I/O, `IB-INT-001`; `find` with no match; `ib rec check` found mid-file damage (or, with `--strict`, a recording not closed cleanly); a recording failed to write (`IB-REC-002`) |
| 2 | The command line or a file you maintain is wrong, so the same invocation cannot succeed until it is changed: a usage error (unknown option, missing or repeated argument, a misspelled command, node or message name, a bad argument value or `--header` value, an invalid `--where`), or a configuration, CCDD or header-profile error (`IB-CLI-`, `IB-CFG-`, `IB-CCD-`, `IB-HDR-`, `IB-ENC-`, `IB-FLT-`, `IB-EVT-`) |
| 3 | `listen`, `events` or `respond` had `--count N` and `--timeout` elapsed first (one line says how many arrived) |
| 5 | The output was produced, but the input recording was damaged mid-file: `ib rec repair` left valid frames after the damage out of the copy; `ib replay` or `ib export` stopped at the damage (or, with `--skip-damage`, went past it) or a part of a split recording is missing |
| 6 | A command or reply went out but its ledger record was never written, or may have been lost to a deferred sync or close error (`IB-LED-004`). Same tier as 4 and wins over 4 and 5; an error (1, 2), 3 or a signal takes precedence. A `respond` that withheld replies under `on_full = "refuse_commands"` exits 1 |
| 4 | The command otherwise succeeded but stdout lines were lost (`IB-OUT-002`): dropped while stdout was not draining, abandoned when a signal cut the final drain short, or stdout is closed (`>&-`). An error (1, 2), 3, 5 or a signal (128+n) takes precedence. A `send` that exits 4 still went out |
| 128+n | Ended by signal n: 130 (Ctrl-C), 129 (SIGHUP), 143 (SIGTERM). The ledger is flushed first; an interrupted `send` says whether the command went out |

Output never blocks the tool while it runs: a stalled stdout (unread pipe, paused pager) drops
lines with one coalesced `IB-OUT-001` warning (the total of the lines dropped in its window) instead
of freezing signals and `--timeout`; only a recording (`--record`) still holds their data, so redirect the output to a
file when it must be complete. When the command ends normally it then waits, with no deadline, for a
slow reader to take the lines already queued (one `IB-OUT-003` warning line, also in the ledger, says so
after 2 s; a signal abandons them), so `--timeout` bounds the run, not the output: lines may keep
draining after it. `ib listen --count N | slow-consumer` is lossless only while the backlog fits
the 512 KiB output queue; beyond that the overflow is dropped while stdout is not draining, and
the command exits 4 with the counts in the `IB-OUT-002` line. Whatever was lost is
summed up in one `IB-OUT-002` line, in the ledger, and in exit code 4. Datagrams the kernel drops because the socket buffer is full are reported as
`IB-TX-004`. Memory is bounded under a flood: a datagram longer than `max_packet_bytes` is cut by
the kernel's own copy (`IB-DEC-002` reports its size on the wire), and a front-end that cannot keep
up holds at most 32 MiB of received frames; those it was not shown are reported as `IB-ENG-001`
(a recorder sees them regardless). A socket read that fails is reported as `IB-TX-003`; one that
cannot recover ends the command with that error. If the kernel grants a smaller receive buffer than requested, `IB-TX-005` is shown as a
warning (once per session; capture continues and exit codes are unchanged): ask an admin to
raise `net.core.rmem_max` (`sysctl -w net.core.rmem_max=...`).

The ledger directory is an absolute `$IRONBIRD_STATE_DIR` (a relative one is refused), else an absolute `$XDG_STATE_HOME/ironbird`,
else `~/.local/state/ironbird`. `send` and `respond` refuse to run (`IB-LED-002`, "nothing sent")
when the state directory is unusable; a command that only reads goes on and warns that the run is
not logged (`warning IB-LED-002`, exit 0). Unusable means: a relative path, no home, no permission, a read-only file
system, a path through a file. When the directory is usable but the disk or the system fails
(disk or quota full, I/O error, out of descriptors, a hung file server), they send and warn
(`IB-LED-004`, exit 6 if the record is never written) under the default `on_full = "continue"`,
or refuse (exit 1) under `on_full = "refuse_commands"`.

### Error lines

Every failure is one line: `error|warning|info IB-XXX-NNN: what failed and what to do`. The label
follows the outcome: `error` for what stops the work or the command, `warning` for what the run
survives (a dropped line, a link that is down and retried, a filter part that matches nothing),
`info` for state (a link back, an index rebuilt). A fatal error that has more to say ends in
`(more: -v)`; `--verbose` and the ledger hold the full detail. A line that stands for repeats
carries the total, not the latest figure: `serial /dev/ttyUSB0: 140 byte(s) of noise skipped ...
(x5 in 4 s)`; occurrences of further problems past five per code and window are folded into one
line with their count, shown when the window closes, and all of them are in the ledger.
Configuration errors give the file, the key and the value that was written (`ledger.max_file_bytes: '1GB' is not a size; write '1GiB'`) and
name the nearest known key for an unknown one.

Codes added by the error-message pass: `IB-TX-009` (link restored; `IB-TX-008` is only "lost"),
`IB-REC-013` (valid frames after damage exist only in the original; warning), `IB-REC-014` (a
recording file that cannot be opened or read; `IB-REC-004` is only "not a recording"), `IB-EXP-004`
(frames left out of an export; warning; `IB-EXP-001` is only a write failure). `IB-TX-006` is only
"locked by another process": two links naming one device is `IB-CFG-005`.

## Serial links

A link with `transport = "serial"` carries both directions over one device (a UART, or a USB
adapter such as `/dev/serial/by-id/usb-FTDI_...`). You need access to the device (usually the
`dialout` group); ironbird never needs root. `examples/cfs-serial.toml` is a full example.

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

| Key | Values |
|-----|--------|
| `serial.device` | absolute path, required |
| `serial.baud` | 50 to 12000000, required |
| `serial.data_bits` | 5, 6, 7, 8 (default 8) |
| `serial.parity` | `none` (default), `even`, `odd`, `mark`, `space` |
| `serial.stop_bits` | 1 (default), 1.5, 2 (Linux sends 2 for 1.5) |
| `serial.flow` | `none` (default), `rtscts`, `xonxoff` |
| `framing.kind` | `header_length` (the only one): the header profile's length field cuts the stream |
| `framing.sync` | hex marker of up to 8 bytes that precedes every packet (consumed, not recorded); default none |
| `framing.max_idle_ms` | 1 to 10000 (default 50): silence after which a pending packet is settled; at least 4 character times at the baud rate (the default is raised for a slow line, a smaller value in the file is refused) |
| `framing.require_known_mid` | default `true`: the CCDD bounds what a header may claim. A length above 1.25 times the largest packet the CCDD defines for this end (telemetry or commands) is not a packet header, so a false header cannot swallow the real packets behind it; a MID the CCDD lacks, or a size it disagrees with, is still framed (a packet that grew a little is not lost) and the decode reports it (`IB-DEC-006`, `IB-DEC-007`). The framer counts those packets and the ledger records the total when the link closes (`rx.ccdd_mismatch`). `false`: the CCDD is not consulted and only `max_packet_bytes` bounds a claim |

How the stream is cut. A byte stream has no packet boundaries, so a candidate header must look
right (length between the smallest and the largest packet, the fixed fields) and, with a checksum
in the profile, the whole packet must pass it. The CCDD does not decide what a packet is: one
whose MID or payload size it does not define is still a packet, and the decode reports the
mismatch. With `require_known_mid` it only limits how long a header may claim to be (see above),
and a real packet larger than that limit is skipped as garbage (`IB-TX-007`).
A profile without a checksum proves less, so a packet is also confirmed by a plausible header
right behind it or by `max_idle_ms` of silence: the last packet before a pause waits that long, and
a packet followed at once by line noise is not believed (use a header profile with a trailer
checksum, such as `examples/headers/ccsds_pec_tlm.toml`, where that matters). Bytes that are not
packets are kept, not dropped: they are recorded as `garbage` frames, a partial packet the line
leaves incomplete is a `stale` frame, and each run is reported as `IB-TX-007` (coalesced; the
ledger has the first bytes). A recording therefore holds the line byte for byte.

Frame times are taken when the read that completed a frame returns; a USB adapter adds its own
latency timer (an FTDI defaults to 16 ms). That is documented, not corrected.

One process owns the device at a time (`flock`): a second `ib` on it fails with `IB-TX-006`, so a
`listen` and a `send` take turns (a `respond` on the flight side answers on the same device).
Errors a user can act on: a missing device (`IB-TX-001`: check the cable, list
`/dev/serial/by-id`), no permission (`IB-TX-001`: it names the device's group and says to log in
again after being added), a device two links of one process both name (`IB-CFG-005`, a configuration error),
a device already in use by another process (`IB-TX-006`). If the device goes away after it was opened (an unplugged
adapter, `EIO`/`ENXIO`), the link is down, not the command: `IB-TX-008` is shown once (a warning: the run goes on), the device is
reopened with a backoff of 0.5 s to 5 s, a recording gets `link_down` and `link_up` marks and one
`link_down` gap for the outage (its frame count is unknown, so the gap counts the interruption), and
`IB-TX-009` is shown as an info line when the link is back (and says the gap is marked only when a
recording takes it). A `send` while the link is down is
not sent (`IB-TX-008`). Closing the device may drop DTR on real hardware (the Linux default); a
device that resets on DTR needs that handled on its side.

## Events and telemetry categories

cFS events are the most important telemetry. `ib events [--node X ...] [--min-type error]
[--format line|json]` (`--min-type` takes the spellings a CCDD uses for an event type, any case:
`debug`, `info` or `information`, `warning` or `warn`, `error`, `critical`) listens on every telemetry link of all (or the selected) nodes and
prints only events: time, node, app, type, id, message. They also show in `ib listen`. The
ledger records every received event in full.

Telemetry messages carry a `category` in the CCDD, in priority order: `event`,
`command_response`, `housekeeping`, `status`, `commanded`, `other` (default). An event message
also has an `event` mapping naming its app/id/type/message fields; see `docs/plan.md`
("Telemetry categories and events") and `examples/ccdd/cfs.json`.

## Variable-length payloads

A CCDD in schema `ironbird-ccdd/1` can end a message with fields whose size is on the wire:

```json
{"name": "Count",   "type": "uint16"},
{"name": "Entries", "type": "uint32[]", "count": "Count", "max": 64},
{"name": "Text",    "type": "char[]",   "length": "remaining", "max": 122}
```

The element type is a scalar, `char` or `bytes`. `count` names the fixed field that holds the number
of elements, `length` the one that holds the number of bytes, and `"remaining"` takes the rest of the
packet (last field only). `max` is required (`min` defaults to 0); the count field is an unsigned
integer in the fixed fields, which all come first, and must be able to hold `max`. At most 8 such
fields per message; the message's `min_payload`/`max_payload` follow from them.

A received packet is checked at ingest like any other: a payload outside the message's range is
`IB-DEC-007`, a count above `max` is `IB-DEC-008` (the offset is the count field), data that runs
past the end of the packet is `IB-DEC-009`, and bytes left after the last field are `IB-DEC-007`.
Values are tuples (`Entries`), text (`Text`, up to the first NUL) or bytes. `listen` shows the first 16
elements and `...(+N)`; `--format json` carries the whole list; a CSV cell holds `[1 2 3]`.

```bash
ib send fc MOCK_LOAD_DATA Entries=1,2,3 Text=hello     # Count is filled in; [1,2,3] works too
ib send fc MOCK_LOAD_DATA Count=9 Entries=1,2 Text=x --allow-count-mismatch   # fault injection
```

A `Count` that disagrees with the data is `IB-ENC-002` unless `--allow-count-mismatch` is given (a
usage error on a command with no count or length field); the ledger's `send.request` record carries
`allow_count_mismatch` and a `send.fault` record carries the `given` and `implied` value of each
count that went out wrong (nothing when they agree). A number array cannot be used in a
`--where` filter (`char[]` and `bytes[]` can).

### Encoding rules for arguments

Argument text is checked, never repaired, and every refusal is `IB-ENC-002` naming the argument.

- Integers are ASCII digits in decimal, `0x`, `0o` or `0b` spelling; look-alike digits (Arabic-Indic,
  fullwidth) are refused, also in `--header` and `--mid`. Floats follow the same rule. A float that
  overflows its type, or a nonzero value that rounds to zero in it (`1e-50` for a `float32`), is refused.
- A list is `1,2,3`, `[1, 2, 3]` or `1 2 3`. With commas every element must be present
  (`1,,2` is refused as `Entries[1]`; one trailing comma is allowed).
- `char[N]` and `char[]` text is ASCII and carries no NUL, because decode ends text at a NUL.
- An integer that no name of a command field's `enum` gives is refused (telemetry from `ib respond` is not
  restricted). A CCDD field that is meant to carry other values in its type's range says so with
  `"allow_raw": true` next to its `enum`; `ib send --raw-enum` sends one deliberately, once (fault injection).
- `seq N` in the `send` line, the ledger's `sequence` and `SentCommand.sequence` are the value in the
  packet's sequence field (wrapped at the field width); a profile with no sequence field reports none.
  The count is the stream's next one in the state directory (see "Sequence counts"), a series' packets included.

## Filtering with --where

`ib listen NODE --where EXPR` and `ib events --where EXPR` show only the frames the expression
matches (`--mid` stays and combines with it by `and`). The expression is compiled against the
CCDD of the nodes in use before anything is opened, so a typo fails at once with a coded one-line
error (`IB-FLT-001` syntax, `-002` unknown or ambiguous name, `-003` literal or operator that does
not fit, `-004` over a limit; exit 2); `--verbose` adds the expression with a caret under the
column and up to three close names.

```bash
ib listen fc --where 'msg == MOCK_HK and cmd_counter > 0'
ib listen fc --where 'category in [event, command_response] and not mode == SAFE'
ib events --where 'event.type >= error and event.app == "SAMPLE_APP"'
```

Grammar: `expr = term {or term}`, `term = factor {and factor}`, `factor = not factor | (expr) |
name op literal`; `op` is `== != < <= > >= in [a, b] contains "text"`. Literals: integers (`-1`,
`0x1f`), decimals (`-0.5`), quoted text (`"..."` or `'...'`), bare words (message, category, enum,
node and severity names; quote one that is a keyword) and ISO 8601 times with `Z` or an offset
(`2026-10-29T12:00:00.5Z`; local times are refused).

| Names | Meaning |
|-------|---------|
| `seq time len node link dir kind source mid truncated garbage` | the frame itself (`len` is the size on the wire) |
| `category msg` | from the MID alone (`msg` of a command frame needs its header check) |
| `status` | `ok`, `malformed` or `unknown` (the ingest check) |
| `fc hdr.<field> event.app event.id event.type event.text` | decoded (`event.type` orders DEBUG < ... < CRITICAL) |
| `<MSG>.<field>`, bare `<field>` | a CCDD field (a bare field means any message that has it) |

A predicate on something the frame does not have is false (`not` inverts it). Reserved names always
win: a bare `mid` or `seq` is the frame's whatever a CCDD calls its fields, so a CCDD update never
changes what a script means; write `MSG.field` (`TLM_A.mid`) for a CCDD field with such a name.
`in [a, b]` is `== a or == b`, item by item per message (a label one message's enum lacks is simply
never equal there), and `x != L` is `not x == L` for every message that has `x`. A float literal is
rounded to the field's width (`ratio == 0.1` matches a stored float32 0.1) and a decimal compared
with an integer is exact. `node ==` accepts a node's alias. `event.type >= error` shows what
`--min-type error` shows, including events whose type has no severity. A filter that can never
match (`msg == A and msg == B`, or MIDs outside `--mid`) is refused with `IB-FLT-003`. A comparison no
value of the field's type can satisfy (`cmd_counter == 300` or `cmd_counter > 300` on a `uint8`) is
refused alike when no message can match; when only some messages cannot (a narrower `x` in one
message), the filter is still right for the others, so it is a `warning IB-FLT-003` that names the
field, the type and the message, written with the bound as you typed it, and left out for messages
the rest of the filter or `--mid` already excludes. `x != 300` on a `uint8` is true of every value
and says nothing. Limits: 4096
characters, 1024 tokens outside `in` lists, 32 levels of `not` and parentheses, 1024 `in` items,
numbers of at most 40 characters. A frame whose MID cannot match is never decoded for the filter,
and neither is a serial garbage frame (it is malformed whatever its bytes say). Malformed frames
are reported at ingest as before and `listen` shows decoded packets only, so
`--where 'status == malformed'` selects them for replay and
export, not for `listen`.

## Header profiles

A header profile (`examples/headers/*.toml`) declares the header fields in wire order, as
big-endian bitfields packed MSB-first. What a profile can say beyond a field's width and value:

| Key | Where | Meaning |
|-----|-------|---------|
| `endian = "little"` | a field | stored least significant byte first; only for a field that starts on a byte boundary and fills whole bytes (a little-endian bitfield is ambiguous and refused) |
| `[[trailer.fields]]` | the profile | fields after the payload, fixed (`value = N`) or the one checksum; the payload is the packet minus header minus trailer |
| `span` | a checksum field | the bytes it covers: `"packet"` (default), `"header"`, `"payload"`, or `{ start = N, end = -M }` (byte N up to M bytes before the packet end); the checksum field is zeroed if it lies inside the span |
| `mid_fields` | the profile | any fields in any position; the MID is their values joined in list order, first listed most significant (cFE MsgId V2 spreads it over three places), at most 32 bits for a codec |
| `[time]` | the profile | `epoch = "1980-01-01T00:00:00Z"` (the instant the counter is zero; a zone is required, whole second, 1900..2200) and `leap_seconds = N` (counter = UTC - epoch + leap; a TAI counter has 37); applies to the `computed = "time_seconds"` and `"time_subseconds"` fields. Without `[time]` the counter is Unix seconds |

`crc16_ccitt` (CRC-16/CCITT-FALSE) is the CCSDS packet error control code; with the PEC as a trailer
it covers `{ start = 0, end = -2 }` (`examples/headers/ccsds_pec_tlm.toml`). At most one checksum per
profile. `ccsds_v1_cfs_tlm_cfe_time.toml` is `ccsds_v1_cfs_tlm.toml` with the cFE mission epoch
(1980-01-01, TAI, 37 leap seconds; `tools/cfs/NOTES.md`): `examples/ironbird.toml` (real cFS) uses
it, so `htime` is the right UTC instant. `ccsds_v1_cfs_tlm.toml` counts Unix seconds, which is what
the mock vehicle (`ib respond`, `examples/mock.toml`) stamps. `cfe_msgid_v2_{cmd,tlm}.toml` are the
cFE MsgId V2 headers, with the cFE defaults for the extended header (EDS version 1, little-endian
flag, system id 0x42 = the sample spacecraft id).

The decoded header time is `htime` in a filter (`--where 'htime >= 2026-10-29T12:00:00Z'`, UTC, with
the same time literals as `time`); it is false for a packet whose profile has no seconds field.
Trailer fields are `hdr.<name>` like header fields.

An input field of a profile (`default = N`) takes, highest priority first, `ib send NODE CMD --header field=N` (repeatable), the message's CCDD
`"header": {"field": N}`, and the profile default. Names must be input fields (the function code
field comes from the command); values must fit the field. A bad name or width is `IB-HDR-003` for
`--header` and `IB-ENC-004` when a CCDD is paired with the profile.

A profile is untrusted input like any other file: unknown keys, overlapping or repeated MID fields,
a span that cuts through its own checksum field or cannot fit any packet, a trailer that is not a
whole number of bytes, a contradictory byte order and a bad epoch are all `IB-HDR-002` with the
field path; a span that does not fit one particular packet is `IB-ENC-004` for a CCDD message and
`IB-DEC-005` for a received packet.

## Configuration

One TOML file (`--config`, `$IRONBIRD_CONFIG`). Unknown keys are refused by name (`IB-CFG-*`, exit 2).
Sizes are bytes or `"64MiB"`, durations `"10min"`. Defaults are in the second column.

| Table | Key | Default / values |
|-------|-----|------------------|
| `[ironbird]` | `acts_as` | the node this process plays (`--as` overrides) |
| | `max_packet_bytes` | 2048 (64..65535): longer datagrams are cut and reported |
| `[nodes.NAME]` | `alias`, `description` | alias defaults to the name |
| | `ccdd`, `ccdd_adapter` | CCDD file, `"json"` |
| | `command_header`, `telemetry_header` | header profile files (`examples/headers`) |
| `[[nodes.NAME.responses]]` | `on`, `reply`, `fields`, `echo`, `accepted_counter`, `rejected_counter` | what `respond` answers |
| `[[links]]` | `name`, `from`, `to`, `transport` | `transport` is `"udp"` (default) or `"serial"` |
| (udp) | `command_endpoint`, `telemetry_endpoint` | `"host:port"` |
| (serial) | `[links.serial]`, `[links.framing]` | see Serial links |
| `[recording]` | `dir` | `$IRONBIRD_RECORD_DIR`, else the XDG data directory |
| | `fsync` | `"chunk"`, `"always"` or `"never"` |
| | `max_buffer_bytes` | 256MiB |
| | `min_free_bytes` | 1GiB |
| | `embed_definitions` | `true` |
| `[ledger]` | `event_bytes_per_hour`, `evidence_bytes_per_hour` | 160MiB, 32MiB, or `"unlimited"` |
| | `evidence_raw_bytes_per_second`, `essential_reserve_bytes`, `max_file_bytes` | 256KiB, 32MiB, 32MiB |
| | `on_full` | `"continue"` or `"refuse_commands"` |
| `[retention]` | `max_age`, `max_total_bytes` | 7d, 8GiB, or `"unlimited"` (warnings only) |
| | `keep_recent`, `warn_interval`, `scan_interval` | 10, 24h, 10min |
| `[export]` | `jobs` | one per core, 1 to 64 (1: never use workers) |
| | `pool_min_bytes`, `range_bytes` | 8MiB (0: always use workers), 4MiB (a multiple of 8, 4KiB to 256MiB) |
| | `worker_stall` | 5min (10s to 24h, or `"unlimited"`): a worker holding work that moves no byte and uses no CPU time for this long ends the export with `IB-EXP-003` |
| `[send]` | `spin_below_us` | 0, off (0 to 1000000): a `--every` period below this (microseconds) ends each wait with a 75 us spin |

Environment: `IRONBIRD_CONFIG`, `IRONBIRD_STATE_DIR` (ledger; absolute), `IRONBIRD_RECORD_DIR`
(recordings), `XDG_STATE_HOME`, `XDG_DATA_HOME`.

Shipped files:

- `examples/ironbird.toml` - ground plus a real cFS flight computer (CI_LAB 1234, TO_LAB 2234), telemetry header time in the cFE epoch.
- `examples/mock.toml` - ironbird-vs-ironbird on distinct ports, with response rules, telemetry header time in Unix seconds.
- `examples/cfs-serial.toml` - ground plus a real cFS over a serial link, through `tools/cfs/serial_bridge.py` (a pty joined to CI_LAB / TO_LAB).
- `examples/headers/*.toml` - header profiles (bit widths, fixed/computed fields, checksum).
- `examples/ccdd/*.json` - placeholder CCDD JSON (`ironbird-ccdd/1`; `ironbird-ccdd/0` files still load).

## Development

```bash
pytest -n auto
ruff check . && ruff format --check .
pyright                                # strict on src/, strict minus style rules on tests/ ([tool.pyright])
mypy                                   # strict, src/ only (config: [tool.mypy])
bandit -c pyproject.toml -r src        # security lint; a skip is `# nosec B104  # reason`
tools/coverage.sh -n auto              # branch coverage of src/ironbird; fails under fail_under
```

The strict analyses (mypy, pyright strict, bandit) cover `src/` only; test code is held to a lower
bar and needs only to be correct, deterministic and readable. CI enforces coverage in the `coverage`
job (the same `tools/coverage.sh`, run from a venv; it writes a per-run `.pth` hook into the venv's
site-packages and removes it on exit) and uploads the HTML/XML report as the `coverage-report`
artifact. Add `--ignore=tests/cfs` to skip the real-cFS tests, as CI does.

Packaging and dependency checks (the CI `package` job and the weekly `audit` / `el8-audit` jobs):

```bash
pip install -c constraints-dev.txt '.[package]' '.[audit]'
tools/ci/check-package.sh      # sdist + wheel, twine check, clean-venv install, `ib --help`
tools/ci/audit-deps.sh         # pip-audit on the pinned dev set and the floating runtime set
```

`tools/ci/audit-ignore.txt` lists the advisories the audit accepts, each with its reason.

With no `node` on PATH, pyright downloads the official Node.js build, which needs
`libatomic.so.1`: on RHEL 8 / Oracle Linux 8 run `dnf install libatomic` first.

When CI runs: a push to a branch without a PR runs nothing; a draft PR runs `checks` and `package`; a PR
that is ready for review runs everything, summed up in the `gate` check; so does a push to `main`. To
run everything on a branch without a PR (`-f fuzz=true` adds the nightly fuzzing):

```bash
gh workflow run ci --ref my/branch
```

A failing (or cancelled) nightly or weekly run opens an issue labelled `scheduled-ci`, which the next
passing run closes. `actionlint` (`pip install -c constraints-dev.txt '.[workflow]'`) checks the
workflow's expressions and job references and, with `shellcheck` on PATH, its `bash` `run` blocks. It
does not check the EL8 steps under the `setpriv` shell or the inputs of the SHA-pinned actions;
`tests/test_ci_schedules.py` covers the inputs.

Real-cFS acceptance tests (opt-in, serial, need `tools/cfs/build.sh` first):

```bash
IRONBIRD_CFS=1 pytest tests/cfs -n0      # or: pytest tests/cfs -m cfs -n0
```

A plain `pytest` skips them. They start and stop cFS themselves and need UDP 1234 and 2234
and `/dev/shm/osal:RAM` free (one instance per host). `tests/cfs/test_stage2_acceptance.py` is the
Stage 2 scenario (a 60 s recording of a live session, replay, export, and a recorder killed with
SIGKILL then repaired); `tests/cfs/test_cfs_generator.py` drives the `ib_test` throughput source, and
`tests/cfs/test_generator_schedule.py` runs its schedule arithmetic on the host against a fake clock. CI
runs all of `tests/cfs` in the `cfs` and `el8-cfs` jobs, and the throughput gate (`pytest tests/bench
-n0`) serially next to the benchmarks.

Test corpus of malformed inputs: `tests/corpus/malformed/`. Add a file there for every parser bug.

Internals: the engine (`src/ironbird/engine.py`) turns whatever a transport receives into
immutable `Frame`s, numbers them, runs the cheap `Codec.check`, hands each frame to its sinks
(a recorder, later) and then to each consumer's own bounded queue, so a slow consumer never costs
a captured frame. Malformed and unknown frames are consumers' frames too; they are reported once,
coalesced, at ingest. `Session.capture()` gives the raw frames, `Session.decoder()` decodes them.
Throughput guards: `pytest tests/test_benchmarks.py -n0 -s` prints the loopback ingest-only rate
(receive side alone) and the end-to-end `ib listen` result at 10k packets/s.

## Throughput

Design target 10k packets/s (200-byte packets) with zero capture loss; hard floor 1k packets/s.
`tests/bench/` holds the gate: a separate loopback process sends valid telemetry at a fixed rate into an
`ib record` subprocess, and the run must record every datagram, in order, with no kernel or recorder-buffer
drop, nothing left unread by the `--count` loop (`queue_not_shown` of the `record.capture` ledger record counts
the frames that loop skipped; the recorder sees every frame regardless, so it is not recording loss), a bounded
buffer peak and RSS, and a reported CPU share. The blaster's catch-up after a stall is capped at 64 datagrams per
millisecond.

```bash
pytest tests/bench -n0 -s                                  # the 1k floor for 15 s: what CI runs
IRONBIRD_BENCH_10K=1 pytest tests/bench -n0 -s             # the 10k target for 60 s, on the dev host
IRONBIRD_BENCH_10K=1 IRONBIRD_BENCH_UPDATE=1 pytest tests/bench -n0 -k target   # new baseline
IRONBIRD_BENCH_EXPORT=1 pytest tests/bench/test_export_hour.py -n0 -s           # the export cost
IRONBIRD_BENCH_EXPORT=1 pytest tests/bench/test_export_pool_bench.py -n0 -s           # ... with workers
```

The 10k run is compared with `tests/bench/baseline.json` (CPU per frame, peak RSS); more than 20% above it
fails. Measured on the development host (4 vCPU Xeon 2.1 GHz): at 10k packets/s `ib record` uses about half
a core (48-51 us per frame), RSS stays near 32 MiB, the buffer peaks under 1.5 MiB of its 256 MiB, and
141 MiB are written per minute (8.3 GiB per hour). `ib export` runs at about 36,000 rows/s as CSV on the
75-byte housekeeping packet and 18,100 rows/s on the 200-byte, 62-field packet of the 10k target; with four
workers (the default on four cores) the 200-byte export runs at 51,000 to 67,000 rows/s (x3.1 to x3.6), so a
one-hour recording takes about 200-220 s at 1k packets/s in one process and 54-70 s with workers, and 33-36
minutes at 10k packets/s in one process and 9-12 minutes with workers. The ironbird side
never loses a datagram it was handed; the cFS side of a 10k packets/s source is limited by TO_LAB's
software-bus pipe (`tools/cfs/NOTES.md`, section 8).
