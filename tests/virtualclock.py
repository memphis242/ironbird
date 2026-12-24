"""A virtual clock for the waits of an exit budget (:mod:`ironbird.ledgergate`): a wait on
something that hangs costs its whole timeout on this clock and no real time, so a test asserts
exactly what a wait spent, however slow the host is."""

from __future__ import annotations

from types import SimpleNamespace

import pytest

from ironbird import ledgergate


class VirtualClock:
    def __init__(self) -> None:
        self.now = 0.0

    def monotonic(self) -> float:
        return self.now

    def hang(self, timeout: float | None = None) -> bool:
        """The ``wait`` of an event that is never set, or the ``join`` of a thread that does
        not end."""
        assert timeout is not None, "an unbounded wait on something that hangs"
        self.now += max(timeout, 1e-6)  # a poll of 0 s still moves the clock: no float stall
        return False


def virtual_clock(monkeypatch: pytest.MonkeyPatch) -> VirtualClock:
    """Give :class:`ironbird.ledgergate.WaitBudget` a :class:`VirtualClock` to measure by."""
    clock = VirtualClock()
    monkeypatch.setattr(ledgergate, "time", SimpleNamespace(monotonic=clock.monotonic))
    return clock
