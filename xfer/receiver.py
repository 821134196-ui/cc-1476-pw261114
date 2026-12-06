"""Receive endpoint: per-stream credit, durable commit, auditable clean cuts.

Credits
-------
Each stream has a fixed frame allowance ``credit`` granted once on OPEN with an
explicit ``CREDIT`` event on the control channel, then replenished one frame per
ACK.  The allowance is *per stream*, so a slow upload can never consume or
delay another stream's allowance.  The sender enforces the limit; the receiver
records any overrun as a violation.

Commit means commit
-------------------
A frame is committed exactly when its index equals ``next_expected``.  Commit
and ACK are the same act: the ACK is queued in the same call, so an ACK index
can never refer to a frame that was not durably committed.

Buffering and the slow consumer
-------------------------------
Out-of-order frames wait in ``buffered``.  A stream can be marked *slow*: no
more than one of its frames is admitted per ``slow_slots`` ticks, which models
a genuinely slow application drain.  Admitted frames are held in ``held`` (not
``buffered``) until :meth:`release` promotes them, one per tick.  A held frame
still passes through :meth:`_place` via the same abort check, so an abort cut
drops it exactly like an in-link frame -- nothing the receiver holds can
outlive the cut.

Clean cut
---------
On ``ABORT`` the cut is ``next_expected``: frames below it are committed (and
their ACKs were queued before the abort), everything above it -- buffered,
held, or still in the link -- is discarded and never acknowledged.  The cut
travels back as ``ABORTED`` on the control channel only.  ``audit()`` proves
for every ACK the receiver sent that its index is below the stream's cut, so a
revoked stream leaves no acknowledged position anywhere.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Dict, List, Optional, Tuple

from .link import REV
from .wire import Event, Kind


@dataclass
class InStream:
    sid: int
    declared: int
    epoch: int
    credit_limit: int
    next_expected: int = 0                  # first frame not committed
    buffered: Dict[int, Event] = field(default_factory=dict)
    held: List[Event] = field(default_factory=list)
    acked: List[int] = field(default_factory=list)   # every ACK index sent
    admitted: int = 0
    committed_bytes: int = 0
    aborted: bool = False
    finished: bool = False


class Receiver:
    def __init__(self, link, credit: int = 8, slow_slots: int = 0,
                 slow_streams: Optional[set] = None) -> None:
        self.link = link
        self.credit_limit = credit
        self.slow_slots = slow_slots
        self.slow_streams = set(slow_streams or ())
        self.streams: Dict[int, InStream] = {}
        self.cuts: Dict[int, int] = {}
        self.overruns: List[Tuple[int, int]] = []
        self.acks_sent = 0
        self.aborted_sent = 0
        self.committed_frames = 0
        self.peak_buffered_frames = 0
        self.peak_held_frames = 0
        self.misattributed: List[Tuple[int, int, str]] = []

    # -- control -------------------------------------------------------------
    def on_open(self, ev: Event, tick: int) -> None:
        if ev.stream in self.streams:
            return
        st = InStream(ev.stream, declared=ev.seq, epoch=ev.epoch,
                      credit_limit=self.credit_limit)
        self.streams[ev.stream] = st
        self.link.enqueue(
            Event(Kind.CREDIT, ev.stream, seq=self.credit_limit, epoch=ev.epoch),
            REV, tick)

    def on_finish(self, ev: Event) -> None:
        st = self.streams.get(ev.stream)
        if st is not None and not st.aborted:
            st.finished = True

    def on_abort(self, ev: Event, tick: int) -> None:
        st = self.streams.get(ev.stream)
        if st is None:
            self.cuts[ev.stream] = 0
            self._confirm_cut(ev.stream, 0, ev.epoch, tick)
            return
        if st.aborted:
            return
        cut = st.next_expected
        st.aborted = True
        st.buffered.clear()
        st.held.clear()
        self.cuts[ev.stream] = cut
        self._confirm_cut(ev.stream, cut, st.epoch, tick)

    def _confirm_cut(self, sid: int, cut: int, epoch: int, tick: int) -> None:
        self.link.enqueue(Event(Kind.ABORTED, sid, seq=cut, epoch=epoch),
                          REV, tick)
        self.aborted_sent += 1

    # -- data ----------------------------------------------------------------
    def on_data(self, ev: Event, tick: int) -> None:
        st = self.streams.get(ev.stream)
        if st is None:
            return
        if ev.epoch != st.epoch or st.aborted:
            return                     # wrong incarnation, or after the cut
        if ev.seq < st.next_expected or ev.seq in st.buffered or \
                any(h.seq == ev.seq for h in st.held):
            return                     # duplicate
        st.admitted += 1
        if st.admitted - len(st.acked) > st.credit_limit:
            self.overruns.append((ev.stream, ev.seq))
        if self.slow_slots > 0 and ev.stream in self.slow_streams:
            st.held.append(ev)
            self.peak_held_frames = max(self.peak_held_frames, len(st.held))
        else:
            self._place(st, ev, tick)

    def _place(self, st: InStream, ev: Event, tick: int) -> None:
        if ev.seq == st.next_expected:
            self._commit(st, ev, tick)
            while st.next_expected in st.buffered:
                self._commit(st, st.buffered.pop(st.next_expected), tick)
        else:
            st.buffered[ev.seq] = ev
            self.peak_buffered_frames = max(self.peak_buffered_frames,
                                            len(st.buffered))

    def _commit(self, st: InStream, ev: Event, tick: int) -> None:
        # Attribution is checked on bytes: every payload declares its
        # (stream, index).  An ACK is only issued for a frame whose bytes
        # agree with the index it is filed under.
        head = f"{st.sid}:{ev.seq}:".encode()
        if not ev.payload.startswith(head):
            self.misattributed.append((st.sid, ev.seq,
                                       ev.payload[:12].decode(errors="replace")))
            return
        st.acked.append(ev.seq)
        st.next_expected = max(st.next_expected, ev.seq + 1)
        st.committed_bytes += len(ev.payload)
        self.committed_frames += 1
        self.link.enqueue(Event(Kind.ACK, st.sid, seq=ev.seq, epoch=st.epoch),
                          REV, tick)
        self.acks_sent += 1

    # -- slow consumer -------------------------------------------------------
    def release(self, tick: int) -> None:
        """Promote at most one held frame from a stream whose slot is open."""
        for st in self.streams.values():
            if not st.held or not self._slot_open(st.sid, tick):
                continue
            ev = st.held.pop(0)
            if st.aborted or ev.epoch != st.epoch:
                # The cut, or a new incarnation, won the race: discard it.
                continue
            self._place(st, ev, tick)

    def _slot_open(self, sid: int, tick: int) -> bool:
        if sid not in self.slow_streams or self.slow_slots <= 0:
            return True
        return tick % self.slow_slots == 0

    # -- audit ---------------------------------------------------------------
    def audit(self) -> List[str]:
        bad: List[str] = []
        for sid, st in self.streams.items():
            cut = self.cuts.get(sid)
            if cut is None:
                continue
            late = [i for i in st.acked if i >= cut]
            if late:
                bad.append(f"s{sid}: ACKed at/after cut {cut}: {late}")
            if st.buffered or st.held:
                bad.append(f"s{sid}: {len(st.buffered) + len(st.held)} frames "
                           f"survive cut {cut}")
        for sid, seq in self.overruns:
            bad.append(f"s{sid}: credit overrun at #{seq}")
        for sid, seq, head in self.misattributed:
            bad.append(f"s{sid}#{seq}: payload says {head!r}")
        return bad
