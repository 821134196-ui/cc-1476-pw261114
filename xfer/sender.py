"""Send endpoint: queued uploads, per-stream credit, and local revocation.

The sender has three independent stores, and where frames sit explains the
memory behaviour the experiment measures:

1. ``unsent``   -- frames the application has queued but not put on the
   wire.  Cancelling a stream frees this store *immediately*; nothing in it
   ever waits on the link.
2. ``in flight`` -- frames already handed to the link.  They cannot be
   recalled from a FIFO, but the receiver drops them once it has seen the
   abort, and they never produce an ACK.
3. ``outbox``   -- control events (OPEN, FINISH, ABORT, PONG) waiting for room
   in the link window.  A shared window can refuse them; the split design
   cannot, because control has its own queue and its own priority.

Credit is enforced here, at the source: a frame is emitted only if the stream
holds a receive credit.  A stream without credit goes ``WAITING`` and does not
grow any queue -- the sender simply stops producing, which is the only honest
way to keep a slow peer from inflating memory.

Revocation is local first: ``revoke`` drops ``unsent`` and forfeits the
remaining credit in the same call, then queues one ``ABORT`` on control.  The
stream ends ``REVOKED`` only when the receiver's ``ABORTED`` cut arrives; the
cut is stored as ``committed_len`` and audited against every ACK the sender
ever recorded for that stream.
"""

from __future__ import annotations

import enum
from collections import deque
from dataclasses import dataclass, field
from typing import Deque, Dict, List, Optional, Sequence

from .link import FWD, REV
from .wire import Event, Kind


class Phase(enum.Enum):
    ACTIVE = "active"
    WAITING = "waiting"       # no credit: emits nothing, holds nothing new
    REVOKING = "revoking"     # ABORT queued / in the link, awaiting the cut
    REVOKED = "revoked"       # cut received, stream sealed
    DONE = "done"             # every frame acknowledged, FINISH sent


@dataclass
class OutStream:
    sid: int
    total: int
    frame_size: int
    epoch: int = 0
    next_frame: int = 0                    # next frame index to emit
    credit: int = 0
    phase: Phase = Phase.ACTIVE
    acked: List[int] = field(default_factory=list)   # every ACK index seen
    opened: bool = False
    finished: bool = False
    committed_len: Optional[int] = None    # the receiver's clean cut
    dropped_unsent: int = 0
    dropped_bytes: int = 0

    @property
    def unsent(self) -> int:
        return max(0, self.total - self.next_frame)


class Sender:
    def __init__(self, link, payload_fn, frame_size: int = 256,
                 credit: int = 8) -> None:
        self.link = link
        self._payload = payload_fn
        self.frame_size = frame_size
        self.credit_limit = credit
        self.streams: Dict[int, OutStream] = {}
        self.outbox: Deque[Event] = deque()    # forward control, FIFO
        self.answer: Deque[Event] = deque()    # reverse control (PONG)
        self.blocked_control = 0
        self.blocked_data = 0
        self.frames_sent = 0
        self.aborts_sent = 0
        self.peak_unsent_frames = 0

    # -- application ---------------------------------------------------------
    def open(self, sid: int, total: int, epoch: int = 0) -> OutStream:
        st = OutStream(sid, total, self.frame_size, epoch=epoch)
        self.streams[sid] = st
        return st

    def announce(self, sid: int) -> None:
        st = self.streams[sid]
        if not st.opened:
            st.opened = True
            self.outbox.append(
                Event(Kind.OPEN, sid, seq=st.total, epoch=st.epoch))

    def revoke(self, sid: int) -> int:
        """Drop unsent work now.  Returns bytes freed (0 if nothing to do)."""
        st = self.streams.get(sid)
        if st is None or st.phase in (Phase.REVOKING, Phase.REVOKED, Phase.DONE):
            return 0
        freed = st.unsent * self.frame_size
        st.dropped_unsent += st.unsent
        st.dropped_bytes += freed
        st.next_frame = st.total
        st.credit = 0
        st.phase = Phase.REVOKING
        self.outbox.append(Event(Kind.ABORT, sid, epoch=st.epoch))
        self.aborts_sent += 1
        return freed

    def send_pong(self, sid: int, seq: int) -> None:
        self.answer.append(Event(Kind.PONG, sid, seq=seq))

    # -- incoming ------------------------------------------------------------
    def on_event(self, ev: Event) -> None:
        if ev.kind is Kind.CREDIT:
            self._on_credit(ev)
        elif ev.kind is Kind.ACK:
            self._on_ack(ev)
        elif ev.kind is Kind.ABORTED:
            self._on_aborted(ev)

    def _on_credit(self, ev: Event) -> None:
        st = self.streams.get(ev.stream)
        if st is None or ev.epoch != st.epoch:
            return
        if st.phase in (Phase.REVOKING, Phase.REVOKED, Phase.DONE):
            return
        st.credit += ev.seq
        if st.phase is Phase.WAITING and st.credit > 0:
            st.phase = Phase.ACTIVE

    def _on_ack(self, ev: Event) -> None:
        st = self.streams.get(ev.stream)
        if st is None or ev.epoch != st.epoch:
            return
        st.acked.append(ev.seq)
        if st.phase in (Phase.REVOKING, Phase.REVOKED, Phase.DONE):
            # After a cut the receiver's ABORTED value is authoritative; an
            # in-link ACK confirms history but grants no new allowance.
            return
        st.credit += 1
        if st.phase is Phase.WAITING and st.credit > 0 and st.unsent:
            st.phase = Phase.ACTIVE
        if st.finished and len(st.acked) >= st.total:
            st.phase = Phase.DONE

    def _on_aborted(self, ev: Event) -> None:
        st = self.streams.get(ev.stream)
        if st is None or ev.epoch != st.epoch:
            return
        st.committed_len = ev.seq
        if st.phase is Phase.REVOKING:
            st.phase = Phase.REVOKED
            st.credit = 0

    # -- outgoing ------------------------------------------------------------
    def flush_control(self, tick: int) -> None:
        while self.outbox:
            if not self.link.enqueue(self.outbox[0], FWD, tick):
                self.blocked_control += 1
                return
            self.outbox.popleft()

    def flush_answers(self, tick: int) -> None:
        while self.answer:
            if not self.link.enqueue(self.answer[0], REV, tick):
                return
            self.answer.popleft()

    def flush_data(self, tick: int, rotation: Sequence[int], allow: int) -> int:
        """Emit up to ``allow`` frames, one per stream in rotation order."""
        sent = 0
        while sent < allow:
            progressed = False
            for sid in rotation:
                st = self.streams.get(sid)
                if st is None or st.phase is not Phase.ACTIVE:
                    continue
                if st.credit <= 0:
                    if st.unsent:
                        st.phase = Phase.WAITING
                    continue
                if st.unsent == 0:
                    self._maybe_finish(st)
                    continue
                idx = st.next_frame
                ev = Event(Kind.DATA, sid, seq=idx, epoch=st.epoch,
                           payload=self._payload(sid, idx, self.frame_size))
                if not self.link.enqueue(ev, FWD, tick):
                    self.blocked_data += 1
                    return sent              # window full for this tick
                st.next_frame += 1
                st.credit -= 1
                self.frames_sent += 1
                sent += 1
                progressed = True
                if st.unsent == 0:
                    self._maybe_finish(st)
                elif st.credit <= 0:
                    st.phase = Phase.WAITING
                break                        # rotate to the next stream
            if not progressed:
                return sent
        return sent

    def _maybe_finish(self, st: OutStream) -> None:
        if st.finished or st.phase in (Phase.REVOKING, Phase.REVOKED, Phase.DONE):
            return
        st.finished = True
        self.outbox.append(Event(Kind.FINISH, st.sid, seq=st.total,
                                 epoch=st.epoch))
        if len(st.acked) >= st.total:
            st.phase = Phase.DONE

    # -- bookkeeping ---------------------------------------------------------
    def sample_peaks(self) -> None:
        frames = sum(st.unsent for st in self.streams.values()
                     if st.phase is not Phase.REVOKED)
        self.peak_unsent_frames = max(self.peak_unsent_frames, frames)

    def rotation(self) -> List[int]:
        return [sid for sid, st in sorted(self.streams.items())
                if st.phase is Phase.ACTIVE and st.unsent]

    def check(self) -> List[str]:
        bad: List[str] = []
        for sid, st in self.streams.items():
            if st.credit < 0:
                bad.append(f"s{sid}: negative credit {st.credit}")
            if st.next_frame > st.total:
                bad.append(f"s{sid}: emitted {st.next_frame} > {st.total}")
        return bad
