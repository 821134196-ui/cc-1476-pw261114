"""Ties a sender and receiver over one link into a deterministic simulator.

One tick is a unit of work.  The order is fixed and identical for both window
designs so the comparison isolates the window:

1. the application's pending cancellations fire;
2. the sender pushes queued control, then emits up to ``emit_slots`` data
   frames (rotating across streams);
3. the slow receiver promotes at most one held frame;
4. the link moves up to ``link.slots`` events -- *the* point of departure;
5. the sender receives its answers (ACK/CREDIT/ABORTED/PONG);
6. a liveness PING is issued when its period elapses.

Liveness
--------
A PING travels sender->receiver; the receiver answers PONG straight back.  Both
are control events.  Each PING records its admission tick; each PONG records
delivery.  ``probe_latencies`` is the sequence of round-trip queueing delays,
which is what the shared window inflates under a backlog and the split window
keeps short.

Dissociation
------------
Frames for a stream carry ``(sid, epoch, seq)``.  Once the receiver has folded
a stream at its cut it drops every later frame for that ``(sid, epoch)`` and
never acknowledges it; the sender likewise ignores ACKs after it is REVOKED.
Stream ids are never reused, so after revocation nothing that arrives with an
old id can be attributed to a later upload.  The audit checks both sides.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Dict, List, Optional, Tuple

from .link import Delivered, FWD, Link
from .receiver import Receiver
from .sender import Phase, Sender
from .wire import Event, IdAllocator, Kind, ProbeIds

PROBE_BASE = 1 << 20      # probe ids live above every upload id


@dataclass
class Mark:
    sid: int
    opened_tick: int
    total: int
    revoke_tick: Optional[int] = None
    revoked_tick: Optional[int] = None


class Session:
    def __init__(self, link: Link, credit: int = 8, frame_size: int = 64,
                 emit_slots: int = 2, probe_period: int = 0,
                 slow_slots: int = 0, slow_streams: Optional[set] = None) -> None:
        self.link = link
        self.credit = credit
        self.frame_size = frame_size
        self.emit_slots = emit_slots
        self.ids = IdAllocator()
        self.sender = Sender(link, self._payload, frame_size, credit)
        self.receiver = Receiver(link, credit, slow_slots, slow_streams or set())
        self.probe_period = probe_period
        self.probe_sid = ProbeIds().allocate()
        self.probe_pings: List[int] = []            # admission ticks
        self.probe_pongs: List[int] = []            # delivery ticks
        self.probe_latencies: List[int] = []
        self.marks: Dict[int, Mark] = {}
        self.now = 0
        self._due: List[Tuple[int, int]] = []       # (tick, sid)
        self._rr = 0
        self.control_bytes = 0
        self.data_bytes = 0
        self.stalled = False
        self.at_revoke: Dict[int, Dict[str, int]] = {}

    # -- application ---------------------------------------------------------
    def _payload(self, sid: int, idx: int, n: int) -> bytes:
        head = f"{sid}:{idx}:".encode()
        return head + bytes(((sid * 31 + idx) % 256,)) * (n - len(head))

    def upload(self, total_frames: int) -> int:
        sid = self.ids.allocate()
        st = self.sender.open(sid, total_frames)
        self.sender.announce(sid)
        self.marks[sid] = Mark(sid, self.now, total_frames)
        return sid

    def cancel(self, sid: int, decide_after: int = 0) -> None:
        """Revoke after a decision delay (operator -> sender control path)."""
        if decide_after > 0:
            self._due.append((self.now + decide_after, sid))
            self._due.sort()
            return
        self._revoke_now(sid)

    def _revoke_now(self, sid: int) -> None:
        if sid in self.marks:
            self.marks[sid].revoke_tick = self.now
        st = self.sender.streams.get(sid)
        rx = self.receiver.streams.get(sid)
        self.at_revoke[sid] = {
            "sender_unsent_frames": st.unsent if st else 0,
            "receiver_held_frames": len(rx.held) if rx else 0,
            "receiver_buffered_frames": len(rx.buffered) if rx else 0,
            "link_events": self.link.resident(),
            "link_bytes": self.link.resident_bytes(),
            "link_control_events": self.link.control_resident(),
            "link_control_bytes": self.link.control_resident_bytes(),
            "link_data_events": self.link.data_resident(),
            "link_data_bytes": self.link.data_resident_bytes(),
            "link_bytes_for_stream": self.link.resident_bytes_for(sid),
            "link_events_for_stream": self.link.resident_for(sid),
        }
        self.sender.revoke(sid)

    # -- tick ----------------------------------------------------------------
    def tick(self) -> List[Delivered]:
        for at, sid in [t for t in self._due if t[0] <= self.now]:
            self._due.remove((at, sid))
            self._revoke_now(sid)

        # Issue the liveness probe before the flush so the tick it is issued
        # in is also the tick it is admitted: round-trip latency then counts
        # queueing, not the issue bookkeeping.
        self._issue_probe()
        self.sender.flush_control(self.now)
        self.sender.flush_answers(self.now)
        self.sender.flush_data(self.now, self._rotation(), self.emit_slots)
        self.sender.sample_peaks()
        self.receiver.release(self.now)

        delivered = self.link.advance(self.now)
        for d in delivered:
            self._deliver(d)
        self.now += 1
        return delivered

    def _rotation(self) -> List[int]:
        ids = self.sender.rotation()
        if not ids:
            return []
        self._rr = (self._rr + 1) % len(ids)
        return ids[self._rr:] + ids[:self._rr]

    def _deliver(self, d: Delivered) -> None:
        ev = d.ev
        if d.channel == "control":
            self.control_bytes += len(ev.encode())
        else:
            self.data_bytes += len(ev.encode())
        if d.direction == FWD:
            self._to_receiver(ev)
        else:
            self._to_sender(ev)

    # -- sender -> receiver --------------------------------------------------
    def _to_receiver(self, ev: Event) -> None:
        rx = self.receiver
        if ev.kind is Kind.OPEN:
            rx.on_open(ev, self.now)
        elif ev.kind is Kind.DATA:
            rx.on_data(ev, self.now)
        elif ev.kind is Kind.FINISH:
            rx.on_finish(ev)
        elif ev.kind is Kind.ABORT:
            rx.on_abort(ev, self.now)
        elif ev.kind is Kind.PING:
            self.sender.send_pong(ev.stream, ev.seq)

    # -- receiver -> sender --------------------------------------------------
    def _to_sender(self, ev: Event) -> None:
        if ev.kind is Kind.PONG:
            self._answer_probe(ev)
            return
        self.sender.on_event(ev)
        if ev.kind is Kind.ABORTED:
            m = self.marks.get(ev.stream)
            if m is not None:
                m.revoked_tick = self.now

    # -- probes --------------------------------------------------------------
    def _issue_probe(self) -> None:
        if self.probe_period <= 0:
            return
        if self.probe_pings and self.now - self.probe_pings[-1] < self.probe_period:
            return
        self.probe_pings.append(self.now)
        self.sender.outbox.append(
            Event(Kind.PING, self.probe_sid, seq=len(self.probe_pings)))

    def _answer_probe(self, ev: Event) -> None:
        idx = ev.seq - 1
        if 0 <= idx < len(self.probe_pings):
            self.probe_pongs.append(self.now)
            self.probe_latencies.append(self.now - self.probe_pings[idx])

    # -- drain ---------------------------------------------------------------
    def run(self, limit: int = 200000, quiet: int = 4) -> int:
        quiet_run = 0
        for _ in range(limit):
            delivered = self.tick()
            busy = (delivered or self.link.resident() or self.sender.outbox
                    or self.sender.rotation() or self.sender.answer
                    or any(st.held for st in self.receiver.streams.values()))
            if busy:
                quiet_run = 0
                continue
            quiet_run += 1
            if quiet_run >= quiet:
                return self.now
        raise RuntimeError("session did not drain: a credit was lost")

    def _live_cancelled(self) -> bool:
        return any(st.phase is Phase.REVOKING
                   for st in self.sender.streams.values())

    # -- results -------------------------------------------------------------
    def revocation_cost(self, sid: int) -> Dict[str, object]:
        """Memory and delay at the moment the cancel was decided."""
        m = self.marks[sid]
        if m.revoke_tick is None:
            raise ValueError(f"s{sid} was never cancelled")
        st = self.sender.streams[sid]
        probe_at_revoke = self._probe_latency_near(m.revoke_tick)
        snap = self.at_revoke.get(sid, {})
        return {
            "lost_unsent_frames": st.dropped_unsent,
            "lost_bytes": st.dropped_bytes,
            "sender_unsent_at_revoke": snap.get("sender_unsent_frames"),
            "receiver_held_at_revoke": snap.get("receiver_held_frames"),
            "receiver_buffered_at_revoke": snap.get("receiver_buffered_frames"),
            "link_events_at_revoke": snap.get("link_events"),
            "link_bytes_at_revoke": snap.get("link_bytes"),
            "link_control_events_at_revoke": snap.get("link_control_events"),
            "link_data_events_at_revoke": snap.get("link_data_events"),
            "link_data_bytes_at_revoke": snap.get("link_data_bytes"),
            "link_events_for_stream": snap.get("link_events_for_stream"),
            "link_bytes_for_stream": snap.get("link_bytes_for_stream"),
            "confirmation_delay": (m.revoked_tick - m.revoke_tick)
                                  if m.revoked_tick is not None else None,
            "probe_latency_at_revoke": probe_at_revoke,
        }

    def _probe_latency_near(self, tick: int) -> Optional[int]:
        best = None
        for ping_admit, lat in zip(self.probe_pings, self.probe_latencies):
            if ping_admit <= tick:
                best = lat
            else:
                break
        return best

    def audit(self) -> List[str]:
        bad = self.receiver.audit() + self.sender.check()
        for sid, m in self.marks.items():
            if m.revoke_tick is None:
                continue
            st = self.sender.streams.get(sid)
            if st is None:
                continue
            if st.committed_len is None:
                bad.append(f"s{sid}: cancelled, no clean cut received")
                continue
            late = [i for i in st.acked if i >= st.committed_len]
            if late:
                bad.append(f"s{sid}: sender ACKs past cut "
                           f"{st.committed_len}: {late}")
            if st.next_frame != st.total:
                bad.append(f"s{sid}: sender still holds {st.unsent} frames")
            if st.phase is not Phase.REVOKED:
                bad.append(f"s{sid}: cancelled stream ended {st.phase.value}")
        return bad

    def ledger(self) -> Dict[str, int]:
        return {
            "ticks": self.now,
            "control_bytes": self.control_bytes,
            "data_bytes": self.data_bytes,
            "link_peak_events": self.link.peak_resident,
            "sender_peak_unsent": self.sender.peak_unsent_frames,
            "receiver_peak_buffered": self.receiver.peak_buffered_frames,
            "receiver_peak_held": self.receiver.peak_held_frames,
            "frames_sent": self.sender.frames_sent,
            "acks_sent": self.receiver.acks_sent,
            "aborts_sent": self.sender.aborts_sent,
        }
