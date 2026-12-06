"""Transport windows: one shared window versus split windows.

The two designs are deliberately built from the same pieces so the contrast is
fair.  A link moves at most ``slots`` events per tick.  What differs is *what
can be held where and in what order it is served*.

``SharedWindow``
    One bounded FIFO of ``capacity`` events **for the whole link**: both
    directions, data and control, every stream.  Admission happens in three
    stages each tick -- sender control, receiver confirmations, bulk data --
    but once admitted an event keeps strict FIFO position.  A full window of
    bulk frames therefore puts every later control message and every ACK
    behind it.  Precision of position is the point: the buffer is shared, so
    the queue is shared.

``SplitWindow``
    Control has its own FIFO per direction; data has one FIFO per
    ``(direction, stream)``.  The scheduler serves control first by an explicit
    policy and rotates data across streams, always reserving at least one data
    slot when data is pending so control cannot starve it.  Bulk frames for a
    slow stream cannot occupy any other stream's window, and control never
    queues behind data at all.

Every admission records the tick it happened; every delivery records the tick
it moved.  ``latency = delivery_tick - admission_tick`` is therefore a real
queueing delay, not a scan artefact.
"""

from __future__ import annotations

from collections import deque
from dataclasses import dataclass
from typing import Deque, Dict, List, Optional, Tuple

from .wire import CHANNEL, Event, Kind

FWD = "fwd"   # sender -> receiver
REV = "rev"   # receiver -> sender

# Split-control policy.  Smaller is served first; ties are FIFO by arrival.
# Directives that tear a stream down lead; then flow bookkeeping, because a
# withheld ACK stalls a sender; then probes; then lifecycle; close is urgent.
_CONTROL_PRIORITY: Dict[Kind, int] = {
    Kind.ABORT: 0, Kind.ABORTED: 0, Kind.RELEASE: 0, Kind.CANCEL: 0,
    Kind.CLOSE: 0,
    Kind.ACK: 1, Kind.CREDIT: 1,
    Kind.PONG: 2, Kind.PING: 2,
    Kind.OPEN: 3, Kind.FINISH: 3,
}


def control_priority(ev: Event) -> int:
    return _CONTROL_PRIORITY.get(ev.kind, 9)


@dataclass(frozen=True, slots=True)
class Delivered:
    ev: Event
    direction: str
    admitted_tick: int
    delivered_tick: int
    channel: str

    @property
    def latency(self) -> int:
        return self.delivered_tick - self.admitted_tick


class Link:
    slots: int = 4

    def enqueue(self, ev: Event, direction: str, tick: int) -> bool:
        raise NotImplementedError

    def advance(self, tick: int) -> List[Delivered]:
        raise NotImplementedError

    # -- introspection -------------------------------------------------------
    def resident(self) -> int:
        raise NotImplementedError

    def resident_bytes(self) -> int:
        raise NotImplementedError

    def resident_for(self, sid: int) -> int:
        raise NotImplementedError

    def resident_bytes_for(self, sid: int) -> int:
        raise NotImplementedError

    def describe(self) -> Dict[str, int]:
        raise NotImplementedError

    def control_resident(self) -> int:
        raise NotImplementedError

    def control_resident_bytes(self) -> int:
        raise NotImplementedError

    def data_resident(self) -> int:
        raise NotImplementedError

    def data_resident_bytes(self) -> int:
        raise NotImplementedError


class SharedWindow(Link):
    """A single bounded FIFO shared by every stream, channel and direction."""

    name = "shared"

    def __init__(self, capacity: int = 64, slots: int = 4) -> None:
        if capacity < 1 or slots < 1:
            raise ValueError("capacity and slots must be >= 1")
        self.capacity = capacity
        self.slots = slots
        self._q: Deque[Tuple[Event, str, int]] = deque()
        self.peak_resident = 0

    def enqueue(self, ev: Event, direction: str, tick: int) -> bool:
        if len(self._q) >= self.capacity:
            return False
        self._q.append((ev, direction, tick))
        self.peak_resident = max(self.peak_resident, len(self._q))
        return True

    def advance(self, tick: int) -> List[Delivered]:
        out: List[Delivered] = []
        for _ in range(self.slots):
            if not self._q:
                break
            ev, direction, admitted = self._q.popleft()
            out.append(Delivered(ev, direction, admitted, tick,
                                 CHANNEL[ev.kind]))
        return out

    def resident(self) -> int:
        return len(self._q)

    def resident_bytes(self) -> int:
        return sum(len(ev.encode()) for ev, _, _ in self._q)

    def resident_for(self, sid: int) -> int:
        return sum(1 for ev, _, _ in self._q if ev.stream == sid)

    def resident_bytes_for(self, sid: int) -> int:
        return sum(len(ev.encode()) for ev, _, _ in self._q if ev.stream == sid)

    def describe(self) -> Dict[str, int]:
        return {"shared/events": len(self._q)}

    # In a shared window there is no separate store to report; the whole
    # queue is simultaneously control's and data's contention point.
    def control_resident(self) -> int:
        return sum(1 for ev, _, _ in self._q if CHANNEL[ev.kind] == "control")

    def control_resident_bytes(self) -> int:
        return sum(len(ev.encode()) for ev, _, _ in self._q
                   if CHANNEL[ev.kind] == "control")

    def data_resident(self) -> int:
        return sum(1 for ev, _, _ in self._q if CHANNEL[ev.kind] == "data")

    def data_resident_bytes(self) -> int:
        return sum(len(ev.encode()) for ev, _, _ in self._q
                   if CHANNEL[ev.kind] == "data")


class SplitWindow(Link):
    """Control FIFO per direction; a data window per (direction, stream)."""

    name = "split"

    def __init__(self, slots: int = 4) -> None:
        if slots < 1:
            raise ValueError("slots must be >= 1")
        self.slots = slots
        self._ctl: Dict[str, List[Tuple[Event, int, int]]] = {FWD: [], REV: []}
        self._data: Dict[Tuple[str, int], Deque[Tuple[Event, int]]] = {}
        self._arrival = 0
        self._rr = 0
        self.peak_resident = 0

    def enqueue(self, ev: Event, direction: str, tick: int) -> bool:
        if CHANNEL[ev.kind] == "control":
            self._ctl[direction].append((ev, tick, self._arrival))
        else:
            key = (direction, ev.stream)
            self._data.setdefault(key, deque()).append((ev, tick))
        self._arrival += 1
        self.peak_resident = max(self.peak_resident, self.resident())
        return True

    # -- scheduling -----------------------------------------------------------
    def _data_pending(self) -> bool:
        return any(q for q in self._data.values())

    def _ctl_pop(self) -> Optional[Tuple[Event, str, int]]:
        """Most urgent control event across both directions; FIFO on a tie."""
        best: Optional[Tuple[int, int, str, int]] = None  # prio, arr, dir, i
        for direction in (FWD, REV):
            for i, (ev, _tick, arr) in enumerate(self._ctl[direction]):
                key = (control_priority(ev), arr, direction, i)
                if best is None or key[:2] < best[:2]:
                    best = key
        if best is None:
            return None
        _prio, _arr, direction, i = best
        ev, tick, _ = self._ctl[direction].pop(i)
        return ev, direction, tick

    def _data_pop(self) -> Optional[Tuple[Event, str, int]]:
        keys = sorted(k for k, q in self._data.items() if q)
        if not keys:
            return None
        key = keys[self._rr % len(keys)]
        self._rr += 1
        ev, tick = self._data[key].popleft()
        if not self._data[key]:
            del self._data[key]
        return ev, key[0], tick

    def advance(self, tick: int) -> List[Delivered]:
        out: List[Delivered] = []
        budget = self.slots
        data_pending = self._data_pending()
        # Reserve one slot for data whenever data waits, so a busy control
        # queue cannot starve the bulk path.
        ctl_cap = self.slots - 1 if data_pending and self.slots >= 2 else self.slots
        served_ctl = 0
        while budget and served_ctl < ctl_cap:
            picked = self._ctl_pop()
            if picked is None:
                break
            ev, direction, admitted = picked
            out.append(Delivered(ev, direction, admitted, tick,
                                 CHANNEL[ev.kind]))
            budget -= 1
            served_ctl += 1
        while budget:
            picked = self._data_pop()
            if picked is None:
                break
            ev, direction, admitted = picked
            out.append(Delivered(ev, direction, admitted, tick, "data"))
            budget -= 1
        return out

    def resident(self) -> int:
        n = sum(len(q) for q in self._ctl.values())
        return n + sum(len(q) for q in self._data.values())

    def _iter(self):
        for direction in (FWD, REV):
            for ev, _t, _a in self._ctl[direction]:
                yield ev
        for q in self._data.values():
            for ev, _t in q:
                yield ev

    def resident_bytes(self) -> int:
        return sum(len(ev.encode()) for ev in self._iter())

    def resident_for(self, sid: int) -> int:
        return sum(1 for ev in self._iter() if ev.stream == sid)

    def resident_bytes_for(self, sid: int) -> int:
        return sum(len(ev.encode()) for ev in self._iter() if ev.stream == sid)

    def describe(self) -> Dict[str, int]:
        d: Dict[str, int] = {}
        for direction in (FWD, REV):
            d[f"{direction}/control"] = len(self._ctl[direction])
        for (direction, sid), q in sorted(self._data.items()):
            d[f"{direction}/data[{sid}]"] = len(q)
        return d

    def control_resident(self) -> int:
        return sum(len(q) for q in self._ctl.values())

    def control_resident_bytes(self) -> int:
        return sum(len(ev.encode()) for direction in (FWD, REV)
                   for ev, _t, _a in self._ctl[direction])

    def data_resident(self) -> int:
        return sum(len(q) for q in self._data.values())

    def data_resident_bytes(self) -> int:
        return sum(len(ev.encode()) for q in self._data.values()
                   for ev, _t in q)
