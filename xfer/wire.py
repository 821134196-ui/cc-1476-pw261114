"""Wire format for a two-channel, multi-stream transfer link.

The whole experiment hinges on *where control messages sit relative to bulk
data*, so the wire distinguishes them from the start:

* ``data`` channel    -- ``DATA`` frames and their per-frame ``ACK``s.
* ``control`` channel -- everything that changes what a stream *is*: OPEN,
  FINISH, CANCEL, ABORT, ABORTED, CREDIT, PING/PONG, RELEASE, CLOSE.

Encoding is uniform -- ``code|stream|seq|epoch|payload_len|payload`` -- so the
byte ledger counts real bytes.  Every event names a stream and an epoch, which
is what makes every acknowledged position attributable: stream ids are dense,
allocated once, and never recycled, so a late packet from a revoked stream can
never be mistaken for a fresh upload.

``seq`` is a kind-specific counter, never silently repurposed:

* OPEN / FINISH  -> declared frame count
* DATA / ACK     -> frame index
* ABORTED        -> the receiver's clean cut (frames committed)
* CREDIT         -> the number of frames granted / returned
* PING / PONG    -> probe sequence number
* others         -> 0
"""

from __future__ import annotations

import enum
from dataclasses import dataclass
from typing import Dict


class Kind(enum.Enum):
    OPEN = "open"          # sender -> receiver: a stream begins
    DATA = "data"          # sender -> receiver: one payload frame
    FINISH = "finish"      # sender -> receiver: every frame submitted
    CANCEL = "cancel"      # operator -> sender: revoke this upload
    ABORT = "abort"        # sender -> receiver: stop this stream here
    ABORTED = "aborted"    # receiver -> sender: cut applied, here is the cut
    RELEASE = "release"    # either -> other: the stream is folded
    ACK = "ack"            # receiver -> sender: frame committed, credit back
    CREDIT = "credit"      # receiver -> sender: explicit window grant
    PING = "ping"          # operator -> sender: control liveness probe
    PONG = "pong"          # sender -> operator: probe answer
    CLOSE = "close"        # orderly teardown


_WIRE_CODE: Dict[Kind, str] = {
    Kind.OPEN: "O", Kind.DATA: "D", Kind.FINISH: "F", Kind.CANCEL: "N",
    Kind.ABORT: "X", Kind.ABORTED: "B", Kind.RELEASE: "R", Kind.ACK: "A",
    Kind.CREDIT: "C", Kind.PING: "P", Kind.PONG: "Q", Kind.CLOSE: "Z",
}
_CODE_KIND = {v: k for k, v in _WIRE_CODE.items()}

# Which window an event belongs to.  CANCEL and ABORT are about data streams
# yet travel on control: they are the messages that must never wait behind the
# data they are meant to stop.
CHANNEL: Dict[Kind, str] = {
    Kind.OPEN: "control", Kind.DATA: "data", Kind.FINISH: "control",
    Kind.CANCEL: "control", Kind.ABORT: "control", Kind.ABORTED: "control",
    Kind.RELEASE: "control", Kind.ACK: "data", Kind.CREDIT: "control",
    Kind.PING: "control", Kind.PONG: "control", Kind.CLOSE: "control",
}
CONTROL_KINDS = frozenset(k for k, c in CHANNEL.items() if c == "control")
DATA_KINDS = frozenset(k for k, c in CHANNEL.items() if c == "data")

# Control events that carry a directive rather than bookkeeping.  A split
# scheduler serves these first; a shared FIFO cannot.
URGENT = frozenset({Kind.CANCEL, Kind.ABORT, Kind.ABORTED, Kind.RELEASE})

# Probe stream ids live above the upload id space.  Both spaces are dense and
# never recycled; the kind tells the auditor which space an id belongs to.
PROBE_BASE = 1 << 20


@dataclass(frozen=True, slots=True)
class Event:
    kind: Kind
    stream: int
    seq: int = 0
    epoch: int = 0
    tag: str = ""            # diagnostic only, never on the wire
    payload: bytes = b""

    def __post_init__(self) -> None:
        if self.stream < 0:
            raise ValueError("stream ids are non-negative")
        if self.seq < 0:
            raise ValueError("seq must be non-negative")
        if self.kind is not Kind.DATA and self.payload:
            raise ValueError("only DATA carries a payload")

    # -- wire ----------------------------------------------------------------
    def encode(self) -> bytes:
        head = b"|".join((
            _WIRE_CODE[self.kind].encode(),
            str(self.stream).encode(),
            str(self.seq).encode(),
            str(self.epoch).encode(),
            str(len(self.payload)).encode(),
        ))
        return head + b"|" + self.payload

    @staticmethod
    def decode(raw: bytes) -> "Event":
        parts = raw.split(b"|", 5)
        if len(parts) != 6:
            raise ValueError(f"malformed event {raw!r}")
        code, sid, seq, epoch, n, rest = parts
        n_i = int(n)
        if len(rest) != n_i:
            raise ValueError(f"payload {len(rest)}B != declared {n_i}B")
        kind = _CODE_KIND[code.decode()]
        if n_i and kind is not Kind.DATA:
            raise ValueError("non-DATA event carries a payload")
        return Event(kind, int(sid), int(seq), int(epoch), payload=rest)

    def __str__(self) -> str:
        base = f"{self.kind.value.upper()}(s{self.stream},q{self.seq},e{self.epoch})"
        if self.kind is Kind.DATA:
            return f"{base}[{len(self.payload)}B]"
        return base + (f"[{self.tag}]" if self.tag else "")


def wire_cost(ev: Event) -> int:
    return len(ev.encode())


class IdAllocator:
    """Dense ids, allocated once, never recycled.

    Non-reuse is the structural guarantee behind attribution: an ACK or a
    stray frame from a revoked stream still carries the id (and epoch) of that
    stream, and can never alias a later upload.
    """

    def __init__(self, start: int = 0) -> None:
        self._next = start

    def allocate(self) -> int:
        sid = self._next
        self._next += 1
        return sid

    @property
    def high_water(self) -> int:
        return self._next


class ProbeIds:
    """Probe ids from the reserved space above PROBE_BASE."""

    def __init__(self) -> None:
        self._alloc = IdAllocator(PROBE_BASE)

    def allocate(self) -> int:
        return self._alloc.allocate()
