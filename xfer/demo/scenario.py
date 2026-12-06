"""The experiment the task asks for, expressed once and run twice.

One fast upload (B) and one *deliberately slow, large* upload (A) share a
link.  The receiver drains A slowly, so A accumulates a backlog.  While a
continuous control probe (PING/PONG every few ticks) runs, A is cancelled and
the two window designs are compared on:

  * confirmation delay  -- decided tick -> revocation confirmed at sender;
  * control latency     -- probe round trips around the cancellation;
  * memory              -- sender-held frames, receiver-held frames, and the
                          link window at the moment of the decision;
  * attribution         -- every ACK a revoked stream ever received, checked
                          against its clean cut and against payload bytes.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Dict, List, Optional

from ..link import SharedWindow, SplitWindow
from ..session import Session


@dataclass
class Config:
    slow_frames: int = 3000         # upload A: large and slow
    fast_frames: int = 60           # upload B: small and quick
    frame_size: int = 64
    credit: int = 48
    emit_slots: int = 4             # application production per tick
    slots: int = 2                  # link moves per tick
    capacity: int = 64              # shared-window capacity (ignored by split)
    warmup: int = 60                # ticks before cancelling A
    decision_delay: int = 3         # operator -> sender control path
    slow_slots: int = 6             # A drains one frame per 6 ticks
    probe_period: int = 5
    tail: int = 150                 # ticks observed after the cancellation


def run(kind: str, cfg: Config = Config()) -> Dict[str, object]:
    if kind == "shared":
        link = SharedWindow(capacity=cfg.capacity, slots=cfg.slots)
    elif kind == "split":
        link = SplitWindow(slots=cfg.slots)
    else:
        raise ValueError(f"unknown window {kind!r}")

    s = Session(link, credit=cfg.credit, frame_size=cfg.frame_size,
                emit_slots=cfg.emit_slots, probe_period=cfg.probe_period)
    slow = s.upload(cfg.slow_frames)
    fast = s.upload(cfg.fast_frames)
    s.receiver.slow_streams = {slow}
    s.receiver.slow_slots = cfg.slow_slots


    for _ in range(cfg.warmup):
        s.tick()
    probe_before = list(s.probe_latencies)
    s.cancel(slow, decide_after=cfg.decision_delay)
    for _ in range(cfg.tail):
        s.tick()

    m = s.marks[slow]
    st = s.sender.streams[slow]
    cost = s.revocation_cost(slow)
    after = s.probe_latencies[len(probe_before):]
    before = probe_before[-3:] if len(probe_before) >= 3 else probe_before

    return {
        "window": kind,
        "revoke_tick": m.revoke_tick,
        "confirmed_tick": m.revoked_tick,
        "confirmation_delay": cost["confirmation_delay"],
        "clean_cut": st.committed_len,
        "acked_before_cut": sum(1 for i in st.acked
                                if st.committed_len is not None
                                and i < st.committed_len),
        "late_acks": [i for i in st.acked if st.committed_len is not None
                      and i >= st.committed_len],
        "lost_unsent_frames": cost["lost_unsent_frames"],
        "lost_bytes": cost["lost_bytes"],
        "link_events_for_stream_at_revoke": cost["link_events_for_stream"],
        "link_bytes_for_stream_at_revoke": cost["link_bytes_for_stream"],
        "link_events_at_revoke": cost["link_events_at_revoke"],
        "link_bytes_at_revoke": cost["link_bytes_at_revoke"],
        "link_control_events_at_revoke": cost["link_control_events_at_revoke"],
        "link_data_events_at_revoke": cost["link_data_events_at_revoke"],
        "link_data_bytes_at_revoke": cost["link_data_bytes_at_revoke"],
        "sender_unsent_at_revoke": cost["sender_unsent_at_revoke"],
        "receiver_held_at_revoke": cost["receiver_held_at_revoke"],
        "sender_unsent_at_revoke": cost["lost_unsent_frames"],
        "probe_latency_before": before,
        "probe_latency_after": after,
        "probe_p50_after": _p50(after),
        "probe_max_after": max(after) if after else None,
        "control_bytes": s.control_bytes,
        "data_bytes": s.data_bytes,
        "link_peak_events": link.peak_resident,
        "sender_peak_unsent": s.sender.peak_unsent_frames,
        "receiver_peak_held": s.receiver.peak_held_frames,
        "receiver_peak_buffered": s.receiver.peak_buffered_frames,
        "audit": s.audit(),
        "fast_stream_done": len(s.sender.streams[fast].acked),
        "slow_stream_frames_sent": s.sender.streams[slow].next_frame,
        "ticks": s.now,
    }


def _p50(xs: List[int]) -> Optional[int]:
    if not xs:
        return None
    xs = sorted(xs)
    return xs[len(xs) // 2]
