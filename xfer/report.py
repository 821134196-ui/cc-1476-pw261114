"""Render the two-window comparison as a human- and machine-readable report."""

from __future__ import annotations

from typing import Dict, List

from .demo.scenario import Config, run

KEYS = [
    ("confirmation_delay", "Cancel -> confirmation (ticks)"),
    ("clean_cut", "Clean cut (frames committed)"),
    ("late_acks", "ACKs at/after the cut"),
    ("sender_unsent_at_revoke", "Sender-held frames at cancel"),
    ("receiver_held_at_revoke", "Receiver-held frames at cancel"),
    ("link_events_at_revoke", "Link events at cancel"),
    ("link_control_events_at_revoke", "  of which control"),
    ("link_data_events_at_revoke", "  of which data"),
    ("link_data_bytes_at_revoke", "Link data bytes at cancel"),
    ("probe_p50_after", "Probe latency p50 after cancel"),
    ("probe_max_after", "Probe latency max after cancel"),
    ("sender_peak_unsent", "Peak sender-unsent frames"),
    ("link_peak_events", "Peak link occupancy (events)"),
    ("receiver_peak_held", "Peak receiver-held frames"),
    ("control_bytes", "Total control bytes"),
    ("data_bytes", "Total data bytes"),
    ("audit", "Audit violations"),
]


def compare(cfg: Config | None = None) -> Dict[str, Dict[str, object]]:
    cfg = cfg or Config()
    return {kind: run(kind, cfg) for kind in ("shared", "split")}


def render(cfg: Config | None = None) -> str:
    cfg = cfg or Config()
    rows = compare(cfg)
    shared, split = rows["shared"], rows["split"]
    width = 28
    lines: List[str] = []
    lines.append("Multi-stream transfer: shared window vs split window")
    lines.append("=" * 72)
    lines.append(f"config: {cfg}")
    lines.append("")
    header = f"{'metric':<{width}}{'shared':>14}{'split':>14}"
    lines.append(header)
    lines.append("-" * len(header))
    for key, label in KEYS:
        lines.append(f"{label:<{width}}{str(shared[key]):>14}"
                     f"{str(split[key]):>14}")
    lines.append("")
    lines.append("Probe latency sequence around the cancellation")
    lines.append(f"  shared before: {shared['probe_latency_before']}")
    lines.append(f"  shared after : {shared['probe_latency_after'][:12]}")
    lines.append(f"  split  before: {split['probe_latency_before']}")
    lines.append(f"  split  after : {split['probe_latency_after'][:12]}")
    lines.append("")
    verdict = []
    if not shared["late_acks"] and not split["late_acks"]:
        verdict.append("no orphaned acknowledged position on either window")
    if not shared["audit"] and not split["audit"]:
        verdict.append("audit clean on both windows")
    verdict.append(
        f"shared paid {shared['confirmation_delay']} ticks for its cancel, "
        f"split paid {split['confirmation_delay']}")
    hidden = shared["link_control_events_at_revoke"] - 0
    if hidden > 0:
        verdict.append(
            f"at the cancel instant the shared link held {hidden} control "
            f"events queued behind "
            f"{shared['link_data_events_at_revoke']} data events")
    lines.append("Verdict: " + "; ".join(verdict))
    return "\n".join(lines)


if __name__ == "__main__":
    print(render())
