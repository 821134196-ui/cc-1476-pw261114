# Multi-stream transfer: revoking one upload without blocking control

A deterministic simulator of a sender/receiver pair that carries several
uploads at once, plus the experiment the task asks for: slow one upload, keep
issuing control operations, revoke that upload, and compare a **shared
window** against **split windows**.

    python3 -m xfer.report           # the comparison table (also in REPORT.txt)
    python3 -m unittest discover -s tests

## What is modelled

| file | role |
| --- | --- |
| `xfer/wire.py` | Event kinds, explicit `control`/`data` channels, one uniform wire encoding, dense non-recycled stream ids |
| `xfer/link.py` | `SharedWindow` (one bounded FIFO for everything) and `SplitWindow` (per-direction control FIFO + per-stream data window) |
| `xfer/sender.py` | Multi-stream queueing, per-stream credit enforced at the source, **local-first** revocation |
| `xfer/receiver.py` | Per-stream credit, commit-and-ACK as one act, held buffers for a slow consumer, clean-cut cleanup |
| `xfer/session.py` | Tick loop, application marks, cancellation decisions, PING/PONG liveness probes, audit |
| `xfer/demo/scenario.py` | The slow-upload + cancel experiment, run for each window |
| `xfer/report.py` | Side-by-side table |

## The design points the experiment exercises

**Two channels, always.** Control events (`OPEN`, `FINISH`, `ABORT`, `ABORTED`,
`CREDIT`, `PING`/`PONG`) never share a queue with `DATA`/`ACK` in the split
design. In the shared design they do, by construction, and that is what the
numbers expose.

**Explicit credit, per stream.** Each stream gets a fixed frame allowance via a
`CREDIT` control event; every committed frame returns exactly one unit through
its ACK. The sender refuses to emit without credit and goes `WAITING` instead
of growing a queue. A slow upload therefore *cannot* consume another stream's
allowance or inflate memory behind it.

**Local-first revocation.** On cancel the sender drops its unsent frames and
forfeits the remaining allowance in the same call, then puts one `ABORT` on the
control channel. It does not wait for the link to drain. The receiver folds the
stream at `next_expected` -- the first frame not yet durably committed -- and
returns that cut as `ABORTED` on control. Buffered, held, and in-link frames
above the cut are dropped and never acknowledged.

**Attribution by construction.** Frame payloads embed `stream:index:`; the
receiver refuses to commit (and therefore to ACK) a frame whose bytes disagree
with the index it arrives under. Stream ids are allocated once and never reused,
and events carry an epoch, so a late packet from a revoked stream can never
alias a later upload. The audit checks, on both endpoints, that every ACK a
revoked stream ever received has an index below its cut.

## Results (`REPORT.txt`, default congested config)

Slow upload A (3000 frames) and fast upload B (60 frames) share a link that
moves 2 events/tick while the application produces up to 4. A drains slowly and
A is cancelled after 60 ticks.

| metric | shared window | split windows |
| --- | ---: | ---: |
| cancel → confirmation (ticks) | **46** | **1** |
| ACKs at/after the clean cut | none | none |
| control events queued at cancel | **11** | **0** |
| probe latency p50 after cancel | 6 | **1** |
| probe latency max after cancel | **63** | **1** |
| peak link occupancy (events) | 64 | 87 |
| peak receiver-held frames | 38 | **20** |
| audit violations | none | none |

Reading of the contrast:

* **Control latency.** In the shared window an `ABORT` (and every PING/PONG)
  lands behind the bulk backlog; probes climb from 2 to 63 ticks. With split
  windows control has its own queue and policy, so every probe round trip is a
  flat 1 tick and the cancel is confirmed on the next tick.
* **Memory.** The cancel frees the sender's unsent store immediately either
  way (that store is above the link). What differs is *what else* is resident:
  at the cancel instant the shared link already holds ~47 data events plus 11
  control events; the split link's backlog is confined to per-stream data
  windows, and the receiver never holds more than one slow-stream frame per
  admitted release, keeping `receiver-held` lower (20 vs 38 frames).
* **Attribution.** Neither window leaves a frame that was acknowledged after the
  cut, and both audits are clean. The cut is at a frame boundary
  (`next_expected`), and `late_acks` is empty for both, so "no un-attributable
  acknowledged position" holds under both designs -- the split window's gain is
  latency and confinement of memory, not correctness.

## Notes and honest limits

* The simulator is event-driven and deterministic; ticks are abstract. Latency
  is in ticks and bytes are real wire bytes from a uniform encoding, so
  comparisons between the two windows are meaningful, absolute values are not.
* `SplitWindow` reserves one data slot per tick when data is pending so
  control cannot starve bulk; that is why split link occupancy can be *higher*
  (87 vs 64) even though its control latency is lower -- a wider, partitioned
  window rather than a single deep queue.
* A slow *application* drain is modelled at the receiver by a per-stream hold
  budget (`slow_slots`), not by a socket-level rate limit; the point is to make
  a backlog form in front of the cancellation, which it does.
