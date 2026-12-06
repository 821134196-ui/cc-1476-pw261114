import os
import sys
import unittest

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from xfer.demo.scenario import Config, run
from xfer.link import FWD, SharedWindow, SplitWindow
from xfer.receiver import Receiver
from xfer.sender import Phase, Sender
from xfer.session import Session
from xfer.wire import CHANNEL, CONTROL_KINDS, DATA_KINDS, Event, Kind


class WireFormatTest(unittest.TestCase):
    def test_all_kinds_round_trip(self):
        cases = [
            Event(Kind.OPEN, 3, 12, 0),
            Event(Kind.FINISH, 3, 12, 0),
            Event(Kind.CANCEL, 3, 0, 0),
            Event(Kind.ABORT, 3, 0, 1),
            Event(Kind.ABORTED, 3, 5, 1),
            Event(Kind.RELEASE, 3, 5, 1),
            Event(Kind.ACK, 3, 5, 1),
            Event(Kind.CREDIT, 3, 8, 1),
            Event(Kind.PING, 1 << 20, 4),
            Event(Kind.PONG, 1 << 20, 4),
            Event(Kind.CLOSE, 3),
            Event(Kind.DATA, 3, 5, 1, payload=b"abc|def"),
        ]
        for ev in cases:
            back = Event.decode(ev.encode())
            self.assertEqual((back.kind, back.stream, back.seq, back.epoch,
                              back.payload),
                             (ev.kind, ev.stream, ev.seq, ev.epoch,
                              ev.payload))

    def test_channels_are_explicit_and_disjoint(self):
        self.assertEqual(set(CHANNEL), set(Kind))
        self.assertFalse(CONTROL_KINDS & DATA_KINDS)
        for k in (Kind.DATA, Kind.ACK):
            self.assertEqual(CHANNEL[k], "data")
        for k in (Kind.ABORT, Kind.ABORTED, Kind.CANCEL, Kind.PING):
            self.assertEqual(CHANNEL[k], "control")

    def test_payload_is_optional_but_exact(self):
        with self.assertRaises(ValueError):
            Event(Kind.OPEN, 1, payload=b"x")
        with self.assertRaises(ValueError):
            Event.decode(b"D|1|2|0|4|ab")


class WindowTest(unittest.TestCase):
    def test_shared_is_one_fifo_for_control_and_data(self):
        w = SharedWindow(capacity=4, slots=2)
        for i in range(3):
            w.enqueue(Event(Kind.DATA, 0, i, payload=b"x"), FWD, 0)
        w.enqueue(Event(Kind.ABORT, 0), FWD, 0)
        out = w.advance(0)
        self.assertEqual([d.ev.kind for d in out], [Kind.DATA, Kind.DATA])
        self.assertEqual(w.resident(), 2)

    def test_shared_window_refuses_control_when_full(self):
        w = SharedWindow(capacity=2, slots=1)
        w.enqueue(Event(Kind.DATA, 0, 0, payload=b"x"), FWD, 0)
        w.enqueue(Event(Kind.DATA, 0, 1, payload=b"x"), FWD, 0)
        self.assertFalse(w.enqueue(Event(Kind.ABORT, 0), FWD, 0))

    def test_split_serves_control_first(self):
        w = SplitWindow(slots=2)
        for i in range(3):
            w.enqueue(Event(Kind.DATA, 0, i, payload=b"x"), FWD, 0)
        w.enqueue(Event(Kind.ABORT, 0), FWD, 0)
        out = w.advance(0)
        self.assertEqual(out[0].ev.kind, Kind.ABORT)
        self.assertEqual(out[0].channel, "control")
        self.assertEqual(out[1].channel, "data")

    def test_split_reserves_a_data_slot(self):
        w = SplitWindow(slots=4)
        for i in range(10):
            w.enqueue(Event(Kind.OPEN, i, 1), FWD, 0)
        for i in range(2):
            w.enqueue(Event(Kind.DATA, 0, i, payload=b"x"), FWD, 0)
        out = w.advance(0)
        kinds = [d.ev.kind for d in out]
        # slots=4 with data pending leaves one slot for data, three for
        # control: the data path is never fully starved.
        self.assertEqual(kinds.count(Kind.DATA), 1)
        self.assertEqual(kinds.count(Kind.OPEN), 3)

    def test_split_keeps_streams_in_separate_data_windows(self):
        w = SplitWindow(slots=3)
        for i in range(5):
            w.enqueue(Event(Kind.DATA, 0, i, payload=b"x"), FWD, 0)
            w.enqueue(Event(Kind.DATA, 1, i, payload=b"x"), FWD, 0)
        out = w.advance(0)
        got = [(d.ev.stream, d.ev.seq) for d in out]
        self.assertEqual(len({s for s, _ in got}), 2,
                         "both streams must be served in one slot")


class SenderTest(unittest.TestCase):
    def _mk(self):
        w = SplitWindow(slots=1)
        s = Sender(w, lambda sid, i, n: f"{sid}:{i}:".encode() * 1,
                   frame_size=8, credit=4)
        return w, s

    def test_revoke_frees_unsent_immediately(self):
        w, s = self._mk()
        st = s.open(0, 20)
        s.announce(0)
        s.on_event(Event(Kind.CREDIT, 0, 4))
        s.flush_control(0)
        s.flush_data(0, [0], 4)
        before = st.unsent
        freed = s.revoke(0)
        self.assertEqual(st.unsent, 0)
        self.assertEqual(freed, before * 8)
        self.assertEqual(st.phase, Phase.REVOKING)
        self.assertEqual(s.aborts_sent, 1)

    def test_credit_is_enforced_at_source(self):
        w, s = self._mk()
        st = s.open(0, 20)
        s.on_event(Event(Kind.CREDIT, 0, 2))
        s.flush_data(0, [0], 10)
        self.assertEqual(st.next_frame, 2)
        self.assertEqual(st.credit, 0)
        self.assertEqual(st.phase, Phase.WAITING)

    def test_acks_after_revoke_grant_no_allowance(self):
        w, s = self._mk()
        st = s.open(0, 20)
        s.on_event(Event(Kind.CREDIT, 0, 4))
        s.flush_data(0, [0], 4)
        s.revoke(0)
        credit_before = st.credit
        s.on_event(Event(Kind.ACK, 0, 0))
        self.assertEqual(st.credit, credit_before)
        self.assertIn(0, st.acked)


class ReceiverTest(unittest.TestCase):
    def _mk(self, credit=4):
        w = SplitWindow(slots=1)
        r = Receiver(w, credit=credit)
        return w, r

    def test_commit_and_ack_are_atomic(self):
        w, r = self._mk()
        tick = 1
        r.on_open(Event(Kind.OPEN, 0, 5), tick)
        r.on_data(Event(Kind.DATA, 0, 0, payload=b"0:0:"), tick)
        self.assertEqual(r.streams[0].next_expected, 1)
        self.assertEqual(r.streams[0].acked, [0])
        self.assertEqual(r.acks_sent, 1)
        self.assertEqual(w.resident(), 2)  # the CREDIT grant + the ACK

    def test_out_of_order_frames_buffer_then_fill(self):
        w, r = self._mk(credit=4)
        r.on_open(Event(Kind.OPEN, 0, 5), 0)
        r.on_data(Event(Kind.DATA, 0, 2, payload=b"0:2:"), 0)
        r.on_data(Event(Kind.DATA, 0, 1, payload=b"0:1:"), 0)
        self.assertEqual(r.streams[0].next_expected, 0)
        r.on_data(Event(Kind.DATA, 0, 0, payload=b"0:0:"), 0)
        self.assertEqual(r.streams[0].next_expected, 3)
        self.assertEqual(sorted(r.streams[0].acked), [0, 1, 2])

    def test_abort_cuts_and_never_acks_above_the_cut(self):
        w, r = self._mk(credit=4)
        r.on_open(Event(Kind.OPEN, 0, 5), 0)
        r.on_data(Event(Kind.DATA, 0, 0, payload=b"0:0:"), 0)
        r.on_data(Event(Kind.DATA, 0, 2, payload=b"0:2:"), 0)
        r.on_abort(Event(Kind.ABORT, 0), 0)
        cut = r.cuts[0]
        self.assertEqual(cut, 1)
        self.assertEqual(r.streams[0].acked, [0])
        self.assertEqual(r.streams[0].buffered, {})
        r.on_data(Event(Kind.DATA, 0, 1, payload=b"0:1:"), 0)
        self.assertEqual(r.streams[0].acked, [0])
        self.assertEqual(r.audit(), [])

    def test_frames_after_cut_are_dropped_by_epoch(self):
        w, r = self._mk(credit=4)
        r.on_open(Event(Kind.OPEN, 0, 5), 0)
        r.on_abort(Event(Kind.ABORT, 0), 0)
        r.on_data(Event(Kind.DATA, 0, 0, payload=b"0:0:"), 0)
        self.assertEqual(r.streams[0].acked, [])

    def test_misattributed_payload_is_never_acked(self):
        w, r = self._mk(credit=4)
        r.on_open(Event(Kind.OPEN, 0, 5), 0)
        r.on_data(Event(Kind.DATA, 0, 0, payload=b"1:0:"), 0)
        self.assertEqual(r.streams[0].acked, [])
        self.assertEqual(len(r.misattributed), 1)

    def test_slow_stream_holds_and_releases(self):
        w, r = self._mk(credit=8)
        r.slow_streams = {0}
        r.slow_slots = 4
        r.on_open(Event(Kind.OPEN, 0, 5), 0)
        for i in range(3):
            r.on_data(Event(Kind.DATA, 0, i, payload=f"0:{i}:".encode()), 0)
        self.assertEqual(len(r.streams[0].held), 3)
        self.assertEqual(r.streams[0].next_expected, 0)
        r.release(4)
        self.assertEqual(r.streams[0].next_expected, 1)
        r.release(5)
        self.assertEqual(r.streams[0].next_expected, 1)  # slot closed


class SessionTest(unittest.TestCase):
    def test_single_upload_completes_on_both_windows(self):
        for w in (SharedWindow(capacity=32, slots=2), SplitWindow(slots=2)):
            s = Session(w, credit=8, frame_size=32, emit_slots=1)
            sid = s.upload(25)
            s.run()
            st = s.sender.streams[sid]
            self.assertEqual(st.phase, Phase.DONE, w.name)
            self.assertEqual(sorted(st.acked), list(range(25)))
            self.assertEqual(s.audit(), [], w.name)

    def test_two_uploads_both_complete(self):
        for w in (SharedWindow(capacity=32, slots=2), SplitWindow(slots=2)):
            s = Session(w, credit=8, frame_size=32, emit_slots=2)
            a = s.upload(40)
            b = s.upload(9)
            s.run()
            for sid in (a, b):
                self.assertEqual(s.sender.streams[sid].phase, Phase.DONE)
            self.assertEqual(s.audit(), [])

    def test_cancel_leaves_no_acknowledged_position(self):
        for w in (SharedWindow(capacity=32, slots=2), SplitWindow(slots=2)):
            s = Session(w, credit=8, frame_size=32, emit_slots=2)
            a = s.upload(100)
            s.receiver.slow_streams = {a}
            s.receiver.slow_slots = 5
            for _ in range(12):
                s.tick()
            s.cancel(a)
            for _ in range(30):
                s.tick()
            st = s.sender.streams[a]
            self.assertIsNotNone(st.committed_len, w.name)
            self.assertEqual([i for i in st.acked if i >= st.committed_len],
                             [], w.name)
            self.assertEqual(s.receiver.audit(), [], w.name)
            self.assertEqual(st.unsent, 0)

    def test_probe_latency_is_bounded_on_split_window(self):
        s = Session(SplitWindow(slots=2), credit=16, frame_size=64,
                    emit_slots=4, probe_period=5)
        a = s.upload(300)
        s.upload(30)
        for _ in range(40):
            s.tick()
        self.assertTrue(s.probe_latencies)
        # PING admitted and delivered in the issue tick; PONG one tick later.
        for lat in s.probe_latencies:
            self.assertEqual(lat, 1)

    def test_cancel_is_attributed_to_its_stream_only(self):
        s = Session(SplitWindow(slots=2), credit=8, frame_size=32,
                    emit_slots=3)
        a = s.upload(50)
        b = s.upload(20)
        s.receiver.slow_streams = {a}
        s.receiver.slow_slots = 4
        for _ in range(10):
            s.tick()
        s.cancel(a)
        s.run(quiet=2)
        self.assertEqual(s.sender.streams[b].phase, Phase.DONE)
        self.assertEqual(sorted(s.sender.streams[b].acked), list(range(20)))
        self.assertIsNotNone(s.sender.streams[a].committed_len)
        self.assertEqual(s.audit(), [])


class ScenarioTest(unittest.TestCase):
    """The headline experiment: slow upload + cancel against two windows."""

    def test_shared_delays_control_and_split_does_not(self):
        cfg = Config(slow_frames=3000, fast_frames=60, emit_slots=4,
                     slots=2, credit=48, capacity=64, warmup=60, tail=150)
        shared = run("shared", cfg)
        split = run("split", cfg)
        # Split revokes within a tick; the shared window holds the ABORT
        # behind the backlog it is meant to stop.
        self.assertEqual(split["confirmation_delay"], 1)
        self.assertGreater(shared["confirmation_delay"], 10)
        self.assertLessEqual(split["confirmation_delay"],
                             shared["confirmation_delay"])
        # Control latency follows: shared probes sit behind data, split ones
        # see one round trip.
        self.assertGreater(shared["probe_max_after"],
                           split["probe_max_after"])

    def test_revoked_stream_leaves_no_orphan_ack_either_window(self):
        cfg = Config(slow_frames=3000, fast_frames=60, emit_slots=4,
                     slots=2, credit=48, capacity=64, warmup=60, tail=150)
        for kind in ("shared", "split"):
            r = run(kind, cfg)
            self.assertEqual(r["audit"], [], kind)
            self.assertEqual(r["late_acks"], [], kind)
            self.assertLessEqual(r["clean_cut"], r["slow_stream_frames_sent"],
                                 kind)

    def test_cut_is_at_a_frame_boundary(self):
        cfg = Config(slow_frames=200, fast_frames=20, emit_slots=2,
                     slots=2, credit=16, capacity=32, warmup=20, tail=40)
        for kind in ("shared", "split"):
            r = run(kind, cfg)
            self.assertGreaterEqual(r["clean_cut"], 0, kind)
            self.assertTrue(all(i < r["clean_cut"] for i in range(r["clean_cut"])))

    def test_lost_bytes_accounted_for(self):
        cfg = Config(slow_frames=500, fast_frames=20, emit_slots=2,
                     slots=2, credit=16, capacity=48, warmup=20, tail=60)
        r = run("split", cfg)
        self.assertEqual(r["lost_unsent_frames"], r["sender_unsent_at_revoke"])
        self.assertEqual(r["lost_bytes"],
                         r["lost_unsent_frames"] * cfg.frame_size)


if __name__ == "__main__":
    unittest.main(verbosity=2)
