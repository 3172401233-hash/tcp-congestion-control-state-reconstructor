# -*- coding: utf-8 -*-
"""CongestionReconstructor 单元测试。兼容 Python 3.8.2。"""

import unittest

from congestion_reconstructor import (
    Confidence,
    CongestionReconstructor,
    Event,
    EventKind,
    Phase,
)

MSS = 1460


def send(ts, seq, length=MSS):
    return Event(timestamp=ts, kind=EventKind.SEND, seq=seq, length=length)


def ack(ts, ack_no, sack=(), rwnd=None):
    return Event(timestamp=ts, kind=EventKind.ACK, ack=ack_no,
                 sack_blocks=tuple(sack), rwnd=rwnd)


def retransmit(ts, seq, reason, length=MSS):
    return Event(timestamp=ts, kind=EventKind.RETRANSMIT, seq=seq,
                 length=length, reason=reason)


def last_sample(result):
    return result.samples[-1]


class SlowStartTest(unittest.TestCase):
    def test_slow_start_grows_exponentially(self):
        events = []
        t = 0.0
        for i in range(4):
            events.append(send(t, i * MSS))
            t += 0.01
        for i in range(4):
            events.append(ack(t, (i + 1) * MSS))
            t += 0.05
        result = CongestionReconstructor().reconstruct(events)
        sample = last_sample(result)
        self.assertEqual(sample.phase, Phase.SLOW_START)
        # 初始 cwnd=10, 4 个 ACK 各确认 1 个 MSS -> 14
        self.assertAlmostEqual(sample.cwnd, 14.0)


class FastRetransmitTest(unittest.TestCase):
    def _build(self):
        events = []
        t = 0.0
        for i in range(8):
            events.append(send(t, i * MSS))
            t += 0.01
        # 第 2 段(seq=MSS)丢失, 后续 ACK 都是 dup ACK(ack=MSS)
        events.append(ack(t, MSS))          # 确认第 1 段
        t += 0.05
        for _ in range(3):
            events.append(ack(t, MSS))      # 3 个 dup ACK
            t += 0.05
        events.append(retransmit(t, MSS, "fast"))
        t += 0.05
        events.append(ack(t, 8 * MSS))      # 恢复 ACK, 确认全部
        return events

    def test_fast_retransmit_enters_and_exits_recovery(self):
        result = CongestionReconstructor().reconstruct(self._build())
        triggers = [tr.trigger for tr in result.transitions]
        self.assertIn("triple_duplicate_ack", triggers)
        self.assertIn("recovery_ack", triggers)

        fr = next(tr for tr in result.transitions
                  if tr.trigger == "triple_duplicate_ack")
        self.assertEqual(fr.new_phase, Phase.FAST_RECOVERY)
        # 进入快速恢复时 ssthresh = cwnd/2, cwnd = ssthresh + 3
        self.assertAlmostEqual(fr.ssthresh, max(fr.cwnd - 3.0, 2.0))

        sample = last_sample(result)
        self.assertEqual(sample.phase, Phase.CONGESTION_AVOIDANCE)
        self.assertAlmostEqual(sample.cwnd, sample.ssthresh)

    def test_fast_retransmit_counts_lost_segment(self):
        result = CongestionReconstructor().reconstruct(self._build())
        fr_samples = [s for s in result.samples
                      if s.phase is Phase.FAST_RECOVERY]
        self.assertTrue(fr_samples)
        self.assertGreaterEqual(fr_samples[0].estimated_lost, 1)


class TimeoutRecoveryTest(unittest.TestCase):
    def test_timeout_resets_to_slow_start(self):
        events = []
        t = 0.0
        for i in range(6):
            events.append(send(t, i * MSS))
            t += 0.01
        events.append(ack(t, 4 * MSS))
        t += 0.05
        events.append(retransmit(t, 4 * MSS, "timeout"))
        t += 0.05
        events.append(ack(t, 6 * MSS))
        result = CongestionReconstructor().reconstruct(events)

        rto = next(tr for tr in result.transitions
                   if tr.trigger == "retransmission_timeout")
        self.assertEqual(rto.new_phase, Phase.SLOW_START)
        self.assertAlmostEqual(rto.cwnd, 1.0)

        sample = last_sample(result)
        self.assertEqual(sample.phase, Phase.SLOW_START)
        # 重传时刻应已计入丢失估计(恢复 ACK 确认后归零属正常)
        at_rto = next(s for s in result.samples
                      if s.timestamp == rto.timestamp)
        self.assertGreaterEqual(at_rto.estimated_lost, 1)


class MissingAckTest(unittest.TestCase):
    def test_long_gap_marks_undecidable_interval(self):
        events = [
            send(0.0, 0),
            send(0.01, MSS),
            ack(0.05, 2 * MSS),
            # 5 秒无事件 -> 不可判定
            send(6.0, 2 * MSS),
            ack(6.1, 3 * MSS),
        ]
        result = CongestionReconstructor(max_gap=2.0).reconstruct(events)
        self.assertEqual(len(result.undecidable), 1)
        iv = result.undecidable[0]
        self.assertAlmostEqual(iv.start, 0.05)
        self.assertAlmostEqual(iv.end, 6.0)
        unknown = [s for s in result.samples
                   if s.confidence is Confidence.UNKNOWN]
        self.assertTrue(unknown)

    def test_missing_ack_marks_low_confidence(self):
        events = [
            send(0.0, 0),
            ack(0.05, MSS),
            # 之后持续发送但没有任何 ACK 样本
            send(2.0, MSS),
            send(2.5, 2 * MSS),
        ]
        result = CongestionReconstructor(ack_timeout=1.0).reconstruct(events)
        low = [s for s in result.samples
               if s.confidence is Confidence.LOW]
        self.assertTrue(low)
        self.assertIn("missing ACK", low[0].note)

    def test_throughput_flagged_erroneous_across_gap(self):
        events = [
            send(0.0, 0),
            ack(0.05, MSS),
            send(5.0, MSS),
            ack(5.05, 2 * MSS),
        ]
        result = CongestionReconstructor(max_gap=1.0).reconstruct(events)
        self.assertTrue(result.throughput)
        erroneous = [tp for tp in result.throughput if tp.erroneous]
        self.assertTrue(erroneous)


class OutOfOrderTest(unittest.TestCase):
    def test_out_of_order_events_are_sorted(self):
        ordered = [
            send(0.0, 0),
            send(0.01, MSS),
            ack(0.05, MSS),
            ack(0.10, 2 * MSS),
        ]
        shuffled = [ordered[3], ordered[0], ordered[2], ordered[1]]
        r1 = CongestionReconstructor().reconstruct(ordered)
        r2 = CongestionReconstructor().reconstruct(shuffled)
        self.assertEqual(
            [(s.timestamp, s.cwnd, s.phase) for s in r1.samples],
            [(s.timestamp, s.cwnd, s.phase) for s in r2.samples],
        )


class RestartTest(unittest.TestCase):
    def test_restart_resets_state(self):
        events = [
            send(0.0, 0),
            ack(0.05, MSS),
            ack(0.10, MSS),
            ack(0.15, MSS),
            ack(0.20, MSS),   # 触发快速恢复
            Event(timestamp=0.5, kind=EventKind.RESTART),
            send(0.6, 0),
            ack(0.65, MSS),
        ]
        result = CongestionReconstructor().reconstruct(events)
        restart = next(tr for tr in result.transitions
                       if tr.trigger == "connection_restart")
        self.assertEqual(restart.new_phase, Phase.SLOW_START)
        after = [s for s in result.samples if s.timestamp > 0.5]
        self.assertEqual(after[0].cwnd, 10.0)
        self.assertEqual(after[0].estimated_lost, 0)


class SackTest(unittest.TestCase):
    def test_sack_marks_unsacked_segments_lost(self):
        events = [
            send(0.0, 0),
            send(0.01, MSS),
            send(0.02, 2 * MSS),
            # 第 2 段丢失, 第 3 段被 SACK
            ack(0.05, MSS, sack=[(2 * MSS, 3 * MSS)]),
        ]
        result = CongestionReconstructor().reconstruct(events)
        sample = last_sample(result)
        self.assertGreaterEqual(sample.estimated_lost, 1)


if __name__ == "__main__":
    unittest.main()
