"""TCP 拥塞状态重建器。

从不完整的抓包/采样事件流中重建发送方拥塞控制状态:
cwnd、ssthresh、阶段(慢启动/拥塞避免/快速恢复)、估计丢失包,
并标记错误吞吐、状态转折点与不可判定区间。

本模块不抓取真实报文, 仅消费调用方提供的事件序列。
兼容 Python 3.8.2。
"""

from dataclasses import dataclass, field
from enum import Enum
from typing import List, Optional, Sequence, Tuple


class EventKind(Enum):
    SEND = "send"                # 发送一个数据段
    ACK = "ack"                  # 累积 ACK(可携带 SACK 块与接收窗口)
    LOSS = "loss"                # 外部观测/推断的丢包
    RTT = "rtt"                  # RTT 采样
    WINDOW = "window"            # 接收窗口(rwnd)更新
    RETRANSMIT = "retransmit"    # 重传(快速重传或超时重传)
    RESTART = "restart"          # 连接重启/新连接


class Phase(Enum):
    SLOW_START = "slow_start"
    CONGESTION_AVOIDANCE = "congestion_avoidance"
    FAST_RECOVERY = "fast_recovery"


class Confidence(Enum):
    HIGH = "high"
    LOW = "low"
    UNKNOWN = "unknown"          # 不可判定


@dataclass
class Event:
    """单条输入事件。timestamp 单位: 秒(浮点)。"""

    timestamp: float
    kind: EventKind
    seq: Optional[int] = None                 # SEND/LOSS/RETRANSMIT 的序号
    length: int = 0                           # 段长度(字节)
    ack: Optional[int] = None                 # ACK 的累积确认号
    sack_blocks: Tuple[Tuple[int, int], ...] = ()   # SACK 块 [(left, right), ...]
    rwnd: Optional[int] = None                # 接收窗口(字节)
    rtt: Optional[float] = None               # RTT 采样(秒)
    reason: str = ""                          # RETRANSMIT: "fast" / "timeout" / ""
    arrival: int = 0                          # 内部: 到达顺序, 用于稳定排序


@dataclass
class StateSample:
    """某个时间点重建出的拥塞状态。"""

    timestamp: float
    cwnd: float                               # 单位: MSS
    ssthresh: float                           # 单位: MSS
    phase: Phase
    flight_size: int                          # 估计在途字节
    estimated_lost: int                       # 估计丢失段数
    confidence: Confidence
    note: str = ""


@dataclass
class TransitionPoint:
    """状态转折点(阶段切换或 ssthresh 重设)。"""

    timestamp: float
    old_phase: Phase
    new_phase: Phase
    trigger: str
    cwnd: float
    ssthresh: float


@dataclass
class UndecidableInterval:
    """因数据缺失而无法判定状态的区间。"""

    start: float
    end: float
    reason: str


@dataclass
class ThroughputSample:
    """两个 ACK 之间的吞吐估计; erroneous=True 表示不可信。"""

    timestamp: float
    bytes_per_second: float
    erroneous: bool
    reason: str = ""


@dataclass
class ReconstructionResult:
    samples: List[StateSample] = field(default_factory=list)
    transitions: List[TransitionPoint] = field(default_factory=list)
    undecidable: List[UndecidableInterval] = field(default_factory=list)
    throughput: List[ThroughputSample] = field(default_factory=list)


class CongestionReconstructor:
    """NewReno 风格的拥塞状态重建器。

    用法:
        r = CongestionReconstructor()
        result = r.reconstruct(events)   # events 可乱序
    """

    DUPACK_THRESHOLD = 3

    def __init__(
        self,
        mss: int = 1460,
        initial_cwnd: float = 10.0,
        initial_ssthresh: float = 65535.0,
        max_gap: float = 2.0,
        ack_timeout: float = 1.0,
    ):
        self.mss = mss
        self.initial_cwnd = initial_cwnd
        self.initial_ssthresh = initial_ssthresh
        # 相邻事件时间间隔超过 max_gap 秒 -> 不可判定区间
        self.max_gap = max_gap
        # 发送后超过 ack_timeout 秒无对应 ACK -> 怀疑 ACK 缺失
        self.ack_timeout = ack_timeout

    # ------------------------------------------------------------------ API

    def reconstruct(self, events: Sequence[Event]) -> ReconstructionResult:
        ordered = sorted(
            enumerate(events), key=lambda pair: (pair[1].timestamp, pair[0])
        )
        queue = []
        for arrival, ev in ordered:
            ev.arrival = arrival
            queue.append(ev)

        self._reset_state()
        result = ReconstructionResult()
        self._result = result
        prev_ts = None

        for ev in queue:
            if prev_ts is not None and ev.timestamp - prev_ts > self.max_gap:
                self._mark_undecidable(
                    prev_ts, ev.timestamp,
                    "event gap %.3fs exceeds %.3fs" % (
                        ev.timestamp - prev_ts, self.max_gap),
                )
                self._confidence = Confidence.UNKNOWN
            prev_ts = ev.timestamp

            if ev.kind is EventKind.RESTART:
                self._handle_restart(ev)
                continue

            handler = {
                EventKind.SEND: self._handle_send,
                EventKind.ACK: self._handle_ack,
                EventKind.LOSS: self._handle_loss,
                EventKind.RTT: self._handle_rtt,
                EventKind.WINDOW: self._handle_window,
                EventKind.RETRANSMIT: self._handle_retransmit,
            }[ev.kind]
            handler(ev)
            self._record_sample(ev)

        self._finalize_unacked()
        return result

    # ------------------------------------------------------------- 内部状态

    def _reset_state(self):
        self._cwnd = self.initial_cwnd
        self._ssthresh = self.initial_ssthresh
        self._phase = Phase.SLOW_START
        self._dupacks = 0
        self._last_ack = None          # type: Optional[int]
        self._highest_sent = 0
        self._unacked = {}             # seq -> length
        self._retransmitted = set()    # 已重传的 seq
        self._lost_seqs = set()        # 估计丢失的 seq
        self._sacked = set()           # 被 SACK 覆盖的 seq
        self._rwnd = None              # type: Optional[int]
        self._last_rtt = None          # type: Optional[float]
        self._confidence = Confidence.HIGH
        self._note = ""
        self._last_ack_event = None    # type: Optional[Event]

    # ------------------------------------------------------------- 事件处理

    def _handle_restart(self, ev: Event):
        old_phase = self._phase
        self._reset_state()
        self._result.transitions.append(TransitionPoint(
            timestamp=ev.timestamp,
            old_phase=old_phase,
            new_phase=self._phase,
            trigger="connection_restart",
            cwnd=self._cwnd,
            ssthresh=self._ssthresh,
        ))
        self._record_sample(ev, note="connection restart")

    def _handle_send(self, ev: Event):
        if ev.seq is None:
            return
        self._unacked[ev.seq] = ev.length
        self._highest_sent = max(self._highest_sent, ev.seq + ev.length)
        if self._last_ack_event is not None and (
            ev.timestamp - self._last_ack_event.timestamp > self.ack_timeout
        ) and self._confidence is Confidence.HIGH:
            # 长时间没有 ACK 却仍在发送: 怀疑 ACK 采样缺失
            self._confidence = Confidence.LOW
            self._note = "possible missing ACK samples"

    def _handle_ack(self, ev: Event):
        if ev.ack is None:
            return
        if ev.rwnd is not None:
            self._rwnd = ev.rwnd

        newly_acked = self._consume_unacked(ev.ack)
        self._apply_sack(ev)

        is_dup = (
            newly_acked == 0
            and self._last_ack is not None
            and ev.ack == self._last_ack
        )
        if is_dup and ev.ack in self._unacked:
            # dup ACK 暗示下一个期待段(ack 处)可能已丢失
            self._lost_seqs.add(ev.ack)

        if self._phase is Phase.FAST_RECOVERY:
            self._ack_in_fast_recovery(ev, newly_acked, is_dup)
        elif is_dup:
            self._dupacks += 1
            if self._dupacks == self.DUPACK_THRESHOLD:
                self._enter_fast_recovery(ev, "triple_duplicate_ack")
        else:
            self._dupacks = 0
            if newly_acked > 0:
                self._grow_cwnd(newly_acked)

        self._last_ack = ev.ack
        self._update_throughput(ev, newly_acked)
        self._last_ack_event = ev

    def _handle_loss(self, ev: Event):
        if ev.seq is not None:
            self._lost_seqs.add(ev.seq)

    def _handle_rtt(self, ev: Event):
        if ev.rtt is not None:
            self._last_rtt = ev.rtt

    def _handle_window(self, ev: Event):
        if ev.rwnd is not None:
            self._rwnd = ev.rwnd

    def _handle_retransmit(self, ev: Event):
        if ev.seq is not None:
            self._retransmitted.add(ev.seq)
            self._lost_seqs.add(ev.seq)
        if ev.reason == "timeout":
            # RTO: ssthresh 减半, cwnd 回到 1, 重新慢启动
            self._set_ssthresh(max(self._cwnd / 2.0, 2.0))
            self._cwnd = 1.0
            self._dupacks = 0
            old = self._phase
            self._phase = Phase.SLOW_START
            # 即使阶段不变也记录转折点: ssthresh/cwnd 发生了重设
            self._result.transitions.append(TransitionPoint(
                timestamp=ev.timestamp,
                old_phase=old,
                new_phase=Phase.SLOW_START,
                trigger="retransmission_timeout",
                cwnd=self._cwnd,
                ssthresh=self._ssthresh,
            ))
        elif ev.reason == "fast" and self._phase is not Phase.FAST_RECOVERY:
            # 观察到快速重传但未数到 3 个 dup ACK: ACK 采样可能缺失
            self._confidence = Confidence.LOW
            self._note = "fast retransmit without observed dup ACKs"
            self._enter_fast_recovery(ev, "fast_retransmit_observed")

    # ------------------------------------------------------------- 拥塞逻辑

    def _grow_cwnd(self, newly_acked: int):
        acked_mss = max(1, newly_acked // max(self.mss, 1))
        if self._phase is Phase.SLOW_START:
            self._cwnd += acked_mss
            if self._cwnd >= self._ssthresh:
                self._phase = Phase.CONGESTION_AVOIDANCE
        else:
            self._cwnd += acked_mss / max(self._cwnd, 1.0)

    def _enter_fast_recovery(self, ev: Event, trigger: str):
        self._set_ssthresh(max(self._cwnd / 2.0, 2.0))
        self._cwnd = self._ssthresh + self.DUPACK_THRESHOLD
        self._set_phase(Phase.FAST_RECOVERY, ev, trigger)

    def _ack_in_fast_recovery(self, ev: Event, newly_acked: int, is_dup: bool):
        if is_dup:
            # 每个额外 dup ACK 使 cwnd 膨胀一个 MSS
            self._cwnd += 1.0
        elif newly_acked > 0:
            # 新 ACK: 退出快速恢复, cwnd 收缩回 ssthresh
            self._cwnd = self._ssthresh
            self._dupacks = 0
            self._set_phase(
                Phase.CONGESTION_AVOIDANCE, ev, "recovery_ack")

    def _set_ssthresh(self, value: float):
        self._ssthresh = value

    def _set_phase(self, phase: Phase, ev: Event, trigger: str):
        if phase is self._phase:
            return
        old = self._phase
        self._phase = phase
        self._result.transitions.append(TransitionPoint(
            timestamp=ev.timestamp,
            old_phase=old,
            new_phase=phase,
            trigger=trigger,
            cwnd=self._cwnd,
            ssthresh=self._ssthresh,
        ))

    # ------------------------------------------------------------- 序列跟踪

    def _consume_unacked(self, ack: int) -> int:
        newly = 0
        for seq in list(self._unacked):
            if seq + self._unacked[seq] <= ack:
                newly += self._unacked.pop(seq)
                self._lost_seqs.discard(seq)
        return newly

    def _apply_sack(self, ev: Event):
        for left, right in ev.sack_blocks:
            for seq, length in list(self._unacked.items()):
                if left <= seq and seq + length <= right:
                    self._sacked.add(seq)
        if not ev.sack_blocks or ev.ack is None:
            return
        # 更高序号段已被 SACK 而自身未被 SACK/ACK 的在途段: 疑似丢失
        max_sacked_right = max(right for _, right in ev.sack_blocks)
        for seq, length in self._unacked.items():
            if (seq not in self._sacked
                    and seq >= ev.ack
                    and seq + length <= max_sacked_right):
                self._lost_seqs.add(seq)

    def _finalize_unacked(self):
        # 流结束时仍在途且被重传过的段计入丢失估计
        for seq in self._unacked:
            if seq in self._retransmitted:
                self._lost_seqs.add(seq)

    # ------------------------------------------------------------- 输出记录

    def _flight_size(self) -> int:
        return sum(self._unacked.values())

    def _estimated_lost(self) -> int:
        return len(self._lost_seqs)

    def _record_sample(self, ev: Event, note: str = ""):
        confidence = self._confidence
        text = note or self._note
        self._result.samples.append(StateSample(
            timestamp=ev.timestamp,
            cwnd=self._cwnd,
            ssthresh=self._ssthresh,
            phase=self._phase,
            flight_size=self._flight_size(),
            estimated_lost=self._estimated_lost(),
            confidence=confidence,
            note=text,
        ))
        self._note = ""
        # 置信度只影响当前样本, 不黏滞; 不可判定区间由 undecidable 表达
        self._confidence = Confidence.HIGH

    def _mark_undecidable(self, start: float, end: float, reason: str):
        self._result.undecidable.append(
            UndecidableInterval(start=start, end=end, reason=reason))

    def _update_throughput(self, ev: Event, newly_acked: int):
        prev = self._last_ack_event
        if prev is None:
            return
        dt = ev.timestamp - prev.timestamp
        erroneous = False
        reason = ""
        if dt <= 0:
            erroneous, reason = True, "non-positive time delta"
        elif self._confidence is not Confidence.HIGH:
            erroneous, reason = True, "low-confidence interval"
        elif self._in_undecidable(prev.timestamp, ev.timestamp):
            erroneous, reason = True, "inside undecidable interval"
        bps = (newly_acked * 8.0 / dt) if dt > 0 else 0.0
        self._result.throughput.append(ThroughputSample(
            timestamp=ev.timestamp,
            bytes_per_second=bps,
            erroneous=erroneous,
            reason=reason,
        ))

    def _in_undecidable(self, start: float, end: float) -> bool:
        for iv in self._result.undecidable:
            if iv.start <= end and start <= iv.end:
                return True
        return False
