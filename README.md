# tcp-congestion-control-state-reconstructor

重建 TCP 拥塞窗口、丢失和恢复状态。

**本项目不抓取真实报文。** 它只是一个离线状态重建器: 调用方(抓包工具、
日志分析器或测试脚本)负责把观测到的报文抽象成事件序列, 本库据此推断
发送方拥塞控制状态。仓库内不包含任何 pcap 解析、网卡抓包或网络探针代码。

## 背景

抓包数据不完整时(丢采样、镜像丢包、时间戳空洞), 单条事件无法可靠推断
cwnd / ssthresh / 恢复阶段。本工具消费事件流, 输出每个时间点的重建状态,
并显式标记哪些结论可信、哪些区间不可判定。

## 输入事件

`congestion_reconstructor.Event`, 字段按 `EventKind` 取用:

| 事件 | 说明 | 关键字段 |
| --- | --- | --- |
| `SEND` | 发送数据段 | `seq`, `length` |
| `ACK` | 累积 ACK, 可携带 SACK 与接收窗口 | `ack`, `sack_blocks`, `rwnd` |
| `LOSS` | 外部观测/推断的丢包 | `seq` |
| `RTT` | RTT 采样 | `rtt` |
| `WINDOW` | 接收窗口更新 | `rwnd` |
| `RETRANSMIT` | 重传 | `seq`, `reason`(`"fast"` / `"timeout"`) |
| `RESTART` | 连接重启/新连接 | — |

事件可以乱序到达, 重建器按 `(timestamp, 到达顺序)` 稳定排序后处理。

## 输出

`CongestionReconstructor.reconstruct(events)` 返回 `ReconstructionResult`:

- `samples`: 每个时间点的 `StateSample`(cwnd、ssthresh、阶段
  (慢启动/拥塞避免/快速恢复)、在途字节、估计丢失段数、置信度)。
- `transitions`: 状态转折点(进入/退出快速恢复、RTO、连接重启)。
- `undecidable`: 不可判定区间(事件空洞超过 `max_gap`)。
- `throughput`: ACK 间吞吐估计; 落在低置信度或不可判定区间的样本
  标记 `erroneous=True`(即"错误吞吐"警示)。

## 行为要点

- 慢启动每 ACK 一个 MSS cwnd +1; 拥塞避免按 1/cwnd 增量; 超过 ssthresh
  自动切换阶段。
- 3 个重复 ACK 进入快速恢复: `ssthresh = cwnd/2`, `cwnd = ssthresh + 3`,
  额外 dup ACK 使 cwnd 膨胀, 新 ACK 退出并收缩回 ssthresh。
- 超时重传: `ssthresh = cwnd/2`, `cwnd = 1`, 回到慢启动。
- 连接重启: 全部状态重置为初始值并记录转折点。
- 缺失检测: 事件时间空洞 -> 不可判定区间; 持续发送但无 ACK 样本 ->
  低置信度; 观察到快速重传但未见足够 dup ACK -> 低置信度。
- 丢失估计: dup ACK 指向的期待段、SACK 空洞中的在途段、被重传的段。

## 用法

```python
from congestion_reconstructor import (
    CongestionReconstructor, Event, EventKind,
)

events = [
    Event(timestamp=0.00, kind=EventKind.SEND, seq=0, length=1460),
    Event(timestamp=0.05, kind=EventKind.ACK, ack=1460),
    # ...
]
result = CongestionReconstructor().reconstruct(events)
for s in result.samples:
    print(s.timestamp, s.phase.value, s.cwnd, s.ssthresh, s.confidence.value)
```

## 测试

```sh
python -m unittest
```

覆盖: 慢启动增长、快速重传(进入/退出快速恢复、丢失计数)、超时恢复、
缺失 ACK(不可判定区间、低置信度、错误吞吐标记)、乱序样本、连接重启、
SACK 丢失推断。

## 兼容性

Python 3.8.2+(仅使用标准库)。
