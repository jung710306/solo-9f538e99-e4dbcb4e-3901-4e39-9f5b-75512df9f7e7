"""校时引擎：对入选上游发真实 UDP NTP 探测，只采信同轮按时回包。

规则实现：
  * t1/t4 读中继原始钟，t2/t3 来自上游（共用参考钟）；
  * 单个探测包得到一个偏差闭区间，多包区间取交集；
  * 交集整体落入 ±允许误差 即判定校时达标，锁定校正值，有效期自成功时刻起算；
  * 校时失败、等待回包期间，UDP 服务继续使用未到期的旧锁定结果；
  * 旧结果到期后对外答“未同步”（LI=3, stratum=16）。
"""
from __future__ import annotations

import socket
import threading
import time
from dataclasses import dataclass, field

from .clocks import RelayClock
from .ntp import (PACKET_SIZE, VERSION, build_client_packet,
                  intersect, offset_interval, parse_packet)
from .shaper import CATEGORY_PROBE, LinkShaper

# 单个探测包等待回包的最大窗口（秒），同时还受整轮时限 deadline 约束
PROBE_WINDOW_S = 1.0
ORIGIN_TOLERANCE_S = 1e-6
HISTORY_LIMIT = 10


class RoundBusyError(RuntimeError):
    """已有一轮校时正在进行。"""


class UnknownUpstreamError(KeyError):
    """选择了未注册的上游标识。"""


@dataclass
class UpstreamEntry:
    upstream_id: str
    host: str
    port: int


@dataclass
class Sample:
    upstream_id: str
    seq: int
    t1: float
    t2: float
    t3: float
    t4: float
    rtt: float
    estimate: float
    lo: float
    hi: float


@dataclass
class ProbeAttempt:
    """一次探测尝试的结果。sent=False 表示在限速队列中超过轮次时限被丢弃。"""
    sent: bool
    sample: Sample | None = None
    drop_reason: str | None = None


@dataclass
class LockResult:
    estimate: float                      # 采纳的偏差点估计（秒，中继 - 参考）
    range_low: float
    range_high: float
    tolerance_ms: float
    locked_wall: float                   # 校时成功的 wall 时间
    locked_mono: float                   # 对应的单调钟锚点
    ttl_s: float
    ref_ts: float = 0.0                  # 锁定时刻的参考钟时间（NTP Reference Timestamp）

    def expired(self, mono_now: float | None = None) -> bool:
        mono_now = time.monotonic() if mono_now is None else mono_now
        return mono_now >= self.locked_mono + self.ttl_s

    def remaining_s(self, mono_now: float | None = None) -> float:
        mono_now = time.monotonic() if mono_now is None else mono_now
        return max(0.0, self.locked_mono + self.ttl_s - mono_now)


@dataclass
class RoundOutcome:
    round_id: int
    status: str
    reason: str
    upstream_ids: list[str]
    probes_sent: int
    elapsed_s: float
    probes_dropped_shaper: int = 0
    samples: list[Sample] = field(default_factory=list)
    merged: tuple[float, float] | None = None
    tolerance_ms: float | None = None
    ttl_s: float | None = None
    lock: LockResult | None = None


class RoundEngine:
    def __init__(self, relay_clock: RelayClock,
                 registry,  # Mapping[str, UpstreamEntry]
                 reference=None,        # ReferenceClock，用于记录锁定瞬间的参考时间
                 probe_window_s: float = PROBE_WINDOW_S,
                 shaper: LinkShaper | None = None):
        self._clock = relay_clock
        self._registry = registry
        self._reference = reference
        self._probe_window = probe_window_s
        self._shaper = shaper
        self._state_lock = threading.Lock()
        self._active = False
        self._lock: LockResult | None = None
        self._history: list[RoundOutcome] = []
        self._counter = 0

    # ---------- 状态读取 ----------
    @property
    def active(self) -> bool:
        return self._active

    def current_lock(self) -> LockResult | None:
        with self._state_lock:
            lock = self._lock
        if lock is not None and lock.expired():
            return None
        return lock

    def history(self) -> list[RoundOutcome]:
        with self._state_lock:
            return list(self._history)

    def last_outcome(self) -> RoundOutcome | None:
        with self._state_lock:
            return self._history[-1] if self._history else None

    def clear_lock(self) -> None:
        with self._state_lock:
            self._lock = None

    # ---------- 校时轮次 ----------
    def run_round(self, upstream_ids: list[str], max_probes: int,
                  round_timeout_s: float, tolerance_ms: float,
                  ttl_s: float) -> RoundOutcome:
        # 先做入参校验，避免占用 active 后再失败把引擎卡在“忙”状态
        entries: list[UpstreamEntry] = []
        for uid in upstream_ids:
            entry = self._registry.get(uid)
            if entry is None:
                raise UnknownUpstreamError(uid)
            entries.append(entry)

        with self._state_lock:
            if self._active:
                raise RoundBusyError("已有一轮校时正在进行，请等待其结束")
            self._active = True
            self._counter += 1
            round_id = self._counter

        tolerance_s = tolerance_ms / 1000.0
        started = time.monotonic()
        deadline = started + round_timeout_s
        samples: list[Sample] = []
        intervals: list[tuple[float, float]] = []
        probes_sent = 0
        probes_dropped = 0
        attempts = 0
        lock: LockResult | None = None
        merged: tuple[float, float] | None = None
        reason = ""
        cursor = 0

        try:
            while attempts < max_probes and time.monotonic() < deadline:
                entry = entries[cursor % len(entries)]
                cursor += 1
                attempts += 1
                attempt = self._probe(entry, attempts, deadline, round_id)
                if not attempt.sent:
                    # 在限速队列里排到超过整轮时限仍未发出：直接丢弃，
                    # 轮次只计实发探测；队列里的等待本身已经消耗时限，结束本轮
                    probes_dropped += 1
                    reason = (f"有 {probes_dropped} 个探测包在限速队列中超过整轮时限"
                              f"（{round_timeout_s * 1000:.0f}ms）未发出被丢弃，"
                              "轮次只统计实际发出的探测")
                    break
                probes_sent += 1
                sample = attempt.sample
                if sample is None:
                    continue  # 已发出但回包超时/丢失：只凭按时收到的回包，跳过
                samples.append(sample)
                intervals.append((sample.lo, sample.hi))
                merged = intersect(intervals)
                if merged is not None:
                    # 采纳交集中点作为偏差估计；校准时把它整体补偿掉，
                    # 因此“允许误差”约束的是补偿后的残余不确定度（区间半宽），
                    # 而不是偏差本身的绝对大小。
                    half_width = (merged[1] - merged[0]) / 2.0
                    if half_width <= tolerance_s:
                        estimate = (merged[0] + merged[1]) / 2.0
                        lock = LockResult(
                            estimate=estimate,
                            range_low=merged[0], range_high=merged[1],
                            tolerance_ms=tolerance_ms,
                            locked_wall=time.time(), locked_mono=time.monotonic(),
                            ttl_s=ttl_s,
                            ref_ts=(self._reference.now()
                                    if self._reference is not None else 0.0))
                        reason = (f"偏差交集 [{merged[0]*1000:.3f}, "
                                  f"{merged[1]*1000:.3f}] ms，采纳中点补偿后残余误差 "
                                  f"±{half_width*1000:.3f} ms ≤ ±{tolerance_ms:.3f} ms")
                        break

            if lock is None and not reason:
                reason = self._failure_reason(samples, merged, tolerance_s, deadline)
        finally:
            elapsed = time.monotonic() - started
            outcome = RoundOutcome(
                round_id=round_id,
                status="locked" if lock is not None else "failed",
                reason=reason,
                upstream_ids=list(upstream_ids),
                probes_sent=probes_sent,
                elapsed_s=elapsed,
                probes_dropped_shaper=probes_dropped,
                samples=samples,
                merged=merged,
                tolerance_ms=tolerance_ms,
                ttl_s=ttl_s,
                lock=lock)
            with self._state_lock:
                # 失败时保留尚未到期的旧结果；成功才替换
                if lock is not None:
                    self._lock = lock
                self._history.append(outcome)
                if len(self._history) > HISTORY_LIMIT:
                    self._history = self._history[-HISTORY_LIMIT:]
                self._active = False
        return outcome

    @staticmethod
    def _failure_reason(samples, merged, tolerance_s, deadline) -> str:
        if not samples:
            if time.monotonic() >= deadline:
                return "整轮时限内没有收到任何同轮有效回包，保持旧的校时结果（若已到期则未同步）"
            return "没有收到任何同轮有效回包，保持旧的校时结果（若已到期则未同步）"
        if merged is None:
            return "各回包推算的偏差区间没有交集，无法给出一致偏差，保持旧结果"
        half_width = (merged[1] - merged[0]) / 2.0
        return (f"偏差交集 [{merged[0]*1000:.3f}, {merged[1]*1000:.3f}] ms，"
                f"采纳中点后残余误差 ±{half_width*1000:.3f} ms 仍超出允许误差 "
                f"±{tolerance_s*1000:.3f} ms，保持旧结果")

    def _probe(self, entry: UpstreamEntry, seq: int,
               deadline: float, round_id: int) -> ProbeAttempt:
        """发一个真实 UDP 探测；仅接受同轮、同源、origin 匹配的按时回包。

        探测包经出口限速器排队：排队时间计入整轮时限 deadline，
        到期仍未发出则返回 sent=False（轮次不计数）。t1 在包实际发出的
        瞬间按中继原始钟打点，保证四时间戳数学与真实收发时刻一致。
        """
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            return ProbeAttempt(False, drop_reason="入队前整轮时限已到")
        sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        try:
            def _send() -> dict:
                # 在调度线程内、真正 sendto 的瞬间打 t1
                t1 = self._clock.now()
                sock.sendto(build_client_packet(t1), (entry.host, entry.port))
                return {"t1": t1, "target": f"{entry.host}:{entry.port}"}

            if self._shaper is not None:
                record = self._shaper.submit(
                    CATEGORY_PROBE, _send, label=entry.upstream_id,
                    deadline_mono=deadline, round_id=round_id)
                if record["status"] != "sent":
                    return ProbeAttempt(False, drop_reason=record["reason"])
                t1 = record["detail"]["t1"]
            else:
                t1 = _send()["t1"]

            # 排队已消耗一部分时限：回包窗口同时受单包窗口与整轮 deadline 约束
            sock.settimeout(min(self._probe_window,
                                max(0.0, deadline - time.monotonic())))
            while True:
                try:
                    data, addr = sock.recvfrom(2048)
                except socket.timeout:
                    return ProbeAttempt(True, sample=None)
                except OSError:
                    return ProbeAttempt(True, sample=None)
                if (addr[0], addr[1]) != (entry.host, entry.port):
                    continue  # 非本上游地址，忽略并继续等
                if len(data) < PACKET_SIZE:
                    continue
                try:
                    pkt = parse_packet(data)
                except ValueError:
                    continue
                if pkt.mode != 4 or pkt.vn != VERSION:
                    continue
                # origin 必须与本包 t1 匹配：排除迟到的上一轮/上一包回包
                if abs(pkt.origin - t1) > ORIGIN_TOLERANCE_S:
                    continue
                t4 = self._clock.now()
                lo, hi, rtt, est = offset_interval(t1, pkt.recv, pkt.transmit, t4)
                if rtt < 0:
                    continue
                return ProbeAttempt(True, sample=Sample(
                    upstream_id=entry.upstream_id, seq=seq,
                    t1=t1, t2=pkt.recv, t3=pkt.transmit, t4=t4,
                    rtt=rtt, estimate=est, lo=lo, hi=hi))
        finally:
            sock.close()
