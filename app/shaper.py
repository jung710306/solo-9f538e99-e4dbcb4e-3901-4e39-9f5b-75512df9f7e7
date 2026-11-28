"""交换机出口限速器：发往上游的探测与回给设备的应答共用一条出口链路。

限速语义（演练要求）：
  * 任意连续 WINDOW_S（100ms）窗口内，两类 UDP 报文合计发送数不得超过
    capacity_packets 个；
  * 两类报文各有一个 FIFO 队列。两类都在排队时严格轮流发送（交替），
    只有一类待发时该类可独占全部额度；
  * 每个排队报文带“最迟发送时刻”：
      - 探测包：校时轮次的整轮时限（排队时间算进轮次时限）；
      - 应答包：中继收到该设备请求起算的应答时限 reply_deadline_s；
    到期仍未发出的包直接丢弃并记账，轮次只统计实际发出的探测；
  * 禁用（capacity<=0）时退化为直发，不排队、不限速（兼容旧行为）。

调度由一个后台线程完成；submit() 只入队并等待“已发/已弃”的结果，
真正的 sendto 在调度线程内执行，保证发包时刻与记账时刻一致。
"""
from __future__ import annotations

import threading
import time
from collections import deque
from dataclasses import dataclass, field
from typing import Callable

WINDOW_S = 0.100  # 限速窗口固定为任意连续 100ms

CATEGORY_PROBE = "probe"   # 发往上游的 NTP 探测
CATEGORY_REPLY = "reply"   # 回给设备的 NTP 应答
CATEGORIES = (CATEGORY_PROBE, CATEGORY_REPLY)


@dataclass
class ShapedJob:
    """一次排队发送任务。send_cb 返回的 dict 会原样放进发包明细。"""
    category: str
    seq: int                     # 本类别内的全局序号
    enqueued_mono: float
    deadline_mono: float | None  # None 表示不受时限约束（禁用限速时不会排队）
    send_cb: Callable[[], dict]
    label: str                   # 人类可读标签（上游 id / 设备地址等）
    round_id: int | None = None  # 探测所属校时轮次
    event: threading.Event = field(default_factory=threading.Event)
    outcome: dict | None = None  # 完成后写入：sent 记录或 dropped 记录
    enqueued_wall: float = 0.0   # 入队时的墙钟（UNIX 秒），用于明细展示


class LinkShaper:
    def __init__(self, capacity_packets: int = 0,
                 reply_deadline_s: float = 1.0,
                 history_limit: int = 500):
        self._lock = threading.Lock()
        self._cond = threading.Condition(self._lock)
        self._queues: dict[str, deque[ShapedJob]] = {
            c: deque() for c in CATEGORIES}
        self._send_times: deque[float] = deque()  # 最近发包的单调钟时刻
        self._capacity = int(capacity_packets)
        self._reply_deadline_s = float(reply_deadline_s)
        self._history_limit = history_limit
        self._records: deque[dict] = deque(maxlen=history_limit)
        self._seq = {c: 0 for c in CATEGORIES}
        self._stats = {c: {"sent": 0, "dropped": 0} for c in CATEGORIES}
        self._last_sent_category: str | None = None
        self._stopping = threading.Event()
        self._thread = threading.Thread(
            target=self._scheduler, name="link-shaper", daemon=True)
        self._thread.start()

    # ---------- 配置 ----------
    def update_config(self, *, capacity_packets: int | None = None,
                      reply_deadline_s: float | None = None) -> None:
        with self._cond:
            if capacity_packets is not None:
                self._capacity = max(0, int(capacity_packets))
                if self._capacity <= 0:
                    self._flush_queues_locked(reason="限速已关闭，队列中未发包直接丢弃")
                self._cond.notify_all()
            if reply_deadline_s is not None:
                self._reply_deadline_s = max(0.0, float(reply_deadline_s))

    @property
    def enabled(self) -> bool:
        with self._lock:
            return self._capacity > 0

    def config_snapshot(self) -> dict:
        with self._lock:
            return {
                "enabled": self._capacity > 0,
                "window_ms": WINDOW_S * 1000.0,
                "capacity_packets_per_window": self._capacity,
                "reply_deadline_ms": self._reply_deadline_s * 1000.0,
                "queue_depth": {c: len(q) for c, q in self._queues.items()}}

    def reply_deadline_s(self) -> float:
        with self._lock:
            return self._reply_deadline_s

    def stop(self) -> None:
        self._stopping.set()
        with self._cond:
            self._flush_queues_locked(reason="限速器停止，未发包直接丢弃")
            self._cond.notify_all()

    # ---------- 提交发送 ----------
    def submit(self, category: str, send_cb: Callable[[], dict], *,
               label: str = "", deadline_mono: float | None = None,
               round_id: int | None = None,
               now: Callable[[], float] = time.monotonic) -> dict:
        """排队发送并阻塞到“实际发出”或“超时丢弃”，返回对应明细记录。

        禁用限速时不排队：立即检查时限后直接发送（保持旧链路行为）。
        """
        if category not in CATEGORIES:
            raise ValueError(f"未知报文类别 {category}")
        with self._cond:
            capacity = self._capacity
            seq = self._seq[category] + 1
            self._seq[category] = seq
        job = ShapedJob(
            category=category, seq=seq, enqueued_mono=now(),
            deadline_mono=deadline_mono, send_cb=send_cb,
            label=label, round_id=round_id)
        job.enqueued_wall = time.time()

        if capacity <= 0:
            if deadline_mono is not None and now() >= deadline_mono:
                return self._record_drop(job, now(), "入队前已过时限，直接丢弃")
            record = self._transmit(job, now())
            return record

        with self._cond:
            self._queues[category].append(job)
            self._cond.notify_all()
        # 调度线程完成后会 set event；这里不持锁等待
        job.event.wait()
        return job.outcome  # type: ignore[return-value]

    # ---------- 查询 ----------
    def traffic_snapshot(self, category: str | None = None,
                         include_records: bool = True) -> dict:
        with self._lock:
            stats = {c: dict(self._stats[c]) for c in CATEGORIES}
            queue_depth = {c: len(q) for c, q in self._queues.items()}
            records = list(self._records)
            cfg = {
                "enabled": self._capacity > 0,
                "window_ms": WINDOW_S * 1000.0,
                "capacity_packets_per_window": self._capacity,
                "reply_deadline_ms": self._reply_deadline_s * 1000.0}
        if category is not None:
            if category not in CATEGORIES:
                raise ValueError(f"未知报文类别 {category}")
            stats = {category: stats[category]}
            queue_depth = {category: queue_depth[category]}
            records = [r for r in records if r["category"] == category]
        return {
            "window_ms": WINDOW_S * 1000.0,
            **cfg,
            "stats": stats,
            "queue_depth": queue_depth,
            "records": records if include_records else []}

    def reset_counters(self) -> None:
        with self._lock:
            for c in CATEGORIES:
                self._stats[c] = {"sent": 0, "dropped": 0}
            self._records.clear()
            self._send_times.clear()

    # ---------- 内部实现 ----------
    def _flush_queues_locked(self, reason: str) -> None:
        now_mono = time.monotonic()
        for category in CATEGORIES:
            q = self._queues[category]
            while q:
                job = q.popleft()
                self._record_drop_locked(job, now_mono, reason)

    def _prune_window_locked(self, now_mono: float) -> None:
        boundary = now_mono - WINDOW_S
        while self._send_times and self._send_times[0] <= boundary:
            self._send_times.popleft()

    def _drop_expired_locked(self, now_mono: float) -> None:
        for category in CATEGORIES:
            q = self._queues[category]
            while q and q[0].deadline_mono is not None \
                    and q[0].deadline_mono <= now_mono:
                job = q.popleft()
                reason = ("超过校时轮次时限未发出，探测丢弃"
                          if category == CATEGORY_PROBE
                          else "超过设备应答时限未发出，应答丢弃")
                self._record_drop_locked(job, now_mono, reason)

    def _pick_next_locked(self, now_mono: float) -> ShapedJob | None:
        """两类都非空时严格轮流；只有一类非空时独占额度。"""
        probe_q = self._queues[CATEGORY_PROBE]
        reply_q = self._queues[CATEGORY_REPLY]
        if not probe_q and not reply_q:
            return None
        if probe_q and not reply_q:
            return probe_q[0]
        if reply_q and not probe_q:
            return reply_q[0]
        # 两类都在排队：以上一次实际发出的类别为参照，优先另一类
        if self._last_sent_category == CATEGORY_PROBE:
            return reply_q[0]
        if self._last_sent_category == CATEGORY_REPLY:
            return probe_q[0]
        # 本轮第一次选择，固定让探测先出队（确定性，便于演练核对）
        return probe_q[0]

    def _wait_time_locked(self, now_mono: float) -> float | None:
        """返回距离“窗口腾出一个额度”的等待秒数；当前有额度返回 0。"""
        self._prune_window_locked(now_mono)
        if len(self._send_times) < self._capacity:
            return 0.0
        # 最老的发包时刻滑出窗口后即腾出额度
        return max(0.0, self._send_times[0] + WINDOW_S - now_mono)

    def _scheduler(self) -> None:
        while not self._stopping.is_set():
            with self._cond:
                self._drop_expired_locked(time.monotonic())
                if not any(self._queues.values()):
                    self._cond.wait(timeout=0.05)
                    continue
                now_mono = time.monotonic()
                self._drop_expired_locked(now_mono)
                job = self._pick_next_locked(now_mono)
                if job is None:
                    continue
                # 队头已过期会在上面的清理中被丢弃；这里再防御一次
                if job.deadline_mono is not None and job.deadline_mono <= now_mono:
                    self._drop_expired_locked(now_mono)
                    continue
                wait = self._wait_time_locked(now_mono)
                if wait is None:
                    continue
                if wait > 0.0:
                    # 等待期间可能有关停/重配置/到期，到时重新评估
                    self._cond.wait(timeout=min(wait, 0.05))
                    continue
                # 拿到额度：出队、占窗口、记账后在锁外执行真实 sendto
                self._queues[job.category].popleft()
                self._send_times.append(now_mono)
                self._last_sent_category = job.category
            self._transmit(job, time.monotonic())

    def _transmit(self, job: ShapedJob, now_mono: float) -> dict:
        detail = {}
        error: str | None = None
        try:
            detail = job.send_cb() or {}
        except OSError as exc:  # 真实发包失败，按丢弃记账而不是让线程崩掉
            error = f"sendto 失败: {exc}"
        queued_ms = (now_mono - job.enqueued_mono) * 1000.0
        if error is not None:
            record = {
                "category": job.category, "seq": job.seq,
                "round_id": job.round_id, "label": job.label,
                "status": "dropped", "reason": error,
                "enqueued_wall": job.enqueued_wall, "sent_wall": None,
                "enqueued_mono": job.enqueued_mono, "sent_mono": None,
                "queued_ms": queued_ms, "detail": {}}
            with self._lock:
                self._stats[job.category]["dropped"] += 1
                self._records.append(record)
        else:
            record = {
                "category": job.category, "seq": job.seq,
                "round_id": job.round_id, "label": job.label,
                "status": "sent", "reason": None,
                "enqueued_wall": job.enqueued_wall,
                "sent_wall": time.time(),
                "enqueued_mono": job.enqueued_mono, "sent_mono": now_mono,
                "queued_ms": queued_ms,
                "detail": detail}
            with self._lock:
                self._stats[job.category]["sent"] += 1
                self._records.append(record)
        job.outcome = record
        job.event.set()
        return record

    def _record_drop(self, job: ShapedJob, now_mono: float, reason: str) -> dict:
        with self._lock:
            return self._record_drop_locked(job, now_mono, reason)

    def _record_drop_locked(self, job: ShapedJob, now_mono: float,
                            reason: str) -> dict:
        record = {
            "category": job.category, "seq": job.seq,
            "round_id": job.round_id, "label": job.label,
            "status": "dropped", "reason": reason,
            "enqueued_wall": job.enqueued_wall, "sent_wall": None,
            "enqueued_mono": job.enqueued_mono, "sent_mono": None,
            "queued_ms": (now_mono - job.enqueued_mono) * 1000.0,
            "detail": {}}
        self._stats[job.category]["dropped"] += 1
        self._records.append(record)
        job.outcome = record
        job.event.set()
        return record
