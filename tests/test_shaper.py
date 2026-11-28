"""出口限速器 LinkShaper 的单元测试（不涉及真实网络，用假时钟）。"""
from __future__ import annotations

import threading

from app.shaper import (CATEGORY_PROBE, CATEGORY_REPLY, WINDOW_S, LinkShaper)


class FakeClock:
    """可手动推进的单调钟，submit/scheduler 都通过它取时。"""

    def __init__(self) -> None:
        self.t = 1000.0
        self.lock = threading.Lock()

    def now(self) -> float:
        with self.lock:
            return self.t

    def advance(self, dt: float) -> None:
        with self.lock:
            self.t += dt


def _drain(sentinel: list, name: str):
    def _send() -> dict:
        sentinel.append(name)
        return {"name": name}
    return _send


def test_disabled_shaper_sends_immediately_without_queue() -> None:
    shaper = LinkShaper(capacity_packets=0)
    try:
        out = []
        rec = shaper.submit(CATEGORY_PROBE, _drain(out, "p1"))
        assert rec["status"] == "sent"
        assert out == ["p1"]
        snap = shaper.traffic_snapshot()
        assert snap["stats"][CATEGORY_PROBE]["sent"] == 1
        assert snap["queue_depth"] == {"probe": 0, "reply": 0}
    finally:
        shaper.stop()


def test_sliding_window_caps_total_packets_per_100ms() -> None:
    clock = FakeClock()
    shaper = LinkShaper(capacity_packets=2)
    # 用假时钟替换调度器依赖的 time.monotonic：调度器内部直接调用 time.monotonic，
    # 这里通过 monkeypatch 模块函数实现
    import app.shaper as mod
    orig = mod.time.monotonic
    mod.time.monotonic = clock.now
    try:
        done = []

        def produce(i: int) -> None:
            done.append(shaper.submit(
                CATEGORY_PROBE, _drain(done, f"p{i}"),
                now=clock.now)["status"])

        threads = [threading.Thread(target=produce, args=(i,)) for i in range(4)]
        for t in threads:
            t.start()
        # 前两个应在第一个 100ms 窗口内发出
        clock.advance(0.01)
        for t in threads:
            t.join(timeout=0.3)
        sent_first_window = sum(1 for s in done if s == "sent")
        assert sent_first_window == 2
        # 推进到窗口滑动后，剩余两个陆续发出
        clock.advance(WINDOW_S + 0.01)
        for t in threads:
            t.join(timeout=1.0)
        assert done.count("sent") == 4
        snap = shaper.traffic_snapshot(include_records=False)
        assert snap["stats"][CATEGORY_PROBE]["sent"] == 4
        assert snap["stats"][CATEGORY_PROBE]["dropped"] == 0
    finally:
        mod.time.monotonic = orig
        shaper.stop()


def test_two_categories_alternate_when_both_queued() -> None:
    clock = FakeClock()
    shaper = LinkShaper(capacity_packets=10)
    import app.shaper as mod
    orig = mod.time.monotonic
    mod.time.monotonic = clock.now
    try:
        order: list[str] = []
        barrier = threading.Barrier(2)

        def producer(category: str, tag: str) -> None:
            barrier.wait()
            for i in range(3):
                rec = shaper.submit(category, _drain(order, f"{tag}{i}"),
                                    now=clock.now)
                assert rec["status"] == "sent"

        tp = threading.Thread(target=producer, args=(CATEGORY_PROBE, "P"))
        tr = threading.Thread(target=producer, args=(CATEGORY_REPLY, "R"))
        tp.start(); tr.start()
        clock.advance(0.05)
        tp.join(timeout=2.0); tr.join(timeout=2.0)
        # 六个包都发出；类别序列必须严格交替
        cats = [r["category"] for r in shaper.traffic_snapshot()["records"]]
        assert len(cats) == 6
        for a, b in zip(cats, cats[1:]):
            assert a != b
        assert cats.count(CATEGORY_PROBE) == 3
        assert cats.count(CATEGORY_REPLY) == 3
    finally:
        mod.time.monotonic = orig
        shaper.stop()


def test_single_category_alone_uses_full_capacity() -> None:
    clock = FakeClock()
    shaper = LinkShaper(capacity_packets=3)
    import app.shaper as mod
    orig = mod.time.monotonic
    mod.time.monotonic = clock.now
    try:
        for i in range(3):
            rec = shaper.submit(CATEGORY_REPLY, _drain([], f"r{i}"),
                                now=clock.now)
            assert rec["status"] == "sent"
        # 同一窗口内第 4 个必须排队，不能立即发出
        fourth = {}
        t = threading.Thread(target=lambda: fourth.update(
            shaper.submit(CATEGORY_REPLY, _drain([], "r3"), now=clock.now)))
        t.start()
        clock.advance(0.01)
        t.join(timeout=0.2)
        assert not fourth  # 额度满，仍在排队
        clock.advance(WINDOW_S + 0.01)
        t.join(timeout=1.0)
        assert fourth.get("status") == "sent"
    finally:
        mod.time.monotonic = orig
        shaper.stop()


def test_probe_expired_in_queue_is_dropped_and_counted() -> None:
    clock = FakeClock()
    shaper = LinkShaper(capacity_packets=1)
    import app.shaper as mod
    orig = mod.time.monotonic
    mod.time.monotonic = clock.now
    try:
        # 占满唯一额度
        first = shaper.submit(CATEGORY_PROBE, _drain([], "first"),
                              now=clock.now)
        assert first["status"] == "sent"
        deadline = clock.now() + 0.05  # 50ms 后到期
        rec_holder = {}
        t = threading.Thread(target=lambda: rec_holder.update(
            shaper.submit(CATEGORY_PROBE, _drain([], "late"),
                          deadline_mono=deadline, now=clock.now)))
        t.start()
        clock.advance(0.06)  # 先越过 deadline；此时窗口额度也尚未恢复
        t.join(timeout=1.0)
        assert rec_holder["status"] == "dropped"
        assert "轮次时限" in rec_holder["reason"]
        snap = shaper.traffic_snapshot(include_records=False)
        assert snap["stats"][CATEGORY_PROBE] == {"sent": 1, "dropped": 1}
    finally:
        mod.time.monotonic = orig
        shaper.stop()


def test_reply_expired_in_queue_is_dropped_with_reply_deadline() -> None:
    clock = FakeClock()
    shaper = LinkShaper(capacity_packets=1, reply_deadline_s=0.05)
    import app.shaper as mod
    orig = mod.time.monotonic
    mod.time.monotonic = clock.now
    try:
        shaper.submit(CATEGORY_REPLY, _drain([], "r0"), now=clock.now)
        deadline = clock.now() + shaper.reply_deadline_s()
        holder = {}
        t = threading.Thread(target=lambda: holder.update(
            shaper.submit(CATEGORY_REPLY, _drain([], "r1"),
                          deadline_mono=deadline, now=clock.now)))
        t.start()
        clock.advance(0.06)
        t.join(timeout=1.0)
        assert holder["status"] == "dropped"
        assert "应答时限" in holder["reason"]
        assert shaper.traffic_snapshot(include_records=False)[
            "stats"][CATEGORY_REPLY]["dropped"] == 1
    finally:
        mod.time.monotonic = orig
        shaper.stop()


def test_update_config_flushes_queue_when_disabling() -> None:
    clock = FakeClock()
    shaper = LinkShaper(capacity_packets=1)
    import app.shaper as mod
    orig = mod.time.monotonic
    mod.time.monotonic = clock.now
    try:
        shaper.submit(CATEGORY_PROBE, _drain([], "p0"), now=clock.now)
        holder = {}
        t = threading.Thread(target=lambda: holder.update(
            shaper.submit(CATEGORY_PROBE, _drain([], "p1"), now=clock.now)))
        t.start()
        clock.advance(0.01)
        assert not holder
        shaper.update_config(capacity_packets=0)  # 关闭限速：排队包丢弃
        t.join(timeout=1.0)
        assert holder["status"] == "dropped"
        assert shaper.enabled is False
    finally:
        mod.time.monotonic = orig
        shaper.stop()
