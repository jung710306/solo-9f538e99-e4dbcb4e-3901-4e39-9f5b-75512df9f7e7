"""出口限速的端到端集成测试：真实 UDP + 真实 FastAPI 应用。

覆盖：
  1. 探测与应答两类争用同一条 100ms 限速链路：严格轮流、窗口合计不超标；
  2. 设备应答在队列中超过应答时限 -> 丢弃，客户端收不到回包，/shaper/traffic 可查；
  3. 应答排队跨过校时 TTL：实际发出时锁已失效，回包按未同步（LI=3/stratum=16）；
  4. 探测在队列中超过整轮时限 -> 丢弃，轮次 probes_sent 只计实发、drop 数单独记账。
"""
from __future__ import annotations

import socket
import threading
import time

import pytest
from fastapi.testclient import TestClient

from app.main import create_app
from app.ntp import build_client_packet, parse_packet


def _free_udp_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


def _make_client() -> TestClient:
    ports = [_free_udp_port() for _ in range(4)]
    app = create_app(
        embedded=True, relay_host="127.0.0.1", relay_port=ports[3],
        relay_bias_ms=1250.0)
    from app.engine import UpstreamEntry
    app.state.upstreams.clear()
    app.state.registry._entries.clear()
    from app.clocks import UpstreamClock
    from app.upstream import SimulatedUpstream, UpstreamRuntimeConfig
    for uid, port in zip(("ntp1", "ntp2", "ntp3"), ports[:3]):
        upstream = SimulatedUpstream(
            uid, "127.0.0.1", port,
            UpstreamClock(app.state.reference), UpstreamRuntimeConfig())
        upstream.start()
        app.state.upstreams[uid] = upstream
        app.state.registry.add(UpstreamEntry(uid, "127.0.0.1", port))
    app.state.engine._probe_window = 1.0
    app.state.relay_port = ports[3]
    return TestClient(app)


@pytest.fixture()
def client():
    with _make_client() as c:
        yield c


def _device_request(port: int, timeout: float = 2.0,
                    bind_port: int | None = None) -> dict:
    """模拟机房设备：向中继发真实 NTP 请求并等回包。

    bind_port 指定该设备自己的源端口（并发设备必须各用一个独立端口，
    避免多个 UDP socket 隐式占用同一临时端口导致内核只向其一投递回包）。
    """
    sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    try:
        if bind_port is not None:
            sock.bind(("127.0.0.1", bind_port))
        sock.settimeout(timeout)
        sock.sendto(build_client_packet(time.time()), ("127.0.0.1", port))
        data, _ = sock.recvfrom(2048)
    finally:
        sock.close()
    pkt = parse_packet(data)
    return {"synced": pkt.synced, "li": pkt.li, "stratum": pkt.stratum,
            "ref_id": pkt.ref_id.decode("ascii", "replace")}


def _round(client: TestClient, **overrides) -> dict:
    payload = {
        "upstream_ids": ["ntp1"], "max_probes": 8,
        "round_timeout_s": 6.0, "tolerance_ms": 50.0, "ttl_s": 2.0}
    payload.update(overrides)
    r = client.post("/sync/round", json=payload)
    assert r.status_code == 200, r.text
    return r.json()


def test_two_categories_contend_and_alternate(client: TestClient) -> None:
    port = client.app.state.relay_port
    # 每个 100ms 窗口只放 2 个包，放大排队效应
    r = client.put("/shaper/config", json={
        "capacity_packets_per_window": 2, "reply_deadline_ms": 5000.0})
    assert r.status_code == 200 and r.json()["enabled"] is True
    client.post("/shaper/reset")

    # 先锁定，保证应答走 LOCK 分支
    assert _round(client, max_probes=2)["status"] == "locked"
    # 等探测占用的窗口额度滑出，后续设备请求从空窗口开始计时
    time.sleep(0.15)
    client.post("/shaper/reset")

    device_results: list[dict] = []
    devices_done = threading.Barrier(6)
    device_ports = [_free_udp_port() for _ in range(5)]

    def device(i: int) -> None:
        devices_done.wait()
        device_results.append(
            _device_request(port, timeout=10.0, bind_port=device_ports[i]))

    device_threads = [threading.Thread(target=device, args=(i,)) for i in range(5)]
    for t in device_threads:
        t.start()
    # 让设备请求先到达中继、应答先排队，再发起探测轮次制造两类争用
    devices_done.wait()
    time.sleep(0.05)
    result = _round(client, max_probes=4)
    for t in device_threads:
        t.join(timeout=10.0)

    assert result["status"] == "locked"
    assert len(device_results) == 5
    assert all(d["synced"] for d in device_results)

    traffic = client.get("/shaper/traffic").json()
    records = traffic["records"]
    # 只看 reset 之后的记录：探测与应答都应存在
    cats = [r["category"] for r in records]
    assert cats.count("probe") >= result["probes_sent"]
    assert cats.count("reply") >= 5
    assert traffic["stats"]["probe"]["dropped"] == 0
    assert traffic["stats"]["reply"]["dropped"] == 0

    # 任意连续 100ms 窗口内，两类合计实发数不超过容量 2
    raw = [r for r in client.app.state.shaper.traffic_snapshot()["records"]
           if r["status"] == "sent"]
    sent_mono = sorted(r["sent_mono"] for r in raw)
    for i, t0 in enumerate(sent_mono):
        in_window = sum(1 for t in sent_mono[i:] if t < t0 + 0.100)
        assert in_window <= 2, f"100ms 窗口内实发 {in_window} 包，超过上限 2"

    # 轮流语义：存在连续的 probe/reply 相邻记录（两类同排队期间交替）
    adjacent_alternation = any(
        a["category"] != b["category"]
        for a, b in zip(records, records[1:]))
    assert adjacent_alternation


def test_reply_expired_in_queue_is_dropped(client: TestClient) -> None:
    port = client.app.state.relay_port
    # 容量 1、应答时限 80ms：第二个应答排队后等不到窗口恢复（窗口 100ms）
    client.put("/shaper/config", json={
        "capacity_packets_per_window": 1, "reply_deadline_ms": 80.0})
    client.post("/shaper/reset")
    assert _round(client, max_probes=1)["status"] == "locked"
    time.sleep(0.15)  # 等探测占用的窗口额度滑出
    client.post("/shaper/reset")

    # 先占掉一个额度（发一个设备请求，应答立即发出）
    assert _device_request(port)["synced"] is True

    # 紧接着的请求在 100ms 窗口内没有额度，80ms 时限内也等不到 -> 超时丢弃
    with pytest.raises(socket.timeout):
        _device_request(port, timeout=0.5)

    traffic = client.get("/shaper/traffic?category=reply").json()
    assert traffic["stats"]["reply"]["dropped"] >= 1
    dropped = [r for r in traffic["records"] if r["status"] == "dropped"]
    assert dropped and "应答时限" in dropped[0]["reason"]


def test_reply_queued_past_ttl_answers_unsynced(client: TestClient) -> None:
    port = client.app.state.relay_port
    # 容量 1、应答时限放宽到 2s，让应答能排到 TTL 过期之后才发出
    client.put("/shaper/config", json={
        "capacity_packets_per_window": 1, "reply_deadline_ms": 2000.0})
    client.post("/shaper/reset")
    # 短 TTL 锁定
    assert _round(client, max_probes=1, ttl_s=0.25)["status"] == "locked"
    time.sleep(0.15)  # 等探测占用的窗口额度滑出
    client.post("/shaper/reset")

    # 占掉窗口额度
    assert _device_request(port)["synced"] is True
    # 第二个请求排队：窗口 100ms 后恢复即可发出，但 TTL=250ms 已先过期，
    # 因此它在锁失效后、应答时限内发出，应答按未同步给时
    answer = _device_request(port, timeout=2.0)
    assert answer["synced"] is False
    assert answer["li"] == 3 and answer["stratum"] == 16

    traffic = client.get("/shaper/traffic?category=reply").json()
    sent = [r for r in traffic["records"] if r["status"] == "sent"]
    # 最后发出的应答必须标记为 unsynced
    assert sent[-1]["detail"]["timing"] == "unsynced"


def test_probe_expired_in_queue_dropped_and_round_counts_only_sent(
        client: TestClient) -> None:
    # 容量 1、轮次时限 80ms（< 窗口 100ms）：第一个探测占额度后，窗口恢复前
    # 轮次时限已到 -> 第二个探测丢弃；用极小容差保证单包不会锁定、轮次继续尝试
    client.put("/shaper/config", json={
        "capacity_packets_per_window": 1, "reply_deadline_ms": 2000.0})
    client.post("/shaper/reset")
    result = _round(client, max_probes=4, round_timeout_s=0.08,
                    tolerance_ms=0.001)
    assert result["status"] == "failed"
    assert result["probes_sent"] == 1
    assert result["probes_dropped_shaper"] >= 1
    assert "限速队列" in result["reason"]

    traffic = client.get("/shaper/traffic?category=probe").json()
    assert traffic["stats"]["probe"]["sent"] == 1
    assert traffic["stats"]["probe"]["dropped"] >= 1
    dropped = [r for r in traffic["records"] if r["status"] == "dropped"]
    assert any("轮次时限" in r["reason"] for r in dropped)
