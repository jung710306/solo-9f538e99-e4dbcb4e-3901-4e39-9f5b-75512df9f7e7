#!/usr/bin/env python3
"""嵌入式限速演练样例（无需 Docker，单进程跑三台上游 + 中继）。

两个场景：
  A. 两类争用：5 台设备请求与一轮校时探测同时排队，观察严格轮流发送、
     任意 100ms 窗口合计不超上限、零超时丢弃；
  B. 排队跨过校时有效期：短 TTL 锁定后，应答在队列里排到锁过期才发出，
     按“发出应答时有效的校时结果”给时 -> 回未同步（LI=3/stratum=16）；
     另演示应答时限到期丢弃、探测超过轮次时限丢弃且轮次只计实发。

用法：python scripts/shaper_demo.py
"""
from __future__ import annotations

import socket
import sys
import threading
import time
from datetime import datetime, timezone

sys.path.insert(0, ".")

from fastapi.testclient import TestClient  # noqa: E402

from app.main import create_app  # noqa: E402
from app.ntp import build_client_packet, parse_packet  # noqa: E402


def _free_udp_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


def build_client() -> tuple[TestClient, int]:
    ports = [_free_udp_port() for _ in range(4)]
    app = create_app(
        embedded=True, relay_host="127.0.0.1", relay_port=ports[3],
        relay_bias_ms=1250.0)
    # 嵌入式上游重新绑随机端口，避免与本机其他演练冲突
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
    return TestClient(app), ports[3]


def device_request(relay_port: int, source_port: int,
                   timeout: float = 5.0) -> dict:
    sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    sock.bind(("127.0.0.1", source_port))
    sock.settimeout(timeout)
    try:
        sock.sendto(build_client_packet(time.time()),
                    ("127.0.0.1", relay_port))
        data, _ = sock.recvfrom(2048)
    finally:
        sock.close()
    pkt = parse_packet(data)
    return {"synced": pkt.synced, "li": pkt.li, "stratum": pkt.stratum,
            "ref_id": pkt.ref_id.decode("ascii", "replace")}


def print_traffic(client: TestClient, title: str) -> None:
    snap = client.get("/shaper/traffic").json()
    print(f"\n--- {title}：GET /shaper/traffic ---")
    print(f"配置: 窗口 {snap['window_ms']:.0f}ms，合计上限 "
          f"{snap['capacity_packets_per_window']} 包，应答时限 "
          f"{snap['reply_deadline_ms']:.0f}ms，enabled={snap['enabled']}")
    print("分类统计:")
    for cat in ("probe", "reply"):
        st = snap["stats"][cat]
        print(f"  {cat:5s} 实发 sent={st['sent']}  超时未发 dropped={st['dropped']}")
    print("逐包明细（按调度顺序，时刻为相对首个入队的毫秒数）:")
    print(f"  {'类别':6s}{'序号':>4s}  {'状态':7s}{'排队ms':>9s}  {'入队':>9s} -> {'实发':>9s}  标签/原因")
    base = None
    for r in snap["records"]:
        if base is None and r["enqueued_wall"]:
            base = datetime.fromisoformat(r["enqueued_wall"])
        enq = datetime.fromisoformat(r["enqueued_wall"]) if r["enqueued_wall"] else None
        snt = datetime.fromisoformat(r["sent_wall"]) if r["sent_wall"] else None
        rel_enq = f"{(enq - base).total_seconds() * 1000:8.1f}" if enq else "      -"
        rel_snt = f"{(snt - base).total_seconds() * 1000:8.1f}" if snt else "      -"
        extra = r["reason"] if r["status"] == "dropped" else r["label"]
        print(f"  {r['category']:6s}{r['seq']:>4d}  {r['status']:7s}"
              f"{r['queued_ms']:>9.2f}  {rel_enq} -> {rel_snt}  {extra}")


def verify_window_cap(client: TestClient, capacity: int) -> None:
    """用实发单调时刻核对任意连续 100ms 窗口内合计发包数。"""
    raw = client.app.state.shaper.traffic_snapshot()["records"]
    times = sorted(r["sent_mono"] for r in raw if r["status"] == "sent")
    worst = 0
    for i, t0 in enumerate(times):
        n = sum(1 for t in times[i:] if t < t0 + 0.100)
        worst = max(worst, n)
    print(f"窗口合规校验: 任意连续 100ms 内最多实发 {worst} 包 "
          f"(上限 {capacity}) -> {'合规' if worst <= capacity else '违规'}")
    # 两类同排队期间的相邻交替校验
    cats = [r["category"] for r in raw if r["status"] == "sent"]
    alternations = sum(1 for a, b in zip(cats, cats[1:]) if a != b)
    print(f"轮流发送校验: 相邻报文类别切换 {alternations} 次 "
          f"(两类同排队时应出现 probe/reply 相邻)")


def scenario_a_contention(client: TestClient, relay_port: int) -> None:
    print("=" * 78)
    print("场景 A：两类报文争用同一条限速链路（容量 2 包/100ms，应答时限 5s）")
    print("=" * 78)
    client.put("/shaper/config", json={
        "capacity_packets_per_window": 2, "reply_deadline_ms": 5000.0})
    client.post("/shaper/reset")

    # 先锁定一个有效校时结果（容差 50ms，零延迟单包即可达标）
    r = client.post("/sync/round", json={
        "upstream_ids": ["ntp1"], "max_probes": 2,
        "round_timeout_s": 6.0, "tolerance_ms": 50.0, "ttl_s": 10.0}).json()
    print(f"预置校时: status={r['status']} 实发探测={r['probes_sent']} "
          f"est={r['offset_estimate_ms']:.2f}ms")
    time.sleep(0.15)  # 等预置轮次占用的窗口额度滑出
    client.post("/shaper/reset")

    source_ports = [_free_udp_port() for _ in range(5)]
    barrier = threading.Barrier(6)
    answers: list[dict] = []

    def device(i: int) -> None:
        barrier.wait()
        answers.append(device_request(relay_port, source_ports[i]))

    threads = [threading.Thread(target=device, args=(i,)) for i in range(5)]
    for t in threads:
        t.start()
    barrier.wait()
    time.sleep(0.05)  # 让 5 个应答先入队
    round_result = client.post("/sync/round", json={
        "upstream_ids": ["ntp1"], "max_probes": 4,
        "round_timeout_s": 6.0, "tolerance_ms": 50.0, "ttl_s": 10.0}).json()
    for t in threads:
        t.join(timeout=10.0)

    print(f"争用轮次: status={round_result['status']} "
          f"实发探测={round_result['probes_sent']} "
          f"队列丢弃探测={round_result['probes_dropped_shaper']}")
    print(f"5 台设备应答: 收到 {len(answers)}/5，"
          f"全部已同步={all(a['synced'] and a['stratum'] == 3 for a in answers)}")
    print_traffic(client, "场景 A")
    verify_window_cap(client, 2)


def scenario_b_ttl_and_deadlines(client: TestClient, relay_port: int) -> None:
    print("\n" + "=" * 78)
    print("场景 B：排队跨过校时有效期 + 两类到期丢弃（容量 1 包/100ms）")
    print("=" * 78)
    client.put("/shaper/config", json={
        "capacity_packets_per_window": 1, "reply_deadline_ms": 2000.0})
    client.post("/shaper/reset")

    # B1: 短 TTL 锁定（250ms），应答排队跨过 TTL
    r = client.post("/sync/round", json={
        "upstream_ids": ["ntp1"], "max_probes": 1,
        "round_timeout_s": 6.0, "tolerance_ms": 50.0, "ttl_s": 0.25}).json()
    print(f"[B1] 短 TTL 锁定: status={r['status']} ttl=250ms "
          f"est={r['offset_estimate_ms']:.2f}ms")
    time.sleep(0.15)  # 等探测占用的窗口额度滑出

    p1, p2 = _free_udp_port(), _free_udp_port()
    a1 = device_request(relay_port, p1)  # 占掉窗口额度，立即发出
    print(f"[B1] 第一个设备应答（锁有效）: synced={a1['synced']} "
          f"stratum={a1['stratum']} ref={a1['ref_id']}")
    a2 = device_request(relay_port, p2)  # 排队约 100ms，发出时 TTL 已过期
    print(f"[B1] 第二个设备应答（排队跨过 TTL）: synced={a2['synced']} "
          f"LI={a2['li']} stratum={a2['stratum']} ref={a2['ref_id']} "
          f"-> {'按未同步应答，符合预期' if not a2['synced'] else '异常'}")

    # B2: 应答时限到期丢弃（80ms < 窗口 100ms）。等窗口清空后改配置，不重置计数器，
    # 这样 B1/B2/B3 的全部明细都保留在 /shaper/traffic 里
    time.sleep(0.15)
    client.put("/shaper/config", json={
        "capacity_packets_per_window": 1, "reply_deadline_ms": 80.0})
    time.sleep(0.15)
    p3, p4 = _free_udp_port(), _free_udp_port()
    a3 = device_request(relay_port, p3)
    print(f"[B2] 占额度应答: synced={a3['synced']}（此时锁已过期，回未同步符合预期）")
    t0 = time.monotonic()
    try:
        device_request(relay_port, p4, timeout=0.5)
        b2 = "意外收到应答"
    except socket.timeout:
        b2 = f"客户端 {1000 * (time.monotonic() - t0):.0f}ms 超时未收到（应答在队列中到期丢弃）"
    print(f"[B2] 应答时限 80ms 丢弃验证: {b2}")

    # B3: 探测超过整轮时限丢弃，轮次只计实发
    time.sleep(0.15)
    client.put("/shaper/config", json={
        "capacity_packets_per_window": 1, "reply_deadline_ms": 2000.0})
    time.sleep(0.15)
    rr = client.post("/sync/round", json={
        "upstream_ids": ["ntp1"], "max_probes": 4,
        "round_timeout_s": 0.08, "tolerance_ms": 0.001, "ttl_s": 1.0}).json()
    print(f"[B3] 80ms 轮次、容差 0.001ms: status={rr['status']} "
          f"实发探测 probes_sent={rr['probes_sent']} "
          f"队列丢弃 probes_dropped_shaper={rr['probes_dropped_shaper']}")
    print(f"     原因: {rr['reason']}")

    print_traffic(client, "场景 B")
    verify_window_cap(client, 1)


def main() -> int:
    client, relay_port = build_client()
    try:
        print(f"嵌入式中继已启动：控制面 TestClient，中继 UDP 127.0.0.1:{relay_port}")
        scenario_a_contention(client, relay_port)
        scenario_b_ttl_and_deadlines(client, relay_port)
        print("\n" + "=" * 78)
        print("演练结束。以上明细均可在运行态的 /docs -> GET /shaper/traffic 查看。")
        print("=" * 78)
    finally:
        client.app.state.shaper.stop()
    return 0


if __name__ == "__main__":
    sys.exit(main())
