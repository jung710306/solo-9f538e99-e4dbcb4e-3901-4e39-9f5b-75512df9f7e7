"""中继对外的 UDP NTP 服务。

校时有效时按 NTP 协议回校正后的时间（stratum=3）；未同步或旧结果到期时
回 LI=3 / stratum=16，设备据此拒绝采用该时间。校时进行中不中断服务，
继续返回尚未到期的旧结果。

出口限速接入：应答包与发往上游的探测共用 LinkShaper。
  * t2 在“收到设备请求”的瞬间按中继原始钟打点（实际收包时刻）；
  * 应答入队，时限为“收到请求起算的应答时限”；
  * 真正发出时重新读取当时有效的校时结果并打 t3：有效则给校正时间，
    已失效/未同步则答未同步（LI=3/stratum=16），即按发出应答时有效的结果给时；
  * 到期仍未发出的应答由限速器直接丢弃，并在 /docs 的发包明细中可查。
"""
from __future__ import annotations

import socket
import threading
import time

from .clocks import ReferenceClock, RelayClock
from .engine import RoundEngine
from .ntp import (PACKET_SIZE, VERSION, build_client_packet,
                  build_server_packet, parse_packet)
from .shaper import CATEGORY_REPLY, LinkShaper

RELAY_STRATUM = 3


class RelayUdpServer:
    def __init__(self, host: str, port: int, relay_clock: RelayClock,
                 engine: RoundEngine, reference: ReferenceClock,
                 shaper: LinkShaper | None = None):
        self.host = host
        self.port = port
        self._clock = relay_clock
        self._engine = engine
        self._reference = reference
        self._shaper = shaper
        self._sock: socket.socket | None = None
        self._stop = threading.Event()
        self._thread: threading.Thread | None = None

    def start(self) -> None:
        sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        sock.bind((self.host, self.port))
        sock.settimeout(0.2)
        self._sock = sock
        self._thread = threading.Thread(target=self._serve, name="relay-udp", daemon=True)
        self._thread.start()

    def stop(self) -> None:
        self._stop.set()
        if self._sock is not None:
            try:
                self._sock.close()
            except OSError:
                pass

    def corrected_now(self, lock) -> float:
        """校正后的时间 = 中继原始钟面 + est（est 约定为参考−中继）。"""
        return self._clock.now() + lock.estimate

    def _build_reply_at_send(self, request: bytes, recv_ts: float) -> tuple[bytes, dict]:
        """在“实际发出应答”的瞬间构造报文：按当时有效的校时结果给时。"""
        lock = self._engine.current_lock()
        if lock is None:
            # 未同步/已到期：LI=3（告警，未同步）+ stratum 16，时间戳仍填但不得被采用
            t3 = self._clock.now()
            reply = build_server_packet(
                request=request, recv_ts=recv_ts,
                transmit_ts=t3, stratum=16, ref_id=b"UNSY",
                ref_ts=0.0, li=3)
            detail = {
                "li": 3, "stratum": 16, "reference_id": "UNSY",
                "timing": "unsynced", "transmit_ts": t3}
            return reply, detail
        t3 = self.corrected_now(lock)
        reply = build_server_packet(
            request=request, recv_ts=recv_ts,
            transmit_ts=t3, stratum=RELAY_STRATUM, ref_id=b"LOCK",
            ref_ts=lock.ref_ts)
        detail = {
            "li": 0, "stratum": RELAY_STRATUM, "reference_id": "LOCK",
            "timing": "corrected_by_current_lock",
            "estimate_ms": lock.estimate * 1000.0,
            "ttl_remaining_ms": lock.remaining_s() * 1000.0,
            "transmit_ts": t3}
        return reply, detail

    def _serve(self) -> None:
        while not self._stop.is_set():
            try:
                data, addr = self._sock.recvfrom(2048)
            except socket.timeout:
                continue
            except OSError:
                return
            if len(data) < PACKET_SIZE:
                continue
            try:
                req = parse_packet(data)
            except ValueError:
                continue
            if req.vn != VERSION or req.mode != 3:
                continue
            self._dispatch(data, addr, time.monotonic(), self._clock.now())

    def _dispatch(self, request_bytes: bytes, addr: tuple[str, int],
                  recv_mono: float, recv_ts: float) -> None:
        """处理一个已解析的设备请求。

        所有按请求变化的量（addr/recv_ts/request_bytes）都通过本方法的
        局部参数固化，避免 _serve 循环变量被后续请求覆盖后串包。
        """
        label = f"{addr[0]}:{addr[1]}"

        def _send() -> dict:
            # 调度线程内、真正 sendto 之前才决定给时内容与 t3
            reply, detail = self._build_reply_at_send(request_bytes, recv_ts)
            self._sock.sendto(reply, addr)
            detail["t2_recv_ts"] = recv_ts
            detail["device"] = label
            return detail

        if self._shaper is not None and self._shaper.enabled:
            deadline = recv_mono + self._shaper.reply_deadline_s()
            # fire-and-forget：丢弃/发出都由限速器记账，可在 /docs 查明细
            threading.Thread(
                target=self._shaper.submit,
                args=(CATEGORY_REPLY, _send),
                kwargs={"label": label, "deadline_mono": deadline},
                name="relay-reply-enqueue", daemon=True).start()
        elif self._shaper is not None:
            # 限速器存在但被关闭：不排队、立即直发，仍统一记账便于查询
            try:
                self._shaper.submit(
                    CATEGORY_REPLY, _send, label=label, deadline_mono=None)
            except OSError:
                pass
        else:
            # 没有接入限速器：保持原有立即应答语义
            try:
                _send()
            except OSError:
                pass

    def query(self, timeout_s: float = 2.0) -> dict:
        """演练用：作为普通 NTP 客户端向中继自己发一个 UDP 探测并解析回包。"""
        t1 = self._reference.now()
        sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        try:
            sock.settimeout(timeout_s)
            sock.sendto(build_client_packet(t1), (self.host, self.port))
            data, _ = sock.recvfrom(2048)
            t4 = self._reference.now()
        finally:
            sock.close()
        pkt = parse_packet(data)
        rtt = (t4 - t1) - (pkt.transmit - pkt.recv)
        return {
            "reachable": True,
            "synced": pkt.synced,
            "li": pkt.li,
            "stratum": pkt.stratum,
            "reference_id": pkt.ref_id.decode("ascii", errors="replace"),
            "rtt_ms": rtt * 1000.0,
            "relay_offset_ms": (pkt.transmit - self._reference.now()) * 1000.0,
            "packet_summary": (
                f"LI={pkt.li} VN={pkt.vn} Mode={pkt.mode} Stratum={pkt.stratum} "
                f"RefID={pkt.ref_id!r} Origin={pkt.origin:.6f} Recv={pkt.recv:.6f} "
                f"Tx={pkt.transmit:.6f}"),
        }
