"""转发整形器单元测试：字节额度、收包顺序、到期、容量、配置即时生效。"""
from __future__ import annotations

import unittest

from app.forwarder import (DROP_EXPIRED, DROP_QUEUE_FULL, STATE_DROPPED,
                           STATE_PENDING, STATE_SENT, Forwarder)


class FakeTime:
    def __init__(self, start: float = 1000.0):
        self.now = start

    def __call__(self) -> float:
        return self.now


class ForwarderTests(unittest.TestCase):
    def make(self, *, rate: int = 0, wait: int = 0,
             capacity: int = 256) -> tuple[Forwarder, list[bytes], FakeTime]:
        clock = FakeTime()
        sent: list[bytes] = []
        fwd = Forwarder(sent.append, capacity=capacity, rate_bps=rate,
                        max_wait_ms=wait, clock=clock, wall_clock=clock)
        return fwd, sent, clock

    def test_unlimited_sends_in_receive_order(self):
        fwd, sent, _ = self.make()
        for i in range(1, 6):
            fwd.submit(b"x" * 10, business_id=i)
        fwd.step()
        self.assertEqual(len(sent), 5)
        self.assertEqual([fwd.lookup(i)["state"] for i in range(1, 6)],
                         [STATE_SENT] * 5)

    def test_quota_counts_full_datagram_with_header(self):
        # 每包 30 字节（含 30 字节报文头中的整包长度），额度 100 => 3 包/秒。
        fwd, sent, clock = self.make(rate=100)
        for i in range(1, 6):
            fwd.submit(b"x" * 30, business_id=i)
        fwd.step(now=clock.now)
        self.assertEqual(len(sent), 3)
        self.assertEqual(fwd.lookup(4)["state"], STATE_PENDING)
        self.assertEqual(fwd.snapshot()["window_bytes"], 90)
        # 未满 1 秒不放行
        clock.now += 0.9
        fwd.step(now=clock.now)
        self.assertEqual(len(sent), 3)
        # 三笔满 1 秒释放 90 字节，额度够放剩下两包
        clock.now += 0.11
        fwd.step(now=clock.now)
        self.assertEqual(len(sent), 5)
        self.assertEqual(fwd.snapshot()["window_bytes"], 60)
        self.assertEqual(fwd.lookup(5)["state"], STATE_SENT)

    def test_limit_change_takes_effect_and_keeps_sent_bytes(self):
        fwd, sent, clock = self.make(rate=100)
        for i in range(1, 5):
            fwd.submit(b"x" * 30, business_id=i)
        fwd.step(now=clock.now)
        self.assertEqual(len(sent), 3)
        # 调低上限：最近 1 秒已发的 90 字节仍计入，不能立刻再发。
        fwd.configure(rate_bps=60)
        fwd.step(now=clock.now)
        self.assertEqual(len(sent), 3)
        # 调高上限：即时生效，额度立即够用。
        fwd.configure(rate_bps=1000)
        fwd.step(now=clock.now)
        self.assertEqual(len(sent), 4)
        self.assertEqual(fwd.lookup(4)["state"], STATE_SENT)

    def test_wait_is_measured_from_receive_time(self):
        fwd, sent, clock = self.make(rate=10, wait=100)
        fwd.submit(b"x" * 20, business_id=1)   # 单包超过上限，永远等不到
        clock.now += 0.05
        fwd.step(now=clock.now)
        self.assertEqual(fwd.lookup(1)["waited_ms"], 50.0)
        clock.now += 0.06                       # 从收包起 110ms，到期
        fwd.step(now=clock.now)
        self.assertEqual(sent, [])
        rec = fwd.lookup(1)
        self.assertEqual(rec["state"], STATE_DROPPED)
        self.assertEqual(rec["reason"], DROP_EXPIRED)

    def test_waittime_is_snapshotted_at_receive(self):
        fwd, sent, clock = self.make(rate=10, wait=1000)
        fwd.submit(b"x" * 20, business_id=1)
        fwd.configure(max_wait_ms=10)  # 已排队报文沿用收包时的等待时长
        clock.now += 0.5
        fwd.step(now=clock.now)
        self.assertEqual(fwd.lookup(1)["state"], STATE_PENDING)
        self.assertEqual(fwd.lookup(1)["max_wait_ms"], 1000)
        self.assertEqual(fwd.lookup(1)["waited_ms"], 500.0)
        fwd.submit(b"x" * 20, business_id=2)
        clock.now += 0.02
        fwd.step(now=clock.now)
        self.assertEqual(fwd.lookup(1)["state"], STATE_PENDING)
        self.assertEqual(fwd.lookup(2)["reason"], DROP_EXPIRED)

    def test_expired_head_is_dropped_and_later_packets_continue(self):
        fwd, sent, clock = self.make(rate=1000, wait=100)
        fwd.submit(b"x" * 10, business_id=1)
        fwd.submit(b"x" * 10, business_id=2)
        clock.now += 0.2
        fwd.step(now=clock.now)
        self.assertEqual(sent, [])
        self.assertEqual(fwd.lookup(1)["reason"], DROP_EXPIRED)
        self.assertEqual(fwd.lookup(2)["reason"], DROP_EXPIRED)
        # 到期处理后仍能继续放行后续报文
        fwd.submit(b"x" * 10, business_id=3, received_at=clock.now)
        fwd.step(now=clock.now)
        self.assertEqual(fwd.lookup(3)["state"], STATE_SENT)
        self.assertEqual(len(sent), 1)

    def test_any_queued_packet_can_expire_before_head(self):
        # 收包时等待时长不同（模拟上限在中途被调小）：队尾先到期也要丢。
        fwd, sent, clock = self.make(rate=1000, wait=0)
        fwd.submit(b"x" * 10, business_id=1)      # 无期限
        fwd.configure(max_wait_ms=50)
        fwd.submit(b"x" * 10, business_id=2)      # 50ms 后到期
        clock.now += 0.06
        # 额度依然够：正常放行；到期检查先于放行，队尾的 2 已过期。
        fwd.step(now=clock.now)
        self.assertEqual(fwd.lookup(1)["state"], STATE_SENT)
        self.assertEqual(fwd.lookup(2)["state"], STATE_DROPPED)
        self.assertEqual(fwd.lookup(2)["reason"], DROP_EXPIRED)
        self.assertEqual(len(sent), 1)

    def test_capacity_drops_new_packets(self):
        fwd, sent, _ = self.make(rate=0, capacity=2)
        self.assertEqual(fwd.submit(b"a", business_id=1), "queued")
        self.assertEqual(fwd.submit(b"b", business_id=2), "queued")
        self.assertEqual(fwd.submit(b"c", business_id=3), "full")
        rec = fwd.lookup(3)
        self.assertEqual(rec["state"], STATE_DROPPED)
        self.assertEqual(rec["reason"], DROP_QUEUE_FULL)
        fwd.step()
        self.assertEqual([fwd.lookup(i)["state"] for i in (1, 2)],
                         [STATE_SENT, STATE_SENT])
        self.assertNotIn(b"c", sent)

    def test_retry_on_blocking_send_keeps_order_and_no_quota(self):
        clock = FakeTime()
        attempts: list[bytes] = []
        blocked = {"n": 1}

        def send(data: bytes) -> None:
            attempts.append(data)
            if blocked["n"] > 0:
                blocked["n"] -= 1
                raise BlockingIOError

        fwd = Forwarder(send, rate_bps=100, clock=clock, wall_clock=clock)
        fwd.submit(b"x" * 10, business_id=1)
        fwd.submit(b"x" * 10, business_id=2)
        fwd.step(now=clock.now)
        self.assertEqual(fwd.snapshot()["window_bytes"], 0)
        self.assertEqual(fwd.snapshot()["pending"], 2)
        clock.now += 0.005
        fwd.step(now=clock.now)
        self.assertEqual(fwd.snapshot()["pending"], 0)
        self.assertEqual(fwd.snapshot()["window_bytes"], 20)
        self.assertEqual(attempts, [b"x" * 10, b"x" * 10, b"x" * 10])

    def test_send_error_drops_and_does_not_consume_quota(self):
        def send(_data: bytes) -> None:
            raise ConnectionRefusedError("icmp unreachable")

        clock = FakeTime()
        fwd = Forwarder(send, rate_bps=100, clock=clock, wall_clock=clock)
        fwd.submit(b"x" * 10, business_id=1)
        fwd.submit(b"x" * 10, business_id=2)
        fwd.step(now=clock.now)
        self.assertEqual(fwd.snapshot()["send_errors"], 2)
        self.assertEqual(fwd.snapshot()["window_bytes"], 0)
        self.assertEqual(fwd.lookup(1)["reason"], "send_error")
        self.assertEqual(fwd.snapshot()["pending"], 0)

    def test_next_delay_targets_quota_release_not_busy_loop(self):
        fwd, sent, clock = self.make(rate=90)
        for i in (1, 2):
            fwd.submit(b"x" * 90, business_id=i)
        fwd.step(now=clock.now)
        self.assertEqual(len(sent), 1)
        # 第二包要等首包满 1 秒出窗口；一步之后的建议间隔应指向那一刻，
        # 而不是固定 20ms 的空转。
        clock.now += 0.25
        delay = fwd.step(now=clock.now)
        self.assertAlmostEqual(delay, 0.75, delta=0.03)
        clock.now += delay
        fwd.step(now=clock.now)
        self.assertEqual(len(sent), 2)

    def test_pending_snapshot_is_fifo(self):
        fwd, _, _ = self.make(rate=10)
        for i in (5, 6, 7):
            fwd.submit(b"x" * 20, business_id=i)
        items = fwd.pending_items()
        self.assertEqual([i["business_id"] for i in items], [5, 6, 7])
        self.assertEqual(items[0]["bytes"], 20)

    def test_validation(self):
        with self.assertRaises(ValueError):
            Forwarder(lambda d: None, rate_bps=-1)
        with self.assertRaises(ValueError):
            Forwarder(lambda d: None, max_wait_ms=-1)
        with self.assertRaises(ValueError):
            Forwarder(lambda d: None, capacity=0)


if __name__ == "__main__":
    unittest.main()
