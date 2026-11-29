"""业务转发落地端的限速与等待队列（背压整形器）。

问题
====
落地端恢复接收遥测时，业务转发若瞬间把积压的报文全推下去，会让落地端
再次过载。这里给业务转发加一层**按字节配额**的整形队列：

* 额度 = 最近 1 秒内**成功** ``sendto`` 的 UDP 载荷字节数之和，含遥测
  报文头（即整个数据报 ``len(data)``）；
* 额度不足时按**收包先后**等待；单包从收包起计时，等待超过「收包时」
  生效的最长等待时长即丢弃；最长等待为 0 表示不设期限；
* 待发最多 256 包，满时丢**新包**；队中任一包到期都丢弃；
* 上限改动即时生效，最近 1 秒已发字节仍计入额度；
* 没有新包到达时也按「到期 / 额度释放」时刻唤醒处理，并按顺序放行
  已有额度的包（空闲时不做无谓轮询）。

线程模型
========
``submit`` 只由业务收包线程调用，只做一次有界入队，不等待发送；后台线程
``step`` 负责到期与放行。因此业务转发排队或丢包时，收包登记与旁路抓包
照常进行。

测试可以注入 ``clock`` / ``wall_clock``，并直接调用 ``step(now=...)``
驱动，无需真实等待。
"""
from __future__ import annotations

import threading
import time
from collections import OrderedDict, deque
from dataclasses import dataclass
from typing import Any, Callable

MAX_PENDING = 256
WINDOW_S = 1.0
MAX_OUTCOMES = 200000
IDLE_S = 1.0
RETRY_S = 0.005

# 转发结论（按报文编号查询）
STATE_PENDING = "pending"
STATE_SENT = "sent"
STATE_DROPPED = "dropped"

DROP_QUEUE_FULL = "queue_full"
DROP_EXPIRED = "expired"
DROP_SEND_ERROR = "send_error"


@dataclass
class _Pending:
    business_id: int
    data: bytes
    received_mono: float
    received_wall: float
    wait_ms: int
    deadline: float | None


@dataclass
class _Outcome:
    business_id: int
    state: str
    reason: str | None
    size: int
    wait_ms: int
    received_wall: float
    received_mono: float
    sent_wall: float | None = None
    dropped_wall: float | None = None


class Forwarder:
    """有界、限速、按收包顺序放行的 UDP 转发队列。"""

    def __init__(
        self,
        send: Callable[[bytes], None],
        *,
        capacity: int = MAX_PENDING,
        rate_bps: int = 0,
        max_wait_ms: int = 0,
        clock: Callable[[], float] = time.monotonic,
        wall_clock: Callable[[], float] = time.time,
        window_s: float = WINDOW_S,
    ):
        if capacity <= 0:
            raise ValueError("待发容量必须为正数")
        if rate_bps < 0:
            raise ValueError("每秒字节上限不能为负")
        if max_wait_ms < 0:
            raise ValueError("最长等待不能为负")
        if window_s <= 0:
            raise ValueError("额度窗口必须为正数")
        self._send = send
        self.capacity = int(capacity)
        self._clock = clock
        self._wall = wall_clock
        self._window_s = float(window_s)
        self._rate_bps = int(rate_bps)
        self._max_wait_ms = int(max_wait_ms)

        self._lock = threading.Lock()
        self._wake = threading.Event()
        self._stop = threading.Event()
        self._started = False
        self._thread: threading.Thread | None = None

        self._pending: deque[_Pending] = deque()
        # 1 秒额度窗口：(发出时刻, 字节数) 与累计值。
        self._window: deque[tuple[float, int]] = deque()
        self._used = 0
        self._outcomes: "OrderedDict[int, _Outcome]" = OrderedDict()

        self._total_submit = 0
        self._accepted = 0
        self._sent = 0
        self._sent_bytes = 0
        self._dropped_full = 0
        self._dropped_expired = 0
        self._send_errors = 0

    # -- 配置 -------------------------------------------------------------
    @property
    def rate_bps(self) -> int:
        with self._lock:
            return self._rate_bps

    @property
    def max_wait_ms(self) -> int:
        with self._lock:
            return self._max_wait_ms

    def configure(self, *, rate_bps: int | None = None,
                  max_wait_ms: int | None = None) -> dict[str, int]:
        """即时修改上限；已发出的字节仍留在 1 秒窗口里。"""
        with self._lock:
            if rate_bps is not None:
                if int(rate_bps) < 0:
                    raise ValueError("每秒字节上限不能为负")
                self._rate_bps = int(rate_bps)
            if max_wait_ms is not None:
                if int(max_wait_ms) < 0:
                    raise ValueError("最长等待不能为负")
                self._max_wait_ms = int(max_wait_ms)
            self._wake.set()
            return {"bytes_per_second": self._rate_bps,
                    "max_wait_ms": self._max_wait_ms}

    # -- 入队（业务收包线程调用，不阻塞） --------------------------------
    def submit(self, data: bytes, *, business_id: int,
               received_at: float | None = None) -> str:
        """把一份业务报文放进待发队列。

        ``received_at`` 是收包时刻（monotonic），等待时长从这一刻起算；
        不传则取当前时刻。返回 ``queued`` / ``full``。
        """
        now = self._clock() if received_at is None else float(received_at)
        wall = self._wall()
        size = len(data)
        with self._lock:
            self._total_submit += 1
            wait_ms = self._max_wait_ms
            if len(self._pending) >= self.capacity:
                self._dropped_full += 1
                self._remember(_Outcome(
                    business_id=business_id, state=STATE_DROPPED,
                    reason=DROP_QUEUE_FULL, size=size, wait_ms=wait_ms,
                    received_wall=wall, received_mono=now,
                    dropped_wall=wall))
                return "full"
            deadline = (now + wait_ms / 1000.0) if wait_ms > 0 else None
            self._pending.append(_Pending(
                business_id=business_id, data=data, received_mono=now,
                received_wall=wall, wait_ms=wait_ms, deadline=deadline))
            self._accepted += 1
            self._remember(_Outcome(
                business_id=business_id, state=STATE_PENDING, reason=None,
                size=size, wait_ms=wait_ms, received_wall=wall,
                received_mono=now))
        # 立刻唤醒空闲等待的转发线程，不等下一个到期/额度释放时刻。
        self._wake.set()
        return "queued"

    # -- 后台线程 ---------------------------------------------------------
    def start(self) -> None:
        with self._lock:
            if self._started:
                return
            self._started = True
            self._stop.clear()
            self._thread = threading.Thread(target=self._loop,
                                            name="forwarder", daemon=True)
            self._thread.start()

    def stop(self, timeout: float = 2.0) -> None:
        self._stop.set()
        self._wake.set()
        thread = self._thread
        if thread is not None:
            thread.join(timeout=timeout)
            self._thread = None
            self._started = False

    def _loop(self) -> None:
        while not self._stop.is_set():
            self._wake.clear()
            delay = self.step()
            # 先 step 再 clear：step 期间的新入队不会丢唤醒；已置位的唤醒
            # 会让下面的 wait 立即返回。
            self._wake.wait(max(0.001, delay))

    # -- 一步：到期 + 放行 -------------------------------------------------
    def step(self, now: float | None = None) -> float:
        """处理一次到期与放行，返回建议的下次唤醒间隔（秒）。

        任何时刻调用都安全；后台线程只是按返回的间隔反复调用它。没有新包
        到达时，到期处理与额度释放同样在这里完成。
        """
        if now is None:
            now = self._clock()
        now = float(now)
        with self._lock:
            self._prune_window(now)
            self._expire_locked(now)

            retry_at: float | None = None
            while self._pending:
                entry = self._pending[0]
                size = len(entry.data)
                if entry.deadline is not None and now >= entry.deadline:
                    # 队首到期：先丢弃，不占额度。
                    self._pending.popleft()
                    self._dropped_expired += 1
                    self._finish(entry, STATE_DROPPED, DROP_EXPIRED,
                                 dropped_wall=self._wall())
                    continue
                if self._rate_bps > 0:
                    if self._used + size > self._rate_bps:
                        # 额度不足：等最早一笔发出满 1 秒后释放额度。
                        if self._window:
                            retry_at = self._window[0][0] + self._window_s
                        else:  # 上限小于单包尺寸，只能等到期或改上限
                            retry_at = now + IDLE_S
                        break
                try:
                    self._send(entry.data)
                except BlockingIOError:
                    # 内核发送缓冲暂时满：保留在队首，稍后重试，不计额度。
                    self._wake.set()
                    retry_at = now + RETRY_S
                    break
                except OSError:
                    self._pending.popleft()
                    self._send_errors += 1
                    self._finish(entry, STATE_DROPPED, DROP_SEND_ERROR,
                                 dropped_wall=self._wall())
                    continue
                self._pending.popleft()
                self._sent += 1
                self._sent_bytes += size
                self._used += size
                self._window.append((now, size))
                self._finish(entry, STATE_SENT, None,
                             sent_wall=self._wall())

            return self._next_delay_locked(now, retry_at)

    def _next_delay_locked(self, now: float,
                           retry_at: float | None) -> float:
        """距离下次需要处理的时间：额度释放、到期、或常规节拍。"""
        candidates = [IDLE_S]
        if retry_at is not None:
            candidates.append(max(0.0, retry_at - now))
        if self._pending:
            # 队中任一包到期都要醒；不能只看队首。
            nearest = min((e.deadline for e in self._pending
                           if e.deadline is not None), default=None)
            if nearest is not None:
                candidates.append(max(0.0, nearest - now))
            # 队列非空且限速时，最早一笔出窗口后额度会释放，按点唤醒。
            if self._rate_bps > 0 and self._window:
                candidates.append(
                    max(0.0, self._window[0][0] + self._window_s - now))
        return max(0.001, min(candidates))

    def _prune_window(self, now: float) -> None:
        changed = False
        while self._window and now - self._window[0][0] >= self._window_s:
            _t, size = self._window.popleft()
            self._used -= size
            changed = True
        if self._used < 0:  # 防御：配置窗口变化时不应出现
            self._used = 0
        if changed:
            self._wake.set()

    def _expire_locked(self, now: float) -> None:
        if not self._pending:
            return
        if not any(e.deadline is not None and now >= e.deadline
                   for e in self._pending):
            return
        kept: deque[_Pending] = deque()
        for entry in self._pending:
            if entry.deadline is not None and now >= entry.deadline:
                self._dropped_expired += 1
                self._finish(entry, STATE_DROPPED, DROP_EXPIRED,
                             dropped_wall=self._wall())
            else:
                kept.append(entry)
        self._pending = kept
        self._wake.set()

    # -- 结论记录 ---------------------------------------------------------
    def _finish(self, entry: _Pending, state: str, reason: str | None, *,
                sent_wall: float | None = None,
                dropped_wall: float | None = None) -> None:
        outcome = self._outcomes.get(entry.business_id)
        if outcome is None:
            outcome = _Outcome(
                business_id=entry.business_id, state=state, reason=reason,
                size=len(entry.data), wait_ms=entry.wait_ms,
                received_wall=entry.received_wall,
                received_mono=entry.received_mono)
            self._remember(outcome)
        outcome.state = state
        outcome.reason = reason
        outcome.sent_wall = sent_wall
        outcome.dropped_wall = dropped_wall
        self._outcomes.move_to_end(entry.business_id)

    def _remember(self, outcome: _Outcome) -> None:
        self._outcomes[outcome.business_id] = outcome
        self._outcomes.move_to_end(outcome.business_id)
        while len(self._outcomes) > MAX_OUTCOMES:
            self._outcomes.popitem(last=False)

    # -- 查询 -------------------------------------------------------------
    def lookup(self, business_id: int) -> dict[str, Any] | None:
        with self._lock:
            outcome = self._outcomes.get(business_id)
            if outcome is None:
                return None
            waited_ms = None
            if outcome.state == STATE_PENDING:
                waited_ms = round(
                    max(0.0, self._clock() - outcome.received_mono) * 1000.0,
                    1)
            return {
                "business_id": outcome.business_id,
                "state": outcome.state,
                "reason": outcome.reason,
                "bytes": outcome.size,
                "max_wait_ms": outcome.wait_ms,
                "waited_ms": waited_ms,
                "received_at": outcome.received_wall,
                "sent_at": outcome.sent_wall,
                "dropped_at": outcome.dropped_wall,
            }

    def pending_items(self) -> list[dict[str, Any]]:
        """待发队列快照，按收包先后排列。"""
        with self._lock:
            now = self._clock()
            return [{
                "business_id": e.business_id,
                "bytes": len(e.data),
                "max_wait_ms": e.wait_ms,
                "waited_ms": round(max(0.0, now - e.received_mono) * 1000.0,
                                   1),
                "expires_in_ms": (round(max(0.0, e.deadline - now) * 1000.0,
                                        1) if e.deadline is not None
                                  else None),
                "received_at": e.received_wall,
            } for e in self._pending]

    def snapshot(self) -> dict[str, Any]:
        with self._lock:
            now = self._clock()
            self._prune_window(now)
            pending_bytes = sum(len(e.data) for e in self._pending)
            oldest_wait = None
            if self._pending:
                oldest_wait = round(
                    max(0.0, now - self._pending[0].received_mono) * 1000.0,
                    1)
            return {
                "enabled": True,
                "capacity": self.capacity,
                "bytes_per_second": self._rate_bps,
                "max_wait_ms": self._max_wait_ms,
                "window_bytes": int(self._used),
                "pending": len(self._pending),
                "pending_bytes": pending_bytes,
                "oldest_pending_wait_ms": oldest_wait,
                "submit_total": self._total_submit,
                "accepted": self._accepted,
                "sent": self._sent,
                "sent_bytes": self._sent_bytes,
                "dropped_full": self._dropped_full,
                "dropped_expired": self._dropped_expired,
                "send_errors": self._send_errors,
            }
