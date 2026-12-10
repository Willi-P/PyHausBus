"""Central send queue: priorities, minimum send interval and a 'packet sent' hook."""
import contextvars
import heapq
import itertools
import logging
import threading
from contextlib import contextmanager
from typing import Callable, Iterator

from pyhausbus.Clock import Clock, get_clock

LOGGER = logging.getLogger("pyhausbus")

PRIORITY_COMMAND = 1
PRIORITY_REFRESH = 2
PRIORITY_STATUS = 3
MIN_SEND_INTERVAL = 0.5

_EPSILON = 1e-9  # tolerates float drift (1.2 - 0.7 < 0.5)

_priority: contextvars.ContextVar[int] = contextvars.ContextVar(
  "hausbus_send_priority", default=PRIORITY_COMMAND)
_on_sent: contextvars.ContextVar["Callable[[], None] | None"] = contextvars.ContextVar(
  "hausbus_on_sent", default=None)


@contextmanager
def priority(level: int) -> Iterator[None]:
  """Packets enqueued inside this context get the given priority (1 = highest)."""
  token = _priority.set(level)
  try:
    yield
  finally:
    _priority.reset(token)


def current_priority() -> int:
  return _priority.get()


@contextmanager
def on_sent(callback: Callable[[], None]) -> Iterator[None]:
  """Packets enqueued inside this context call `callback` once actually transmitted."""
  token = _on_sent.set(callback)
  try:
    yield
  finally:
    _on_sent.reset(token)


def current_on_sent() -> "Callable[[], None] | None":
  return _on_sent.get()


class SendQueue:
  """Priority queue (FIFO within a priority) that transmits at most one packet per interval."""

  def __init__(self, transmit: Callable[[bytearray], None], clock: Clock | None = None,
               min_interval: float | None = None):
    self._transmit = transmit
    self._clock = clock
    self._min_interval = min_interval
    self._heap: list[tuple] = []
    self._seq = itertools.count()
    self._cond = threading.Condition(threading.Lock())
    self._last_sent: float | None = None
    self._stopping = False
    self._thread: threading.Thread | None = None

  def _now(self) -> float:
    return (self._clock if self._clock is not None else get_clock()).monotonic()

  def _interval(self) -> float:
    return self._min_interval if self._min_interval is not None else MIN_SEND_INTERVAL

  def put(self, packet: bytearray, debug: str) -> None:
    entry = (current_priority(), next(self._seq), packet, debug, current_on_sent())
    with self._cond:
      if self._stopping:
        LOGGER.warning("send queue stopped, packet %s will not be sent", debug)
      heapq.heappush(self._heap, entry)
      self._cond.notify()

  def __len__(self) -> int:
    with self._cond:
      return len(self._heap)

  def peek_priorities(self) -> list[int]:
    """Test helper: priorities of the waiting packets in send order."""
    with self._cond:
      return [entry[0] for entry in sorted(self._heap)]

  def _next_due_in_locked(self) -> float | None:
    if not self._heap:
      return None
    if self._last_sent is None:
      return 0.0
    due = self._last_sent + self._interval() - self._now()
    return 0.0 if due <= _EPSILON else due

  def next_due_in(self) -> float | None:
    with self._cond:
      return self._next_due_in_locked()

  def pump(self) -> bool:
    """Transmit at most one packet if the interval has elapsed. True if one was sent."""
    with self._cond:
      if self._next_due_in_locked() != 0.0:
        return False
      _, _, packet, debug, hook = heapq.heappop(self._heap)
      self._last_sent = self._now()
    # transmit and hook run outside the lock
    try:
      self._transmit(packet)
    except Exception as err:  # e.g. OSError, TypeError for a missing target: packet counts as sent
      LOGGER.error("sending %s failed: %s", debug, err, exc_info=True)
    if hook is not None:
      try:
        hook()
      except Exception:
        LOGGER.exception("sent hook for %s failed", debug)
    return True

  def start(self) -> None:
    with self._cond:
      if self._thread is not None:
        return
      self._stopping = False
      self._thread = threading.Thread(target=self._run, name="hausbus-send", daemon=True)
    self._thread.start()

  def stop(self, timeout: float = 2.0) -> None:
    """Stop the send thread. Packets still queued are discarded and their on_sent hooks
    never fire, so anyone waiting for a hook must also wake up on a timeout."""
    with self._cond:
      self._stopping = True
      self._cond.notify_all()
      thread = self._thread
    if thread is not None and thread is not threading.current_thread():
      thread.join(timeout)

  def _run(self) -> None:
    while True:
      with self._cond:
        while not self._stopping:
          due = self._next_due_in_locked()
          if due == 0.0:
            break
          self._cond.wait(due)  # None: until notified
        if self._stopping:
          return
      try:
        self.pump()
      except Exception:
        LOGGER.exception("send queue failed")
