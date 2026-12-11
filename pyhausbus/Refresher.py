"""Single-thread device refresher: reads ModuleId, Configuration and RemoteObjects of one
device at a time, with request retries, refresh retries and a cooldown."""
import logging
import threading
from collections import deque
from dataclasses import dataclass
from enum import Enum
from typing import Callable, Iterable

from pyhausbus.Clock import Clock, get_clock
from pyhausbus.DeviceCache import CachedDevice
from pyhausbus.DeviceStore import DeviceStore
from pyhausbus.SendQueue import PRIORITY_REFRESH, on_sent, priority
from pyhausbus.de.hausbus.homeassistant.proxy.Controller import Controller
from pyhausbus.de.hausbus.homeassistant.proxy.controller.data.Configuration import Configuration
from pyhausbus.de.hausbus.homeassistant.proxy.controller.data.ModuleId import ModuleId
from pyhausbus.de.hausbus.homeassistant.proxy.controller.data.RemoteObjects import RemoteObjects
from pyhausbus.de.hausbus.homeassistant.proxy.controller.params.EIndex import EIndex

LOGGER = logging.getLogger("pyhausbus")

REQUEST_ATTEMPTS = 3
RESPONSE_TIMEOUT = 3.0
RETRY_DELAY = 30.0
MAX_REFRESH_ATTEMPTS = 5
COOLDOWN = 3600.0
SENT_TIMEOUT = 120.0  # longest wait until a packet has left the send queue

_EPSILON = 1e-9  # tolerates float drift on due checks
_IDLE_WAIT = 1.0  # upper bound for the thread's idle wait (re-checks due retries)


class RefreshState(Enum):
  IDLE = "idle"
  SCHEDULED = "scheduled"
  RUNNING = "running"
  WAITING = "waiting"
  EXHAUSTED = "exhausted"


@dataclass(eq=False)
class _Device:
  state: RefreshState = RefreshState.IDLE
  attempts: int = 0
  read_ok: bool = False
  rerun: bool = False
  due: float | None = None            # WAITING: when the refresher retries by itself
  exhausted_at: float | None = None   # EXHAUSTED: start of the cooldown
  unavailable_reported: bool = False  # on_exhausted fired, on_alive not yet


class _WaitPoint:
  def __init__(self):
    self.event = threading.Event()
    self.data: object = None


class _Aborted(Exception):
  """The refresh was cancelled (reset_device or stop); it is not a failed attempt."""


_STEPS = (
  (ModuleId, lambda c: c.getModuleId(EIndex.RUNNING)),
  (Configuration, lambda c: c.getConfiguration()),
  (RemoteObjects, lambda c: c.getRemoteObjects()),
)


class DeviceRefresher:
  def __init__(self, store: DeviceStore, clock: Clock | None = None,
               on_refreshed: Callable[[int, CachedDevice, int], None] | None = None,
               on_exhausted: Callable[[int], None] | None = None,
               on_alive: Callable[[int], None] | None = None):
    self._store = store
    self._clock = clock
    self._on_refreshed = on_refreshed
    self._on_exhausted = on_exhausted
    self._on_alive = on_alive
    self._lock = threading.Lock()
    self._wakeup = threading.Condition(self._lock)
    self._devices: dict[int, _Device] = {}
    self._scheduled: deque[int] = deque()
    self._jobs: deque[Callable[[], None]] = deque()
    self._wait_points: dict[tuple[int, type], _WaitPoint] = {}
    self._active_events: list[threading.Event] = []
    self._stopping = False
    self._thread: threading.Thread | None = None

  # --- helpers ----------------------------------------------------------------------------

  def _get_clock(self) -> Clock:
    return self._clock if self._clock is not None else get_clock()

  def _now(self) -> float:
    return self._get_clock().monotonic()

  def _schedule_locked(self, device_id: int, dev: _Device) -> None:
    dev.due = None
    if dev.state is not RefreshState.SCHEDULED:
      dev.state = RefreshState.SCHEDULED
      self._scheduled.append(device_id)
      self._wakeup.notify()

  def _job_locked(self, job: Callable[[], None]) -> None:
    self._jobs.append(job)
    self._wakeup.notify()

  def _alive_job_locked(self, device_id: int, dev: _Device) -> None:
    if dev.unavailable_reported:
      dev.unavailable_reported = False
      if self._on_alive is not None:
        on_alive = self._on_alive
        self._job_locked(lambda: on_alive(device_id))

  def _call(self, name: str, callback, *args) -> None:
    """Run a callback outside every lock; a failing callback never kills the refresher."""
    if callback is None:
      return
    try:
      callback(*args)
    except Exception:
      LOGGER.exception("refresher callback %s failed", name)

  # --- triggers (any thread) --------------------------------------------------------------

  def notify_telegram(self, device_id: int, ev_started: bool = False) -> None:
    """A telegram of device_id arrived (UDP thread). Only schedules, never reads."""
    with self._lock:
      dev = self._devices.setdefault(device_id, _Device())
      if dev.state is not RefreshState.RUNNING:
        # while running, the refresh itself reports alive on success (before on_refreshed)
        self._alive_job_locked(device_id, dev)
      if ev_started:
        dev.attempts = 0
        dev.read_ok = False
        dev.exhausted_at = None
        if dev.state is RefreshState.RUNNING:
          dev.rerun = True
        else:
          self._schedule_locked(device_id, dev)
        return
      if (dev.state is RefreshState.EXHAUSTED
          and self._now() - dev.exhausted_at + _EPSILON >= COOLDOWN):
        dev.state = RefreshState.IDLE
        dev.attempts = 0
        dev.exhausted_at = None
      if dev.state is RefreshState.IDLE and not dev.read_ok:
        self._schedule_locked(device_id, dev)

  def offer_response(self, device_id: int, data: object) -> bool:
    """Hand an answer to a waiting request; True if one waited for (device_id, type(data))."""
    with self._lock:
      point = self._wait_points.get((device_id, type(data)))
      if point is None:
        return False
      point.data = data
      point.event.set()
      return True

  def request_refresh(self, device_ids: Iterable[int]) -> None:
    with self._lock:
      for device_id in device_ids:
        dev = self._devices.setdefault(device_id, _Device())
        if dev.state is RefreshState.IDLE and not dev.read_ok:
          self._schedule_locked(device_id, dev)

  def rearm_all(self) -> None:
    """Manual action: WAITING/EXHAUSTED devices become IDLE, planned retries are dropped."""
    with self._lock:
      for dev in self._devices.values():
        if dev.state in (RefreshState.WAITING, RefreshState.EXHAUSTED):
          dev.state = RefreshState.IDLE
          dev.attempts = 0
          dev.due = None
          dev.exhausted_at = None

  def reset_device(self, device_id: int) -> None:
    """Forget all state of the device; a running refresh of it is discarded."""
    with self._lock:
      self._devices.pop(device_id, None)
      self._scheduled = deque(i for i in self._scheduled if i != device_id)

  def submit(self, job: Callable[[], None]) -> None:
    """Urgent job (replay, delivery, availability); runs before any further refresh."""
    with self._lock:
      self._job_locked(job)

  # --- queries ----------------------------------------------------------------------------

  def state_of(self, device_id: int) -> RefreshState:
    with self._lock:
      dev = self._devices.get(device_id)
      return dev.state if dev is not None else RefreshState.IDLE

  def unavailable_ids(self) -> frozenset[int]:
    """Devices reported unavailable (on_exhausted fired, on_alive not yet); no callbacks."""
    with self._lock:
      return frozenset(i for i, dev in self._devices.items() if dev.unavailable_reported)

  def attempts_of(self, device_id: int) -> int:
    with self._lock:
      dev = self._devices.get(device_id)
      return dev.attempts if dev is not None else 0

  def is_read_ok(self, device_id: int) -> bool:
    with self._lock:
      dev = self._devices.get(device_id)
      return dev.read_ok if dev is not None else False

  # --- work -------------------------------------------------------------------------------

  def _promote_due_locked(self) -> None:
    now = self._now()
    due = [(dev.due, device_id) for device_id, dev in self._devices.items()
           if dev.state is RefreshState.WAITING and now + _EPSILON >= dev.due]
    for _, device_id in sorted(due):
      self._schedule_locked(device_id, self._devices[device_id])

  def _next_due_in_locked(self) -> float | None:
    dues = [dev.due for dev in self._devices.values() if dev.state is RefreshState.WAITING]
    if not dues:
      return None
    return max(0.0, min(dues) - self._now())

  def run_pending(self) -> None:
    """Synchronously process everything that is due now, until nothing is due."""
    while True:
      with self._lock:
        if self._stopping:
          return
        job = self._jobs.popleft() if self._jobs else None
        if job is None:
          self._promote_due_locked()
          if not self._scheduled:
            return
          device_id = self._scheduled.popleft()
          dev = self._devices[device_id]
          dev.state = RefreshState.RUNNING
          dev.rerun = False
      if job is not None:
        self._call("job", job)
      else:
        self._refresh(device_id, dev)

  def _check_current(self, device_id: int, dev: _Device) -> None:
    with self._lock:
      if self._stopping or self._devices.get(device_id) is not dev:
        raise _Aborted()

  def _request(self, device_id: int, dev: _Device, cls: type, send) -> object | None:
    """Up to REQUEST_ATTEMPTS sends; returns the answer or None."""
    clock = self._get_clock()
    for _ in range(REQUEST_ATTEMPTS):
      self._check_current(device_id, dev)
      point = _WaitPoint()
      sent = threading.Event()
      key = (device_id, cls)
      with self._lock:
        self._wait_points[key] = point
        self._active_events += [sent, point.event]
      try:
        with priority(PRIORITY_REFRESH), on_sent(sent.set):
          send(Controller.create(device_id, 1))
        if clock.wait(sent, SENT_TIMEOUT):
          self._check_current(device_id, dev)
          if clock.wait(point.event, RESPONSE_TIMEOUT):
            self._check_current(device_id, dev)
            return point.data
        else:
          self._check_current(device_id, dev)
          LOGGER.debug("request %s to device %s not sent within %s s",
                       cls.__name__, device_id, SENT_TIMEOUT)
      finally:
        with self._lock:
          if self._wait_points.get(key) is point:
            del self._wait_points[key]
          self._active_events = [e for e in self._active_events
                                 if e is not sent and e is not point.event]
      LOGGER.debug("no %s from device %s", cls.__name__, device_id)
    return None

  def _refresh(self, device_id: int, dev: _Device) -> None:
    generation = self._store.generation(device_id)
    answers: list[object] = []
    try:
      for cls, send in _STEPS:
        data = self._request(device_id, dev, cls, send)
        if data is None:
          break
        answers.append(data)
    except _Aborted:
      return
    except Exception:
      LOGGER.exception("refresh of device %s failed", device_id)
    if len(answers) == len(_STEPS):
      self._succeeded(device_id, dev, generation, answers)
    else:
      self._failed(device_id, dev)

  def _succeeded(self, device_id: int, dev: _Device, generation: int, answers) -> None:
    try:
      entry = CachedDevice.from_parts(device_id, *answers, self._get_clock().wall_time())
      committed = self._store.commit(entry, generation)
    except Exception:
      # never leave the device RUNNING: an unusable answer counts as a failed attempt
      LOGGER.exception("storing the refresh of device %s failed", device_id)
      self._failed(device_id, dev)
      return
    with self._lock:
      if self._devices.get(device_id) is not dev:
        return  # reset while committing
      dev.state = RefreshState.IDLE
      alive = False
      if committed:
        # with an EvStarted rerun pending the device is not read in this run until the
        # rerun succeeds; if the rerun fails for good, the next trigger reads it again
        dev.read_ok = not dev.rerun
        dev.attempts = 0
        alive = dev.unavailable_reported
        dev.unavailable_reported = False
      if dev.rerun:
        dev.rerun = False
        self._schedule_locked(device_id, dev)
    if not committed:
      LOGGER.debug("device %s was forgotten during its refresh, result discarded", device_id)
      return
    if alive:
      self._call("on_alive", self._on_alive, device_id)
    self._call("on_refreshed", self._on_refreshed, device_id, entry, generation)

  def _failed(self, device_id: int, dev: _Device) -> None:
    exhausted = False
    with self._lock:
      if self._devices.get(device_id) is not dev:
        return
      dev.attempts += 1
      now = self._now()
      if dev.rerun:
        dev.rerun = False
        dev.state = RefreshState.IDLE
        self._schedule_locked(device_id, dev)
      elif dev.attempts < MAX_REFRESH_ATTEMPTS:
        dev.state = RefreshState.WAITING
        dev.due = now + RETRY_DELAY
      else:
        dev.state = RefreshState.EXHAUSTED
        dev.exhausted_at = now
        dev.unavailable_reported = True
        exhausted = True
      attempts = dev.attempts
    if exhausted:
      LOGGER.warning("device 0x%X (%d) did not answer after %d refresh attempts, "
                     "retrying only after EvStarted, a manual search or a %d s cooldown",
                     device_id, device_id, attempts, COOLDOWN)
      self._call("on_exhausted", self._on_exhausted, device_id)
    else:
      LOGGER.debug("refresh of device %s failed (attempt %d)", device_id, attempts)

  # --- thread -----------------------------------------------------------------------------

  def start(self) -> None:
    with self._lock:
      if self._thread is not None:
        return
      self._thread = threading.Thread(target=self._run, name="hausbus-refresher", daemon=True)
    self._thread.start()

  def stop(self, timeout: float = 5.0) -> bool:
    """Stop the thread; False if it did not end within timeout. A running refresh is
    aborted without counting as a failed attempt."""
    with self._lock:
      self._stopping = True
      for event in self._active_events:
        event.set()
      self._wakeup.notify_all()
      thread = self._thread
    if thread is None:
      return True
    if thread is threading.current_thread():
      return False
    thread.join(timeout)
    return not thread.is_alive()

  def _run(self) -> None:
    while True:
      try:
        self.run_pending()
      except Exception:
        LOGGER.exception("refresher failed")
      with self._lock:
        if self._stopping:
          return
        if self._jobs or self._scheduled:
          continue
        due = self._next_due_in_locked()
        self._wakeup.wait(_IDLE_WAIT if due is None else min(due, _IDLE_WAIT))
