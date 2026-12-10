"""Shared test helpers: fake clock, fake bus network, fake devices and listeners."""
import threading
import unittest
from dataclasses import dataclass, field
from typing import Callable
from unittest import mock

import pyhausbus.BusHandler as bus_module
import pyhausbus.HausBusUtils as HausBusUtils
from pyhausbus.BusDataMessage import BusDataMessage
from pyhausbus.BusHandler import BusHandler
from pyhausbus.DeviceCache import CachedDevice, save_cache_file
from pyhausbus.Clock import Clock, set_clock
from pyhausbus.HomeServer import HomeServer
from pyhausbus.IBusDataListener import IBusDataListener
from pyhausbus.IBusDeviceListener import IBusDeviceListener
from pyhausbus.ResultWorker import ResultWorker
from pyhausbus.Templates import Templates
from pyhausbus.de.hausbus.homeassistant.proxy.controller.data.Configuration import Configuration
from pyhausbus.de.hausbus.homeassistant.proxy.controller.data.ModuleId import ModuleId
from pyhausbus.de.hausbus.homeassistant.proxy.controller.data.RemoteObjects import RemoteObjects
from pyhausbus.de.hausbus.homeassistant.proxy.controller.params.EFirmwareId import EFirmwareId
from pyhausbus.de.hausbus.homeassistant.proxy.controller.params.ESlotType import ESlotType
from pyhausbus.de.hausbus.homeassistant.proxy.controller.params.MLogicalButtonMask import MLogicalButtonMask

TICK = 0.1
WALL_EPOCH = 1_700_000_000.0  # FakeClock.wall_time() at monotonic 0
EPSILON = 1e-9
FLUSH_STEP = 0.5
FLUSH_LIMIT = 600.0


class FakeClock(Clock):
  """Deterministic clock: sleeping/waiting advances virtual time in 0.1 s steps."""

  def __init__(self):
    self._now = 0.0
    self._hooks: list[Callable[[], None]] = []
    self._lock = threading.RLock()

  def monotonic(self) -> float:
    with self._lock:
      return self._now

  def wall_time(self) -> float:
    with self._lock:
      return round(WALL_EPOCH + self._now, 6)

  def add_tick_hook(self, fn: Callable[[], None]) -> None:
    with self._lock:
      self._hooks.append(fn)

  def run_hooks(self) -> None:
    with self._lock:
      hooks = list(self._hooks)
    for hook in hooks:  # outside the lock: hooks may call back into the clock
      hook()

  def advance(self, seconds: float) -> None:
    with self._lock:
      # rounding avoids float drift (10 * 0.1 != 1.0)
      self._now = round(self._now + seconds, 9)

  def _step(self, remaining: float) -> float:
    step = min(TICK, remaining)
    self.advance(step)
    self.run_hooks()
    return remaining - step

  def sleep(self, seconds: float) -> None:
    remaining = seconds
    while remaining > 1e-9:
      remaining = self._step(remaining)

  def wait(self, event: threading.Event, timeout: float) -> bool:
    if event.is_set():
      return True
    remaining = timeout
    while remaining > 1e-9:
      remaining = self._step(remaining)
      if event.is_set():
        return True
    return event.is_set()


def parse_packet(udp: bytes) -> tuple[int, int, int, bytes]:
  """Returns (sender_object_id, receiver_object_id, function_id, params)."""
  if udp[0] != 0xEF or udp[1] != 0xEF:
    raise ValueError("missing 0xefef header")
  # udp[2] control byte, udp[3] counter
  sender = int.from_bytes(udp[4:8], "little")
  receiver = int.from_bytes(udp[8:12], "little")
  length = int.from_bytes(udp[12:14], "little")
  body = bytes(udp[14:14 + length])
  return sender, receiver, body[0], body[1:]


@dataclass
class FakeDevice:
  device_id: int
  module_id: ModuleId
  configuration: Configuration
  remote_objects: RemoteObjects
  drop: dict[int, int] = field(default_factory=dict)  # function id -> number of requests to drop
  silent: bool = False
  delay: float = 0.0  # answers arrive this many seconds after the request was transmitted


def make_device(device_id: int, objects: list[tuple[int, int]], fcke: int = 0x18,
                firmware: EFirmwareId = EFirmwareId.HBC, startup_delay: int = 0) -> FakeDevice:
  """objects: pairs (instance_id, class_id)."""
  raw = bytearray()
  for instance_id, class_id in objects:
    raw.append(instance_id)
    raw.append(class_id)
  module_id = ModuleId("Fake", 1024, 1, 2, firmware)
  configuration = Configuration(
    startup_delay, MLogicalButtonMask(0), device_id, 0,
    *([ESlotType.UNUSED] * 8), 0, 0, 0, fcke)
  return FakeDevice(device_id, module_id, configuration, RemoteObjects(raw))


@dataclass
class SentPacket:
  time: float
  receiver_device: int
  function_id: int
  targets: list[str]


class FakeNetwork:
  def __init__(self, clock: Clock):
    self.clock = clock
    self.devices: dict[int, FakeDevice] = {}
    self.sent: list[SentPacket] = []
    # called as hook(device_id, function_id) after every transmitted request (answered or not)
    self.request_hooks: list[Callable[[int, int], None]] = []
    self._delayed: list[tuple[float, int, object]] = []  # (due, device_id, data)

  def transmit(self, udp, targets) -> None:
    _, receiver, function_id, _ = parse_packet(bytes(udp))
    device_id = HausBusUtils.getDeviceId(receiver)
    self.sent.append(SentPacket(self.clock.monotonic(), device_id, function_id, list(targets)))
    self._answer(device_id, function_id)
    for hook in list(self.request_hooks):
      hook(device_id, function_id)

  def _answer(self, device_id: int, function_id: int) -> None:
    device = self.devices.get(device_id)
    if device is None or device.silent:
      return
    if device.drop.get(function_id, 0) > 0:
      device.drop[function_id] -= 1
      return
    data = {2: device.module_id, 3: device.remote_objects, 5: device.configuration}.get(function_id)
    if data is None:
      return
    if device.delay > 0:
      self._delayed.append((self.clock.monotonic() + device.delay, device_id, data))
    else:
      self.emit(device_id, data)

  def deliver_delayed(self) -> None:
    """Tick hook: emit delayed answers that are due."""
    now = self.clock.monotonic()
    due = [d for d in self._delayed if now + EPSILON >= d[0]]
    self._delayed = [d for d in self._delayed if d not in due]
    for _, device_id, data in due:
      self.emit(device_id, data)

  def emit(self, device_id: int, data, class_id: int = 0, instance_id: int = 1) -> None:
    sender = HausBusUtils.getObjectId(device_id, class_id, instance_id)
    message = BusDataMessage(sender, HausBusUtils.HOMESERVER_OBJECT_ID, data)
    for listener in list(BusHandler.getInstance().listeners):
      listener.busDataReceived(message)

  def requests_for(self, device_id: int) -> list[int]:
    return [p.function_id for p in self.sent if p.receiver_device == device_id]


class BusTestCase(unittest.TestCase):
  def setUp(self):
    self._saved_autostart = BusHandler.autostart_threads
    BusHandler._singleInstance = None
    HomeServer._instance = None
    ResultWorker._instance = None
    BusHandler.listeners.clear()
    BusHandler.autostart_threads = False

    fake_netifaces = mock.MagicMock()
    fake_netifaces.AF_INET = 2
    fake_netifaces.interfaces.return_value = ["eth0"]
    fake_netifaces.ifaddresses.return_value = {2: [{
      "addr": "192.168.1.10", "netmask": "255.255.255.0", "broadcast": "192.168.1.255"}]}
    patcher = mock.patch.object(bus_module, "netifaces", fake_netifaces)
    patcher.start()
    self.addCleanup(patcher.stop)

    self.clock = FakeClock()
    set_clock(self.clock)
    self.clock.add_tick_hook(self._pump_send_queue)
    self.net = FakeNetwork(self.clock)
    self.clock.add_tick_hook(self.net.deliver_delayed)
    transmit_patcher = mock.patch.object(
      BusHandler, "_transmit", lambda bus, udp, targets: self.net.transmit(udp, targets))
    transmit_patcher.start()
    self.addCleanup(transmit_patcher.stop)

    self.assertTrue(Templates.get_instance().wait_until_loaded())
    RecordingListener.instances.clear()

  @staticmethod
  def _pump_send_queue() -> None:
    bus = BusHandler._singleInstance  # never create the singleton from a clock tick
    if bus is not None:
      bus._send_queue.pump()

  @staticmethod
  def _pending_sends() -> int:
    bus = BusHandler._singleInstance
    return len(bus._send_queue) if bus is not None else 0

  def flush(self) -> None:
    """Run the tick hooks, then advance in 0.5 s steps until the send queue is empty."""
    self.clock.run_hooks()
    start = self.clock.monotonic()
    while self._pending_sends():
      if self.clock.monotonic() - start >= FLUSH_LIMIT:
        self.fail(f"send queue not empty after {FLUSH_LIMIT} s simulated")
      self.clock.sleep(FLUSH_STEP)

  def tearDown(self):
    try:
      for listener in RecordingListener.instances:
        self.assertEqual(listener.violations, [], "callback ran while store lock was held")
    finally:
      self._shutdown()

  def _shutdown(self):
    try:
      if HomeServer._instance is not None:
        HomeServer._instance.shutdown()
      elif BusHandler._singleInstance is not None:
        BusHandler._singleInstance.shutdown()
    finally:
      set_clock(None)
      BusHandler.autostart_threads = self._saved_autostart


def pkt(tag) -> bytearray:
  """Unique dummy packet for queue tests."""
  return bytearray(f"pkt-{tag}".encode())


class CountingListener(IBusDataListener):
  def __init__(self):
    self.calls = 0

  def busDataReceived(self, busDataMessage):
    self.calls += 1


class SelfRemovingListener(IBusDataListener):
  def __init__(self, bus):
    self.bus = bus
    self.calls = 0

  def busDataReceived(self, busDataMessage):
    self.calls += 1
    self.bus.removeBusEventListener(self)


class RecordingListener(IBusDeviceListener):
  instances: list["RecordingListener"] = []

  def __init__(self, store_lock):
    RecordingListener.instances.append(self)
    self.violations: list[str] = []
    self.store_lock = store_lock
    self.events: list[tuple] = []
    self.result = True
    self.on_new: Callable[[int], None] | None = None

  def _check_unlocked(self):
    if self.store_lock.locked():
      self.violations.append("callback while store lock held")

  def newDeviceDetected(self, device_id, model_type, module_id, configuration, channels):
    self._check_unlocked()
    self.events.append(("new", device_id))
    if self.on_new is not None:
      self.on_new(device_id)
    return self.result

  def deviceRefreshed(self, device_id, *args, **kwargs):
    self._check_unlocked()
    self.events.append(("refreshed", device_id))

  def deviceAvailabilityChanged(self, device_id, available, *args, **kwargs):
    self._check_unlocked()
    self.events.append(("avail", device_id, available))


def write_cache(path, devices: list[FakeDevice]) -> None:
  """Write a valid cache file in the real format (via the library's own writer)."""
  entries = {}
  for d in devices:
    entries[d.device_id] = CachedDevice.from_parts(
      d.device_id, d.module_id, d.configuration, d.remote_objects, 0.0)
  save_cache_file(path, entries)
