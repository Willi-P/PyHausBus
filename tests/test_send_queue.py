import threading
import time
import unittest
from unittest import mock

import pyhausbus.BusHandler as bus_module
from pyhausbus.BusHandler import BusHandler
from pyhausbus.Clock import Clock
from pyhausbus.SendQueue import (
  SendQueue, current_on_sent, current_priority, on_sent, priority)
from pyhausbus.de.hausbus.homeassistant.proxy.Controller import Controller
from pyhausbus.de.hausbus.homeassistant.proxy.controller.params.EIndex import EIndex
from tests.support import BusTestCase, FakeClock, pkt


class SendQueueTest(unittest.TestCase):
  def setUp(self):
    self.clock = FakeClock()
    self.sent: list[bytearray] = []
    self.times: list[float] = []
    self.q = SendQueue(self._transmit, clock=self.clock, min_interval=0.5)

  def _transmit(self, packet):
    self.sent.append(packet)
    self.times.append(self.clock.monotonic())

  def test_min_interval(self):
    with priority(3):
      for i in range(5):
        self.q.put(pkt(i), "s")
    t = 0.0
    while t < 2.0 + 1e-9:
      self.q.pump()
      self.clock.advance(0.2 if round(t * 10) % 5 == 0 else 0.3)  # 0, 0.2, 0.5, 0.7, 1.0, ...
      t = self.clock.monotonic()
    for a, b in zip(self.times, self.times[1:]):
      self.assertGreaterEqual(round(b - a, 9), 0.5)
    self.assertLessEqual(len(self.sent), 5)
    self.assertEqual(self.sent, [pkt(i) for i in range(5)])

  def test_command_overtakes_status(self):
    for i in range(4):
      with priority(3):
        self.q.put(pkt(i), "s")
    self.q.pump()                                   # t=0: status 0
    self.clock.advance(0.1)
    self.q.put(pkt("cmd"), "c")                     # default priority 1
    self.clock.advance(0.4)
    self.assertTrue(self.q.pump())
    self.assertEqual(self.sent[1], pkt("cmd"))      # latency <= one interval

  def test_fifo_within_priority(self):
    with priority(2):
      for i in range(3):
        self.q.put(pkt(i), "r")
    self.assertEqual(self.q.peek_priorities(), [2, 2, 2])
    for _ in range(3):
      self.q.pump()
      self.clock.advance(0.5)
    self.assertEqual(self.sent, [pkt(0), pkt(1), pkt(2)])

  def test_pump_respects_interval_and_next_due_in(self):
    self.assertIsNone(self.q.next_due_in())
    self.q.put(pkt(1), "a")
    self.q.put(pkt(2), "b")
    self.assertEqual(self.q.next_due_in(), 0.0)
    self.assertTrue(self.q.pump())
    self.assertAlmostEqual(self.q.next_due_in(), 0.5)
    self.clock.advance(0.3)
    self.assertFalse(self.q.pump())
    self.assertAlmostEqual(self.q.next_due_in(), 0.2)
    self.assertEqual(len(self.q), 1)

  def test_default_priority_is_command(self):
    self.assertEqual(current_priority(), 1)
    self.assertIsNone(current_on_sent())

  def test_priority_is_context_local(self):
    inside = threading.Event()
    release = threading.Event()
    seen = []

    def worker():
      with priority(3):
        seen.append(current_priority())
        inside.set()
        release.wait(2.0)

    t = threading.Thread(target=worker)
    t.start()
    self.assertTrue(inside.wait(2.0))
    self.assertEqual(current_priority(), 1)
    release.set()
    t.join(2.0)
    self.assertEqual(seen, [3])
    with priority(2):
      self.assertEqual(current_priority(), 2)
    self.assertEqual(current_priority(), 1)

  def test_hook_fires_at_transmit_not_enqueue(self):
    ev = threading.Event()
    with on_sent(ev.set):
      self.q.put(pkt(1), "x")
    self.assertIsNone(current_on_sent())
    self.assertFalse(ev.is_set())
    self.q.pump()
    self.assertTrue(ev.is_set())

  def test_transmit_error_keeps_queue_alive(self):
    calls = []

    def failing(packet):
      calls.append(self.clock.monotonic())
      if len(calls) == 1:
        raise OSError("network down")

    q = SendQueue(failing, clock=self.clock, min_interval=0.5)
    ev = threading.Event()
    with on_sent(ev.set):
      q.put(pkt(1), "x")
    q.put(pkt(2), "y")
    with self.assertLogs("pyhausbus", "ERROR") as cm:
      self.assertTrue(q.pump())
    self.assertTrue(ev.is_set())
    self.assertTrue(any("network down" in m for m in cm.output))
    self.clock.advance(0.4)
    self.assertFalse(q.pump())
    self.clock.advance(0.1)
    self.assertTrue(q.pump())
    self.assertEqual(calls, [0.0, 0.5])

  def test_non_oserror_in_transmit_counts_as_sent(self):
    calls = []

    def failing(packet):
      calls.append(packet)
      if len(calls) == 1:
        raise TypeError("bad target None")

    q = SendQueue(failing, clock=self.clock, min_interval=0.5)
    ev = threading.Event()
    with on_sent(ev.set):
      q.put(pkt(1), "x")
    q.put(pkt(2), "y")
    with self.assertLogs("pyhausbus", "ERROR") as cm:
      self.assertTrue(q.pump())
    self.assertTrue(ev.is_set())
    self.assertTrue(any("bad target None" in m for m in cm.output))
    self.clock.advance(0.5)
    self.assertTrue(q.pump())
    self.assertEqual(calls, [pkt(1), pkt(2)])

  def test_hook_exception_is_logged_and_queue_continues(self):
    def bad_hook():
      raise ValueError("hook broke")

    with on_sent(bad_hook):
      self.q.put(pkt(1), "x")
    self.q.put(pkt(2), "y")
    with self.assertLogs("pyhausbus", "ERROR") as cm:
      self.assertTrue(self.q.pump())
    self.assertTrue(any("hook broke" in m for m in cm.output))
    self.clock.advance(0.5)
    self.assertTrue(self.q.pump())
    self.assertEqual(self.sent, [pkt(1), pkt(2)])

  def test_put_after_stop_logs_warning(self):
    self.q.stop()
    with self.assertLogs("pyhausbus", "WARNING") as cm:
      self.q.put(pkt(1), "late")
    self.assertTrue(any("late" in m for m in cm.output))

  def test_stop_with_queued_packets_ends_thread(self):
    q = SendQueue(lambda p: None, clock=Clock(), min_interval=60.0)  # 2nd packet waits 60 s
    first = threading.Event()
    q.start()
    with on_sent(first.set):
      q.put(pkt(1), "a")
    q.put(pkt(2), "b")
    self.assertTrue(first.wait(1.0))
    t0 = time.monotonic()
    q.stop(timeout=2.0)
    self.assertLess(time.monotonic() - t0, 1.0)
    self.assertFalse(q._thread.is_alive())
    self.assertEqual(len(q), 1)

  def test_threaded_mode_real_clock(self):
    times = []
    q = SendQueue(lambda p: times.append(time.monotonic()), clock=Clock(), min_interval=0.05)
    done = threading.Event()
    q.start()
    try:
      q.put(pkt(1), "a")
      q.put(pkt(2), "b")
      with on_sent(done.set):
        q.put(pkt(3), "c")
      self.assertTrue(done.wait(1.0))
    finally:
      q.stop()
    self.assertEqual(len(times), 3)
    for a, b in zip(times, times[1:]):
      self.assertGreaterEqual(b - a, 0.045)
    self.assertFalse(q._thread.is_alive())
    q.stop()  # idempotent


class BusHandlerSendQueueTest(BusTestCase):
  def test_senddata_returns_immediately_and_uses_context_priority(self):
    with BusHandler.priority(2):
      Controller.create(7, 1).getModuleId(EIndex.RUNNING)
    self.assertEqual(len(self.net.sent), 0)
    self.assertEqual(BusHandler.getInstance()._send_queue.peek_priorities(), [2])
    self.flush()
    self.assertEqual(self.net.requests_for(7), [2])

  def test_targets_decided_at_send_time(self):
    bus = BusHandler.getInstance()
    Controller.create(7, 1).getModuleId(EIndex.RUNNING)
    bus.setBroadcastIp("10.0.0.255")
    self.flush()
    self.assertEqual(self.net.sent[0].targets, ["10.0.0.255"])

  def test_send_thread_not_started_without_autostart(self):
    self.assertIsNone(BusHandler.getInstance()._send_queue._thread)

  def test_autostart_starts_send_thread_and_shutdown_stops_it(self):
    BusHandler.autostart_threads = True
    with mock.patch.object(bus_module, "UdpReceiveWorker"):  # never bind UDP 5855
      bus = BusHandler.getInstance()
    thread = bus._send_queue._thread
    self.assertEqual(thread.name, "hausbus-send")
    self.assertTrue(thread.daemon)
    self.assertTrue(thread.is_alive())
    bus.shutdown()
    self.assertFalse(thread.is_alive())


if __name__ == "__main__":
  unittest.main()
