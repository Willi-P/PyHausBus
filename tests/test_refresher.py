import threading
import time
from unittest import mock

import pyhausbus.HausBusUtils as HausBusUtils
from pyhausbus.BusHandler import BusHandler
from pyhausbus.Clock import Clock
from pyhausbus.DeviceCache import CachedDevice
from pyhausbus.DeviceStore import DeviceStore
from pyhausbus.IBusDataListener import IBusDataListener
from pyhausbus.Refresher import DeviceRefresher, RefreshState
from pyhausbus.de.hausbus.homeassistant.proxy.Controller import Controller
from pyhausbus.de.hausbus.homeassistant.proxy.controller.data.EvStarted import EvStarted
from pyhausbus.de.hausbus.homeassistant.proxy.controller.params.EIndex import EIndex
from pyhausbus.de.hausbus.homeassistant.proxy.controller.params.EReason import EReason
from pyhausbus.de.hausbus.homeassistant.proxy.taster.data.Configuration import (
  Configuration as TasterConfiguration)
from pyhausbus.de.hausbus.homeassistant.proxy.taster.params.MEventMask import MEventMask
from pyhausbus.de.hausbus.homeassistant.proxy.taster.params.MOptionMask import MOptionMask
from tests.support import WALL_EPOCH, BusTestCase, make_device

OTHER = 0x99  # a device id without FakeDevice: its requests are never answered


class Wire(IBusDataListener):
  """Simulates the later HomeServer wiring: answers to the refresher, then the trigger."""

  def __init__(self, refresher: DeviceRefresher):
    self.refresher = refresher
    self.answers: list[tuple[int, object, bool, RefreshState]] = []

  def busDataReceived(self, busDataMessage):
    device_id = HausBusUtils.getDeviceId(busDataMessage.getSenderObjectId())
    data = busDataMessage.getData()
    state = self.refresher.state_of(device_id)
    matched = self.refresher.offer_response(device_id, data)
    self.answers.append((device_id, data, matched, state))
    self.refresher.notify_telegram(device_id, ev_started=isinstance(data, EvStarted))


class RefresherTest(BusTestCase):
  def setUp(self):
    super().setUp()
    self.store = DeviceStore()
    self.refreshed: list[tuple[int, CachedDevice, int]] = []
    self.exhausted: list[int] = []
    self.alive: list[int] = []
    self.order: list[tuple[str, int]] = []
    self.r = DeviceRefresher(self.store, self.clock, on_refreshed=self._on_refreshed,
                             on_exhausted=self._on_exhausted, on_alive=self._on_alive)
    self.wire = Wire(self.r)
    BusHandler.getInstance().addBusEventListener(self.wire)

  def _on_refreshed(self, device_id, entry, generation):
    self.refreshed.append((device_id, entry, generation))
    self.order.append(("refreshed", device_id))

  def _on_exhausted(self, device_id):
    self.exhausted.append(device_id)
    self.order.append(("exhausted", device_id))

  def _on_alive(self, device_id):
    self.alive.append(device_id)
    self.order.append(("alive", device_id))

  def exhaust(self, device_id):
    """Drive a silent device through all refresh attempts."""
    with self.assertLogs("pyhausbus", "WARNING") as logs:
      self.r.request_refresh([device_id])
      self.r.run_pending()
      for _ in range(4):
        self.clock.advance(30)
        self.r.run_pending()
    self.assertEqual(self.r.state_of(device_id), RefreshState.EXHAUSTED)
    return logs

  # --- reading --------------------------------------------------------------------------

  def test_unknown_device_is_read_completely(self):
    self.net.devices[0x10] = make_device(0x10, [(1, 19), (2, 19)])
    self.r.notify_telegram(0x10)
    self.assertEqual(self.r.state_of(0x10), RefreshState.SCHEDULED)
    self.r.run_pending()
    self.assertEqual(self.net.requests_for(0x10), [2, 5, 3])
    self.assertEqual(self.store.get(0x10).object_list, (1, 19, 2, 19))
    self.assertTrue(self.r.is_read_ok(0x10))
    self.assertEqual(self.r.state_of(0x10), RefreshState.IDLE)
    self.assertEqual([(d, g) for d, _, g in self.refreshed], [(0x10, 0)])
    self.assertIs(self.refreshed[0][1], self.store.get(0x10))

  def test_last_seen_is_wall_clock_time(self):
    self.net.devices[0x10] = make_device(0x10, [(1, 19)])
    self.r.request_refresh([0x10])
    self.r.run_pending()
    last_seen = self.store.get(0x10).last_seen
    self.assertGreaterEqual(last_seen, WALL_EPOCH)
    self.assertLessEqual(last_seen, self.clock.wall_time())

  def test_retry_on_lost_answer(self):
    self.net.devices[0x10] = make_device(0x10, [(1, 19)])
    self.net.devices[0x10].drop = {5: 2}
    self.r.request_refresh([0x10])
    self.r.run_pending()
    self.assertEqual(self.net.requests_for(0x10), [2, 5, 5, 5, 3])
    self.assertTrue(self.r.is_read_ok(0x10))
    self.assertEqual(self.r.attempts_of(0x10), 0)

  def test_failed_refresh_keeps_old_entry(self):
    old = make_device(0x10, [(1, 19)])
    old_entry = CachedDevice.from_parts(0x10, old.module_id, old.configuration,
                                        old.remote_objects, 1.0)
    self.assertTrue(self.store.commit(old_entry, 0))
    self.net.devices[0x10] = make_device(0x10, [(1, 19), (2, 17)])
    self.net.devices[0x10].drop = {3: 3}
    self.r.request_refresh([0x10])
    self.r.run_pending()
    self.assertEqual(self.net.requests_for(0x10), [2, 5, 3, 3, 3])
    self.assertIs(self.store.get(0x10), old_entry)
    self.assertEqual(self.r.state_of(0x10), RefreshState.WAITING)
    self.assertEqual(self.r.attempts_of(0x10), 1)
    self.assertFalse(self.r.is_read_ok(0x10))
    self.assertEqual(self.refreshed, [])

  def test_timeout_counts_from_actual_send(self):
    self.net.devices[0x10] = make_device(0x10, [(1, 19)])
    self.net.devices[0x10].delay = 2.9
    for _ in range(10):  # commands (prio 1) to another device delay the refresh packet ~5 s
      Controller.create(OTHER, 1).getModuleId(EIndex.RUNNING)
    self.r.request_refresh([0x10])
    self.r.run_pending()
    self.assertEqual(self.net.requests_for(OTHER), [2] * 10)
    self.assertEqual(self.net.requests_for(0x10), [2, 5, 3])
    first_refresh = next(p for p in self.net.sent if p.receiver_device == 0x10)
    self.assertGreaterEqual(first_refresh.time, 4.5)  # it really waited in the queue
    self.assertTrue(self.r.is_read_ok(0x10))

  # --- retry and cooldown ---------------------------------------------------------------

  def test_silent_device_retried_every_30s_max_5_then_warning(self):
    self.net.devices[0x20] = make_device(0x20, [])
    self.net.devices[0x20].silent = True
    self.r.request_refresh([0x20])
    self.r.run_pending()
    self.assertEqual(self.r.state_of(0x20), RefreshState.WAITING)
    with self.assertLogs("pyhausbus", "WARNING") as logs:
      for i in range(4):
        before = len(self.net.requests_for(0x20))
        self.clock.advance(29.9)
        self.r.run_pending()  # not yet due
        self.assertEqual(len(self.net.requests_for(0x20)), before)
        self.clock.advance(0.1)
        self.r.run_pending()
    self.assertEqual(self.r.attempts_of(0x20), 5)
    self.assertEqual(self.r.state_of(0x20), RefreshState.EXHAUSTED)
    self.assertEqual(len(self.net.requests_for(0x20)), 5 * 3)
    self.assertEqual(set(self.net.requests_for(0x20)), {2})
    warnings = [m for m in logs.output if m.startswith("WARNING")]
    self.assertEqual(len(warnings), 1)
    self.assertIn("0x20", warnings[0])
    self.assertIn("32", warnings[0])
    self.assertEqual(self.exhausted, [0x20])
    self.clock.advance(3600)
    self.r.run_pending()
    self.assertEqual(len(self.net.requests_for(0x20)), 15)  # no self-scheduling after cooldown
    self.assertEqual(self.exhausted, [0x20])

  def test_telegram_during_waiting_only_signals_alive(self):
    self.net.devices[0x20] = make_device(0x20, [])
    self.net.devices[0x20].silent = True
    self.r.request_refresh([0x20])
    self.r.run_pending()
    self.assertEqual(self.r.state_of(0x20), RefreshState.WAITING)
    self.r.notify_telegram(0x20)
    self.r.run_pending()
    self.assertEqual(self.r.state_of(0x20), RefreshState.WAITING)
    self.assertEqual(len(self.net.requests_for(0x20)), 3)
    self.assertEqual(self.alive, [])  # nothing was reported as unavailable yet

    self.clock.advance(30)
    self.exhaust(0x20)
    requests = len(self.net.requests_for(0x20))
    self.r.notify_telegram(0x20)
    self.assertEqual(self.alive, [])  # only the refresher thread delivers
    self.r.run_pending()
    self.assertEqual(self.alive, [0x20])
    self.assertEqual(self.r.state_of(0x20), RefreshState.EXHAUSTED)
    self.assertEqual(len(self.net.requests_for(0x20)), requests)
    self.r.notify_telegram(0x20)  # signalled once until the next exhaustion
    self.r.run_pending()
    self.assertEqual(self.alive, [0x20])

  def test_cooldown_rearms_on_next_telegram(self):
    self.net.devices[0x20] = make_device(0x20, [])
    self.net.devices[0x20].silent = True
    self.exhaust(0x20)
    self.clock.advance(3599)
    self.r.notify_telegram(0x20)
    self.assertEqual(self.r.state_of(0x20), RefreshState.EXHAUSTED)
    self.clock.advance(1)
    self.r.notify_telegram(0x20)
    self.assertEqual(self.r.state_of(0x20), RefreshState.SCHEDULED)
    self.assertEqual(self.r.attempts_of(0x20), 0)

  def test_unavailable_ids_follow_exhausted_and_alive(self):
    self.net.devices[0x20] = make_device(0x20, [(1, 19)])
    self.net.devices[0x20].silent = True
    self.assertEqual(self.r.unavailable_ids(), frozenset())
    self.exhaust(0x20)
    self.assertEqual(self.r.unavailable_ids(), frozenset({0x20}))
    self.net.devices[0x20].silent = False
    self.r.rearm_all()
    self.r.request_refresh([0x20])
    self.r.run_pending()
    self.assertEqual(self.r.unavailable_ids(), frozenset())

  def test_ev_started_forces_refresh_even_when_exhausted(self):
    self.net.devices[0x20] = make_device(0x20, [(1, 19)])
    self.net.devices[0x20].silent = True
    self.exhaust(0x20)
    self.net.devices[0x20].silent = False
    self.r.notify_telegram(0x20, ev_started=True)
    self.assertEqual(self.r.state_of(0x20), RefreshState.SCHEDULED)
    self.assertEqual(self.r.attempts_of(0x20), 0)
    self.r.run_pending()
    self.assertTrue(self.r.is_read_ok(0x20))
    self.assertEqual(self.net.requests_for(0x20)[-3:], [2, 5, 3])
    self.assertEqual(self.order, [("exhausted", 0x20), ("alive", 0x20), ("refreshed", 0x20)])

  def test_successful_refresh_after_exhaustion_signals_alive_first(self):
    self.net.devices[0x20] = make_device(0x20, [(1, 19)])
    self.net.devices[0x20].silent = True
    self.exhaust(0x20)
    self.net.devices[0x20].silent = False
    self.r.rearm_all()
    self.r.request_refresh([0x20])  # no telegram involved
    self.r.run_pending()
    self.assertEqual(self.order, [("exhausted", 0x20), ("alive", 0x20), ("refreshed", 0x20)])

  def test_ev_started_during_refresh_reruns_after(self):
    self.net.devices[0x10] = make_device(0x10, [(1, 19)])
    fired = []

    def hook(device_id, function_id):
      if device_id == 0x10 and function_id == 5 and not fired:
        fired.append(self.r.state_of(0x10))
        self.net.emit(0x10, EvStarted(EReason.PowerOn))

    self.net.request_hooks.append(hook)
    self.r.request_refresh([0x10])
    self.r.run_pending()
    self.assertEqual(fired, [RefreshState.RUNNING])
    self.assertEqual(self.net.requests_for(0x10), [2, 5, 3, 2, 5, 3])
    self.assertEqual([d for d, _, _ in self.refreshed], [0x10, 0x10])
    self.assertEqual(self.r.state_of(0x10), RefreshState.IDLE)

  def test_failed_rerun_keeps_read_ok_false(self):
    # T5 m4: a commit with an EvStarted rerun pending does not count as read in this run
    device = make_device(0x10, [(1, 19)])
    self.net.devices[0x10] = device
    fired = []

    def hook(device_id, function_id):
      if device_id == 0x10 and function_id == 3 and not fired:
        fired.append(True)  # the RemoteObjects answer is already out: first read succeeds
        self.net.emit(0x10, EvStarted(EReason.PowerOn))
        device.silent = True

    self.net.request_hooks.append(hook)
    self.r.request_refresh([0x10])
    with self.assertLogs("pyhausbus", "WARNING"):
      self.r.run_pending()
      for _ in range(4):
        self.clock.advance(30)
        self.r.run_pending()
    self.assertEqual(self.r.state_of(0x10), RefreshState.EXHAUSTED)
    self.assertIsNotNone(self.store.get(0x10))
    self.assertFalse(self.r.is_read_ok(0x10))
    device.silent = False
    self.r.rearm_all()
    self.r.request_refresh([0x10])
    self.r.run_pending()
    self.assertTrue(self.r.is_read_ok(0x10))
    self.assertEqual(self.net.requests_for(0x10)[-3:], [2, 5, 3])

  def test_commit_exception_counts_as_failed_attempt(self):
    # T5 m1: an exception from commit/from_parts must not leave the device RUNNING
    self.net.devices[0x10] = make_device(0x10, [(1, 19)])
    with mock.patch.object(self.store, "commit", side_effect=RuntimeError("boom")):
      with self.assertLogs("pyhausbus", "ERROR"):
        self.r.request_refresh([0x10])
        self.r.run_pending()
    self.assertEqual(self.r.state_of(0x10), RefreshState.WAITING)
    self.assertEqual(self.r.attempts_of(0x10), 1)
    self.assertFalse(self.r.is_read_ok(0x10))
    self.assertEqual(self.refreshed, [])

  def test_no_second_refresh_on_further_telegrams(self):
    self.net.devices[0x10] = make_device(0x10, [(1, 19)])
    self.r.notify_telegram(0x10)
    self.r.run_pending()
    for _ in range(5):
      self.r.notify_telegram(0x10)
      self.r.run_pending()
    self.assertEqual(self.net.requests_for(0x10), [2, 5, 3])
    self.assertEqual(len(self.refreshed), 1)

  def test_own_answers_do_not_retrigger(self):
    self.net.devices[0x10] = make_device(0x10, [(1, 19)])
    self.r.notify_telegram(0x10)
    self.r.run_pending()
    own = [(matched, state) for d, _, matched, state in self.wire.answers if d == 0x10]
    self.assertEqual(own, [(True, RefreshState.RUNNING)] * 3)
    # late duplicates of the same answers: no wait point, no new plan
    device = self.net.devices[0x10]
    for data in (device.module_id, device.configuration, device.remote_objects):
      self.net.emit(0x10, data)
    self.r.run_pending()
    late = [matched for d, _, matched, _ in self.wire.answers[3:] if d == 0x10]
    self.assertEqual(late, [False, False, False])
    self.assertEqual(self.r.state_of(0x10), RefreshState.IDLE)
    self.assertEqual(len(self.net.requests_for(0x10)), 3)
    self.assertEqual(len(self.refreshed), 1)

  def test_one_device_at_a_time(self):
    for device_id in (0x11, 0x12, 0x13):
      self.net.devices[device_id] = make_device(device_id, [(1, 19)])
    self.r.request_refresh([0x11, 0x12, 0x13])
    self.r.run_pending()
    self.assertEqual([p.receiver_device for p in self.net.sent], [0x11] * 3 + [0x12] * 3 + [0x13] * 3)

  def test_answer_classes_are_not_confused(self):
    self.net.devices[0x10] = make_device(0x10, [(1, 16)])
    self.net.devices[0x10].drop = {5: 1}
    taster_config = TasterConfiguration(1, 2, MEventMask(0), MOptionMask(0), 3)
    hits = []

    def hook(device_id, function_id):
      if device_id == 0x10 and function_id == 5 and not hits:
        hits.append(self.r.offer_response(0x10, taster_config))
        self.net.emit(0x10, taster_config, class_id=16)

    self.net.request_hooks.append(hook)
    self.r.request_refresh([0x10])
    self.r.run_pending()
    self.assertEqual(hits, [False])
    self.assertEqual(self.net.requests_for(0x10), [2, 5, 5, 3])
    self.assertTrue(self.r.is_read_ok(0x10))

  # --- manual actions -------------------------------------------------------------------

  def test_request_refresh_skips_read_ok_and_cooling(self):
    self.net.devices[0x10] = make_device(0x10, [(1, 19)])
    for device_id in (0x20, 0x21):
      self.net.devices[device_id] = make_device(device_id, [])
      self.net.devices[device_id].silent = True
    self.net.devices[0x30] = make_device(0x30, [(1, 19)])
    self.r.request_refresh([0x10])
    self.r.run_pending()
    self.exhaust(0x20)                        # EXHAUSTED
    self.r.request_refresh([0x21])
    self.r.run_pending()                      # WAITING
    self.assertEqual(self.r.state_of(0x21), RefreshState.WAITING)
    sent = len(self.net.sent)
    self.r.request_refresh([0x10, 0x20, 0x21, 0x30])
    self.assertEqual(self.r.state_of(0x10), RefreshState.IDLE)
    self.assertEqual(self.r.state_of(0x20), RefreshState.EXHAUSTED)
    self.assertEqual(self.r.state_of(0x21), RefreshState.WAITING)
    self.assertEqual(self.r.state_of(0x30), RefreshState.SCHEDULED)
    self.r.request_refresh([0x30])            # already scheduled: no duplicate
    self.r.run_pending()
    self.assertEqual([p.receiver_device for p in self.net.sent[sent:]], [0x30] * 3)

  def test_rearm_all_resets_exhausted(self):
    for device_id in (0x20, 0x21):
      self.net.devices[device_id] = make_device(device_id, [])
      self.net.devices[device_id].silent = True
    self.exhaust(0x20)
    self.r.request_refresh([0x21])
    self.r.run_pending()
    self.r.rearm_all()
    for device_id in (0x20, 0x21):
      self.assertEqual(self.r.state_of(device_id), RefreshState.IDLE)
      self.assertEqual(self.r.attempts_of(device_id), 0)
    sent = len(self.net.sent)
    self.clock.advance(30)
    self.r.run_pending()
    self.assertEqual(len(self.net.sent), sent)  # planned retry was discarded
    self.r.notify_telegram(0x20)
    self.assertEqual(self.r.state_of(0x20), RefreshState.SCHEDULED)

  def test_reset_device_during_refresh_discards_result(self):
    self.net.devices[0x10] = make_device(0x10, [(1, 19)])

    def hook(device_id, function_id):
      if device_id == 0x10 and function_id == 5:
        self.store.forget(0x10)
        self.r.reset_device(0x10)

    self.net.request_hooks.append(hook)
    self.r.request_refresh([0x10])
    self.r.run_pending()
    self.assertIsNone(self.store.get(0x10))
    self.assertEqual(self.refreshed, [])
    self.assertEqual(self.r.state_of(0x10), RefreshState.IDLE)
    self.assertEqual(self.r.attempts_of(0x10), 0)
    self.assertFalse(self.r.is_read_ok(0x10))

  def test_reset_device_removes_scheduled_device(self):
    self.net.devices[0x10] = make_device(0x10, [(1, 19)])
    self.r.request_refresh([0x10])
    self.r.reset_device(0x10)
    self.r.run_pending()
    self.assertEqual(self.net.sent, [])

  def test_forget_during_refresh_is_not_committed(self):
    self.net.devices[0x10] = make_device(0x10, [(1, 19)])

    def hook(device_id, function_id):
      if device_id == 0x10 and function_id == 3:
        self.store.forget(0x10)  # generation changes, refresher state stays

    self.net.request_hooks.append(hook)
    self.r.request_refresh([0x10])
    self.r.run_pending()
    self.assertIsNone(self.store.get(0x10))
    self.assertEqual(self.refreshed, [])
    self.assertEqual(self.r.state_of(0x10), RefreshState.IDLE)
    self.assertFalse(self.r.is_read_ok(0x10))

  def test_submit_runs_before_refreshes(self):
    for device_id in (0x11, 0x12):
      self.net.devices[device_id] = make_device(device_id, [(1, 19)])
    seen = []
    self.r.request_refresh([0x11, 0x12])
    self.r.submit(lambda: seen.append(("first", len(self.net.sent))))

    def hook(device_id, function_id):
      if device_id == 0x11 and function_id == 3:
        self.r.submit(lambda: seen.append(("between", len(self.net.sent))))

    self.net.request_hooks.append(hook)
    self.r.run_pending()
    self.assertEqual(seen, [("first", 0), ("between", 3)])
    self.assertEqual(len(self.net.sent), 6)

  def test_refresh_uses_priority_2(self):
    self.net.devices[0x10] = make_device(0x10, [(1, 19)])
    queue = BusHandler.getInstance()._send_queue
    seen = []
    original_put = queue.put

    def put(packet, debug):
      original_put(packet, debug)
      seen.append(queue.peek_priorities())

    queue.put = put
    self.r.request_refresh([0x10])
    self.r.run_pending()
    self.assertEqual(seen, [[2], [2], [2]])

  # --- thread ---------------------------------------------------------------------------

  def test_thread_runs_jobs_and_stops(self):
    r = DeviceRefresher(DeviceStore(), Clock())
    r.start()
    ran = threading.Event()
    r.submit(ran.set)
    self.assertTrue(ran.wait(2.0))
    names = [t.name for t in threading.enumerate()]
    self.assertIn("hausbus-refresher", names)
    self.assertTrue(r.stop())
    self.assertNotIn("hausbus-refresher", [t.name for t in threading.enumerate()])

  def test_stop_interrupts_wait_for_unsent_packet(self):
    # real clock: nobody pumps the send queue, the refresher waits for the sent hook
    r = DeviceRefresher(DeviceStore(), Clock())
    r.start()
    r.request_refresh([0x10])
    deadline = time.monotonic() + 2.0
    while r.state_of(0x10) is not RefreshState.RUNNING and time.monotonic() < deadline:
      time.sleep(0.01)
    self.assertEqual(r.state_of(0x10), RefreshState.RUNNING)
    started = time.monotonic()
    self.assertTrue(r.stop(timeout=2.0))
    self.assertLess(time.monotonic() - started, 1.5)
    self.assertEqual(r.attempts_of(0x10), 0)  # an aborted refresh is no failed attempt

  def test_stop_without_start(self):
    self.assertTrue(self.r.stop())
