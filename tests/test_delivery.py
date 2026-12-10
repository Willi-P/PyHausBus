import os
import tempfile
import threading
from unittest import mock

from pyhausbus.BusHandler import BusHandler
from pyhausbus.Clock import set_clock
from pyhausbus.DeviceCache import load_cache_file
from pyhausbus.HomeServer import HomeServer
from pyhausbus.IBusDeviceListener import IBusDeviceListener
from pyhausbus.Refresher import RefreshState
from pyhausbus.de.hausbus.homeassistant.proxy.controller.data.EvStarted import EvStarted
from pyhausbus.de.hausbus.homeassistant.proxy.controller.params.EReason import EReason
from pyhausbus.de.hausbus.homeassistant.proxy.schalter.data.EvOn import EvOn
from tests.support import BusTestCase, RecordingListener, make_device, write_cache

PING = 127


class DeliveryTest(BusTestCase):
  def setUp(self):
    super().setUp()
    tmp = tempfile.TemporaryDirectory()
    self.addCleanup(tmp.cleanup)
    self.cache_path = os.path.join(tmp.name, "hausbus_devices.json")

  # --- helpers ----------------------------------------------------------------------------

  def server(self) -> HomeServer:
    hs = HomeServer()
    self.flush()
    return hs

  def listener(self, hs) -> RecordingListener:
    return RecordingListener(hs._store._lock)

  def add_device(self, device_id, objects=((1, 19),)):
    device = make_device(device_id, list(objects))
    self.net.devices[device_id] = device
    return device

  def telegram(self, device_id):
    self.net.emit(device_id, EvOn(0), class_id=19)

  def load_file(self, hs, ids):
    write_cache(self.cache_path, [make_device(i, [(1, 19)]) for i in ids])
    hs.load_cache(self.cache_path)

  def exhaust(self, hs, device_id):
    with self.assertLogs("pyhausbus", "WARNING"):
      self.telegram(device_id)
      hs._refresher.run_pending()
      for _ in range(4):
        self.clock.advance(30)
        hs._refresher.run_pending()
    self.assertEqual(hs._refresher.state_of(device_id), RefreshState.EXHAUSTED)

  def new_ids(self, listener):
    return [e[1] for e in listener.events if e[0] == "new"]

  # --- delivery after refresh -------------------------------------------------------------

  def test_refresh_delivers_then_refreshed(self):
    hs = self.server()
    l = self.listener(hs)
    hs.addBusDeviceListener(l)
    self.add_device(0x10)
    self.telegram(0x10)
    hs._refresher.run_pending()
    self.assertEqual(l.events, [("new", 0x10), ("refreshed", 0x10)])

  def test_every_successful_refresh_delivers_again(self):
    hs = self.server()
    l = self.listener(hs)
    hs.addBusDeviceListener(l)
    self.add_device(0x10)
    self.telegram(0x10)
    hs._refresher.run_pending()
    self.net.emit(0x10, EvStarted(EReason.PowerOn))
    hs._refresher.run_pending()
    self.assertEqual(l.events, [("new", 0x10), ("refreshed", 0x10)] * 2)

  def test_no_listener_delivers_on_registration_without_reread(self):
    hs = self.server()
    self.add_device(0x10)
    self.telegram(0x10)
    hs._refresher.run_pending()
    l = self.listener(hs)
    hs.addBusDeviceListener(l)
    hs._refresher.run_pending()
    self.assertEqual(l.events, [("new", 0x10), ("refreshed", 0x10)])
    self.flush()
    self.assertEqual(self.net.requests_for(0x10), [2, 5, 3])

  def test_delivery_passes_model_and_channels(self):
    hs = self.server()
    got = []

    class Capture(IBusDeviceListener):
      def newDeviceDetected(self, device_id, model_type, module_id, configuration, channels):
        got.append((device_id, model_type, module_id.getName(), configuration.getFCKE(),
                    [c.getName() for c in channels]))

    hs.addBusDeviceListener(Capture())
    self.add_device(0x10)
    self.telegram(0x10)
    hs._refresher.run_pending()
    self.assertEqual(got, [(0x10, hs.get_model(0x10), "Fake", 0x18, ["Schalter 1"])])

  # --- replay -----------------------------------------------------------------------------

  def test_replay_filters_file_entries_not_in_registry(self):
    hs = self.server()
    self.load_file(hs, [1, 2])
    l = self.listener(hs)
    hs.addBusDeviceListener(l)
    hs.replay_known_devices(l, {1})
    hs._refresher.run_pending()
    self.assertEqual(l.events, [("new", 1)])
    self.assertIsNone(hs._store.get(2))
    self.assertEqual(set(load_cache_file(self.cache_path)), {1})

  def test_replay_without_registry_filter(self):
    hs = self.server()
    self.load_file(hs, [1, 2])
    l = self.listener(hs)
    hs.addBusDeviceListener(l)
    hs.replay_known_devices(l, None)
    hs._refresher.run_pending()
    self.assertEqual(sorted(l.events), [("new", 1), ("new", 2)])
    self.assertEqual(set(load_cache_file(self.cache_path)), {1, 2})

  def test_replay_keeps_devices_learned_this_run(self):
    hs = self.server()
    self.load_file(hs, [1, 2])
    self.add_device(3)
    self.telegram(3)
    hs._refresher.run_pending()
    l = self.listener(hs)
    hs.addBusDeviceListener(l)
    hs.replay_known_devices(l, {1})
    hs._refresher.run_pending()
    self.assertEqual(sorted(self.new_ids(l)), [1, 3])
    self.assertIsNotNone(hs._store.get(3))
    self.assertEqual(set(load_cache_file(self.cache_path)), {1, 3})

  def test_replay_after_reload(self):
    hs = self.server()
    self.load_file(hs, [1, 2])
    l1 = self.listener(hs)
    hs.addBusDeviceListener(l1)
    hs.replay_known_devices(l1, None)
    hs._refresher.run_pending()
    hs.removeBusDeviceListener(l1)
    l2 = self.listener(hs)
    hs.addBusDeviceListener(l2)
    hs.replay_known_devices(l2, None)
    hs._refresher.run_pending()
    self.assertEqual(sorted(self.new_ids(l1)), [1, 2])
    self.assertEqual(sorted(self.new_ids(l2)), [1, 2])

  def test_parallel_telegrams_during_replay(self):
    hs = self.server()
    ids = list(range(1, 11))
    self.load_file(hs, ids)  # R8: no FakeDevices, so emitted devices do not answer reads
    l = self.listener(hs)

    def emit_others(device_id):
      for other in ids:
        if other != device_id:
          self.telegram(other)

    l.on_new = emit_others
    hs.addBusDeviceListener(l)
    hs.replay_known_devices(l, None)
    # the emitted devices never answer, run_pending drives them into exhaustion
    with self.assertLogs("pyhausbus", "WARNING"):
      hs._refresher.run_pending()
    self.assertEqual(sorted(self.new_ids(l)), ids)

  def test_replay_sends_no_packets_and_no_refreshed(self):
    hs = self.server()
    self.load_file(hs, [1, 2])
    l = self.listener(hs)
    hs.addBusDeviceListener(l)
    hs.replay_known_devices(l, None)
    hs._refresher.run_pending()
    self.flush()
    self.assertEqual([p for p in self.net.sent if p.function_id != PING], [])
    self.assertEqual(sorted(l.events), [("new", 1), ("new", 2)])

  def test_replay_skips_already_delivered(self):
    hs = self.server()
    self.load_file(hs, [1])
    l = self.listener(hs)
    hs.addBusDeviceListener(l)
    hs.replay_known_devices(l, None)
    hs.replay_known_devices(l, None)
    hs._refresher.run_pending()
    self.assertEqual(l.events, [("new", 1)])

  def test_reload_during_delivery_redelivers_to_new_listener(self):
    hs = self.server()
    self.load_file(hs, [1])
    old = self.listener(hs)
    old.on_new = lambda device_id: hs.removeBusDeviceListener(old)
    hs.addBusDeviceListener(old)
    hs.replay_known_devices(old, None)
    hs._refresher.run_pending()
    self.assertEqual(old.events, [("new", 1)])
    new = self.listener(hs)
    hs.addBusDeviceListener(new)
    hs.replay_known_devices(new, None)
    hs._refresher.run_pending()
    self.assertEqual(new.events, [("new", 1)])

  def test_replay_to_removed_listener_does_not_block_successor(self):
    # review C1: old's jobs run after the reload; they must neither deliver nor mark
    hs = self.server()
    self.load_file(hs, [1, 2])
    old = self.listener(hs)
    hs.addBusDeviceListener(old)
    hs.replay_known_devices(old, None)
    hs.removeBusDeviceListener(old)
    new = self.listener(hs)
    hs.addBusDeviceListener(new)
    hs.replay_known_devices(new, None)
    hs._refresher.run_pending()
    self.assertEqual(old.events, [])
    self.assertEqual(sorted(new.events), [("new", 1), ("new", 2)])

  def test_device_read_before_reload_reaches_new_listener(self):
    # review C1 variant: a device read in this run is delivered to the successor
    hs = self.server()
    self.load_file(hs, [1])
    self.add_device(3)
    self.telegram(3)
    hs._refresher.run_pending()
    old = self.listener(hs)
    hs.addBusDeviceListener(old)
    hs.replay_known_devices(old, None)
    hs.removeBusDeviceListener(old)
    new = self.listener(hs)
    hs.addBusDeviceListener(new)
    hs.replay_known_devices(new, None)
    hs._refresher.run_pending()
    self.assertEqual(old.events, [])
    self.assertEqual(new.events, [("new", 3), ("refreshed", 3), ("new", 1)])
    self.flush()
    self.assertEqual(self.net.requests_for(3), [2, 5, 3])

  def test_replay_job_skipped_when_listener_removed(self):
    hs = self.server()
    self.load_file(hs, [1, 2])
    l = self.listener(hs)
    hs.addBusDeviceListener(l)
    hs.replay_known_devices(l, set())
    hs.removeBusDeviceListener(l)
    hs._refresher.run_pending()
    self.assertEqual(l.events, [])
    self.assertEqual(set(load_cache_file(self.cache_path)), {1, 2})  # nothing discarded

  def test_replay_with_empty_allowed_set_discards_all_file_entries(self):
    # set() is not "no filter": every file entry goes, devices learned in this run stay
    hs = self.server()
    self.load_file(hs, [1, 2])
    self.add_device(3)
    self.telegram(3)
    hs._refresher.run_pending()
    l = self.listener(hs)
    hs.addBusDeviceListener(l)
    hs.replay_known_devices(l, set())
    hs._refresher.run_pending()
    self.assertEqual(self.new_ids(l), [3])
    self.assertIsNone(hs._store.get(1))
    self.assertIsNone(hs._store.get(2))
    self.assertEqual(set(load_cache_file(self.cache_path)), {3})

  def test_removing_unknown_listener_keeps_delivered_state(self):
    hs = self.server()
    self.load_file(hs, [1])
    l = self.listener(hs)
    hs.addBusDeviceListener(l)
    hs.replay_known_devices(l, None)
    hs._refresher.run_pending()
    epoch = hs._listener_epoch
    hs.removeBusDeviceListener(self.listener(hs))
    self.assertEqual(hs._listener_epoch, epoch)
    hs.replay_known_devices(l, None)
    hs._refresher.run_pending()
    self.assertEqual(l.events, [("new", 1)])

  def test_listener_returning_false_is_not_marked_delivered(self):
    hs = self.server()
    self.load_file(hs, [1])
    l = self.listener(hs)
    l.result = False
    hs.addBusDeviceListener(l)
    hs.replay_known_devices(l, None)
    hs._refresher.run_pending()
    l.result = True
    hs.replay_known_devices(l, None)
    hs._refresher.run_pending()
    self.assertEqual(l.events, [("new", 1), ("new", 1)])

  def test_listener_exception_counts_as_not_delivered(self):
    hs = self.server()
    self.load_file(hs, [1])
    l = self.listener(hs)

    def boom(device_id):
      raise ValueError("boom")

    l.on_new = boom
    hs.addBusDeviceListener(l)
    hs.replay_known_devices(l, None)
    with self.assertLogs("pyhausbus", "ERROR"):
      hs._refresher.run_pending()
    l.on_new = None
    hs.replay_known_devices(l, None)
    hs._refresher.run_pending()
    self.assertEqual(l.events, [("new", 1), ("new", 1)])

  def test_refreshed_not_sent_when_delivery_refused(self):
    hs = self.server()
    l = self.listener(hs)
    l.result = False
    hs.addBusDeviceListener(l)
    self.add_device(0x10)
    self.telegram(0x10)
    hs._refresher.run_pending()
    self.assertEqual(l.events, [("new", 0x10)])

  # --- forget -----------------------------------------------------------------------------

  def test_forget_during_refresh_does_not_reappear(self):
    hs = self.server()
    hs.load_cache(self.cache_path)  # empty file: sets the path
    l = self.listener(hs)
    hs.addBusDeviceListener(l)
    self.add_device(0x10)
    fired = []

    def hook(device_id, function_id):
      if device_id == 0x10 and function_id == 5 and not fired:
        fired.append(True)
        hs.forget_device(0x10)

    self.net.request_hooks.append(hook)
    self.telegram(0x10)
    hs._refresher.run_pending()
    self.assertEqual(fired, [True])
    self.assertEqual(l.events, [])
    self.assertIsNone(hs._store.get(0x10))
    self.assertNotIn(0x10, load_cache_file(self.cache_path))
    self.telegram(0x10)
    hs._refresher.run_pending()
    self.assertEqual(l.events, [("new", 0x10), ("refreshed", 0x10)])
    self.assertIn(0x10, load_cache_file(self.cache_path))

  def test_forget_removes_from_delivered_set(self):
    hs = self.server()
    self.load_file(hs, [1])
    l = self.listener(hs)
    hs.addBusDeviceListener(l)
    hs.replay_known_devices(l, None)
    hs._refresher.run_pending()
    hs.forget_device(1)
    self.assertIsNone(hs._store.get(1))
    self.assertNotIn(1, hs._delivered)
    self.assertNotIn(1, load_cache_file(self.cache_path))

  # --- refresh_devices --------------------------------------------------------------------

  def test_refresh_devices_reads_registry_devices(self):
    hs = self.server()
    l = self.listener(hs)
    hs.addBusDeviceListener(l)
    self.add_device(1)
    self.add_device(2)
    hs.refresh_devices([1, 2])
    hs._refresher.run_pending()
    self.assertEqual(self.net.requests_for(1), [2, 5, 3])
    self.assertEqual(self.net.requests_for(2), [2, 5, 3])
    times = [p.time for p in self.net.sent if p.function_id != PING]
    self.assertEqual(len(times), 6)
    for a, b in zip(times, times[1:]):
      self.assertGreaterEqual(b - a, 0.5 - 1e-9)
    self.assertEqual(self.new_ids(l), [1, 2])

  def test_startup_burst_reads_each_device_once(self):
    hs = self.server()
    l = self.listener(hs)
    hs.addBusDeviceListener(l)
    ids = list(range(0x100, 0x100 + 50))
    for i in ids:
      self.add_device(i)
    for _ in range(10):
      for i in ids:
        self.telegram(i)
    hs.refresh_devices(ids)
    hs._refresher.run_pending()
    self.flush()
    for i in ids:
      self.assertEqual(self.net.requests_for(i), [2, 5, 3], i)
    self.assertEqual(self.new_ids(l), ids)

  # --- availability -----------------------------------------------------------------------

  def test_exhausted_device_reports_unavailable_then_alive(self):
    hs = self.server()
    l = self.listener(hs)
    hs.addBusDeviceListener(l)
    self.add_device(0x20).silent = True
    self.exhaust(hs, 0x20)
    self.assertEqual(l.events, [("avail", 0x20, False)])
    sent = len(self.net.requests_for(0x20))
    self.telegram(0x20)
    hs._refresher.run_pending()
    self.flush()
    self.assertEqual(l.events, [("avail", 0x20, False), ("avail", 0x20, True)])
    self.assertEqual(len(self.net.requests_for(0x20)), sent)

  def test_successful_refresh_after_exhaustion_reports_alive_before_delivery(self):
    # R1: rearm (manual action) + refresh_devices, no telegram involved
    hs = self.server()
    l = self.listener(hs)
    hs.addBusDeviceListener(l)
    device = self.add_device(0x20)
    device.silent = True
    self.exhaust(hs, 0x20)
    device.silent = False
    hs.searchDevices()
    hs.refresh_devices([0x20])
    hs._refresher.run_pending()
    self.assertEqual(l.events, [("avail", 0x20, False), ("avail", 0x20, True),
                                ("new", 0x20), ("refreshed", 0x20)])

  def test_search_devices_rearms_exhausted(self):
    hs = self.server()
    device = self.add_device(0x20)
    device.silent = True
    self.exhaust(hs, 0x20)
    device.silent = False
    hs.searchDevices()
    self.assertEqual(hs._refresher.state_of(0x20), RefreshState.IDLE)
    self.telegram(0x20)
    hs._refresher.run_pending()
    self.assertTrue(hs._refresher.is_read_ok(0x20))
    self.assertEqual(self.net.requests_for(0x20)[-3:], [2, 5, 3])

  # --- robustness -------------------------------------------------------------------------

  def test_unwritable_cache_still_delivers(self):
    hs = self.server()
    hs.load_cache(self.cache_path)
    l = self.listener(hs)
    hs.addBusDeviceListener(l)
    self.add_device(1)
    self.add_device(2)
    with mock.patch("pyhausbus.DeviceStore.save_cache_file", side_effect=OSError("ro")):
      with self.assertLogs("pyhausbus", "ERROR"):
        self.telegram(1)
        self.telegram(2)
        hs._refresher.run_pending()
    self.assertEqual(l.events, [("new", 1), ("refreshed", 1), ("new", 2), ("refreshed", 2)])

  def test_listener_removed_before_registration_job_gets_nothing(self):
    hs = self.server()
    self.add_device(0x10)
    self.telegram(0x10)
    hs._refresher.run_pending()
    l = self.listener(hs)
    hs.addBusDeviceListener(l)
    hs.removeBusDeviceListener(l)
    hs._refresher.run_pending()
    self.assertEqual(l.events, [])

  def test_remove_unknown_listener_is_tolerated(self):
    hs = self.server()
    l = self.listener(hs)
    hs.removeBusDeviceListener(l)
    hs.removeBusDeviceListener(l)
    self.assertEqual(hs.device_listeners, [])

  def test_threaded_end_to_end(self):
    # R7: autostart stays off (no UDP socket), threads are started explicitly
    set_clock(None)
    with mock.patch("pyhausbus.SendQueue.MIN_SEND_INTERVAL", 0.01):
      hs = HomeServer()
      done = threading.Event()
      l = self.listener(hs)
      original = l.deviceRefreshed

      def refreshed(device_id):
        original(device_id)
        done.set()

      l.deviceRefreshed = refreshed
      hs.addBusDeviceListener(l)
      BusHandler.getInstance()._send_queue.start()
      hs._refresher.start()
      self.add_device(0x10)
      self.telegram(0x10)
      self.assertTrue(done.wait(5))
      self.assertEqual(l.events, [("new", 0x10), ("refreshed", 0x10)])
      send_thread = BusHandler.getInstance()._send_queue._thread
      refresh_thread = hs._refresher._thread
      hs.shutdown()
      self.assertFalse(send_thread.is_alive())
      self.assertFalse(refresh_thread.is_alive())
