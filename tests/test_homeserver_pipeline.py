import os
import tempfile
import threading
import time
from unittest import mock

import pyhausbus.HomeServer as homeserver_module
from pyhausbus.BusHandler import BusHandler
from pyhausbus.DeviceCache import CachedDevice
from pyhausbus.HomeServer import HomeServer
from pyhausbus.Refresher import MAX_REFRESH_ATTEMPTS, REQUEST_ATTEMPTS
from pyhausbus.Templates import Templates
from pyhausbus.de.hausbus.homeassistant.proxy.Schalter import Schalter
from pyhausbus.de.hausbus.homeassistant.proxy.controller.data.RemoteObjects import RemoteObjects
from pyhausbus.de.hausbus.homeassistant.proxy.schalter.data.EvOn import EvOn
from tests.support import BusTestCase, make_device, write_cache

PING = 127


class HomeServerPipelineTest(BusTestCase):
  def setUp(self):
    super().setUp()
    tmp = tempfile.TemporaryDirectory()
    self.addCleanup(tmp.cleanup)
    self.cache_path = os.path.join(tmp.name, "hausbus_devices.json")

  def commit(self, hs, device):
    entry = CachedDevice.from_parts(device.device_id, device.module_id, device.configuration,
                                    device.remote_objects, 0.0)
    self.assertTrue(hs._store.commit(entry, hs._store.generation(device.device_id)))

  def test_start_from_cache_sends_zero_packets(self):
    write_cache(self.cache_path, [make_device(d, [(1, 19)]) for d in (0x11, 0x12, 0x13)])
    hs = HomeServer()
    hs.load_cache(self.cache_path)
    self.flush()
    hs._refresher.run_pending()
    self.assertEqual([p for p in self.net.sent if p.function_id != PING], [])
    self.assertIsNotNone(hs.get_module_id_from_cache(0x12))

  def test_unknown_device_read_after_first_telegram(self):
    hs = HomeServer()
    self.flush()
    self.net.devices[0x10] = make_device(0x10, [(1, 19)])
    self.net.emit(0x10, EvOn(0), class_id=19)
    hs._refresher.run_pending()
    self.assertEqual(self.net.requests_for(0x10), [2, 5, 3])
    self.assertEqual(hs.get_configuration_from_cache(0x10).getFCKE(), 0x18)

  def test_module_id_answer_does_not_start_second_read(self):
    hs = HomeServer()
    self.flush()
    device = make_device(0x10, [(1, 19)])
    self.net.devices[0x10] = device
    self.net.emit(0x10, device.module_id)  # unsolicited, as after searchDevices
    hs._refresher.run_pending()
    self.net.emit(0x10, device.module_id)  # a second search answer
    hs._refresher.run_pending()
    self.flush()
    self.assertEqual(self.net.requests_for(0x10), [2, 5, 3])

  def test_cache_lookups_send_nothing(self):
    hs = HomeServer()
    self.assertIsNone(hs.get_configuration_from_cache(0x99))
    self.assertIsNone(hs.get_module_id_from_cache(0x99))
    self.assertIsNone(hs.get_model(0x99))
    self.flush()
    self.assertEqual(self.net.requests_for(0x99), [])

  def test_channels_from_cache_entry(self):
    hs = HomeServer()
    # HBC/0x08 has a template name for Schalter instance 17
    relay = make_device(0x20, [(17, 19)], fcke=0x08)
    self.commit(hs, relay)
    chans = hs.getHomeassistantChannels(0x20, relay.remote_objects)
    self.assertEqual(len(chans), 1)
    self.assertIsInstance(chans[0], Schalter)
    self.assertEqual(chans[0].getName(), "Relais 1")
    # HBC/0x18 has no template for Schalter 1: generic name
    taster = make_device(0x18, [(1, 19)])
    self.commit(hs, taster)
    chans = hs.getHomeassistantChannels(0x18, taster.remote_objects)
    self.assertEqual([c.getName() for c in chans], ["Schalter 1"])
    self.assertIsNotNone(hs.get_model(0x18))
    self.flush()
    self.assertEqual(self.net.requests_for(0x18) + self.net.requests_for(0x20), [])

  def test_channels_wait_for_templates(self):
    hs = HomeServer()
    relay = make_device(0x20, [(17, 19)], fcke=0x08)
    self.commit(hs, relay)
    original = Templates._load_templates

    def slow_load(templates):
      time.sleep(0.3)
      original(templates)

    old_instance = Templates._instance
    self.addCleanup(setattr, Templates, "_instance", old_instance)
    with mock.patch.object(Templates, "_load_templates", slow_load):
      Templates._instance = Templates()
      chans = hs.getHomeassistantChannels(0x20, relay.remote_objects)
    self.assertEqual([c.getName() for c in chans], ["Relais 1"])

  def test_odd_length_object_list_is_tolerated(self):
    hs = HomeServer()
    self.commit(hs, make_device(0x10, [(1, 19)]))
    chans = hs.getHomeassistantChannels(0x10, RemoteObjects(bytearray([1, 19, 2])))
    self.assertEqual(len(chans), 1)

  def test_channels_without_store_entry_are_empty(self):
    hs = HomeServer()
    self.assertEqual(hs.getHomeassistantChannels(0x77, RemoteObjects(bytearray([1, 19]))), [])
    self.flush()
    self.assertEqual(self.net.requests_for(0x77), [])

  def test_chatty_foreign_id_is_rate_limited(self):
    hs = HomeServer()
    self.flush()
    with self.assertLogs("pyhausbus", "WARNING"):
      while self.clock.monotonic() < 2 * 3600:
        self.net.emit(0x4444, EvOn(0), class_id=19)
        hs._refresher.run_pending()
        self.clock.advance(10)
    reqs = self.net.requests_for(0x4444)
    self.assertGreater(len(reqs), 0)
    self.assertLessEqual(len(reqs), 2 * MAX_REFRESH_ATTEMPTS * REQUEST_ATTEMPTS)

  def test_internal_device_is_ignored(self):
    hs = HomeServer()
    self.flush()
    self.net.emit(9999, EvOn(0), class_id=19)
    hs._refresher.run_pending()
    self.flush()
    self.assertEqual(self.net.requests_for(9999), [])
    self.assertFalse(hs.is_any_device_found())

  def test_no_device_worker_or_collector_left(self):
    self.assertFalse(hasattr(homeserver_module, "DeviceWorker"))
    self.assertFalse(hasattr(homeserver_module, "DeviceCollector"))
    hs = HomeServer()
    for name in ("known_devices", "module_ids", "configurations", "remote_objects",
                 "worker", "collector"):
      self.assertFalse(hasattr(hs, name), name)

  def test_shutdown_stops_refresher_thread(self):
    # R7: autostart stays off (no real UDP socket); the thread is started explicitly
    hs = HomeServer()
    hs._refresher.start()
    self.assertIn("hausbus-refresher", [t.name for t in threading.enumerate()])
    hs.shutdown()
    self.assertNotIn("hausbus-refresher", [t.name for t in threading.enumerate()])

  def test_refresher_starts_only_with_autostart(self):
    hs = HomeServer()
    self.assertIsNone(hs._refresher._thread)
    hs.shutdown()
    # the bus singleton is built with autostart off (no UDP socket bound), then the
    # flag is switched on: HomeServer must start the refresher thread itself
    BusHandler.getInstance()
    BusHandler.autostart_threads = True
    hs = HomeServer()
    self.assertTrue(hs._refresher._thread.is_alive())
    hs.shutdown()
    self.assertFalse(hs._refresher._thread.is_alive())

  def test_shutdown_raises_if_refresher_does_not_stop(self):
    hs = HomeServer()
    with mock.patch.object(hs._refresher, "stop", return_value=False):
      with self.assertRaisesRegex(RuntimeError, "Refresher failed to stop"):
        hs.shutdown()
    self.assertIsNone(HomeServer._instance)

  def test_failed_init_reports_real_error(self):
    with mock.patch("pyhausbus.HomeServer.BusHandler.getInstance", side_effect=OSError("boom")):
      with self.assertRaisesRegex(OSError, "boom"):
        HomeServer()
    self.assertIsNone(HomeServer._instance)
