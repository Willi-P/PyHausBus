from unittest import mock

import pyhausbus.BusHandler as bus_module
from pyhausbus.BusHandler import BusHandler
from pyhausbus.HausBusUtils import HOMESERVER_OBJECT_ID, getObjectId
from pyhausbus.HomeServer import HomeServer
from tests.support import BusTestCase

TWO_INTERFACES = {
  "eth0": [{"addr": "192.168.1.10", "netmask": "255.255.255.0", "broadcast": "192.168.1.255"}],
  "eth1": [{"addr": "10.0.0.5", "netmask": "255.255.255.0", "broadcast": "10.0.0.255"}],
}


class BroadcastTest(BusTestCase):
  def _use_interfaces(self, interfaces: dict) -> None:
    fake = mock.MagicMock()
    fake.AF_INET = 2
    fake.interfaces.return_value = list(interfaces)
    fake.ifaddresses.side_effect = lambda name: {2: interfaces[name]} if interfaces[name] else {}
    patcher = mock.patch.object(bus_module, "netifaces", fake)
    patcher.start()
    self.addCleanup(patcher.stop)

  def _bus(self) -> BusHandler:
    self._use_interfaces(TWO_INTERFACES)
    return BusHandler.getInstance()

  def _telegram(self, bus, sender_ip, device_id=0x10):
    bus.busDataReceived(getObjectId(device_id, 0, 1), HOMESERVER_OBJECT_ID, 202,
                        bytearray([0]), "#UDP#", False, sender_ip)

  def test_sends_to_all_until_learned(self):
    bus = self._bus()
    self.assertEqual(bus._current_targets(), ["192.168.1.255", "10.0.0.255"])

  def test_learns_from_any_telegram(self):
    bus = self._bus()
    self._telegram(bus, "10.0.0.77")
    self.assertEqual(bus._current_targets(), ["10.0.0.255"])

  def test_ignores_own_ip_and_internal_devices(self):
    bus = self._bus()
    self._telegram(bus, "192.168.1.10")
    for device_id in (9998, 9999, 12222):
      self._telegram(bus, "10.0.0.77", device_id)
    self.assertEqual(bus._current_targets(), ["192.168.1.255", "10.0.0.255"])

  def test_fixed_ip_is_never_overwritten(self):
    bus = self._bus()
    bus.setBroadcastIp("172.30.0.255")
    self._telegram(bus, "10.0.0.77")
    HomeServer().searchDevices()
    self.assertEqual(bus._current_targets(), ["172.30.0.255"])

  def test_no_interfaces_raises_oserror(self):
    self._use_interfaces({"lo": []})
    with self.assertLogs("pyhausbus", "ERROR"), self.assertRaises(OSError):
      HomeServer()
    self.assertIsNone(HomeServer._instance)

  def test_fixed_ip_without_interfaces_is_enough(self):
    self._use_interfaces({"lo": []})
    with self.assertLogs("pyhausbus", "ERROR"):  # interface error is still reported
      BusHandler.getInstance().setBroadcastIp("172.30.0.255")
      HomeServer()
    self.assertEqual(BusHandler.getInstance()._current_targets(), ["172.30.0.255"])

  def test_race_fixed_ip_wins_over_learning(self):
    bus = self._bus()
    original = bus_module.getDeviceId

    def set_fixed_after_check(device_id):  # runs inside learning, after the fixed check
      bus.setBroadcastIp("172.30.0.255")
      return original(device_id)

    with mock.patch.object(bus_module, "getDeviceId", set_fixed_after_check):
      bus._learn_broadcast(getObjectId(0x10, 0, 1), "10.0.0.77")
    self.assertEqual(bus._current_targets(), ["172.30.0.255"])

  def test_foreign_network_leaves_targets_unchanged(self):
    bus = self._bus()
    self._telegram(bus, "8.8.8.8")
    self.assertEqual(bus._current_targets(), ["192.168.1.255", "10.0.0.255"])

  def test_switching_learned_network(self):
    bus = self._bus()
    self._telegram(bus, "10.0.0.77")
    with self.assertLogs("pyhausbus", "INFO"):
      self._telegram(bus, "192.168.1.50")
    self.assertEqual(bus._current_targets(), ["192.168.1.255"])

  def test_shutdown_after_oserror_allows_retry(self):
    self._use_interfaces({"lo": []})
    with self.assertLogs("pyhausbus", "ERROR"), self.assertRaises(OSError):
      HomeServer()
    self.assertIsNone(BusHandler._singleInstance)
    self._use_interfaces(TWO_INTERFACES)
    HomeServer()
    self.assertEqual(BusHandler.getInstance()._current_targets(), ["192.168.1.255", "10.0.0.255"])

  def test_send_without_target_warns_once(self):
    self._use_interfaces({"lo": []})
    with self.assertLogs("pyhausbus", "ERROR"):
      bus = BusHandler.getInstance()
    with mock.patch.object(BusHandler, "_transmit") as transmit, \
        self.assertLogs("pyhausbus", "WARNING") as cm:
      bus._send_now(bytearray(b"x"))
      bus._send_now(bytearray(b"x"))
    transmit.assert_not_called()
    self.assertEqual(len([m for m in cm.output if "no broadcast target" in m]), 1)
