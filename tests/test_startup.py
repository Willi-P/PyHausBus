import time

from pyhausbus.BusHandler import BusHandler
from pyhausbus.HausBusUtils import HOMESERVER_OBJECT_ID, getObjectId
from pyhausbus.HomeServer import HomeServer
from tests.support import BusTestCase, CountingListener, SelfRemovingListener


class StartupTest(BusTestCase):
    def test_homeserver_starts_without_answer(self):
        t0 = time.perf_counter()
        hs = HomeServer()
        self.assertLess(time.perf_counter() - t0, 1.0)
        self.flush()
        self.assertEqual(self.net.requests_for(0), [127])  # ping
        self.assertFalse(hs.is_any_device_found())

    def test_silent_bus_logs_hint(self):
        hs = HomeServer()
        with self.assertLogs("pyhausbus", "WARNING") as cm:
            hs.verifyCommunication(timeout=0.05)
            time.sleep(0.3)
        self.assertTrue(any("network_mode: host" in m for m in cm.output))

    def test_remove_unknown_listeners_is_tolerated(self):
        hs = HomeServer()
        bus = BusHandler.getInstance()
        other = CountingListener()
        hs.addBusEventListener(other)
        device_listener = object()
        hs.addBusDeviceListener(device_listener)
        hs.removeBusEventListener(object())
        hs.removeBusDeviceListener(object())
        self.assertIn(other, bus.listeners)
        self.assertEqual(hs.device_listeners, [device_listener])
        hs.removeBusEventListener(other)
        self.assertNotIn(other, bus.listeners)

    def test_listener_removing_itself_during_dispatch(self):
        bus = BusHandler.getInstance()
        first, second = SelfRemovingListener(bus), CountingListener()
        bus.addBusEventListener(first)
        bus.addBusEventListener(second)
        bus.busDataReceived(getObjectId(0x10, 0, 1), HOMESERVER_OBJECT_ID, 202,
                            bytearray([0]), "#UDP#", False)  # EvStarted
        self.assertEqual(second.calls, 1)  # no skipped listener, no RuntimeError
