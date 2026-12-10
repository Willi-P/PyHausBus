import threading

import pyhausbus.HausBusUtils as HausBusUtils
from pyhausbus.BusHandler import BusHandler
from pyhausbus.HausBusCommand import HausBusCommand
from pyhausbus.Templates import Templates
from pyhausbus.UdpReceiveWorker import UdpReceiveWorker
from pyhausbus.de.hausbus.homeassistant.proxy.Controller import Controller
from pyhausbus.de.hausbus.homeassistant.proxy.controller.params.EFirmwareId import EFirmwareId
from pyhausbus.de.hausbus.homeassistant.proxy.controller.params.EIndex import EIndex
from tests.support import BusTestCase, RecordingListener, parse_packet


class InfraTest(BusTestCase):
    def test_command_reaches_fake_network(self):
        Controller.create(0x1234, 1).getModuleId(EIndex.RUNNING)
        self.flush()
        self.assertEqual(self.net.requests_for(0x1234), [2])
        self.assertEqual(self.net.sent[0].targets, ["192.168.1.255"])

    def test_parse_packet_roundtrip(self):
        cmd = HausBusCommand(HausBusUtils.getObjectId(0x1234, 0, 1), 5, "getConfiguration"); cmd.addByte(0); cmd._createBytes()
        sender, receiver, fn, _ = parse_packet(BusHandler.getInstance().prepareForUDP(cmd.bytes))
        self.assertEqual((HausBusUtils.getDeviceId(receiver), fn), (0x1234, 5))
        self.assertEqual(sender, HausBusUtils.HOMESERVER_OBJECT_ID)

    def test_no_receive_worker_when_autostart_disabled(self):
        self.assertNotIsInstance(BusHandler.getInstance()._receive_worker, UdpReceiveWorker)

    def test_fake_clock_wait_runs_hooks_and_advances(self):
        ev = threading.Event(); self.clock.add_tick_hook(lambda: self.clock.monotonic() >= 1.0 and ev.set())
        start = self.clock.monotonic()
        self.assertTrue(self.clock.wait(ev, 3.0))
        self.assertAlmostEqual(self.clock.monotonic() - start, 1.0, delta=0.001)
        self.assertFalse(self.clock.wait(threading.Event(), 2.0))

    def test_templates_wait_until_loaded(self):
        self.assertTrue(Templates.get_instance().wait_until_loaded(timeout=10))
        self.assertIsNotNone(Templates.get_instance().getModuleName(EFirmwareId.HBC, 0x18))

    def test_recording_listener_records_violation_under_lock(self):
        lock = threading.Lock()
        listener = RecordingListener(lock)
        listener.newDeviceDetected(1, "x", None, None, [])
        self.assertEqual(listener.violations, [])
        with lock:
            listener.newDeviceDetected(2, "x", None, None, [])
        self.assertEqual(len(listener.violations), 1)
        listener.violations.clear()  # expected here; keep tearDown check green
