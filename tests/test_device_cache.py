import json
import os
import tempfile
import unittest

from pyhausbus.DeviceCache import CachedDevice, load_cache_file, save_cache_file
from pyhausbus.de.hausbus.homeassistant.proxy.controller.data.RemoteObjects import RemoteObjects
from pyhausbus.de.hausbus.homeassistant.proxy.controller.params.EFirmwareId import EFirmwareId
from tests.support import make_device


def valid_raw(device_id=1):
  return {"device_id": device_id, "name": "HBC", "size": 1000, "major_release": 2,
          "minor_release": 7, "firmware_id": "HBC", "fcke": 24, "startup_delay": 1,
          "object_list": [1, 19, 2, 19], "last_seen": 5.0}


class DeviceCacheTest(unittest.TestCase):
  def setUp(self):
    tmp = tempfile.TemporaryDirectory()
    self.addCleanup(tmp.cleanup)
    self.dir = tmp.name
    self.path = os.path.join(self.dir, "c.json")

  def write_raw(self, data):
    with open(self.path, "w", encoding="utf-8") as f:
      f.write(data if isinstance(data, str) else json.dumps(data))

  def test_roundtrip_preserves_entry(self):
    e = CachedDevice(0x1234, "HBC", 1000, 2, 7, "HBC", 0x18, 1, (1, 19, 2, 19), 5.0)
    save_cache_file(self.path, {e.device_id: e})
    self.assertEqual(load_cache_file(self.path), {0x1234: e})

  def test_reconstruction(self):
    e = CachedDevice(0x1234, "HBC", 1000, 2, 7, "HBC", 0x18, 1, (1, 19, 2, 19), 5.0)
    m, c, r = e.to_module_id(), e.to_configuration(), e.to_remote_objects()
    self.assertEqual((m.getName(), m.getFirmwareId(), m.getMajorRelease(), m.getMinorRelease()),
                     ("HBC", EFirmwareId.HBC, 2, 7))
    self.assertEqual((c.getFCKE(), c.getStartupDelay(), c.getDeviceId()), (0x18, 1, 0x1234))
    self.assertEqual(list(r.getObjectList()), [1, 19, 2, 19])

  def test_from_parts_drops_odd_trailing_byte(self):
    d = make_device(5, [(1, 19)])
    e = CachedDevice.from_parts(5, d.module_id, d.configuration,
                                RemoteObjects(bytearray([1, 19, 2])), 1.0)
    self.assertEqual(e.object_list, (1, 19))

  def test_corrupt_json_returns_empty(self):
    self.write_raw("{nope")
    self.assertEqual(load_cache_file(self.path), {})

  def test_missing_file_returns_empty(self):
    self.assertEqual(load_cache_file(self.path), {})

  def test_wrong_version_returns_empty(self):
    self.write_raw({"version": 2, "devices": {"1": valid_raw()}})
    self.assertEqual(load_cache_file(self.path), {})

  def test_invalid_entries_are_dropped_individually(self):
    def mod(**kw):
      raw = valid_raw(2)
      raw.update(kw)
      return raw
    devices = {
      "1": valid_raw(1),
      "2": mod(x=1),
      "3": mod(device_id=True),
      "4": mod(device_id=4, fcke=256),
      "5": mod(device_id=5, firmware_id="NOPE"),
      "6": mod(device_id=6, object_list=[1, 2, 3]),
      "7": mod(device_id=7, object_list=["a", 1]),
      "8": mod(device_id=8, name=123),
      "99": mod(device_id=9),
    }
    self.write_raw({"version": 1, "devices": devices})
    with self.assertLogs("pyhausbus", "WARNING"):
      self.assertEqual(list(load_cache_file(self.path)), [1])

  def test_atomic_write_leaves_no_tmp_and_ignores_stale_tmp(self):
    with open(self.path + ".tmp", "w") as f:
      f.write("garbage")
    self.assertEqual(load_cache_file(self.path), {})
    save_cache_file(self.path, {1: CachedDevice(**valid_raw(1) | {"object_list": (1, 19)})})
    self.assertFalse(os.path.exists(self.path + ".tmp"))
    self.assertEqual(list(load_cache_file(self.path)), [1])

  def test_not_pickle(self):
    save_cache_file(self.path, {})
    with open(self.path, "rb") as f:
      content = f.read()
    self.assertTrue(content.startswith(b"{"))
    self.assertEqual(json.loads(content)["version"], 1)


if __name__ == "__main__":
  unittest.main()
