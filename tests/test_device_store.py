import os
import tempfile
import threading
import unittest
from unittest import mock

from pyhausbus.DeviceCache import CachedDevice, load_cache_file, save_cache_file
from pyhausbus.DeviceStore import DeviceStore


def entry(device_id, last_seen=1.0):
  return CachedDevice(device_id, "HBC", 1000, 2, 7, "HBC", 0x18, 1, (1, 19), last_seen)


class DeviceStoreTest(unittest.TestCase):
  def setUp(self):
    tmp = tempfile.TemporaryDirectory()
    self.addCleanup(tmp.cleanup)
    self.dir = tmp.name
    self.path = os.path.join(self.dir, "c.json")
    self.store = DeviceStore()

  def test_commit_before_load_touches_no_file(self):
    e = entry(1)
    self.assertTrue(self.store.commit(e, self.store.generation(1)))
    self.assertEqual(self.store.get(1), e)
    self.assertEqual(os.listdir(self.dir), [])

  def test_load_merges_without_overwriting(self):
    save_cache_file(self.path, {1: entry(1, 1.0), 2: entry(2)})
    new = entry(1, 9.0)
    self.store.commit(new, 0)
    self.assertEqual(self.store.load(self.path), 1)
    self.assertEqual(self.store.get(1), new)
    self.assertEqual(self.store.get(2), entry(2))
    self.assertTrue(self.store.is_from_file(2))
    self.assertFalse(self.store.is_from_file(1))

  def test_second_load_keeps_memory(self):
    save_cache_file(self.path, {1: entry(1, 1.0)})
    self.store.load(self.path)
    self.store.commit(entry(1, 9.0), 0)
    save_cache_file(self.path, {1: entry(1, 1.0), 3: entry(3)})
    self.assertEqual(self.store.load(self.path), 1)
    self.assertEqual(self.store.get(1), entry(1, 9.0))

  def test_commit_clears_from_file(self):
    save_cache_file(self.path, {1: entry(1)})
    self.store.load(self.path)
    self.assertTrue(self.store.commit(entry(1, 2.0), 0))
    self.assertFalse(self.store.is_from_file(1))

  def test_commit_with_stale_generation_is_rejected(self):
    g = self.store.generation(5)
    self.store.forget(5)
    self.assertFalse(self.store.commit(entry(5), g))
    self.assertIsNone(self.store.get(5))

  def test_forget_and_discard_persist(self):
    self.store.load(self.path)
    for i in (1, 2, 3):
      self.store.commit(entry(i), 0)
    self.assertEqual(set(load_cache_file(self.path)), {1, 2, 3})
    self.store.forget(1)
    self.assertEqual(set(load_cache_file(self.path)), {2, 3})
    self.store.discard([2])
    self.assertEqual(set(load_cache_file(self.path)), {3})

  def test_save_failure_is_logged_and_not_raised(self):
    self.store.load(self.path)
    with mock.patch("pyhausbus.DeviceStore.save_cache_file", side_effect=OSError("denied")):
      with self.assertLogs("pyhausbus", "ERROR") as logs:
        self.assertTrue(self.store.commit(entry(1), self.store.generation(1)))
    self.assertIn(self.path, logs.output[0])
    self.assertEqual(self.store.get(1), entry(1))

  def test_forget_not_undone_by_racing_save(self):
    # a save that already took its snapshot must finish before forget's save runs
    self.store.load(self.path)
    self.store.commit(entry(1), 0)
    in_write = threading.Event()
    release = threading.Event()
    real = save_cache_file

    def slow(path, devices):
      in_write.set()
      release.wait(5)
      real(path, devices)

    with mock.patch("pyhausbus.DeviceStore.save_cache_file", slow):
      t = threading.Thread(target=self.store.save)
      t.start()
      self.assertTrue(in_write.wait(5))
      f = threading.Thread(target=self.store.forget, args=(1,))
      f.start()
      release.set()
      t.join(5)
      f.join(5)
    self.assertEqual(load_cache_file(self.path), {})


if __name__ == "__main__":
  unittest.main()
