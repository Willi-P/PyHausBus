"""Thread-safe in-memory device store backed by the JSON cache file."""
import logging
import threading
from typing import Iterable

from pyhausbus.DeviceCache import CachedDevice, load_cache_file, save_cache_file

LOGGER = logging.getLogger("pyhausbus")


class DeviceStore:
  def __init__(self):
    self._lock = threading.Lock()        # guards the dicts below
    self._file_lock = threading.Lock()   # serialises snapshot + file write
    self._devices: dict[int, CachedDevice] = {}
    self._from_file: set[int] = set()
    self._generations: dict[int, int] = {}
    self.path: str | None = None

  def load(self, path: str) -> int:
    loaded = load_cache_file(path)
    added = 0
    with self._lock:
      for device_id, entry in loaded.items():
        if device_id not in self._devices:
          self._devices[device_id] = entry
          self._from_file.add(device_id)
          added += 1
      self.path = path
    self.save()
    return added

  def get(self, device_id: int) -> CachedDevice | None:
    with self._lock:
      return self._devices.get(device_id)

  def snapshot(self) -> dict[int, CachedDevice]:
    with self._lock:
      return dict(self._devices)

  def is_from_file(self, device_id: int) -> bool:
    with self._lock:
      return device_id in self._from_file

  def generation(self, device_id: int) -> int:
    with self._lock:
      return self._generations.get(device_id, 0)

  def commit(self, entry: CachedDevice, expected_generation: int) -> bool:
    with self._lock:
      if self._generations.get(entry.device_id, 0) != expected_generation:
        return False
      self._devices[entry.device_id] = entry
      self._from_file.discard(entry.device_id)
    self.save()
    return True

  def discard(self, device_ids: Iterable[int]) -> None:
    with self._lock:
      for device_id in device_ids:
        self._devices.pop(device_id, None)
        self._from_file.discard(device_id)
    self.save()

  def forget(self, device_id: int) -> None:
    with self._lock:
      self._devices.pop(device_id, None)
      self._from_file.discard(device_id)
      self._generations[device_id] = self._generations.get(device_id, 0) + 1
    self.save()

  def save(self) -> bool:
    # The file lock spans snapshot and write, so an older snapshot can never
    # overwrite a newer one (a forget cannot be undone by a racing commit).
    with self._file_lock:
      with self._lock:
        path = self.path
        devices = dict(self._devices)
      if path is None:
        return True
      try:
        save_cache_file(path, devices)
      except OSError as err:
        LOGGER.error("Could not write device cache %s: %s", path, err)
        return False
      return True
