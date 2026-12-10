"""JSON cache format for passively discovered devices (no pickle)."""
import json
import logging
import os
from dataclasses import dataclass

from pyhausbus.de.hausbus.homeassistant.proxy.controller.data.Configuration import Configuration
from pyhausbus.de.hausbus.homeassistant.proxy.controller.data.ModuleId import ModuleId
from pyhausbus.de.hausbus.homeassistant.proxy.controller.data.RemoteObjects import RemoteObjects
from pyhausbus.de.hausbus.homeassistant.proxy.controller.params.EFirmwareId import EFirmwareId
from pyhausbus.de.hausbus.homeassistant.proxy.controller.params.ESlotType import ESlotType
from pyhausbus.de.hausbus.homeassistant.proxy.controller.params.MLogicalButtonMask import MLogicalButtonMask

LOGGER = logging.getLogger("pyhausbus")

CACHE_FORMAT_VERSION = 1
MAX_NAME_LENGTH = 64

_FIELDS = frozenset((
  "device_id", "name", "size", "major_release", "minor_release", "firmware_id",
  "fcke", "startup_delay", "object_list", "last_seen"))


@dataclass(frozen=True)
class CachedDevice:
  device_id: int
  name: str
  size: int
  major_release: int
  minor_release: int
  firmware_id: str
  fcke: int
  startup_delay: int
  object_list: tuple[int, ...]
  last_seen: float

  @staticmethod
  def from_parts(device_id: int, module_id: ModuleId, configuration: Configuration,
                 remote_objects: RemoteObjects, last_seen: float) -> "CachedDevice":
    raw = list(remote_objects.getObjectList())
    if len(raw) % 2:
      raw = raw[:-1]
    return CachedDevice(
      device_id, module_id.getName(), module_id.getSize(), module_id.getMajorRelease(),
      module_id.getMinorRelease(), module_id.getFirmwareId().name, configuration.getFCKE(),
      configuration.getStartupDelay(), tuple(raw), last_seen)

  def to_module_id(self) -> ModuleId:
    return ModuleId(self.name, self.size, self.major_release, self.minor_release,
                    EFirmwareId.__members__[self.firmware_id])

  def to_configuration(self) -> Configuration:
    return Configuration(
      self.startup_delay, MLogicalButtonMask(0), self.device_id, 0,
      *([ESlotType.UNUSED] * 8), 0, 0, 0, self.fcke)

  def to_remote_objects(self) -> RemoteObjects:
    return RemoteObjects(bytearray(self.object_list))


def _is_int(value, low: int, high: int) -> bool:
  return isinstance(value, int) and not isinstance(value, bool) and low <= value <= high


def _parse_entry(key, raw) -> "CachedDevice | None":
  if not isinstance(raw, dict) or set(raw) != _FIELDS:
    return None
  if not _is_int(raw["device_id"], 0, 65535) or key != str(raw["device_id"]):
    return None
  name = raw["name"]
  if not isinstance(name, str) or len(name) > MAX_NAME_LENGTH:
    return None
  if not _is_int(raw["size"], 0, 2**32 - 1):
    return None
  for field_name in ("major_release", "minor_release", "fcke", "startup_delay"):
    if not _is_int(raw[field_name], 0, 255):
      return None
  firmware_id = raw["firmware_id"]
  if not isinstance(firmware_id, str) or firmware_id not in EFirmwareId.__members__:
    return None
  objects = raw["object_list"]
  if (not isinstance(objects, list) or len(objects) % 2
      or not all(_is_int(b, 0, 255) for b in objects)):
    return None
  last_seen = raw["last_seen"]
  if (not isinstance(last_seen, (int, float)) or isinstance(last_seen, bool)
      or not last_seen >= 0 or last_seen == float("inf")):
    return None
  return CachedDevice(
    raw["device_id"], name, raw["size"], raw["major_release"], raw["minor_release"],
    firmware_id, raw["fcke"], raw["startup_delay"], tuple(objects), last_seen)


def load_cache_file(path: str) -> dict[int, CachedDevice]:
  """Never raises because of content; missing/corrupt file or wrong version give {}."""
  try:
    with open(path, "r", encoding="utf-8") as f:
      data = json.load(f)
  except (OSError, ValueError, RecursionError):
    return {}
  if (not isinstance(data, dict) or data.get("version") != CACHE_FORMAT_VERSION
      or isinstance(data.get("version"), bool) or not isinstance(data.get("devices"), dict)):
    return {}
  result: dict[int, CachedDevice] = {}
  for key, raw in data["devices"].items():
    entry = _parse_entry(key, raw)
    if entry is None:
      LOGGER.warning("Ignoring invalid device cache entry %r in %s", key, path)
      continue
    result[entry.device_id] = entry
  return result


def save_cache_file(path: str, devices: dict[int, CachedDevice]) -> None:
  """Atomic write (tmp + os.replace). May raise OSError."""
  data = {
    "version": CACHE_FORMAT_VERSION,
    "devices": {
      str(device_id): {
        "device_id": e.device_id, "name": e.name, "size": e.size,
        "major_release": e.major_release, "minor_release": e.minor_release,
        "firmware_id": e.firmware_id, "fcke": e.fcke, "startup_delay": e.startup_delay,
        "object_list": list(e.object_list), "last_seen": e.last_seen,
      } for device_id, e in devices.items()
    },
  }
  tmp = path + ".tmp"
  with open(tmp, "w", encoding="utf-8") as f:
    json.dump(data, f)
  os.replace(tmp, path)
