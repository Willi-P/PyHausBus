import importlib

from pyhausbus.ABusFeature import ABusFeature
from pyhausbus.BusHandler import BusHandler
from pyhausbus.Clock import get_clock
from pyhausbus.DeviceCache import CachedDevice
from pyhausbus.DeviceStore import DeviceStore
from pyhausbus.HausBusUtils import HOMESERVER_DEVICE_ID
from pyhausbus.HausBusUtils import LOGGER
import pyhausbus.HausBusUtils as HausBusUtils
from pyhausbus.IBusDataListener import IBusDataListener
from pyhausbus.IBusDeviceListener import IBusDeviceListener
from pyhausbus.ObjectId import ObjectId
from pyhausbus.Refresher import DeviceRefresher
from pyhausbus.ResultWorker import ResultWorker
from pyhausbus.Templates import Templates
from pyhausbus.de.hausbus.homeassistant.proxy.Controller import Controller
import pyhausbus.de.hausbus.homeassistant.proxy.ProxyFactory as ProxyFactory
from pyhausbus.de.hausbus.homeassistant.proxy.controller.data.Configuration import Configuration
from pyhausbus.de.hausbus.homeassistant.proxy.controller.data.EvStarted import EvStarted
from pyhausbus.de.hausbus.homeassistant.proxy.controller.data.ModuleId import ModuleId
from pyhausbus.de.hausbus.homeassistant.proxy.controller.data.RemoteObjects import  RemoteObjects
from pyhausbus.de.hausbus.homeassistant.proxy.controller.params.EIndex import EIndex
import threading
from pyhausbus.de.hausbus.homeassistant.proxy.controller.params.MGroupMask import MGroupMask

_module_cache = {}
_class_cache = {}


class HomeServer(IBusDataListener):
    _instance = None
    _lock = threading.Lock()

    def __new__(cls, *args, **kwargs):
        with cls._lock:
            if not cls._instance:
                cls._instance = super().__new__(cls, *args, **kwargs)
                cls._instance._initialized = False
        return cls._instance

    def __init__(self):
        if self._initialized:
            return

        # Set up front, before anything below can fail: shutdown() inspects
        # these attributes, and it is called from the except block below on
        # any failure - including one raised before they would otherwise be
        # assigned (e.g. BusHandler.getInstance() or wait_until_ready()
        # failing). Without this, shutdown() itself raises AttributeError
        # and masks the real OSError/TimeoutError that callers handle.
        self.bushandler = None
        self.device_listeners: list = []
        self._verify_timer = None
        self._store: DeviceStore | None = None
        self._refresher: DeviceRefresher | None = None
        self._receivedSomething = False

        try:
            LOGGER.debug("init homeserver")
            Templates.get_instance()
            self.bushandler = BusHandler.getInstance()
            self.bushandler.wait_until_ready()
            # store and refresher exist before this object is registered as bus
            # listener, so busDataReceived never sees them half-built
            self._store = DeviceStore()
            self._refresher = DeviceRefresher(
                self._store, get_clock(),
                on_refreshed=self._on_refreshed,
                on_exhausted=self._on_exhausted,
                on_alive=self._on_alive)
            if BusHandler.autostart_threads:
                self._refresher.start()
            self.bushandler.addBusEventListener(ResultWorker())
            self.bushandler.addBusEventListener(self)

            # Ping senden; Warnung, falls der Bus schweigt (blockiert nicht)
            self.verifyCommunication()
        except Exception:
            try:
                self.shutdown()
            finally:
                HomeServer._instance = None
                self._initialized = False
            raise

        self._initialized = True

    def verifyCommunication(self, timeout: float = 10.0) -> None:
        """Send a ping and return immediately.

        If nothing has been received from the bus after `timeout` seconds, a
        warning is logged (daemon timer, cancelled in shutdown()).
        """
        self._cancel_verify_timer()
        self._receivedSomething = False
        Controller(0).ping()

        timer = threading.Timer(timeout, self._warn_if_silent, args=(timeout,))
        timer.daemon = True
        self._verify_timer = timer
        timer.start()

    def _warn_if_silent(self, timeout: float) -> None:
        if not self._receivedSomething:
            LOGGER.warning(
                "No response received on the Hausbus network within %s seconds. "
                "If running in a container, make sure it uses 'network_mode: host' "
                "and that UDP port 5855 is reachable.",
                timeout,
            )

    def _cancel_verify_timer(self) -> None:
        timer = getattr(self, "_verify_timer", None)
        if timer is not None:
            timer.cancel()
            self._verify_timer = None

    def load_cache(self, path: str) -> None:
        """Merge the cache file into the store (file access: never call in the event loop)."""
        self._store.load(path)

    def _on_refreshed(self, device_id: int, entry: CachedDevice, generation: int) -> None:
        LOGGER.debug(f"device {device_id} refreshed (generation {generation})")

    def _on_exhausted(self, device_id: int) -> None:
        LOGGER.debug(f"device {device_id} exhausted its refresh attempts")

    def _on_alive(self, device_id: int) -> None:
        LOGGER.debug(f"device {device_id} is alive again")

    def searchDevices(self):
        self.bushandler.setDiscoveryActive(True)
        controller = Controller(0)
        groupMask = MGroupMask(0)
        groupMask.setGruppe1(True)
        groupMask.setGruppe2(True)
        groupMask.setGruppe3(True)
        controller.getModuleId(EIndex.RUNNING, groupMask)
        get_clock().sleep(1)
        groupMask = MGroupMask(0)
        groupMask.setGruppe4(True)
        groupMask.setGruppe5(True)
        groupMask.setGruppe6(True)
        controller.getModuleId(EIndex.RUNNING, groupMask)
        get_clock().sleep(1)
        groupMask = MGroupMask(0)
        groupMask.setGruppe7(True)
        groupMask.setGruppe8(True)
        controller.getModuleId(EIndex.RUNNING, groupMask)

    def shutdown(self):
      """Stop all background threads and release network resources."""

      LOGGER.debug("shutting down homeserver")

      refresher_failed = False

      try:
        self._cancel_verify_timer()
        if self._refresher is not None:
          refresher_failed = not self._refresher.stop()

        if self.bushandler is not None:
            self.bushandler.shutdown()

      finally:
        self.device_listeners.clear()
        self.bushandler = None
        HomeServer._instance = None
        self._initialized = False

      if refresher_failed:
        raise RuntimeError("Refresher failed to stop")

    def addBusEventListener(self, listener: IBusDataListener):
        self.bushandler.addBusEventListener(listener)

    def removeBusEventListener(self, listener: IBusDataListener):
        self.bushandler.removeBusEventListener(listener)

    def addBusDeviceListener(self, listener: IBusDeviceListener):
        if not listener in self.device_listeners:
          self.device_listeners.append(listener)

    def removeBusDeviceListener(self, listener: IBusDeviceListener):
        if listener in self.device_listeners:
          self.device_listeners.remove(listener)

    def is_any_device_found(self) -> bool:
        return self._receivedSomething

    def is_internal_device(self, deviceId:int) -> bool:
        # if deviceId in [110, 503, 1000, 1541, 3422, 4000, 4001, 4002, 4003, 4004, 4005, 4009, 4096, 5068, 8192, 8270, 11581, 12223, 12622, 13976, 14896, 18343, 19075, 20043, 21336, 22909, 24261, 25661, 25874, 28900, 3423, 4006, 4008]:
        #   return True
        return deviceId in {HOMESERVER_DEVICE_ID, 9999, 12222}

    def get_configuration_from_cache(self, device_id: int) -> Configuration | None:
        """Pure lookup in the store, never bus traffic."""
        entry = self._store.get(device_id)
        return entry.to_configuration() if entry is not None else None

    def get_module_id_from_cache(self, device_id: int) -> ModuleId | None:
        """Pure lookup in the store, never bus traffic."""
        entry = self._store.get(device_id)
        return entry.to_module_id() if entry is not None else None

    def get_model(self, device_id: int) -> str | None:
        entry = self._store.get(device_id)
        if entry is None:
            return None
        templates = Templates.get_instance()
        templates.wait_until_loaded()
        firmware_id = entry.to_module_id().getFirmwareId()
        model = templates.getModuleName(firmware_id, entry.fcke)

        LOGGER.debug(f"device_id {device_id} fcke {entry.fcke} firmwareId {firmware_id} is model {model}")
        return model

    def busDataReceived(self, busDataMessage):
        """UDP thread: hands answers to the refresher and schedules refreshes.

        Never reads or writes files and never sends.
        """
        device_id = ObjectId(busDataMessage.getSenderObjectId()).getDeviceId()

        if self.is_internal_device(device_id):
          return

        refresher = self._refresher
        if refresher is None:
          return

        self._receivedSomething = True

        data = busDataMessage.getData()
        if isinstance(data, (ModuleId, Configuration, RemoteObjects)):
            refresher.offer_response(device_id, data)

        refresher.notify_telegram(device_id, ev_started=isinstance(data, EvStarted))

    def getHomeassistantChannels(self, device_id: int, remoteObjects: RemoteObjects) -> list[ABusFeature]:
        templates = Templates.get_instance()
        templates.wait_until_loaded()

        entry = self._store.get(device_id)
        if entry is None:
            LOGGER.debug(f"no complete cache entry for device {device_id}, no channels")
            return []

        firmware_id = entry.to_module_id().getFirmwareId()
        fcke = entry.fcke
        instances: list[ABusFeature] = self.getDeviceInstances(device_id, remoteObjects)

        for instance in instances:
            instanceObjectId = ObjectId(instance.getObjectId())
            name = templates.get_feature_name_from_template(
                firmware_id,
                fcke,
                instanceObjectId.getClassId(),
                instanceObjectId.getInstanceId(),
            )

            #ungewünschte wegfiltern
            if name in ["LogicalButton 2", "Schalter 210"]:
              continue

            LOGGER.debug(
                "name for firmwareId %s, fcke: %s, classId %s, instanceId %s is %s",
                firmware_id,
                fcke,
                instanceObjectId.getClassId(),
                instanceObjectId.getInstanceId(),
                name,
            )

            if name is None:
                # fixed lookup table
                className = ProxyFactory.getBusClassNameForClass(
                    instanceObjectId.getClassId()
                ).rsplit(".", 1)[-1]
                name = f"{className} {instanceObjectId.getInstanceId()}"
                LOGGER.debug("generic name %s", name)

            instance.setName(name)

        return instances

    def getDeviceInstances(self, device_id: int, remoteObjects: RemoteObjects) -> list[ABusFeature]:
        Templates.get_instance().wait_until_loaded()

        objectList = remoteObjects.getObjectList()
        result = []
        # only complete (instanceId, classId) pairs; a trailing odd byte is ignored
        for i in range(0, len(objectList) - 1, 2):
            instanceId = objectList[i]
            classId = objectList[i + 1]
            # fixed lookup table
            className = ProxyFactory.getBusClassNameForClass(classId)
            objectId = HausBusUtils.getObjectId(device_id, classId, instanceId)

            try:
                class_name = className.rsplit(".", 1)[-1]

                full_module_path = className

                # Modul aus Cache
                if full_module_path in _module_cache:
                    module = _module_cache[full_module_path]
                else:
                    module = importlib.import_module(full_module_path)
                _module_cache[full_module_path] = module

                # Klasse aus Cache
                key = (full_module_path, class_name)
                if key in _class_cache:
                    cls = _class_cache[key]
                else:
                    cls = getattr(module, class_name)
                _class_cache[key] = cls

                obj = cls(objectId)
                result.append(obj)

            except Exception as err:
                LOGGER.error(err, exc_info=True, stack_info=True)

        return result
