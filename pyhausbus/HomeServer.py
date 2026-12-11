import importlib
from typing import Iterable

from pyhausbus.ABusFeature import ABusFeature
from pyhausbus.BusHandler import BusHandler
from pyhausbus.Clock import get_clock
from pyhausbus.DeviceCache import CachedDevice
from pyhausbus.DeviceStore import DeviceStore
from pyhausbus.HausBusUtils import HOMESERVER_DEVICE_ID, INTERNAL_DEVICE_IDS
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
        # delivery bookkeeping (refresher thread, listener (de)registration, forget_device)
        self._delivery_lock = threading.Lock()
        self._delivered: set[int] = set()
        self._listener_epoch = 0

        try:
            LOGGER.debug("init homeserver")
            Templates.get_instance()
            self.bushandler = BusHandler.getInstance()
            self.bushandler.wait_until_ready()
            if not self.bushandler.has_send_targets():
                raise OSError("no broadcast interface found")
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

    # --- delivery (refresher thread only, never under a lock) -------------------------------

    # Single-listener assumption: _delivered is one global set (not per listener). Any
    # removeBusDeviceListener bumps _listener_epoch and clears it. Every delivery carries the
    # epoch captured together with its targets (under _delivery_lock); a delivery is marked
    # only if that epoch is still current, so a listener removed before or during the
    # delivery never marks devices as delivered for its successor.

    def _deliver(self, device_id: int, entry: CachedDevice, generation: int, refreshed: bool,
                 targets: list[IBusDeviceListener], epoch: int) -> None:
        if self._store.generation(device_id) != generation:
            return  # forgotten since the entry was read
        if not targets:
            return  # stays undelivered until a listener registers
        model = self.get_model(device_id)
        channels = self.getHomeassistantChannels(device_id, entry.to_remote_objects())
        if self._store.generation(device_id) != generation:
            return
        # A forget_device between this check and newDeviceDetected is accepted (spec): the
        # listener may still get this delivery, but it is not marked delivered below.
        module_id = entry.to_module_id()
        configuration = entry.to_configuration()
        accepted = True
        for listener in targets:
            try:
                result = listener.newDeviceDetected(device_id, model, module_id, configuration, channels)
            except Exception:
                LOGGER.exception(f"newDeviceDetected of device {device_id} failed")
                result = False
            if result is False:
                accepted = False
        with self._delivery_lock:
            delivered = (accepted and epoch == self._listener_epoch
                         and self._store.generation(device_id) == generation)
            if delivered:
                self._delivered.add(device_id)
        if delivered and refreshed:
            for listener in targets:
                try:
                    listener.deviceRefreshed(device_id)
                except Exception:
                    LOGGER.exception(f"deviceRefreshed of device {device_id} failed")

    def _report_availability(self, device_id: int, available: bool) -> None:
        with self._delivery_lock:
            targets = list(self.device_listeners)
        for listener in targets:
            try:
                listener.deviceAvailabilityChanged(device_id, available)
            except Exception:
                LOGGER.exception(f"deviceAvailabilityChanged of device {device_id} failed")

    def _on_refreshed(self, device_id: int, entry: CachedDevice, generation: int) -> None:
        # always deliver, even if delivered before (newDeviceDetected is idempotent)
        with self._delivery_lock:
            targets = list(self.device_listeners)
            epoch = self._listener_epoch
        self._deliver(device_id, entry, generation, refreshed=True, targets=targets, epoch=epoch)

    # The refresher calls on_exhausted/on_alive on its own thread outside its locks (on_alive
    # right before on_refreshed after a successful refresh), so they report directly: a job
    # would run after the delivery and break the order "available, then delivered" (R1).
    def _on_exhausted(self, device_id: int) -> None:
        self._report_availability(device_id, False)

    def _on_alive(self, device_id: int) -> None:
        self._report_availability(device_id, True)

    def _listener_current(self, listener: IBusDeviceListener, epoch: int) -> bool:
        with self._delivery_lock:
            return epoch == self._listener_epoch and listener in self.device_listeners

    def _deliver_snapshot(self, listener: IBusDeviceListener, epoch: int, refreshed: bool,
                          wanted) -> None:
        for device_id, entry in sorted(self._store.snapshot().items()):
            with self._delivery_lock:
                if epoch != self._listener_epoch:
                    return  # the listener was removed meanwhile
                if device_id in self._delivered:
                    continue
            if not wanted(device_id):
                continue
            generation = self._store.generation(device_id)
            if self._store.get(device_id) is not entry:
                continue  # replaced or forgotten meanwhile
            self._deliver(device_id, entry, generation, refreshed, [listener], epoch)

    def replay_known_devices(self, listener: IBusDeviceListener, allowed_ids: set[int] | None) -> None:
        """Deliver all devices with a complete entry to listener (urgent refresher job, no
        packets, no deviceRefreshed). File entries not in allowed_ids are discarded first
        and the cache file is rewritten. allowed_ids=None: no filter; allowed_ids=set():
        every file entry is discarded. Devices learned in this run are never discarded. With
        an empty registry (first install) the caller must pass None, not set().
        If listener is removed before the job runs, the job does nothing."""
        with self._delivery_lock:
            epoch = self._listener_epoch

        def job():
            if not self._listener_current(listener, epoch):
                return
            if allowed_ids is not None:
                stale = [i for i in self._store.snapshot()
                         if i not in allowed_ids and self._store.is_from_file(i)]
                if stale:
                    LOGGER.debug(f"discarding cached devices without registry entry: {stale}")
                    self._store.discard(stale)
            self._deliver_snapshot(listener, epoch, refreshed=False, wanted=lambda i: True)

        self._refresher.submit(job)

    def refresh_devices(self, device_ids: Iterable[int]) -> None:
        """Schedule a refresh for every device not yet read in this run (staggered)."""
        self._refresher.request_refresh(device_ids)

    def unavailable_device_ids(self) -> frozenset[int]:
        """Device ids currently reported unavailable to the listeners (read-only snapshot)."""
        return self._refresher.unavailable_ids()

    def forget_device(self, device_id: int) -> None:
        """Remove the device from store, cache file and refresher (file access: executor)."""
        self._store.forget(device_id)  # bumps the generation first
        with self._delivery_lock:
            self._delivered.discard(device_id)
        self._refresher.reset_device(device_id)

    def searchDevices(self):
        self._refresher.rearm_all()  # manual action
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
        with self._delivery_lock:
          if not listener in self.device_listeners:
            self.device_listeners.append(listener)
          epoch = self._listener_epoch
        refresher = self._refresher

        def job():
          # devices read in this run before any listener was there: deliver without re-reading
          if not self._listener_current(listener, epoch):
            return  # removed again before the job ran
          self._deliver_snapshot(
              listener, epoch, refreshed=True,
              wanted=lambda i: refresher.is_read_ok(i) and not self._store.is_from_file(i))

        refresher.submit(job)

    def removeBusDeviceListener(self, listener: IBusDeviceListener):
        with self._delivery_lock:
          if listener not in self.device_listeners:
            return  # tolerant: unknown listener changes nothing
          self.device_listeners.remove(listener)
          self._listener_epoch += 1
          self._delivered.clear()

    def is_any_device_found(self) -> bool:
        return self._receivedSomething

    def is_internal_device(self, deviceId:int) -> bool:
        # if deviceId in [110, 503, 1000, 1541, 3422, 4000, 4001, 4002, 4003, 4004, 4005, 4009, 4096, 5068, 8192, 8270, 11581, 12223, 12622, 13976, 14896, 18343, 19075, 20043, 21336, 22909, 24261, 25661, 25874, 28900, 3423, 4006, 4008]:
        #   return True
        return deviceId in INTERNAL_DEVICE_IDS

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
