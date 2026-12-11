import importlib, sys
import socket
import threading
import time
import traceback
import netifaces

from pyhausbus.BusDataMessage import BusDataMessage
from pyhausbus.HausBusUtils import *
import pyhausbus.HausBusUtils as HausBusUtils
from pyhausbus.IBusDataListener import IBusDataListener
from pyhausbus.SendQueue import SendQueue, priority
from pyhausbus.UdpReceiveWorker import UdpReceiveWorker
from pyhausbus.de.hausbus.homeassistant.proxy import ProxyFactory
from ipaddress import IPv4Network, IPv4Address


RS485_GATEWAY = "#RS485#"
EVENTS_START = 200
RESULT_START = 128


class _NoWorker:
  """Null object used instead of the UdpReceiveWorker when autostart_threads is False."""

  def wait_until_ready(self, timeout: float = 5) -> None:
    pass

  def stop(self) -> None:
    pass


class BusHandler:

  _singleInstance = None
  sock:None
  listeners = []
  _module_cache = {}
  _receive_worker = None
  _fixed_ip: str | None = None
  _learned_ip: str | None = None
  _warned_no_target: bool = False
  autostart_threads: bool = True
  priority = staticmethod(priority)

  @staticmethod
  def getInstance():
    if BusHandler._singleInstance is None:
      BusHandler._singleInstance = BusHandler()
    return BusHandler._singleInstance

  def __init__(self):
    if BusHandler._singleInstance is None:
      self.broadcastTargets = []
      self.broadcastIps = []
      self.localIps = set()
      
      self.sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
      self.sock.setsockopt(socket.SOL_SOCKET, socket.SO_BROADCAST, 1)
      self._send_queue = SendQueue(self._send_now)
      if BusHandler.autostart_threads:
        self._receive_worker = UdpReceiveWorker(self.busDataReceived)
        self._receive_worker.startWorker()
        self._send_queue.start()
      else:
        self._receive_worker = _NoWorker()
      self._getBroadcastIp()

  def wait_until_ready(self, timeout: float = 5) -> None:
    self._receive_worker.wait_until_ready(timeout)
    
  def shutdown(self):
    """Stop the receive worker and send thread, close the send socket, clear listeners.

    Resets the singleton so a later BusHandler.getInstance() call builds
    a fresh instance (new socket, new receive worker) instead of reusing
    this shut-down one. Safe to call more than once.
    """
    LOGGER.debug("shutting down BusHandler")
    if self._receive_worker is not None:
      self._receive_worker.stop()
    self._send_queue.stop()
    if self.sock is not None:
      try:
        self.sock.close()
      except OSError:
        pass
    self.listeners.clear()
    BusHandler._singleInstance = None

  def fast_import(self, module_name: str):
    if module_name in self._module_cache:
        return self._module_cache[module_name]

    module = importlib.import_module(module_name)
    self._module_cache[module_name] = module
    return module

  @property
  def broadcastIp(self) -> str | None:
    """Fixed address if set, else the learned one (compatibility view)."""
    return self._fixed_ip or self._learned_ip

  @broadcastIp.setter
  def broadcastIp(self, ip: str) -> None:
    self.setBroadcastIp(ip)

  def setBroadcastIp(self, fixedBroadcastIp: str) -> None:
    """Set a fixed broadcast address. It lives in its own attribute, so learning
    (receive thread) can never overwrite it, not even in a race."""
    LOGGER.debug(f"new fixed broadcastIp = {fixedBroadcastIp}")
    self._fixed_ip = fixedBroadcastIp

  def has_send_targets(self) -> bool:
    return bool(self._fixed_ip) or bool(self.broadcastIps)

  def _getBroadcastIp(self):
    """Collect broadcast addresses of all local interfaces."""

    self.broadcastIps = []
    self.broadcastTargets = []
    self.localIps = set()

    try:
        for iface in netifaces.interfaces():
            addresses = netifaces.ifaddresses(iface)

            for address in addresses.get(netifaces.AF_INET, []):
                ip_addr = address.get("addr")
                netmask = address.get("netmask")
                broadcast = address.get("broadcast")

                if not ip_addr or not netmask or not broadcast:
                    continue

                network = IPv4Network(
                    f"{ip_addr}/{netmask}",
                    strict=False,
                )

                self.localIps.add(ip_addr)
                self.broadcastTargets.append(
                    {
                        "network": network,
                        "broadcast": broadcast,
                    }
                )

                self.broadcastIps.append(broadcast)

        # Duplikate entfernen
        self.broadcastIps = list(dict.fromkeys(self.broadcastIps))

        if not self.broadcastIps:
            LOGGER.error("no network interface with a broadcast address found")

        LOGGER.debug(
            "broadcastTargets = %s",
            self.broadcastTargets,
        )

        LOGGER.debug(
            "broadcastIps = %s",
            self.broadcastIps,
        )

    except Exception as err:
        LOGGER.warning(
            "Could not determine broadcast addresses: %s",
            err,
        )

  def _learn_broadcast(self, senderObjectId, sender_ip) -> None:
    """Learn the broadcast address of the network a foreign device answered from."""
    if self._fixed_ip or not sender_ip or sender_ip in self.localIps:
      return
    if getDeviceId(senderObjectId) in INTERNAL_DEVICE_IDS:
      return
    try:
      sender_address = IPv4Address(sender_ip)
    except ValueError:
      LOGGER.debug("Invalid sender IP: %s", sender_ip)
      return
    for target in self.broadcastTargets:
      if sender_address in target["network"]:
        broadcast = target["broadcast"]
        if self._learned_ip is None:
          LOGGER.debug("broadcastIp learned: %s", broadcast)
        elif broadcast != self._learned_ip:
          LOGGER.info("broadcastIp changed from %s to %s", self._learned_ip, broadcast)
        self._learned_ip = broadcast
        return

  def busDataReceived(self, senderObjectId, receiverObjectId, functionId, functionData, gateway, corrupted:bool, sender_ip=None):
    # Es kann entweder eine Antwort oder Event des Senders sein oder ein Aufruf auf dem Empfänger
    featureClassId = 0
    identifierId = 0
    if (functionId < RESULT_START):
      featureClassId = getClassId(receiverObjectId)
      identifierId = receiverObjectId
    else:
      featureClassId = getClassId(senderObjectId)
      identifierId = senderObjectId
    
    self._learn_broadcast(senderObjectId, sender_ip)

    # fixed lookup table
    className = ProxyFactory.getBusClassNameFor(featureClassId, functionId)
    LOGGER.debug("classId = " + str(featureClassId) + ", functionId = " + str(functionId) + ", className = " + str(className))

    try:
      module_name, class_name = className.rsplit(".", 1)
      module = self.fast_import(className)
      cls = getattr(module, class_name)
      method = getattr(cls, "_fromBytes")
      offset = [0]
      newObject = method(functionData, offset)

      add = ""
      if (corrupted):
        add = " (corrupted) "

      message = gateway + " COMMAND IN " + add + " from " + str(getDeviceId(senderObjectId)) + " to " + str(getDeviceId(receiverObjectId)) + ": " + str(newObject) + ", Sender: " + formatObjectId(senderObjectId) + ", Receiver: " + str(formatObjectId(receiverObjectId))
      LOGGER.debug(message)

      if (not corrupted):
        newMessage = BusDataMessage(senderObjectId, receiverObjectId, newObject)
        LOGGER.debug("got: " + str(newObject) + " from " + str(senderObjectId) + " to " + str(receiverObjectId))
        for actListener in list(self.listeners):
          actListener.busDataReceived(newMessage)
    except (Exception, RuntimeError, TypeError, NameError, OSError) as err:
        LOGGER.error(err, exc_info=True, stack_info=True)

  def sendData(self, data:bytearray, debug:str):
    """Enqueue the packet (priority and sent hook from the caller's context) and return at once."""
    udpData:bytearray = self.prepareForUDP(data)
    LOGGER.debug(UdpReceiveWorker.UDP_GATEWAY + " COMMAND OUT " + debug)
    self._send_queue.put(udpData, debug)

  def _current_targets(self) -> list[str]:
    """Destination addresses, decided when the packet actually leaves the queue.

    Order: fixed address, learned address, all interface broadcasts. Once an
    address is learned, everything (searchDevices included) goes only to that network.
    """
    fixed, learned = self._fixed_ip, self._learned_ip
    if fixed:
      return [fixed]
    if learned:
      return [learned]
    return list(self.broadcastIps)

  def _send_now(self, udpData:bytearray) -> None:
    targets = self._current_targets()
    if not targets:
      if not self._warned_no_target:
        self._warned_no_target = True
        LOGGER.warning("no broadcast target available, dropping outgoing telegrams")
      return
    LOGGER.debug(UdpReceiveWorker.UDP_GATEWAY + " DATA OUT " + HausBusUtils.formatBytes(udpData)+" // "+str(targets))
    self._transmit(udpData, targets)

  def _transmit(self, udpData:bytearray, targets:list[str]) -> None:
    try:
      for target in targets:
        self.sock.sendto(udpData, (target, UDP_PORT))
    except socket.error as e:
      LOGGER.error(e, exc_info=True, stack_info=True)

  def prepareForUDP(self, data:bytearray) -> bytearray:
    result = bytearray(len(data) + 2)
    result[0] = 0xef
    result[1] = 0xef
    result[2:] = data[:]
    return result

  def addBusEventListener(self, listener:IBusDataListener):
    if not listener in self.listeners:
      self.listeners.append(listener)

  def removeBusEventListener(self, listener:IBusDataListener):
    if listener in self.listeners:
      self.listeners.remove(listener)
