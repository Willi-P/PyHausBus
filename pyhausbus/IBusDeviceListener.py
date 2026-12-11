from abc import ABC, abstractmethod
from pyhausbus.ABusFeature import ABusFeature
from pyhausbus.de.hausbus.homeassistant.proxy.controller.data.ModuleId import ModuleId
from pyhausbus.de.hausbus.homeassistant.proxy.controller.data.Configuration import Configuration

class IBusDeviceListener(ABC):
    """Receives devices from the refresher thread (never under a library lock)."""

    @abstractmethod
    def newDeviceDetected(self,device_id:int, model_type: str, module_id: ModuleId, configuration: Configuration, channels: list[ABusFeature]) -> bool | None:
        """Idempotent; called after every successful refresh and on replay.
        Returning False means "not delivered": the device is offered again on the next refresh or listener
        registration (a failed delivery after a refresh is not retried until EvStarted, reload, forget or restart)."""
        pass

    def deviceRefreshed(self, device_id: int) -> None:
        """The device was read from the bus in this run (follows newDeviceDetected)."""

    def deviceAvailabilityChanged(self, device_id: int, available: bool) -> None:
        """False once all refresh attempts are exhausted, True when the device is heard again."""
