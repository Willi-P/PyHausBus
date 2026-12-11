# pyhausbus

Python based library for accessing haus-bus.de modules. Intended to be used in a Home Assistant integration.

## Passive discovery and cache

`HomeServer` no longer broadcasts a discovery at start. Known devices are kept in a JSON cache and devices announce themselves by sending on the bus. All delivery to listeners happens on one refresher thread, never under a library lock; callbacks may therefore be called from that thread and must not block for long.

```python
server = HomeServer()
server.load_cache("/config/hausbus_devices.json")   # file access: never call in an event loop
server.addBusEventListener(...)                      # IBusDataListener
server.addBusDeviceListener(listener)                # IBusDeviceListener
server.replay_known_devices(listener, allowed_ids)   # cached devices, no packets, no deviceRefreshed
server.refresh_devices(ids)                          # staggered read of devices not yet read in this run
server.forget_device(device_id)                      # drop from store, cache file and refresher (file access)
```

- `load_cache(path)`: merges the cache file (JSON, `version` 1, written atomically) into the store; a broken file is ignored and later replaced by the current store when it is next saved. The path is also where later refreshes are saved.
- `replay_known_devices(listener, allowed_ids)`: delivers every device with a complete cache entry to `listener.newDeviceDetected`. File entries not in `allowed_ids` are discarded and the file is rewritten. `None` means no filter; an empty set discards everything, so pass `None` for an empty registry.
- `refresh_devices(ids)`: reads `ModuleId`, `Configuration` and `RemoteObjects` of each device (3 attempts of 3 s; retry after 30 s, up to 5 rounds, then the device is reported unavailable). A packet from an unavailable device only reports it available again; it is read again after `EvStarted`, after `searchDevices()` or on its first packet after a cool-down of 1 h.
- `forget_device(device_id)`: removes the device completely; it returns only when it sends again.
- `unavailable_device_ids()`: devices currently reported unavailable.

### IBusDeviceListener

- `newDeviceDetected(device_id, model_type, module_id, configuration, channels)`: idempotent; called on replay and after every successful refresh. Return `False` to signal "not delivered" (the device is offered again on the next refresh or listener registration; a failed delivery after a refresh is not retried until `EvStarted`, reload, forget or restart).
- `deviceRefreshed(device_id)`: the device was read from the bus in this run (follows `newDeviceDetected`).
- `deviceAvailabilityChanged(device_id, available)`: `False` when all refresh attempts are exhausted, `True` when the device is heard again or refreshed successfully after exhaustion.

### Send queue and priorities

All packets go through a send queue with a minimum interval of 0.5 s (`MIN_SEND_INTERVAL`). Priorities: `PRIORITY_COMMAND = 1`, `PRIORITY_REFRESH = 2`, `PRIORITY_STATUS = 3`. The default is command; lower priority is selected only with the context manager `pyhausbus.SendQueue.priority(level)` (a `contextvars` variable, so it is per thread/task). `on_sent(callback)` runs a callback when the packet has actually been transmitted.

Timing constants (module `pyhausbus.Refresher`: `REQUEST_ATTEMPTS`, `RESPONSE_TIMEOUT`, `RETRY_DELAY`, `MAX_REFRESH_ATTEMPTS`, `COOLDOWN`) are module constants.

### Network

The library needs UDP broadcast on port 5855; in Docker use host networking (`network_mode: host`). `BusHandler.setBroadcastIp(ip)` sets a fixed broadcast address; without it the broadcast address is learned from received packets or taken from the interfaces (`OSError` if none is found).
