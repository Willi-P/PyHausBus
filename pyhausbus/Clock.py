"""Injectable time source so that time dependent code can be tested deterministically."""
import threading
import time


class Clock:
  """The real clock. Tests install a fake one via set_clock()."""

  def monotonic(self) -> float:
    return time.monotonic()

  def sleep(self, seconds: float) -> None:
    time.sleep(seconds)

  def wait(self, event: threading.Event, timeout: float) -> bool:
    return event.wait(timeout)


_clock: Clock = Clock()


def get_clock() -> Clock:
  return _clock


def set_clock(clock: "Clock | None") -> None:
  """Install a clock; None restores the real clock."""
  global _clock
  _clock = clock if clock is not None else Clock()
