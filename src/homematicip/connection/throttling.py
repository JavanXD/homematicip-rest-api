"""Process-wide request governor for the Homematic IP Cloud.

The cloud throttles by public egress IP. A process-wide coordinator prevents
multiple access-point clients in the same Home Assistant process from each
using an independent request budget.
"""
import asyncio
import threading
import time

from homematicip.connection import RATE_LIMITER_FILL_RATE, RATE_LIMITER_TOKENS

THROTTLE_COOLDOWN = 900.0


class ThrottleCoordinator:
    """Share a request budget and 429 cooldown across all clients in a process."""

    def __init__(
        self,
        tokens: int = RATE_LIMITER_TOKENS,
        fill_rate: float = RATE_LIMITER_FILL_RATE,
        cooldown: float = THROTTLE_COOLDOWN,
    ) -> None:
        if tokens < 1:
            raise ValueError("tokens must be at least 1")
        if fill_rate <= 0:
            raise ValueError("fill_rate must be positive")
        if cooldown < 0:
            raise ValueError("cooldown must not be negative")
        self.capacity = tokens
        self.fill_rate = float(fill_rate)
        self.cooldown = float(cooldown)
        self._tokens = tokens
        self._updated_at = time.monotonic()
        self._throttled_until = 0.0
        self._lock = threading.Lock()

    def record_throttled(self) -> None:
        """Extend the shared cooldown after a cloud 429 response."""
        with self._lock:
            self._throttled_until = max(
                self._throttled_until, time.monotonic() + self.cooldown
            )

    def cooldown_remaining(self) -> float:
        with self._lock:
            return max(0.0, self._throttled_until - time.monotonic())

    def clear_throttled(self) -> None:
        """Clear cooldown state. Intended for tests and explicit recovery."""
        with self._lock:
            self._throttled_until = 0.0

    def _try_acquire(self) -> float | None:
        """Return None when acquired, otherwise seconds until the next attempt."""
        with self._lock:
            now = time.monotonic()
            cooldown_remaining = self._throttled_until - now
            if cooldown_remaining > 0:
                return cooldown_remaining

            if self._tokens == self.capacity:
                # A full bucket cannot bank refill time for later requests.
                self._updated_at = now
            else:
                elapsed = max(0.0, now - self._updated_at)
                refill = int(elapsed / self.fill_rate)
                if refill:
                    self._tokens = min(self.capacity, self._tokens + refill)
                    if self._tokens == self.capacity:
                        self._updated_at = now
                    else:
                        self._updated_at += refill * self.fill_rate

            if self._tokens:
                self._tokens -= 1
                return None

            return max(0.01, self.fill_rate - (now - self._updated_at))

    async def wait_for_request(self) -> None:
        """Wait until a shared request token is available and cooldown has ended."""
        while (delay := self._try_acquire()) is not None:
            await asyncio.sleep(delay)

    def wait_for_request_sync(self) -> None:
        """Synchronous counterpart for the legacy synchronous lookup API."""
        while (delay := self._try_acquire()) is not None:
            time.sleep(delay)

    async def wait_for_cooldown(self) -> None:
        """Wait until a previously observed cloud throttle has expired."""
        while (remaining := self.cooldown_remaining()) > 0:
            await asyncio.sleep(remaining)


_default_coordinator = ThrottleCoordinator()


def get_throttle_coordinator() -> ThrottleCoordinator:
    """Return the process-wide coordinator shared by all default clients."""
    return _default_coordinator


def record_throttled() -> None:
    """Record a cloud 429 for every client in this process."""
    _default_coordinator.record_throttled()


def throttle_cooldown_remaining() -> float:
    """Return seconds remaining in the process-wide cloud cooldown."""
    return _default_coordinator.cooldown_remaining()


def clear_throttled() -> None:
    """Clear the process-wide cooldown. Intended for tests and recovery."""
    _default_coordinator.clear_throttled()
