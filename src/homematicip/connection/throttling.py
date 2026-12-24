"""Egress-scoped request governors for the Homematic IP Cloud.

Coordinators are process-local. Supply the same stable egress_id to clients
that share a public egress and different IDs to clients using different routes.
"""
import asyncio
import math
import re
import threading
import time
from datetime import UTC, datetime
from email.utils import parsedate_to_datetime

from homematicip.connection import RATE_LIMITER_FILL_RATE, RATE_LIMITER_TOKENS

THROTTLE_COOLDOWN = 900.0
MAX_RETRY_AFTER_SECONDS = 86400.0


def _retry_after_seconds(value: str | int | float | None) -> float | None:
    """Parse and bound the standard Retry-After delta-seconds or HTTP-date value.

    A one-day ceiling prevents malformed or extreme upstream values from
    suspending this process's request budget indefinitely.
    """
    if value is None:
        return None

    if isinstance(value, int) and not isinstance(value, bool):
        if value >= 0:
            return float(min(value, int(MAX_RETRY_AFTER_SECONDS)))
        return None
    if isinstance(value, float):
        if math.isfinite(value) and value >= 0:
            return min(value, MAX_RETRY_AFTER_SECONDS)
        return None

    text = str(value).strip()
    if re.fullmatch(r"[0-9]+", text):
        try:
            seconds = int(text)
        except ValueError:
            return None
        return float(min(seconds, int(MAX_RETRY_AFTER_SECONDS)))

    try:
        retry_at = parsedate_to_datetime(text)
        if retry_at.tzinfo is None:
            retry_at = retry_at.replace(tzinfo=UTC)
        seconds = max(0.0, (retry_at - datetime.now(UTC)).total_seconds())
        return min(seconds, MAX_RETRY_AFTER_SECONDS)
    except (TypeError, ValueError, OverflowError):
        return None


class ThrottleCoordinator:
    """Share a token budget and 429 cooldown for one egress route."""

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

    def record_throttled(self, retry_after: str | int | float | None = None) -> None:
        """Extend cooldown using Retry-After when valid, otherwise the safe default."""
        delay = _retry_after_seconds(retry_after)
        if delay is None:
            delay = self.cooldown
        with self._lock:
            self._throttled_until = max(
                self._throttled_until, time.monotonic() + delay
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
        # Re-check after sleeping because another caller can extend the shared cooldown.
        while (delay := self._try_acquire()) is not None:  # noqa: ASYNC110
            await asyncio.sleep(delay)

    def wait_for_request_sync(self) -> None:
        """Synchronous counterpart for the legacy synchronous lookup API."""
        while (delay := self._try_acquire()) is not None:
            time.sleep(delay)

    async def wait_for_cooldown(self) -> None:
        """Wait until a previously observed cloud throttle has expired."""
        # Re-check because a concurrent 429 can extend the shared deadline.
        while (remaining := self.cooldown_remaining()) > 0:  # noqa: ASYNC110
            await asyncio.sleep(remaining)


_registry_lock = threading.Lock()
_coordinators: dict[str, ThrottleCoordinator] = {}


def get_throttle_coordinator(egress_id: str | None = None) -> ThrottleCoordinator:
    """Return the coordinator for an egress ID; None selects the legacy default."""
    key = egress_id or "default"
    with _registry_lock:
        coordinator = _coordinators.get(key)
        if coordinator is None:
            coordinator = ThrottleCoordinator()
            _coordinators[key] = coordinator
        return coordinator


def record_throttled(
    retry_after: str | int | float | None = None,
    egress_id: str | None = None,
) -> None:
    """Record a 429 for clients sharing the selected egress."""
    get_throttle_coordinator(egress_id).record_throttled(retry_after)


def throttle_cooldown_remaining(egress_id: str | None = None) -> float:
    """Return seconds remaining for the selected egress."""
    return get_throttle_coordinator(egress_id).cooldown_remaining()


def clear_throttled(egress_id: str | None = None) -> None:
    """Clear cooldown for the selected egress. Intended for tests and recovery."""
    get_throttle_coordinator(egress_id).clear_throttled()
