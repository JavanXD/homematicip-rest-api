import asyncio
import time


class Buckets:
    """Token bucket for rate limiting Homematic IP Cloud API requests."""

    def __init__(self, tokens: int, fill_rate: float):
        """Initialize the bucket.

        :param tokens: Maximum number of tokens in the bucket.
        :param fill_rate: Seconds required to refill one token.
        """
        if tokens < 1:
            raise ValueError("tokens must be at least 1")
        if fill_rate <= 0:
            raise ValueError("fill_rate must be positive")
        self.capacity: int = tokens
        self._tokens: int = tokens
        self.fill_rate: float = float(fill_rate)
        self.timestamp: float = time.monotonic()
        self.lock: asyncio.Lock = asyncio.Lock()

    async def take(self, tokens: int = 1) -> bool:
        """Take tokens if available."""
        if tokens < 1 or tokens > self.capacity:
            raise ValueError("tokens must be between 1 and bucket capacity")
        async with self.lock:
            if tokens <= await self.tokens():
                self._tokens -= tokens
                return True
        return False

    async def wait_and_take(self, timeout: float = 120, tokens: int = 1) -> bool:
        """Wait for tokens and take them, raising TimeoutError on timeout."""
        if tokens < 1 or tokens > self.capacity:
            raise ValueError("tokens must be between 1 and bucket capacity")
        start_time = time.monotonic()
        while True:
            async with self.lock:
                if tokens <= await self.tokens():
                    self._tokens -= tokens
                    return True

            if time.monotonic() - start_time > timeout:
                raise TimeoutError("Timeout while waiting for token.")

            await asyncio.sleep(min(1.0, self.fill_rate))

    async def tokens(self) -> int:
        """Return the current token count after applying elapsed refill."""
        now = time.monotonic()
        if self._tokens == self.capacity:
            self.timestamp = now
        else:
            delta = int((now - self.timestamp) / self.fill_rate)
            if delta > 0:
                self._tokens = min(self.capacity, self._tokens + delta)
                if self._tokens == self.capacity:
                    self.timestamp = now
                else:
                    # Keep fractional elapsed time for the next refill calculation.
                    self.timestamp += delta * self.fill_rate
        return self._tokens
