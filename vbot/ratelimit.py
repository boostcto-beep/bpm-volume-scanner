import asyncio
import time


class RateLimiter:
    """Spaces calls evenly so we never exceed `rps` calls per second."""

    def __init__(self, rps: float):
        self.interval = 1.0 / rps
        self._next = 0.0
        self._lock = asyncio.Lock()

    async def wait(self):
        async with self._lock:
            now = time.monotonic()
            if self._next > now:
                await asyncio.sleep(self._next - now)
                now = self._next
            self._next = now + self.interval

    def pause(self, seconds: float):
        """Push the next allowed call back (after a 429)."""
        self._next = max(self._next, time.monotonic() + seconds)
