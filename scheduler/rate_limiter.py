import asyncio
import time
from urllib.parse import urlparse
from redis.asyncio import Redis, from_url
from config import settings

class DomainRateLimiter:
    _standalone_cooldowns = None
    _standalone_lock = None

    def __init__(self):
        self.is_standalone = settings.is_standalone
        if not self.is_standalone:
            self.redis_client = from_url(settings.REDIS_URL, decode_responses=True)
        else:
            if DomainRateLimiter._standalone_lock is None:
                DomainRateLimiter._standalone_lock = asyncio.Lock()
                DomainRateLimiter._standalone_cooldowns = {}
            self._lock = DomainRateLimiter._standalone_lock
            self._domain_cooldowns = DomainRateLimiter._standalone_cooldowns

    def _get_domain(self, url: str) -> str:
        try:
            parsed = urlparse(url)
            return parsed.netloc.lower() or "unknown"
        except Exception:
            return "unknown"

    async def is_rate_limited(self, url: str, delay_seconds: float = None) -> bool:
        """
        Check if the domain of the URL is currently rate-limited.
        If NOT rate-limited, sets a cooldown lock and returns False.
        If rate-limited, returns True.
        """
        if delay_seconds is None:
            delay_seconds = settings.DEFAULT_CRAWL_DELAY

        if delay_seconds <= 0:
            return False

        domain = self._get_domain(url)
        if domain == "unknown":
            return False

        if not self.is_standalone:
            lock_key = f"rate_limit:{domain}"
            px_ms = int(delay_seconds * 1000)
            acquired = await self.redis_client.set(lock_key, "1", nx=True, px=px_ms)
            return not acquired
        else:
            async with self._lock:
                now = time.time()
                cooldown_until = self._domain_cooldowns.get(domain, 0.0)
                if now < cooldown_until:
                    return True
                
                self._domain_cooldowns[domain] = now + delay_seconds
                return False

    async def clear(self):
        if not self.is_standalone:
            async for key in self.redis_client.scan_iter("rate_limit:*"):
                await self.redis_client.delete(key)
        else:
            async with self._lock:
                self._domain_cooldowns.clear()

    async def close(self):
        if not self.is_standalone:
            await self.redis_client.close()