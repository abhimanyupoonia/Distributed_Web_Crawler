import asyncio
from urllib.parse import urlparse
from urllib.robotparser import RobotFileParser
import httpx
from redis.asyncio import Redis, from_url
from config import settings

class RobotsParser:
    _standalone_cache = None
    _standalone_lock = None

    def __init__(self):
        self.is_standalone = settings.is_standalone
        if not self.is_standalone:
            self.redis_client = from_url(settings.REDIS_URL, decode_responses=True)
        else:
            if RobotsParser._standalone_lock is None:
                RobotsParser._standalone_lock = asyncio.Lock()
                RobotsParser._standalone_cache = {}
            self._lock = RobotsParser._standalone_lock
            self._local_cache = RobotsParser._standalone_cache

    def _get_domain_and_robots_url(self, url: str) -> tuple[str, str]:
        try:
            parsed = urlparse(url)
            domain = parsed.netloc.lower() or "unknown"
            robots_url = f"{parsed.scheme}://{domain}/robots.txt"
            return domain, robots_url
        except Exception:
            return "unknown", ""

    async def can_fetch(self, url: str, user_agent: str = None) -> bool:
        if user_agent is None:
            user_agent = settings.CRAWL_USER_AGENT

        domain, robots_url = self._get_domain_and_robots_url(url)
        if domain == "unknown" or not robots_url:
            return True

        robots_content = None

        if not self.is_standalone:
            cache_key = f"robots:{domain}"
            robots_content = await self.redis_client.get(cache_key)
            
            if robots_content is None:
                robots_content = await self._fetch_robots_txt(robots_url)
                await self.redis_client.set(cache_key, robots_content, ex=3600)
        else:
            async with self._lock:
                robots_content = self._local_cache.get(domain)
                if robots_content is None:
                    robots_content = await self._fetch_robots_txt(robots_url)
                    self._local_cache[domain] = robots_content

        if robots_content == "404" or not robots_content.strip():
            return True

        rp = RobotFileParser()
        rp.parse(robots_content.splitlines())
        return rp.can_fetch(user_agent, url)

    async def _fetch_robots_txt(self, robots_url: str) -> str:
        try:
            async with httpx.AsyncClient(timeout=5.0) as client:
                headers = {"User-Agent": settings.CRAWL_USER_AGENT}
                resp = await client.get(robots_url, headers=headers, follow_redirects=True)
                if resp.status_code == 200:
                    return resp.text
                else:
                    return "404"
        except Exception:
            return "404"

    async def close(self):
        if not self.is_standalone:
            await self.redis_client.close()