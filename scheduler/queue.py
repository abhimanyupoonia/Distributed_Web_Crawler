import json
import asyncio
from typing import Optional, Dict, Any
from redis.asyncio import Redis, from_url
from config import settings

class CrawlQueue:
    _standalone_queue = None
    _standalone_lock = None
    _standalone_counter = 0

    def __init__(self):
        self.is_standalone = settings.is_standalone
        if not self.is_standalone:
            self.redis_client = from_url(settings.REDIS_URL, decode_responses=True)
            self.queue_key = "crawl:queue"
        else:
            if CrawlQueue._standalone_queue is None:
                CrawlQueue._standalone_queue = asyncio.PriorityQueue()
                CrawlQueue._standalone_lock = asyncio.Lock()
            self._queue = CrawlQueue._standalone_queue
            self._lock = CrawlQueue._standalone_lock

    async def enqueue(self, url: str, depth: int, priority: int, job_id: Optional[int] = None, retries: int = 0):
        item = {
            "url": url,
            "depth": depth,
            "priority": priority,
            "job_id": job_id,
            "retries": retries
        }
        if not self.is_standalone:
            await self.redis_client.zadd(self.queue_key, {json.dumps(item): priority})
        else:
            async with self._lock:
                CrawlQueue._standalone_counter += 1
                await self._queue.put((-priority, CrawlQueue._standalone_counter, item))

    async def dequeue(self) -> Optional[Dict[str, Any]]:
        if not self.is_standalone:
            results = await self.redis_client.zpopmax(self.queue_key, count=1)
            if results:
                item_str, score = results[0]
                return json.loads(item_str)
            return None
        else:
            async with self._lock:
                if self._queue.empty():
                    return None
                neg_priority, counter, item = await self._queue.get()
                self._queue.task_done()
                return item

    async def size(self) -> int:
        if not self.is_standalone:
            return await self.redis_client.zcard(self.queue_key)
        else:
            return self._queue.qsize()

    async def clear(self):
        if not self.is_standalone:
            await self.redis_client.delete(self.queue_key)
        else:
            async with self._lock:
                while not self._queue.empty():
                    try:
                        self._queue.get_nowait()
                        self._queue.task_done()
                    except asyncio.QueueEmpty:
                        break

    async def close(self):
        if not self.is_standalone:
            await self.redis_client.close()