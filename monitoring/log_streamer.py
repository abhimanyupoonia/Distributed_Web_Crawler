import json
import asyncio
from datetime import datetime
from typing import Optional, List, Dict
from redis.asyncio import Redis, from_url
from config import settings

class LogStreamer:
    def __init__(self):
        self.is_standalone = settings.is_standalone
        self.redis_client = None
        if not self.is_standalone:
            self.redis_client = from_url(settings.REDIS_URL, decode_responses=True)
            self.logs_key = "crawl:logs"
            self.pubsub_channel = "crawl:logs_channel"
        
        self._local_queue = asyncio.Queue()

    async def log(self, message: str, level: str = "INFO"):
        timestamp = datetime.utcnow().strftime("%H:%M:%S")
        log_entry = {
            "timestamp": timestamp,
            "level": level,
            "message": message
        }
        log_str = json.dumps(log_entry)
        
        print(f"[{timestamp}] [{level}] {message}")
        
        if not self.is_standalone and self.redis_client:
            try:
                await self.redis_client.lpush(self.logs_key, log_str)
                await self.redis_client.ltrim(self.logs_key, 0, 99)
                await self.redis_client.publish(self.pubsub_channel, log_str)
            except Exception as e:
                print(f"Redis log stream error: {e}")
        
        if self._local_queue.qsize() >= 100:
            try:
                self._local_queue.get_nowait()
            except asyncio.QueueEmpty:
                pass
        await self._local_queue.put(log_entry)

    async def get_recent_logs(self) -> List[Dict[str, str]]:
        if not self.is_standalone and self.redis_client:
            try:
                logs = await self.redis_client.lrange(self.logs_key, 0, 99)
                return [json.loads(l) for l in logs]
            except Exception:
                return []
        else:
            return list(self._local_queue._queue)

    async def subscribe_logs(self):
        """
        Yields logs in real-time. Supports Redis pub-sub or local queue.
        """
        if not self.is_standalone and self.redis_client:
            ps = self.redis_client.pubsub()
            await ps.subscribe(self.pubsub_channel)
            try:
                while True:
                    msg = await ps.get_message(ignore_subscribe_messages=True, timeout=1.0)
                    if msg and msg.get("data"):
                        yield json.loads(msg["data"])
                    await asyncio.sleep(0.1)
            finally:
                await ps.unsubscribe(self.pubsub_channel)
                await ps.close()
        else:
            while True:
                entry = await self._local_queue.get()
                yield entry
                self._local_queue.task_done()

    async def close(self):
        if self.redis_client:
            await self.redis_client.close()

log_streamer = LogStreamer()