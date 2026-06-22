import hashlib
import asyncio
from typing import Set, Optional
from redis.asyncio import Redis, from_url
from config import settings

class BloomFilter:
    """A lightweight, pure-Python Bloom Filter implementation."""
    def __init__(self, size: int = 1000000, hash_count: int = 7):
        self.size = size
        self.hash_count = hash_count
        self.bit_array = bytearray(size // 8 + 1)

    def _hashes(self, item: str):
        for i in range(self.hash_count):
            h = hashlib.sha256(f"{i}:{item}".encode()).hexdigest()
            yield int(h, 16) % self.size

    def test_and_add(self, item: str) -> bool:
        """
        Check if item is in filter. If not, add it.
        Returns True if item was already present, False otherwise.
        """
        existed = True
        for index in self._hashes(item):
            byte_idx = index // 8
            bit_idx = index % 8
            if not (self.bit_array[byte_idx] & (1 << bit_idx)):
                existed = False
            self.bit_array[byte_idx] |= (1 << bit_idx)
        return existed

    def contains(self, item: str) -> bool:
        """
        Check if item is in filter.
        Returns True if it might be present, False if it is definitely not.
        """
        for index in self._hashes(item):
            byte_idx = index // 8
            bit_idx = index % 8
            if not (self.bit_array[byte_idx] & (1 << bit_idx)):
                return False
        return True


class URLDeduplicator:
    _standalone_visited = None
    _standalone_bloom = None
    _standalone_lock = None

    def __init__(self, use_bloom: bool = False):
        self.is_standalone = settings.is_standalone
        self.use_bloom = use_bloom
        
        if not self.is_standalone:
            self.redis_client = from_url(settings.REDIS_URL, decode_responses=True)
            self.set_key = "crawl:visited"
        else:
            if URLDeduplicator._standalone_lock is None:
                URLDeduplicator._standalone_lock = asyncio.Lock()
                URLDeduplicator._standalone_visited = set()
                URLDeduplicator._standalone_bloom = BloomFilter()
                
            self._lock = URLDeduplicator._standalone_lock
            if self.use_bloom:
                self.bloom = URLDeduplicator._standalone_bloom
            else:
                self.visited_set = URLDeduplicator._standalone_visited

    def _hash_url(self, url: str) -> str:
        return hashlib.sha256(url.encode()).hexdigest()

    async def is_duplicate_and_add(self, url: str) -> bool:
        """
        Checks if the URL has already been crawled. 
        If it is a new URL, adds it to the tracked set.
        Returns:
            True if URL is a duplicate (already visited).
            False if URL is new.
        """
        url_hash = self._hash_url(url)
        
        if not self.is_standalone:
            added = await self.redis_client.sadd(self.set_key, url_hash)
            return added == 0
        else:
            async with self._lock:
                if self.use_bloom:
                    return self.bloom.test_and_add(url_hash)
                else:
                    if url_hash in self.visited_set:
                        return True
                    self.visited_set.add(url_hash)
                    return False

    async def clear(self):
        if not self.is_standalone:
            await self.redis_client.delete(self.set_key)
        else:
            async with self._lock:
                if self.use_bloom:
                    self.bloom = BloomFilter()
                else:
                    self.visited_set.clear()

    async def close(self):
        if not self.is_standalone:
            await self.redis_client.close()