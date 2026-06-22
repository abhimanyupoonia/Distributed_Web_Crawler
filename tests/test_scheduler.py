import pytest
import asyncio
from scheduler.queue import CrawlQueue
from scheduler.deduplicator import BloomFilter, URLDeduplicator
from scheduler.rate_limiter import DomainRateLimiter

def test_bloom_filter():
    bf = BloomFilter(size=1000, hash_count=3)
    
    assert bf.test_and_add("url-1") is False
    assert bf.test_and_add("url-1") is True
    
    assert bf.test_and_add("url-2") is False
    assert bf.test_and_add("url-2") is True
    
    assert bf.contains("url-3") is False

@pytest.mark.asyncio
async def test_standalone_queue():
    queue = CrawlQueue()
    
    await queue.enqueue(url="https://site.com/low", depth=1, priority=10, job_id=1)
    await queue.enqueue(url="https://site.com/high", depth=1, priority=100, job_id=1)
    await queue.enqueue(url="https://site.com/medium", depth=2, priority=50, job_id=1)
    
    assert await queue.size() == 3
    
    first = await queue.dequeue()
    assert first["url"] == "https://site.com/high"
    
    second = await queue.dequeue()
    assert second["url"] == "https://site.com/medium"
    
    third = await queue.dequeue()
    assert third["url"] == "https://site.com/low"
    
    assert await queue.size() == 0
    await queue.close()

@pytest.mark.asyncio
async def test_standalone_deduplicator():
    dedup = URLDeduplicator(use_bloom=False)
    
    assert await dedup.is_duplicate_and_add("https://google.com") is False
    assert await dedup.is_duplicate_and_add("https://google.com") is True
    assert await dedup.is_duplicate_and_add("https://yahoo.com") is False
    
    await dedup.clear()
    assert await dedup.is_duplicate_and_add("https://google.com") is False
    await dedup.close()

@pytest.mark.asyncio
async def test_rate_limiter():
    limiter = DomainRateLimiter()
    
    limited = await limiter.is_rate_limited("https://example.com/page1", delay_seconds=0.5)
    assert limited is False
    
    limited2 = await limiter.is_rate_limited("https://example.com/page2", delay_seconds=0.5)
    assert limited2 is True
    
    limited3 = await limiter.is_rate_limited("https://another.com/page1", delay_seconds=0.5)
    assert limited3 is False
    
    await asyncio.sleep(0.6)
    
    limited4 = await limiter.is_rate_limited("https://example.com/page1", delay_seconds=0.5)
    assert limited4 is False
    
    await limiter.close()