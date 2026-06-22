import asyncio
import time
from urllib.parse import urlparse
import httpx
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from config import settings
from database.connection import async_session
from database.models import CrawlJob, URL
from scheduler.queue import CrawlQueue
from scheduler.deduplicator import URLDeduplicator
from scheduler.rate_limiter import DomainRateLimiter
from parser.html_parser import HTMLParser
from parser.robots import RobotsParser
from storage.db_storage import add_url_to_db, mark_url_crawled, save_page_to_db
from storage.vector_storage import vector_storage
from monitoring.log_streamer import log_streamer

class CrawlWorker:
    def __init__(self, worker_id: str = "worker-1"):
        self.worker_id = worker_id
        self.queue = CrawlQueue()
        self.deduplicator = URLDeduplicator()
        self.rate_limiter = DomainRateLimiter()
        self.robots_parser = RobotsParser()
        self.running = False
        
        self.pages_crawled = 0
        self.failed_crawls = 0

    async def start(self):
        self.running = True
        await log_streamer.log(f"Worker {self.worker_id} started, ready to crawl.")
        
        if not settings.is_standalone:
            try:
                await self.queue.redis_client.incr("stats:active_workers")
            except Exception:
                pass
                
        try:
            await self._run_loop()
        finally:
            await self.shutdown()

    async def shutdown(self):
        self.running = False
        await log_streamer.log(f"Worker {self.worker_id} shutting down.")
        
        if not settings.is_standalone:
            try:
                await self.queue.redis_client.decr("stats:active_workers")
            except Exception:
                pass
                
        await self.queue.close()
        await self.deduplicator.close()
        await self.rate_limiter.close()
        await self.robots_parser.close()

    async def _run_loop(self):
        while self.running:
            try:
                task = await self.queue.dequeue()
                if not task:
                    await asyncio.sleep(1.0)
                    continue

                url = task["url"]
                depth = task["depth"]
                priority = task["priority"]
                job_id = task.get("job_id")
                retries = task.get("retries", 0)

                await self._process_task(url, depth, priority, job_id, retries)
                
            except asyncio.CancelledError:
                break
            except Exception as e:
                await log_streamer.log(f"Worker {self.worker_id} encountered an unexpected error: {str(e)}", "ERROR")
                await asyncio.sleep(1.0)

    async def _process_task(self, url: str, depth: int, priority: int, job_id: int, retries: int):
        async with async_session() as db:
            if job_id:
                stmt = select(CrawlJob).where(CrawlJob.id == job_id)
                res = await db.execute(stmt)
                job = res.scalar_one_or_none()
                if not job or job.status != "active":
                    return
            
            domain = urlparse(url).netloc.lower() or "unknown"
            db_url = await add_url_to_db(db, url, domain, depth, priority, job_id)
            if not db_url:
                return
            url_id = db_url.id

        if db_url.crawled:
            return
            
        allowed = await self.robots_parser.can_fetch(url)
        if not allowed:
            await log_streamer.log(f"Blocked by robots.txt: {url}", "WARNING")
            async with async_session() as db:
                await mark_url_crawled(db, url_id, status_code=-1)
            return

        rate_limit_delay = settings.DEFAULT_CRAWL_DELAY
        is_limited = await self.rate_limiter.is_rate_limited(url, rate_limit_delay)
        if is_limited:
            await self.queue.enqueue(url, depth, priority, job_id)
            await asyncio.sleep(0.1)
            return

        await log_streamer.log(f"Fetching URL: {url} (Depth: {depth}, Priority: {priority})")
        start_time = time.time()
        
        try:
            async with httpx.AsyncClient(timeout=10.0, follow_redirects=True) as client:
                headers = {"User-Agent": settings.CRAWL_USER_AGENT}
                resp = await client.get(url, headers=headers)
                
            response_time_ms = int((time.time() - start_time) * 1000)
            status_code = resp.status_code
            
            if not settings.is_standalone:
                try:
                    await self.queue.redis_client.lpush("stats:response_times", response_time_ms)
                    await self.queue.redis_client.ltrim("stats:response_times", 0, 49)
                except Exception:
                    pass
            
            if status_code == 200:
                parsed_data = HTMLParser.parse(resp.text, url)
                title = parsed_data["title"]
                meta_desc = parsed_data["meta_description"]
                headings = parsed_data["headings"]
                content = parsed_data["content"]
                links = parsed_data["links"]
                images = parsed_data["images"]
                
                text_to_embed = f"{title}. {meta_desc}. {content[:1000]}"
                embeddings = await vector_storage.get_embedding(text_to_embed)
                
                async with async_session() as db:
                    await save_page_to_db(
                        db, url_id, url, title, meta_desc, headings, content, images, embeddings
                    )
                    await mark_url_crawled(db, url_id, status_code)
                
                self.pages_crawled += 1
                await log_streamer.log(f"Successfully crawled: {url} (Title: '{title[:40]}...', Links found: {len(links)})")
                
                if not settings.is_standalone:
                    try:
                        await self.queue.redis_client.incr("stats:pages_crawled")
                    except Exception:
                        pass
                
                max_depth = settings.MAX_CRAWL_DEPTH
                async with async_session() as db:
                    if job_id:
                        res = await db.execute(select(CrawlJob).where(CrawlJob.id == job_id))
                        job = res.scalar_one_or_none()
                        if job:
                            max_depth = job.max_depth
                
                if depth < max_depth:
                    links_enqueued = 0
                    async with async_session() as db:
                        for link in links:
                            is_dup = await self.deduplicator.is_duplicate_and_add(link)
                            if not is_dup:
                                link_domain = urlparse(link).netloc.lower() or "unknown"
                                child_url = await add_url_to_db(
                                    db, link, link_domain, depth + 1, priority - 1, job_id
                                )
                                if child_url:
                                    await self.queue.enqueue(link, depth + 1, priority - 1, job_id)
                                    links_enqueued += 1
                                    
                    if links_enqueued > 0:
                        await log_streamer.log(f"Enqueued {links_enqueued} child links from {url}")
            else:
                await log_streamer.log(f"Crawl failed for {url} with status {status_code}", "WARNING")
                await self._handle_failure(url, depth, priority, job_id, retries, status_code)

        except Exception as e:
            await log_streamer.log(f"Network error crawling {url}: {str(e)}", "WARNING")
            await self._handle_failure(url, depth, priority, job_id, retries, -2)

    async def _handle_failure(self, url: str, depth: int, priority: int, job_id: int, retries: int, status_code: int):
        self.failed_crawls += 1
        
        if not settings.is_standalone:
            try:
                await self.queue.redis_client.incr("stats:failed_crawls")
            except Exception:
                pass

        if retries < 3:
            backoff_delay = 2 ** retries
            await log_streamer.log(f"Retrying {url} in {backoff_delay} seconds (Attempt {retries + 1}/3)...")
            
            async def re_enqueue_after_delay():
                await asyncio.sleep(backoff_delay)
                await self.queue.enqueue(url, depth, priority, job_id, retries + 1)
            
            asyncio.create_task(re_enqueue_after_delay())
            return
            
        async with async_session() as db:
            stmt = select(URL).where(URL.url == url)
            res = await db.execute(stmt)
            db_url = res.scalar_one_or_none()
            if db_url:
                await mark_url_crawled(db, db_url.id, status_code)
                
        await log_streamer.log(f"Permanent crawl failure for {url}. Status code: {status_code}", "ERROR")