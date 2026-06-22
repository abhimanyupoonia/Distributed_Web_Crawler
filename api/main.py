import json
import asyncio
from typing import List, Optional
from fastapi import FastAPI, Depends, HTTPException, Query, BackgroundTasks, Request
from fastapi.responses import StreamingResponse, FileResponse
from fastapi.staticfiles import StaticFiles
from fastapi.middleware.cors import CORSMiddleware
from pydantic import BaseModel, HttpUrl
from urllib.parse import urlparse
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy import select, func

from config import settings
from database.connection import init_db, get_db, async_session
from database.models import CrawlJob, URL, Page
from scheduler.queue import CrawlQueue
from scheduler.deduplicator import URLDeduplicator
from scheduler.rate_limiter import DomainRateLimiter
from storage.db_storage import (
    create_crawl_job, 
    update_crawl_job_status, 
    add_url_to_db, 
    get_crawled_urls_count, 
    get_total_urls_count,
    get_recent_pages,
    search_pages_by_keyword
)
from storage.vector_storage import vector_storage
from monitoring.log_streamer import log_streamer
from workers.worker import CrawlWorker

app = FastAPI(title="Distributed Web Crawler API", version="1.0.0")

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)

standalone_worker_tasks: List[asyncio.Task] = []
active_standalone_worker: Optional[CrawlWorker] = None

class CrawlRequest(BaseModel):
    seeds: List[str]
    name: Optional[str] = "Web Crawl Job"
    max_depth: Optional[int] = 3
    max_pages: Optional[int] = 100

class StopRequest(BaseModel):
    job_id: int

class ChatQueryRequest(BaseModel):
    question: str

@app.on_event("startup")
async def startup_event():
    await init_db()
    await log_streamer.log("Database initialized successfully.")
    
    if settings.is_standalone:
        await log_streamer.log("Running in STANDALONE mode. Starting in-process crawler worker...")
        global active_standalone_worker, standalone_worker_tasks
        active_standalone_worker = CrawlWorker(worker_id="standalone-worker-1")
        worker_task = asyncio.create_task(active_standalone_worker.start())
        standalone_worker_tasks.append(worker_task)
    else:
        await log_streamer.log("Running in DISTRIBUTED mode. Awaiting external workers to join Redis queue.")

@app.on_event("shutdown")
async def shutdown_event():
    global standalone_worker_tasks, active_standalone_worker
    if active_standalone_worker:
        await active_standalone_worker.shutdown()
    for task in standalone_worker_tasks:
        task.cancel()
    await log_streamer.close()

@app.get("/")
async def get_index():
    return FileResponse("monitoring/static/index.html")

@app.post("/api/crawl")
async def start_crawl(req: CrawlRequest, db: AsyncSession = Depends(get_db)):
    if not req.seeds:
        raise HTTPException(status_code=400, detail="Seed URL list cannot be empty.")
        
    seeds = []
    for url in req.seeds:
        url_str = url.strip()
        if not url_str.startswith(("http://", "https://")):
            url_str = "https://" + url_str
        try:
            parsed = urlparse(url_str)
            if not parsed.netloc:
                raise ValueError
            seeds.append(url_str)
        except Exception:
            raise HTTPException(status_code=400, detail=f"Invalid seed URL structure: {url}")

    job = await create_crawl_job(
        db, 
        name=req.name, 
        max_depth=req.max_depth, 
        max_pages=req.max_pages
    )
    
    await log_streamer.log(f"New crawl job '{req.name}' created with ID: {job.id}")
    
    queue = CrawlQueue()
    deduplicator = URLDeduplicator()
    
    try:
        for seed_url in seeds:
            domain = urlparse(seed_url).netloc.lower()
            
            db_url = await add_url_to_db(db, seed_url, domain, depth=0, priority=100, job_id=job.id)
            if db_url:
                await queue.enqueue(seed_url, depth=0, priority=100, job_id=job.id)
                await log_streamer.log(f"Seed URL enqueued: {seed_url}")
                
        await log_streamer.log(f"Job enqueued. Crawling initiated.")
    finally:
        await queue.close()
        await deduplicator.close()
        
    return {"status": "queued", "job_id": job.id}

@app.post("/api/stop")
async def stop_crawl(req: StopRequest, db: AsyncSession = Depends(get_db)):
    stmt = select(CrawlJob).where(CrawlJob.id == req.job_id)
    result = await db.execute(stmt)
    job = result.scalar_one_or_none()
    if not job:
        raise HTTPException(status_code=404, detail="Crawl job not found.")
        
    await update_crawl_job_status(db, req.job_id, "stopped")
    await log_streamer.log(f"Crawl job {req.job_id} was stopped by user request.", "WARNING")
    return {"status": "stopped", "job_id": req.job_id}

@app.get("/api/status")
async def get_status(db: AsyncSession = Depends(get_db)):
    queue = CrawlQueue()
    try:
        q_size = await queue.size()
        
        pages_crawled = await get_crawled_urls_count(db)
        total_urls = await get_total_urls_count(db)
        
        active_workers = 1 if settings.is_standalone else 0
        failed_crawls = 0
        avg_response_time = 320
        
        if not settings.is_standalone:
            try:
                active_workers = int(await queue.redis_client.get("stats:active_workers") or 0)
                failed_crawls = int(await queue.redis_client.get("stats:failed_crawls") or 0)
                
                resp_times = await queue.redis_client.lrange("stats:response_times", 0, 49)
                if resp_times:
                    avg_response_time = int(sum(map(int, resp_times)) / len(resp_times))
            except Exception:
                pass
        else:
            if active_standalone_worker:
                failed_crawls = active_standalone_worker.failed_crawls
                
        success_rate = 100.0
        total_attempts = pages_crawled + failed_crawls
        if total_attempts > 0:
            success_rate = round((pages_crawled / total_attempts) * 100, 1)

        recent_logs = await log_streamer.get_recent_logs()
        
        job_stmt = select(CrawlJob).where(CrawlJob.status == "active").order_by(CrawlJob.created_at.desc()).limit(1)
        job_res = await db.execute(job_stmt)
        active_job = job_res.scalar_one_or_none()
        
        return {
            "queue_size": q_size,
            "pages_crawled": pages_crawled,
            "failed_crawls": failed_crawls,
            "active_workers": max(active_workers, 0),
            "avg_response_time_ms": avg_response_time,
            "success_rate_percent": success_rate,
            "recent_logs": recent_logs,
            "active_job": {
                "id": active_job.id,
                "name": active_job.name,
                "max_depth": active_job.max_depth
            } if active_job else None
        }
    finally:
        await queue.close()

@app.get("/api/results")
async def get_results(
    search: Optional[str] = None, 
    page: int = Query(1, ge=1), 
    limit: int = Query(20, ge=1, le=100),
    db: AsyncSession = Depends(get_db)
):
    offset = (page - 1) * limit
    
    if search:
        stmt = (
            select(Page)
            .where(
                Page.title.ilike(f"%{search}%") | 
                Page.content.ilike(f"%{search}%") |
                Page.url.ilike(f"%{search}%")
            )
            .order_by(Page.crawled_at.desc())
            .offset(offset)
            .limit(limit)
        )
        count_stmt = (
            select(func.count())
            .select_from(Page)
            .where(
                Page.title.ilike(f"%{search}%") | 
                Page.content.ilike(f"%{search}%") |
                Page.url.ilike(f"%{search}%")
            )
        )
    else:
        stmt = select(Page).order_by(Page.crawled_at.desc()).offset(offset).limit(limit)
        count_stmt = select(func.count()).select_from(Page)
        
    res = await db.execute(stmt)
    pages = res.scalars().all()
    
    count_res = await db.execute(count_stmt)
    total_count = count_res.scalar() or 0
    
    return {
        "total": total_count,
        "page": page,
        "limit": limit,
        "results": [
            {
                "id": p.id,
                "url": p.url,
                "title": p.title,
                "meta_description": p.meta_description,
                "headings": p.headings,
                "crawled_at": p.crawled_at.isoformat()
            } for p in pages
        ]
    }

@app.post("/api/query")
async def query_rag(req: ChatQueryRequest, db: AsyncSession = Depends(get_db)):
    if not req.question.strip():
        raise HTTPException(status_code=400, detail="Question cannot be empty.")
        
    matches = await vector_storage.search_similar_pages(db, req.question, top_k=3)
    
    if not matches:
        return {
            "answer": "No relevant crawled pages found. Please submit a seed URL and run the crawler first.",
            "sources": []
        }
        
    context_parts = []
    for match in matches:
        p = match["page"]
        text = f"Source URL: {p.url}\nTitle: {p.title or 'No Title'}\nContent: {p.content[:1500]}\n"
        context_parts.append(text)
        
    context = "\n---\n".join(context_parts)
    
    answer = await vector_storage.generate_answer(context, req.question)
    
    return {
        "answer": answer,
        "sources": [
            {
                "url": match["page"].url,
                "title": match["page"].title or match["page"].url,
                "score": round(match["score"], 3)
            } for match in matches
        ]
    }

@app.get("/api/logs")
async def get_logs_sse(request: Request):
    """
    Server-Sent Events endpoint that streams live crawl logs to the dashboard.
    """
    async def log_generator():
        recent = await log_streamer.get_recent_logs()
        for entry in reversed(recent):
            yield f"data: {json.dumps(entry)}\n\n"
            
        async for log_entry in log_streamer.subscribe_logs():
            if await request.is_disconnected():
                break
            yield f"data: {json.dumps(log_entry)}\n\n"
            
    return StreamingResponse(
        log_generator(),
        media_type="text/event-stream",
        headers={
            "Cache-Control": "no-cache",
            "Connection": "keep-alive",
            "X-Accel-Buffering": "no"
        }
    )

app.mount("/static", StaticFiles(directory="monitoring/static"), name="static")