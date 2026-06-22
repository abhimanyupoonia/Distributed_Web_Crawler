from datetime import datetime
from typing import Optional, List, Dict, Any
from sqlalchemy import select, update, func
from sqlalchemy.ext.asyncio import AsyncSession
from database.models import CrawlJob, URL, Page

async def create_crawl_job(
    session: AsyncSession, 
    name: str, 
    max_depth: int, 
    max_pages: int
) -> CrawlJob:
    job = CrawlJob(
        name=name,
        status="active",
        max_depth=max_depth,
        max_pages=max_pages,
        created_at=datetime.utcnow()
    )
    session.add(job)
    await session.commit()
    await session.refresh(job)
    return job

async def update_crawl_job_status(
    session: AsyncSession, 
    job_id: int, 
    status: str
):
    stmt = (
        update(CrawlJob)
        .where(CrawlJob.id == job_id)
        .values(
            status=status,
            completed_at=datetime.utcnow() if status in ("completed", "stopped") else None
        )
    )
    await session.execute(stmt)
    await session.commit()

async def add_url_to_db(
    session: AsyncSession, 
    url: str, 
    domain: str, 
    depth: int, 
    priority: int, 
    job_id: Optional[int] = None
) -> Optional[URL]:
    """
    Adds a URL to the database if it doesn't already exist.
    """
    stmt = select(URL).where(URL.url == url)
    result = await session.execute(stmt)
    existing = result.scalar_one_or_none()
    if existing:
        return existing
        
    db_url = URL(
        url=url,
        domain=domain,
        depth=depth,
        priority=priority,
        job_id=job_id,
        crawled=False,
        created_at=datetime.utcnow()
    )
    session.add(db_url)
    try:
        await session.commit()
        await session.refresh(db_url)
        return db_url
    except Exception:
        await session.rollback()
        stmt = select(URL).where(URL.url == url)
        result = await session.execute(stmt)
        return result.scalar_one_or_none()

async def mark_url_crawled(
    session: AsyncSession, 
    url_id: int, 
    status_code: int
):
    stmt = (
        update(URL)
        .where(URL.id == url_id)
        .values(
            crawled=True,
            status_code=status_code,
            last_crawled_at=datetime.utcnow()
        )
    )
    await session.execute(stmt)
    await session.commit()

async def save_page_to_db(
    session: AsyncSession,
    url_id: int,
    url: str,
    title: str,
    meta_description: str,
    headings: dict,
    content: str,
    images: list,
    embeddings: Optional[list] = None
) -> Page:
    stmt = select(Page).where(Page.url_id == url_id)
    result = await session.execute(stmt)
    existing = result.scalar_one_or_none()
    if existing:
        await session.delete(existing)
        await session.flush()

    db_page = Page(
        url_id=url_id,
        url=url,
        title=title,
        meta_description=meta_description,
        headings=headings,
        content=content,
        images=images,
        embeddings=embeddings,
        crawled_at=datetime.utcnow()
    )
    session.add(db_page)
    await session.commit()
    await session.refresh(db_page)
    return db_page

async def get_crawled_urls_count(session: AsyncSession, job_id: Optional[int] = None) -> int:
    query = select(func.count()).select_from(URL).where(URL.crawled == True)
    if job_id:
        query = query.where(URL.job_id == job_id)
    result = await session.execute(query)
    return result.scalar() or 0

async def get_total_urls_count(session: AsyncSession, job_id: Optional[int] = None) -> int:
    query = select(func.count()).select_from(URL)
    if job_id:
        query = query.where(URL.job_id == job_id)
    result = await session.execute(query)
    return result.scalar() or 0

async def get_recent_pages(session: AsyncSession, limit: int = 20) -> List[Page]:
    stmt = select(Page).order_by(Page.crawled_at.desc()).limit(limit)
    result = await session.execute(stmt)
    return list(result.scalars().all())

async def search_pages_by_keyword(session: AsyncSession, keyword: str, limit: int = 20) -> List[Page]:
    stmt = (
        select(Page)
        .where(
            Page.title.ilike(f"%{keyword}%") | 
            Page.content.ilike(f"%{keyword}%") |
            Page.meta_description.ilike(f"%{keyword}%")
        )
        .limit(limit)
    )
    result = await session.execute(stmt)
    return list(result.scalars().all())