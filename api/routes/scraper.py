"""
Web Scraping API Endpoints
"""
from fastapi import APIRouter, Depends, HTTPException, BackgroundTasks
from sqlalchemy.orm import Session
from typing import List, Optional
from datetime import datetime
import uuid

from app.core.database import get_db
from app.models.schemas import (
    ScrapingTaskCreate, ScrapingTaskResponse, 
    ScrapedDataResponse, JobStatus, APIResponse
)
from app.models.db_models import ScrapingTask, DataRecord
from app.scrapers import WebScraper

router = APIRouter(prefix="/scraper", tags=["Web Scraping"])


def run_scraping_task(task_id: str, db_url: str):
    """Background task to run web scraping"""
    from sqlalchemy import create_engine
    from sqlalchemy.orm import sessionmaker
    
    engine = create_engine(db_url)
    SessionLocal = sessionmaker(bind=engine)
    db = SessionLocal()
    
    try:
        task = db.query(ScrapingTask).filter(ScrapingTask.id == task_id).first()
        if not task:
            return
        
        task.status = "running"
        db.commit()
        
        scraper = WebScraper()
        
        result = scraper.scrape(
            url=task.url,
            selectors=task.selectors,
            container_selector=task.selectors.get("_container")
        )
        
        if result.success:
            for record_data in result.data:
                data_record = DataRecord(
                    id=str(uuid.uuid4()),
                    source=f"scraping:{task_id}",
                    source_id=task_id,
                    data=record_data,
                    record_metadata={
                        "url": task.url,
                        "scraped_at": result.scraped_at.isoformat()
                    }
                )
                db.add(data_record)
            
            task.status = "completed"
            task.records_scraped = len(result.data)
        else:
            task.status = "failed"
        
        task.last_run_at = datetime.utcnow()
        db.commit()
        
        scraper.close()
        
    except Exception as e:
        task = db.query(ScrapingTask).filter(ScrapingTask.id == task_id).first()
        if task:
            task.status = "failed"
            task.last_run_at = datetime.utcnow()
            db.commit()
    finally:
        db.close()


@router.post("", response_model=ScrapingTaskResponse)
async def create_scraping_task(
    task: ScrapingTaskCreate,
    background_tasks: BackgroundTasks,
    run_immediately: bool = True,
    db: Session = Depends(get_db)
):
    """Create a new web scraping task"""
    from app.config import settings
    
    db_task = ScrapingTask(
        id=str(uuid.uuid4()),
        name=task.name,
        url=task.url,
        selectors=task.selectors,
        pagination=task.pagination,
        headers=task.headers,
        schedule=task.schedule,
        status="pending"
    )
    
    db.add(db_task)
    db.commit()
    db.refresh(db_task)
    
    if run_immediately:
        background_tasks.add_task(run_scraping_task, db_task.id, settings.DATABASE_URL)
    
    return ScrapingTaskResponse(
        id=db_task.id,
        name=db_task.name,
        url=db_task.url,
        status=JobStatus(db_task.status),
        created_at=db_task.created_at
    )


@router.get("", response_model=List[ScrapingTaskResponse])
async def list_scraping_tasks(
    status: Optional[str] = None,
    skip: int = 0,
    limit: int = 100,
    db: Session = Depends(get_db)
):
    """List all scraping tasks"""
    query = db.query(ScrapingTask)
    
    if status:
        query = query.filter(ScrapingTask.status == status)
    
    tasks = query.order_by(ScrapingTask.created_at.desc()).offset(skip).limit(limit).all()
    
    return [
        ScrapingTaskResponse(
            id=task.id,
            name=task.name,
            url=task.url,
            status=JobStatus(task.status),
            last_run_at=task.last_run_at,
            records_scraped=task.records_scraped,
            created_at=task.created_at
        )
        for task in tasks
    ]


@router.get("/{task_id}", response_model=ScrapingTaskResponse)
async def get_scraping_task(task_id: str, db: Session = Depends(get_db)):
    """Get scraping task details"""
    task = db.query(ScrapingTask).filter(ScrapingTask.id == task_id).first()
    
    if not task:
        raise HTTPException(status_code=404, detail="Scraping task not found")
    
    return ScrapingTaskResponse(
        id=task.id,
        name=task.name,
        url=task.url,
        status=JobStatus(task.status),
        last_run_at=task.last_run_at,
        records_scraped=task.records_scraped,
        created_at=task.created_at
    )


@router.post("/{task_id}/run")
async def run_scraping_task_endpoint(
    task_id: str,
    background_tasks: BackgroundTasks,
    db: Session = Depends(get_db)
):
    """Manually trigger a scraping task"""
    from app.config import settings
    
    task = db.query(ScrapingTask).filter(ScrapingTask.id == task_id).first()
    
    if not task:
        raise HTTPException(status_code=404, detail="Scraping task not found")
    
    if task.status == "running":
        raise HTTPException(status_code=400, detail="Task is already running")
    
    task.status = "pending"
    db.commit()
    
    background_tasks.add_task(run_scraping_task, task_id, settings.DATABASE_URL)
    
    return {"message": "Task started", "task_id": task_id}


@router.get("/{task_id}/data")
async def get_scraped_data(
    task_id: str,
    skip: int = 0,
    limit: int = 100,
    db: Session = Depends(get_db)
):
    """Get data scraped by a task"""
    task = db.query(ScrapingTask).filter(ScrapingTask.id == task_id).first()
    
    if not task:
        raise HTTPException(status_code=404, detail="Scraping task not found")
    
    records = db.query(DataRecord).filter(
        DataRecord.source_id == task_id
    ).order_by(DataRecord.created_at.desc()).offset(skip).limit(limit).all()
    
    return {
        "task_id": task_id,
        "total_records": task.records_scraped,
        "records": [
            {
                "id": r.id,
                "data": r.data,
                "metadata": r.record_metadata,
                "created_at": r.created_at.isoformat()
            }
            for r in records
        ]
    }


@router.post("/scrape-now")
async def scrape_url_now(
    url: str,
    selectors: dict,
    container_selector: Optional[str] = None
):
    """Immediately scrape a URL and return results (no persistence)"""
    scraper = WebScraper()
    
    try:
        result = scraper.scrape(
            url=url,
            selectors=selectors,
            container_selector=container_selector
        )
        
        return ScrapedDataResponse(
            task_id="instant",
            url=url,
            data=result.data,
            scraped_at=result.scraped_at,
            duration_seconds=result.duration_seconds
        )
    finally:
        scraper.close()


@router.delete("/{task_id}")
async def delete_scraping_task(task_id: str, db: Session = Depends(get_db)):
    """Delete a scraping task and its data"""
    task = db.query(ScrapingTask).filter(ScrapingTask.id == task_id).first()
    
    if not task:
        raise HTTPException(status_code=404, detail="Scraping task not found")
    
    if task.status == "running":
        raise HTTPException(status_code=400, detail="Cannot delete running task")
    
    db.query(DataRecord).filter(DataRecord.source_id == task_id).delete()
    db.delete(task)
    db.commit()
    
    return {"message": "Task deleted", "task_id": task_id}
