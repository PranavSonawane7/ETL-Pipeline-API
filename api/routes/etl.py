"""
ETL Pipeline API Endpoints
"""
from fastapi import APIRouter, Depends, HTTPException, BackgroundTasks
from sqlalchemy.orm import Session
from typing import List, Optional
from datetime import datetime
import uuid

from app.core.database import get_db
from app.models.schemas import (
    ETLJobCreate, ETLJobResponse, ETLJobStatus, 
    JobStatus, APIResponse
)
from app.models.db_models import ETLJob
from app.etl import ETLPipeline

router = APIRouter(prefix="/etl", tags=["ETL Pipeline"])

_running_jobs = {}


def run_etl_job(job_id: str, config: dict, db_url: str):
    """Background task to run ETL job"""
    from sqlalchemy import create_engine
    from sqlalchemy.orm import sessionmaker
    
    engine = create_engine(db_url)
    SessionLocal = sessionmaker(bind=engine)
    db = SessionLocal()
    
    try:
        job = db.query(ETLJob).filter(ETLJob.id == job_id).first()
        if not job:
            return
        
        job.status = "running"
        job.started_at = datetime.utcnow()
        db.commit()
        
        def progress_callback(stats):
            job.progress = (stats["records_loaded"] / max(stats["records_extracted"], 1)) * 100
            job.records_processed = stats["records_loaded"]
            db.commit()
        
        pipeline = ETLPipeline.from_config(config)
        pipeline.set_progress_callback(progress_callback)
        
        result = pipeline.run()
        
        job.status = result["status"]
        job.progress = 100 if result["status"] == "completed" else job.progress
        job.records_processed = result["records_loaded"]
        job.errors = result.get("errors", [])
        job.completed_at = datetime.utcnow()
        db.commit()
        
    except Exception as e:
        job = db.query(ETLJob).filter(ETLJob.id == job_id).first()
        if job:
            job.status = "failed"
            job.errors = [str(e)]
            job.completed_at = datetime.utcnow()
            db.commit()
    finally:
        db.close()
        if job_id in _running_jobs:
            del _running_jobs[job_id]


@router.post("", response_model=ETLJobResponse)
async def create_etl_job(
    job: ETLJobCreate,
    background_tasks: BackgroundTasks,
    db: Session = Depends(get_db)
):
    """Create and start a new ETL job"""
    from app.config import settings
    
    db_job = ETLJob(
        id=str(uuid.uuid4()),
        name=job.name,
        source_type=job.source_type,
        source_config=job.source_config,
        transformations=job.transformations,
        destination_type=job.destination_type,
        destination_config=job.destination_config,
        schedule=job.schedule,
        status="pending"
    )
    
    db.add(db_job)
    db.commit()
    db.refresh(db_job)
    
    config = {
        "name": job.name,
        "source_type": job.source_type,
        "source_config": job.source_config,
        "transformations": job.transformations,
        "destination_type": job.destination_type,
        "destination_config": job.destination_config
    }
    
    _running_jobs[db_job.id] = True
    background_tasks.add_task(run_etl_job, db_job.id, config, settings.DATABASE_URL)
    
    return ETLJobResponse(
        id=db_job.id,
        name=db_job.name,
        source_type=db_job.source_type,
        status=JobStatus(db_job.status),
        created_at=db_job.created_at
    )


@router.get("", response_model=List[ETLJobResponse])
async def list_etl_jobs(
    status: Optional[str] = None,
    skip: int = 0,
    limit: int = 100,
    db: Session = Depends(get_db)
):
    """List all ETL jobs"""
    query = db.query(ETLJob)
    
    if status:
        query = query.filter(ETLJob.status == status)
    
    jobs = query.order_by(ETLJob.created_at.desc()).offset(skip).limit(limit).all()
    
    return [
        ETLJobResponse(
            id=job.id,
            name=job.name,
            source_type=job.source_type,
            status=JobStatus(job.status),
            created_at=job.created_at,
            updated_at=job.updated_at,
            last_run_at=job.last_run_at
        )
        for job in jobs
    ]


@router.get("/{job_id}", response_model=ETLJobStatus)
async def get_etl_job_status(job_id: str, db: Session = Depends(get_db)):
    """Get ETL job status and progress"""
    job = db.query(ETLJob).filter(ETLJob.id == job_id).first()
    
    if not job:
        raise HTTPException(status_code=404, detail="ETL job not found")
    
    return ETLJobStatus(
        job_id=job.id,
        status=JobStatus(job.status),
        progress=job.progress,
        records_processed=job.records_processed,
        errors=job.errors or [],
        started_at=job.started_at,
        completed_at=job.completed_at
    )


@router.post("/{job_id}/cancel")
async def cancel_etl_job(job_id: str, db: Session = Depends(get_db)):
    """Cancel a running ETL job"""
    job = db.query(ETLJob).filter(ETLJob.id == job_id).first()
    
    if not job:
        raise HTTPException(status_code=404, detail="ETL job not found")
    
    if job.status not in ["pending", "running"]:
        raise HTTPException(status_code=400, detail="Job cannot be cancelled")
    
    job.status = "cancelled"
    job.completed_at = datetime.utcnow()
    db.commit()
    
    return {"message": "Job cancelled", "job_id": job_id}


@router.delete("/{job_id}")
async def delete_etl_job(job_id: str, db: Session = Depends(get_db)):
    """Delete an ETL job"""
    job = db.query(ETLJob).filter(ETLJob.id == job_id).first()
    
    if not job:
        raise HTTPException(status_code=404, detail="ETL job not found")
    
    if job.status == "running":
        raise HTTPException(status_code=400, detail="Cannot delete running job")
    
    db.delete(job)
    db.commit()
    
    return {"message": "Job deleted", "job_id": job_id}
