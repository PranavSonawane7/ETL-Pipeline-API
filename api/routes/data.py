"""
Data Management API Endpoints
"""
from fastapi import APIRouter, Depends, HTTPException, Query
from sqlalchemy.orm import Session
from sqlalchemy import func
from typing import List, Optional
from datetime import datetime
import uuid

from app.core.database import get_db
from app.models.schemas import DataRecordCreate, DataRecordResponse, PaginatedResponse
from app.models.db_models import DataRecord

router = APIRouter(prefix="/data", tags=["Data Management"])


@router.post("", response_model=DataRecordResponse)
async def create_data_record(
    record: DataRecordCreate,
    db: Session = Depends(get_db)
):
    """Create a new data record"""
    db_record = DataRecord(
        id=str(uuid.uuid4()),
        source=record.source,
        data=record.data,
        record_metadata=record.metadata
    )
    
    db.add(db_record)
    db.commit()
    db.refresh(db_record)
    
    return DataRecordResponse(
        id=db_record.id,
        source=db_record.source,
        data=db_record.data,
        metadata=db_record.record_metadata,
        created_at=db_record.created_at
    )


@router.post("/bulk")
async def create_bulk_records(
    records: List[DataRecordCreate],
    db: Session = Depends(get_db)
):
    """Create multiple data records at once"""
    db_records = []
    
    for record in records:
        db_record = DataRecord(
            id=str(uuid.uuid4()),
            source=record.source,
            data=record.data,
            record_metadata=record.metadata
        )
        db_records.append(db_record)
    
    db.add_all(db_records)
    db.commit()
    
    return {
        "message": f"Created {len(db_records)} records",
        "count": len(db_records)
    }


@router.get("")
async def list_data_records(
    source: Optional[str] = None,
    page: int = Query(1, ge=1),
    page_size: int = Query(50, ge=1, le=500),
    db: Session = Depends(get_db)
):
    """List data records with pagination"""
    query = db.query(DataRecord)
    
    if source:
        query = query.filter(DataRecord.source == source)
    
    total = query.count()
    total_pages = (total + page_size - 1) // page_size
    
    records = query.order_by(DataRecord.created_at.desc()).offset(
        (page - 1) * page_size
    ).limit(page_size).all()
    
    return PaginatedResponse(
        items=[
            DataRecordResponse(
                id=r.id,
                source=r.source,
                data=r.data,
                metadata=r.record_metadata,
                created_at=r.created_at
            )
            for r in records
        ],
        total=total,
        page=page,
        page_size=page_size,
        total_pages=total_pages
    )


@router.get("/sources")
async def list_data_sources(db: Session = Depends(get_db)):
    """List all unique data sources with counts"""
    results = db.query(
        DataRecord.source,
        func.count(DataRecord.id).label("count")
    ).group_by(DataRecord.source).all()
    
    return {
        "sources": [
            {"source": source, "count": count}
            for source, count in results
        ]
    }


@router.get("/stats")
async def get_data_stats(db: Session = Depends(get_db)):
    """Get overall data statistics"""
    total_records = db.query(DataRecord).count()
    source_count = db.query(func.count(func.distinct(DataRecord.source))).scalar()
    
    latest = db.query(DataRecord).order_by(DataRecord.created_at.desc()).first()
    oldest = db.query(DataRecord).order_by(DataRecord.created_at.asc()).first()
    
    return {
        "total_records": total_records,
        "unique_sources": source_count,
        "latest_record": latest.created_at.isoformat() if latest else None,
        "oldest_record": oldest.created_at.isoformat() if oldest else None
    }


@router.get("/{record_id}", response_model=DataRecordResponse)
async def get_data_record(record_id: str, db: Session = Depends(get_db)):
    """Get a specific data record"""
    record = db.query(DataRecord).filter(DataRecord.id == record_id).first()
    
    if not record:
        raise HTTPException(status_code=404, detail="Record not found")
    
    return DataRecordResponse(
        id=record.id,
        source=record.source,
        data=record.data,
        metadata=record.record_metadata,
        created_at=record.created_at
    )


@router.put("/{record_id}", response_model=DataRecordResponse)
async def update_data_record(
    record_id: str,
    record_update: DataRecordCreate,
    db: Session = Depends(get_db)
):
    """Update a data record"""
    record = db.query(DataRecord).filter(DataRecord.id == record_id).first()
    
    if not record:
        raise HTTPException(status_code=404, detail="Record not found")
    
    record.source = record_update.source
    record.data = record_update.data
    record.record_metadata = record_update.metadata
    
    db.commit()
    db.refresh(record)
    
    return DataRecordResponse(
        id=record.id,
        source=record.source,
        data=record.data,
        metadata=record.record_metadata,
        created_at=record.created_at
    )


@router.delete("/{record_id}")
async def delete_data_record(record_id: str, db: Session = Depends(get_db)):
    """Delete a data record"""
    record = db.query(DataRecord).filter(DataRecord.id == record_id).first()
    
    if not record:
        raise HTTPException(status_code=404, detail="Record not found")
    
    db.delete(record)
    db.commit()
    
    return {"message": "Record deleted", "record_id": record_id}


@router.delete("")
async def delete_records_by_source(
    source: str = Query(..., description="Source to delete records from"),
    db: Session = Depends(get_db)
):
    """Delete all records from a specific source"""
    count = db.query(DataRecord).filter(DataRecord.source == source).delete()
    db.commit()
    
    return {
        "message": f"Deleted {count} records",
        "source": source,
        "count": count
    }


@router.post("/search")
async def search_data_records(
    query: dict,
    page: int = Query(1, ge=1),
    page_size: int = Query(50, ge=1, le=500),
    db: Session = Depends(get_db)
):
    """Search data records using JSON query"""
    from sqlalchemy import cast, String
    
    base_query = db.query(DataRecord)
    
    if "source" in query:
        base_query = base_query.filter(DataRecord.source.contains(query["source"]))
    
    total = base_query.count()
    total_pages = (total + page_size - 1) // page_size
    
    records = base_query.order_by(DataRecord.created_at.desc()).offset(
        (page - 1) * page_size
    ).limit(page_size).all()
    
    return PaginatedResponse(
        items=[
            DataRecordResponse(
                id=r.id,
                source=r.source,
                data=r.data,
                metadata=r.record_metadata,
                created_at=r.created_at
            )
            for r in records
        ],
        total=total,
        page=page,
        page_size=page_size,
        total_pages=total_pages
    )
