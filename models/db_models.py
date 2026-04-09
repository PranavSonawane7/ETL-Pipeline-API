"""
SQLAlchemy Database Models
"""
from sqlalchemy import Column, String, Integer, Float, DateTime, Text, JSON, Enum
from sqlalchemy.sql import func
import uuid
import enum

from app.core.database import Base


class JobStatusEnum(enum.Enum):
    PENDING = "pending"
    RUNNING = "running"
    COMPLETED = "completed"
    FAILED = "failed"
    CANCELLED = "cancelled"


def generate_uuid():
    return str(uuid.uuid4())


class ETLJob(Base):
    __tablename__ = "etl_jobs"
    
    id = Column(String(36), primary_key=True, default=generate_uuid)
    name = Column(String(255), nullable=False, index=True)
    source_type = Column(String(50), nullable=False)
    source_config = Column(JSON, default=dict)
    transformations = Column(JSON, default=list)
    destination_type = Column(String(50), default="database")
    destination_config = Column(JSON, default=dict)
    schedule = Column(String(100), nullable=True)
    status = Column(String(20), default="pending")
    progress = Column(Float, default=0.0)
    records_processed = Column(Integer, default=0)
    errors = Column(JSON, default=list)
    created_at = Column(DateTime(timezone=True), server_default=func.now())
    updated_at = Column(DateTime(timezone=True), onupdate=func.now())
    last_run_at = Column(DateTime(timezone=True), nullable=True)
    started_at = Column(DateTime(timezone=True), nullable=True)
    completed_at = Column(DateTime(timezone=True), nullable=True)


class ScrapingTask(Base):
    __tablename__ = "scraping_tasks"
    
    id = Column(String(36), primary_key=True, default=generate_uuid)
    name = Column(String(255), nullable=False, index=True)
    url = Column(Text, nullable=False)
    selectors = Column(JSON, default=dict)
    pagination = Column(JSON, nullable=True)
    headers = Column(JSON, default=dict)
    schedule = Column(String(100), nullable=True)
    status = Column(String(20), default="pending")
    last_run_at = Column(DateTime(timezone=True), nullable=True)
    records_scraped = Column(Integer, default=0)
    created_at = Column(DateTime(timezone=True), server_default=func.now())
    updated_at = Column(DateTime(timezone=True), onupdate=func.now())


class DataRecord(Base):
    __tablename__ = "data_records"
    
    id = Column(String(36), primary_key=True, default=generate_uuid)
    source = Column(String(255), nullable=False, index=True)
    source_id = Column(String(36), nullable=True, index=True)
    data = Column(JSON, nullable=False)
    record_metadata = Column("metadata", JSON, default=dict)
    created_at = Column(DateTime(timezone=True), server_default=func.now())
    updated_at = Column(DateTime(timezone=True), onupdate=func.now())


class TaskLog(Base):
    __tablename__ = "task_logs"
    
    id = Column(String(36), primary_key=True, default=generate_uuid)
    task_type = Column(String(50), nullable=False)  # etl, scraping, api
    task_id = Column(String(36), nullable=False, index=True)
    level = Column(String(20), default="info")  # info, warning, error
    message = Column(Text, nullable=False)
    details = Column(JSON, nullable=True)
    created_at = Column(DateTime(timezone=True), server_default=func.now())
