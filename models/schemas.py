"""
Pydantic schemas for request/response validation
"""
from pydantic import BaseModel, Field, HttpUrl
from typing import Optional, List, Dict, Any
from datetime import datetime
from enum import Enum


class JobStatus(str, Enum):
    PENDING = "pending"
    RUNNING = "running"
    COMPLETED = "completed"
    FAILED = "failed"
    CANCELLED = "cancelled"


# ============== ETL Job Schemas ==============

class ETLJobCreate(BaseModel):
    name: str = Field(..., min_length=1, max_length=255)
    source_type: str = Field(..., description="Source type: file, api, database, url")
    source_config: Dict[str, Any] = Field(default_factory=dict)
    transformations: List[Dict[str, Any]] = Field(default_factory=list)
    destination_type: str = Field(default="database")
    destination_config: Dict[str, Any] = Field(default_factory=dict)
    schedule: Optional[str] = Field(None, description="Cron expression for scheduling")


class ETLJobStatus(BaseModel):
    job_id: str
    status: JobStatus
    progress: float = Field(ge=0, le=100)
    records_processed: int = 0
    errors: List[str] = Field(default_factory=list)
    started_at: Optional[datetime] = None
    completed_at: Optional[datetime] = None


class ETLJobResponse(BaseModel):
    id: str
    name: str
    source_type: str
    status: JobStatus
    created_at: datetime
    updated_at: Optional[datetime] = None
    last_run_at: Optional[datetime] = None
    
    class Config:
        from_attributes = True


# ============== Scraping Task Schemas ==============

class ScrapingTaskCreate(BaseModel):
    name: str = Field(..., min_length=1, max_length=255)
    url: str = Field(..., description="Target URL to scrape")
    selectors: Dict[str, str] = Field(
        default_factory=dict,
        description="CSS selectors for data extraction"
    )
    pagination: Optional[Dict[str, Any]] = Field(
        None, 
        description="Pagination configuration"
    )
    headers: Dict[str, str] = Field(default_factory=dict)
    schedule: Optional[str] = Field(None, description="Cron expression")


class ScrapingTaskResponse(BaseModel):
    id: str
    name: str
    url: str
    status: JobStatus
    last_run_at: Optional[datetime] = None
    records_scraped: int = 0
    created_at: datetime
    
    class Config:
        from_attributes = True


class ScrapedDataResponse(BaseModel):
    task_id: str
    url: str
    data: List[Dict[str, Any]]
    scraped_at: datetime
    duration_seconds: float


# ============== Data Record Schemas ==============

class DataRecordCreate(BaseModel):
    source: str
    data: Dict[str, Any]
    metadata: Dict[str, Any] = Field(default_factory=dict)


class DataRecord(BaseModel):
    id: str
    source: str
    data: Dict[str, Any]
    metadata: Dict[str, Any]
    created_at: datetime
    
    class Config:
        from_attributes = True


class DataRecordResponse(DataRecord):
    pass


# ============== Generic Schemas ==============

class PaginatedResponse(BaseModel):
    items: List[Any]
    total: int
    page: int
    page_size: int
    total_pages: int


class APIResponse(BaseModel):
    success: bool
    message: str
    data: Optional[Any] = None


class HealthCheckResponse(BaseModel):
    status: str
    version: str
    database: str
    timestamp: datetime
