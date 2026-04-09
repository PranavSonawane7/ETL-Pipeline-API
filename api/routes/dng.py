"""
DNG (IBM DOORS Next Generation) API Endpoints
"""
from fastapi import APIRouter, Depends, HTTPException, BackgroundTasks
from sqlalchemy.orm import Session
from typing import List, Optional
from pydantic import BaseModel
from datetime import datetime
import uuid

from app.core.database import get_db
from app.models.db_models import DataRecord
from app.integrations.dng_client import DNGClient, create_dng_etl_config

router = APIRouter(prefix="/dng", tags=["DNG Integration"])


# ==================== Request/Response Models ====================

class DNGCredentials(BaseModel):
    base_url: str
    username: str
    password: str
    

class DNGUserResponse(BaseModel):
    user_id: str
    name: str
    email: Optional[str] = None
    roles: List[str] = []


class DNGConnectionTest(BaseModel):
    success: bool
    message: str
    user_info: Optional[dict] = None


# ==================== Endpoints ====================

@router.post("/test-connection", response_model=DNGConnectionTest)
async def test_dng_connection(credentials: DNGCredentials):
    """Test connection to DNG server"""
    try:
        with DNGClient(
            base_url=credentials.base_url,
            username=credentials.username,
            password=credentials.password,
            verify_ssl=False  # Set to True in production
        ) as client:
            
            if client.health_check():
                user_info = client.whoami()
                return DNGConnectionTest(
                    success=True,
                    message="Successfully connected to DNG",
                    user_info=user_info
                )
            else:
                return DNGConnectionTest(
                    success=False,
                    message="Could not connect to DNG server"
                )
                
    except Exception as e:
        return DNGConnectionTest(
            success=False,
            message=f"Connection failed: {str(e)}"
        )


@router.post("/fetch-users")
async def fetch_dng_users(
    credentials: DNGCredentials,
    save_to_db: bool = True,
    db: Session = Depends(get_db)
):
    """
    Fetch users from DNG and optionally save to database
    
    - **base_url**: DNG server URL (e.g., https://dng.example.com)
    - **username**: DNG username
    - **password**: DNG password
    - **save_to_db**: Whether to save users to database
    """
    try:
        with DNGClient(
            base_url=credentials.base_url,
            username=credentials.username,
            password=credentials.password,
            verify_ssl=False
        ) as client:
            
            users = client.get_users()
            
            user_data = [user.to_dict() for user in users]
            
            if save_to_db and user_data:
                for user in user_data:
                    record = DataRecord(
                        id=str(uuid.uuid4()),
                        source="dng_users",
                        source_id=user.get("user_id"),
                        data=user,
                        record_metadata={
                            "dng_server": credentials.base_url,
                            "fetched_at": datetime.utcnow().isoformat()
                        }
                    )
                    db.add(record)
                db.commit()
            
            return {
                "success": True,
                "message": f"Fetched {len(user_data)} users",
                "users_count": len(user_data),
                "saved_to_db": save_to_db,
                "users": user_data
            }
            
    except Exception as e:
        raise HTTPException(
            status_code=500,
            detail=f"Failed to fetch DNG users: {str(e)}"
        )


@router.post("/fetch-projects")
async def fetch_dng_projects(
    credentials: DNGCredentials,
    save_to_db: bool = True,
    db: Session = Depends(get_db)
):
    """Fetch project areas from DNG"""
    try:
        with DNGClient(
            base_url=credentials.base_url,
            username=credentials.username,
            password=credentials.password,
            verify_ssl=False
        ) as client:
            
            projects = client.get_project_areas()
            
            if save_to_db and projects:
                for project in projects:
                    record = DataRecord(
                        id=str(uuid.uuid4()),
                        source="dng_projects",
                        data=project,
                        record_metadata={
                            "dng_server": credentials.base_url,
                            "fetched_at": datetime.utcnow().isoformat()
                        }
                    )
                    db.add(record)
                db.commit()
            
            return {
                "success": True,
                "message": f"Fetched {len(projects)} projects",
                "projects_count": len(projects),
                "saved_to_db": save_to_db,
                "projects": projects
            }
            
    except Exception as e:
        raise HTTPException(
            status_code=500,
            detail=f"Failed to fetch DNG projects: {str(e)}"
        )


@router.post("/create-etl-job")
async def create_dng_etl_job(
    credentials: DNGCredentials,
    endpoint: str = "users"
):
    """
    Generate ETL job configuration for DNG
    
    Returns configuration that can be used with POST /api/v1/etl
    """
    config = create_dng_etl_config(
        dng_url=credentials.base_url,
        username=credentials.username,
        password=credentials.password,
        endpoint=endpoint
    )
    
    return {
        "message": "ETL configuration generated. Use this with POST /api/v1/etl",
        "etl_config": config
    }


@router.get("/users")
async def get_stored_dng_users(
    skip: int = 0,
    limit: int = 100,
    db: Session = Depends(get_db)
):
    """Get previously fetched DNG users from database"""
    records = db.query(DataRecord).filter(
        DataRecord.source == "dng_users"
    ).offset(skip).limit(limit).all()
    
    return {
        "count": len(records),
        "users": [
            {
                "id": r.id,
                "data": r.data,
                "fetched_at": r.record_metadata.get("fetched_at") if r.record_metadata else None
            }
            for r in records
        ]
    }
