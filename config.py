"""
Application Configuration
"""
import os
from typing import Optional
from pydantic_settings import BaseSettings
from functools import lru_cache


class Settings(BaseSettings):
    # Application
    APP_NAME: str = "ETL Pipeline API"
    APP_VERSION: str = "1.0.0"
    DEBUG: bool = False
    
    # Database
    DATABASE_URL: str = "sqlite:///./data/app.db"
    
    # Redis (for task queue)
    REDIS_URL: str = "redis://localhost:6379/0"
    
    # API Settings
    API_PREFIX: str = "/api/v1"
    
    # Scraping Settings
    SCRAPER_USER_AGENT: str = "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36"
    SCRAPER_TIMEOUT: int = 30
    SCRAPER_RATE_LIMIT: float = 1.0  # seconds between requests
    
    # ETL Settings
    ETL_BATCH_SIZE: int = 1000
    ETL_MAX_WORKERS: int = 4
    
    # External APIs
    API_KEY: Optional[str] = None
    
    model_config = {
        "env_file": ".env",
        "case_sensitive": True,
        "extra": "ignore"
    }


@lru_cache()
def get_settings() -> Settings:
    return Settings()


settings = get_settings()
