"""
Base Scraper Classes
=====================
Foundation classes for web scraping operations
"""
import time
import logging
from abc import ABC, abstractmethod
from typing import Dict, Any, List, Optional
from dataclasses import dataclass, field
from datetime import datetime
import random

logger = logging.getLogger(__name__)


@dataclass
class ScrapingResult:
    """Result of a scraping operation"""
    url: str
    success: bool
    data: List[Dict[str, Any]] = field(default_factory=list)
    error: Optional[str] = None
    status_code: Optional[int] = None
    scraped_at: datetime = field(default_factory=datetime.utcnow)
    duration_seconds: float = 0.0
    metadata: Dict[str, Any] = field(default_factory=dict)


class RateLimiter:
    """Rate limiter for polite scraping"""
    
    def __init__(
        self,
        requests_per_second: float = 1.0,
        min_delay: float = 0.5,
        max_delay: float = 2.0,
        randomize: bool = True
    ):
        self.requests_per_second = requests_per_second
        self.min_delay = min_delay
        self.max_delay = max_delay
        self.randomize = randomize
        self._last_request_time: float = 0
    
    def wait(self):
        """Wait before making the next request"""
        base_delay = 1.0 / self.requests_per_second
        
        if self.randomize:
            delay = random.uniform(
                max(self.min_delay, base_delay * 0.5),
                min(self.max_delay, base_delay * 1.5)
            )
        else:
            delay = base_delay
        
        elapsed = time.time() - self._last_request_time
        if elapsed < delay:
            time.sleep(delay - elapsed)
        
        self._last_request_time = time.time()


class RetryStrategy:
    """Retry strategy for failed requests"""
    
    def __init__(
        self,
        max_retries: int = 3,
        initial_delay: float = 1.0,
        max_delay: float = 60.0,
        exponential_base: float = 2.0,
        retry_on_status: List[int] = None
    ):
        self.max_retries = max_retries
        self.initial_delay = initial_delay
        self.max_delay = max_delay
        self.exponential_base = exponential_base
        self.retry_on_status = retry_on_status or [429, 500, 502, 503, 504]
    
    def should_retry(self, status_code: int, attempt: int) -> bool:
        """Check if we should retry based on status code and attempt number"""
        if attempt >= self.max_retries:
            return False
        return status_code in self.retry_on_status
    
    def get_delay(self, attempt: int) -> float:
        """Get delay before next retry"""
        delay = self.initial_delay * (self.exponential_base ** attempt)
        return min(delay, self.max_delay)


class BaseScraper(ABC):
    """Base class for all scrapers"""
    
    DEFAULT_HEADERS = {
        "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36",
        "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,image/webp,*/*;q=0.8",
        "Accept-Language": "en-US,en;q=0.5",
        "Accept-Encoding": "gzip, deflate, br",
        "Connection": "keep-alive",
    }
    
    def __init__(
        self,
        headers: Dict[str, str] = None,
        timeout: int = 30,
        rate_limiter: RateLimiter = None,
        retry_strategy: RetryStrategy = None
    ):
        self.headers = {**self.DEFAULT_HEADERS, **(headers or {})}
        self.timeout = timeout
        self.rate_limiter = rate_limiter or RateLimiter()
        self.retry_strategy = retry_strategy or RetryStrategy()
        
        self.stats = {
            "requests_made": 0,
            "requests_succeeded": 0,
            "requests_failed": 0,
            "total_records": 0,
            "retries": 0
        }
    
    @abstractmethod
    def scrape(self, url: str, **kwargs) -> ScrapingResult:
        """Scrape a single URL"""
        pass
    
    @abstractmethod
    def scrape_many(self, urls: List[str], **kwargs) -> List[ScrapingResult]:
        """Scrape multiple URLs"""
        pass
    
    def get_stats(self) -> Dict[str, Any]:
        """Get scraping statistics"""
        return self.stats.copy()
    
    def reset_stats(self):
        """Reset statistics"""
        self.stats = {
            "requests_made": 0,
            "requests_succeeded": 0,
            "requests_failed": 0,
            "total_records": 0,
            "retries": 0
        }
