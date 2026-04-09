"""
API Client for Automation
==========================
Automated API consumption with retry logic and rate limiting
"""
import time
import logging
from typing import Dict, Any, List, Optional, Union
from dataclasses import dataclass, field
from datetime import datetime
import httpx

from .base import RateLimiter, RetryStrategy

logger = logging.getLogger(__name__)


@dataclass
class APIResponse:
    """Structured API response"""
    url: str
    method: str
    success: bool
    status_code: int
    data: Any = None
    error: Optional[str] = None
    headers: Dict[str, str] = field(default_factory=dict)
    duration_seconds: float = 0.0
    timestamp: datetime = field(default_factory=datetime.utcnow)


class APIClient:
    """Synchronous API client with automatic retry and rate limiting"""
    
    def __init__(
        self,
        base_url: str = "",
        headers: Dict[str, str] = None,
        auth: tuple = None,
        timeout: int = 30,
        rate_limiter: RateLimiter = None,
        retry_strategy: RetryStrategy = None
    ):
        self.base_url = base_url.rstrip("/")
        self.auth = auth
        self.timeout = timeout
        self.rate_limiter = rate_limiter or RateLimiter(requests_per_second=5)
        self.retry_strategy = retry_strategy or RetryStrategy()
        
        default_headers = {
            "Accept": "application/json",
            "Content-Type": "application/json"
        }
        self.headers = {**default_headers, **(headers or {})}
        
        self.client = httpx.Client(
            base_url=self.base_url,
            headers=self.headers,
            auth=self.auth,
            timeout=self.timeout,
            follow_redirects=True
        )
        
        self.stats = {
            "requests_made": 0,
            "requests_succeeded": 0,
            "requests_failed": 0,
            "retries": 0
        }
    
    def _make_request(
        self,
        method: str,
        endpoint: str,
        params: Dict[str, Any] = None,
        json_data: Any = None,
        data: Any = None,
        headers: Dict[str, str] = None,
        **kwargs
    ) -> APIResponse:
        """Make an HTTP request with retry logic"""
        start_time = time.time()
        url = f"{self.base_url}/{endpoint.lstrip('/')}" if self.base_url else endpoint
        
        self.stats["requests_made"] += 1
        self.rate_limiter.wait()
        
        attempt = 0
        last_error = None
        
        while attempt <= self.retry_strategy.max_retries:
            try:
                response = self.client.request(
                    method=method,
                    url=endpoint,
                    params=params,
                    json=json_data,
                    data=data,
                    headers=headers,
                    **kwargs
                )
                
                if response.status_code >= 400:
                    if self.retry_strategy.should_retry(response.status_code, attempt):
                        delay = self.retry_strategy.get_delay(attempt)
                        logger.warning(f"Retrying {method} {url} after {delay}s (status: {response.status_code})")
                        time.sleep(delay)
                        attempt += 1
                        self.stats["retries"] += 1
                        continue
                
                try:
                    response_data = response.json()
                except:
                    response_data = response.text
                
                success = response.status_code < 400
                if success:
                    self.stats["requests_succeeded"] += 1
                else:
                    self.stats["requests_failed"] += 1
                
                return APIResponse(
                    url=url,
                    method=method,
                    success=success,
                    status_code=response.status_code,
                    data=response_data,
                    headers=dict(response.headers),
                    duration_seconds=time.time() - start_time
                )
                
            except Exception as e:
                last_error = str(e)
                logger.warning(f"Error in {method} {url}: {e}")
                
                if attempt < self.retry_strategy.max_retries:
                    delay = self.retry_strategy.get_delay(attempt)
                    time.sleep(delay)
                    attempt += 1
                    self.stats["retries"] += 1
                else:
                    break
        
        self.stats["requests_failed"] += 1
        return APIResponse(
            url=url,
            method=method,
            success=False,
            status_code=0,
            error=last_error,
            duration_seconds=time.time() - start_time
        )
    
    def get(self, endpoint: str, params: Dict[str, Any] = None, **kwargs) -> APIResponse:
        """GET request"""
        return self._make_request("GET", endpoint, params=params, **kwargs)
    
    def post(self, endpoint: str, json_data: Any = None, data: Any = None, **kwargs) -> APIResponse:
        """POST request"""
        return self._make_request("POST", endpoint, json_data=json_data, data=data, **kwargs)
    
    def put(self, endpoint: str, json_data: Any = None, **kwargs) -> APIResponse:
        """PUT request"""
        return self._make_request("PUT", endpoint, json_data=json_data, **kwargs)
    
    def patch(self, endpoint: str, json_data: Any = None, **kwargs) -> APIResponse:
        """PATCH request"""
        return self._make_request("PATCH", endpoint, json_data=json_data, **kwargs)
    
    def delete(self, endpoint: str, **kwargs) -> APIResponse:
        """DELETE request"""
        return self._make_request("DELETE", endpoint, **kwargs)
    
    def paginate(
        self,
        endpoint: str,
        page_param: str = "page",
        limit_param: str = "limit",
        limit: int = 100,
        max_pages: int = None,
        data_key: str = None,
        stop_on_empty: bool = True
    ) -> List[Any]:
        """Paginate through an API endpoint and collect all results"""
        all_data = []
        page = 1
        
        while True:
            params = {page_param: page, limit_param: limit}
            response = self.get(endpoint, params=params)
            
            if not response.success:
                logger.error(f"Pagination failed at page {page}: {response.error}")
                break
            
            if data_key:
                page_data = response.data.get(data_key, [])
            else:
                page_data = response.data if isinstance(response.data, list) else [response.data]
            
            if stop_on_empty and not page_data:
                break
            
            all_data.extend(page_data)
            
            if max_pages and page >= max_pages:
                break
            
            if len(page_data) < limit:
                break
            
            page += 1
        
        return all_data
    
    def get_stats(self) -> Dict[str, Any]:
        return self.stats.copy()
    
    def close(self):
        self.client.close()
    
    def __enter__(self):
        return self
    
    def __exit__(self, *args):
        self.close()


class AsyncAPIClient:
    """Asynchronous API client for high-performance API consumption"""
    
    def __init__(
        self,
        base_url: str = "",
        headers: Dict[str, str] = None,
        auth: tuple = None,
        timeout: int = 30,
        max_concurrent: int = 10
    ):
        self.base_url = base_url.rstrip("/")
        self.auth = auth
        self.timeout = timeout
        self.max_concurrent = max_concurrent
        
        default_headers = {
            "Accept": "application/json",
            "Content-Type": "application/json"
        }
        self.headers = {**default_headers, **(headers or {})}
        
        self.stats = {
            "requests_made": 0,
            "requests_succeeded": 0,
            "requests_failed": 0
        }
    
    async def _make_request(
        self,
        method: str,
        endpoint: str,
        params: Dict[str, Any] = None,
        json_data: Any = None,
        **kwargs
    ) -> APIResponse:
        """Make an async HTTP request"""
        start_time = time.time()
        url = f"{self.base_url}/{endpoint.lstrip('/')}" if self.base_url else endpoint
        
        self.stats["requests_made"] += 1
        
        async with httpx.AsyncClient(
            base_url=self.base_url,
            headers=self.headers,
            auth=self.auth,
            timeout=self.timeout
        ) as client:
            try:
                response = await client.request(
                    method=method,
                    url=endpoint,
                    params=params,
                    json=json_data,
                    **kwargs
                )
                
                try:
                    response_data = response.json()
                except:
                    response_data = response.text
                
                success = response.status_code < 400
                if success:
                    self.stats["requests_succeeded"] += 1
                else:
                    self.stats["requests_failed"] += 1
                
                return APIResponse(
                    url=url,
                    method=method,
                    success=success,
                    status_code=response.status_code,
                    data=response_data,
                    headers=dict(response.headers),
                    duration_seconds=time.time() - start_time
                )
                
            except Exception as e:
                self.stats["requests_failed"] += 1
                return APIResponse(
                    url=url,
                    method=method,
                    success=False,
                    status_code=0,
                    error=str(e),
                    duration_seconds=time.time() - start_time
                )
    
    async def get(self, endpoint: str, **kwargs) -> APIResponse:
        return await self._make_request("GET", endpoint, **kwargs)
    
    async def post(self, endpoint: str, json_data: Any = None, **kwargs) -> APIResponse:
        return await self._make_request("POST", endpoint, json_data=json_data, **kwargs)
    
    async def get_many(self, endpoints: List[str], **kwargs) -> List[APIResponse]:
        """Fetch multiple endpoints concurrently"""
        import asyncio
        
        semaphore = asyncio.Semaphore(self.max_concurrent)
        
        async def fetch_with_semaphore(endpoint):
            async with semaphore:
                return await self.get(endpoint, **kwargs)
        
        tasks = [fetch_with_semaphore(endpoint) for endpoint in endpoints]
        return await asyncio.gather(*tasks)
