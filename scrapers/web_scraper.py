"""
Web Scraper Implementation
===========================
Scrape data from web pages using CSS selectors
"""
import time
import logging
from typing import Dict, Any, List, Optional
from urllib.parse import urljoin, urlparse
import httpx
from bs4 import BeautifulSoup

from .base import BaseScraper, ScrapingResult, RateLimiter, RetryStrategy

logger = logging.getLogger(__name__)


class WebScraper(BaseScraper):
    """Synchronous web scraper with CSS selector support"""
    
    def __init__(
        self,
        headers: Dict[str, str] = None,
        timeout: int = 30,
        rate_limiter: RateLimiter = None,
        retry_strategy: RetryStrategy = None,
        parser: str = "html.parser"
    ):
        super().__init__(headers, timeout, rate_limiter, retry_strategy)
        self.parser = parser
        self.client = httpx.Client(
            headers=self.headers,
            timeout=self.timeout,
            follow_redirects=True
        )
    
    def scrape(
        self,
        url: str,
        selectors: Dict[str, str] = None,
        container_selector: str = None,
        extract_links: bool = False,
        extract_images: bool = False,
        **kwargs
    ) -> ScrapingResult:
        """
        Scrape a single URL
        
        Args:
            url: URL to scrape
            selectors: Dict mapping field names to CSS selectors
            container_selector: CSS selector for repeating containers
            extract_links: Extract all links from page
            extract_images: Extract all image URLs from page
        """
        start_time = time.time()
        self.stats["requests_made"] += 1
        
        self.rate_limiter.wait()
        
        attempt = 0
        last_error = None
        
        while attempt <= self.retry_strategy.max_retries:
            try:
                response = self.client.get(url)
                
                if response.status_code != 200:
                    if self.retry_strategy.should_retry(response.status_code, attempt):
                        delay = self.retry_strategy.get_delay(attempt)
                        logger.warning(f"Retrying {url} after {delay}s (status: {response.status_code})")
                        time.sleep(delay)
                        attempt += 1
                        self.stats["retries"] += 1
                        continue
                    else:
                        self.stats["requests_failed"] += 1
                        return ScrapingResult(
                            url=url,
                            success=False,
                            status_code=response.status_code,
                            error=f"HTTP {response.status_code}",
                            duration_seconds=time.time() - start_time
                        )
                
                soup = BeautifulSoup(response.text, self.parser)
                data = []
                
                if container_selector and selectors:
                    containers = soup.select(container_selector)
                    for container in containers:
                        record = self._extract_from_element(container, selectors)
                        data.append(record)
                elif selectors:
                    record = self._extract_from_element(soup, selectors)
                    data.append(record)
                
                metadata = {
                    "title": soup.title.string if soup.title else None,
                    "content_length": len(response.content)
                }
                
                if extract_links:
                    metadata["links"] = self._extract_links(soup, url)
                
                if extract_images:
                    metadata["images"] = self._extract_images(soup, url)
                
                self.stats["requests_succeeded"] += 1
                self.stats["total_records"] += len(data)
                
                return ScrapingResult(
                    url=url,
                    success=True,
                    data=data,
                    status_code=response.status_code,
                    duration_seconds=time.time() - start_time,
                    metadata=metadata
                )
                
            except Exception as e:
                last_error = str(e)
                logger.warning(f"Error scraping {url}: {e}")
                
                if attempt < self.retry_strategy.max_retries:
                    delay = self.retry_strategy.get_delay(attempt)
                    time.sleep(delay)
                    attempt += 1
                    self.stats["retries"] += 1
                else:
                    break
        
        self.stats["requests_failed"] += 1
        return ScrapingResult(
            url=url,
            success=False,
            error=last_error,
            duration_seconds=time.time() - start_time
        )
    
    def _extract_from_element(self, element, selectors: Dict[str, str]) -> Dict[str, Any]:
        """Extract data from an element using selectors"""
        record = {}
        for field, selector in selectors.items():
            attr = None
            if "::" in selector:
                selector, attr = selector.rsplit("::", 1)
            
            selected = element.select(selector)
            
            if not selected:
                record[field] = None
            elif len(selected) == 1:
                if attr:
                    record[field] = selected[0].get(attr)
                else:
                    record[field] = selected[0].get_text(strip=True)
            else:
                if attr:
                    record[field] = [el.get(attr) for el in selected]
                else:
                    record[field] = [el.get_text(strip=True) for el in selected]
        
        return record
    
    def _extract_links(self, soup: BeautifulSoup, base_url: str) -> List[str]:
        """Extract all links from page"""
        links = []
        for a in soup.find_all("a", href=True):
            href = a["href"]
            full_url = urljoin(base_url, href)
            if full_url.startswith(("http://", "https://")):
                links.append(full_url)
        return list(set(links))
    
    def _extract_images(self, soup: BeautifulSoup, base_url: str) -> List[str]:
        """Extract all image URLs from page"""
        images = []
        for img in soup.find_all("img", src=True):
            src = img["src"]
            full_url = urljoin(base_url, src)
            images.append(full_url)
        return list(set(images))
    
    def scrape_many(
        self,
        urls: List[str],
        selectors: Dict[str, str] = None,
        container_selector: str = None,
        **kwargs
    ) -> List[ScrapingResult]:
        """Scrape multiple URLs sequentially"""
        results = []
        for url in urls:
            result = self.scrape(
                url,
                selectors=selectors,
                container_selector=container_selector,
                **kwargs
            )
            results.append(result)
        return results
    
    def scrape_with_pagination(
        self,
        start_url: str,
        selectors: Dict[str, str],
        container_selector: str,
        next_page_selector: str,
        max_pages: int = 10
    ) -> List[ScrapingResult]:
        """Scrape multiple pages following pagination links"""
        results = []
        current_url = start_url
        pages_scraped = 0
        
        while current_url and pages_scraped < max_pages:
            result = self.scrape(
                current_url,
                selectors=selectors,
                container_selector=container_selector
            )
            results.append(result)
            pages_scraped += 1
            
            if not result.success:
                break
            
            response = self.client.get(current_url)
            soup = BeautifulSoup(response.text, self.parser)
            next_link = soup.select_one(next_page_selector)
            
            if next_link and next_link.get("href"):
                current_url = urljoin(current_url, next_link["href"])
            else:
                current_url = None
        
        return results
    
    def close(self):
        """Close the HTTP client"""
        self.client.close()
    
    def __enter__(self):
        return self
    
    def __exit__(self, *args):
        self.close()


class AsyncWebScraper(BaseScraper):
    """Asynchronous web scraper for high-performance scraping"""
    
    def __init__(
        self,
        headers: Dict[str, str] = None,
        timeout: int = 30,
        rate_limiter: RateLimiter = None,
        retry_strategy: RetryStrategy = None,
        parser: str = "html.parser",
        max_concurrent: int = 5
    ):
        super().__init__(headers, timeout, rate_limiter, retry_strategy)
        self.parser = parser
        self.max_concurrent = max_concurrent
    
    async def scrape(
        self,
        url: str,
        selectors: Dict[str, str] = None,
        container_selector: str = None,
        **kwargs
    ) -> ScrapingResult:
        """Async scrape a single URL"""
        import asyncio
        
        start_time = time.time()
        self.stats["requests_made"] += 1
        
        async with httpx.AsyncClient(
            headers=self.headers,
            timeout=self.timeout,
            follow_redirects=True
        ) as client:
            try:
                response = await client.get(url)
                
                if response.status_code != 200:
                    self.stats["requests_failed"] += 1
                    return ScrapingResult(
                        url=url,
                        success=False,
                        status_code=response.status_code,
                        error=f"HTTP {response.status_code}",
                        duration_seconds=time.time() - start_time
                    )
                
                soup = BeautifulSoup(response.text, self.parser)
                data = []
                
                if container_selector and selectors:
                    containers = soup.select(container_selector)
                    for container in containers:
                        record = self._extract_from_element(container, selectors)
                        data.append(record)
                elif selectors:
                    record = self._extract_from_element(soup, selectors)
                    data.append(record)
                
                self.stats["requests_succeeded"] += 1
                self.stats["total_records"] += len(data)
                
                return ScrapingResult(
                    url=url,
                    success=True,
                    data=data,
                    status_code=response.status_code,
                    duration_seconds=time.time() - start_time
                )
                
            except Exception as e:
                self.stats["requests_failed"] += 1
                return ScrapingResult(
                    url=url,
                    success=False,
                    error=str(e),
                    duration_seconds=time.time() - start_time
                )
    
    def _extract_from_element(self, element, selectors: Dict[str, str]) -> Dict[str, Any]:
        """Extract data from an element using selectors"""
        record = {}
        for field, selector in selectors.items():
            attr = None
            if "::" in selector:
                selector, attr = selector.rsplit("::", 1)
            
            selected = element.select(selector)
            
            if not selected:
                record[field] = None
            elif len(selected) == 1:
                if attr:
                    record[field] = selected[0].get(attr)
                else:
                    record[field] = selected[0].get_text(strip=True)
            else:
                if attr:
                    record[field] = [el.get(attr) for el in selected]
                else:
                    record[field] = [el.get_text(strip=True) for el in selected]
        
        return record
    
    async def scrape_many(
        self,
        urls: List[str],
        selectors: Dict[str, str] = None,
        container_selector: str = None,
        **kwargs
    ) -> List[ScrapingResult]:
        """Async scrape multiple URLs concurrently"""
        import asyncio
        
        semaphore = asyncio.Semaphore(self.max_concurrent)
        
        async def scrape_with_semaphore(url):
            async with semaphore:
                await asyncio.sleep(1.0 / self.rate_limiter.requests_per_second)
                return await self.scrape(
                    url,
                    selectors=selectors,
                    container_selector=container_selector,
                    **kwargs
                )
        
        tasks = [scrape_with_semaphore(url) for url in urls]
        return await asyncio.gather(*tasks)
