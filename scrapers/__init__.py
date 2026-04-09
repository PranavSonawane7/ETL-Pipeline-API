"""
Web Scraping Module
====================
Automated web scraping with rate limiting and error handling
"""
from .base import BaseScraper, ScrapingResult
from .web_scraper import WebScraper, AsyncWebScraper
from .api_client import APIClient, AsyncAPIClient

__all__ = [
    "BaseScraper", "ScrapingResult",
    "WebScraper", "AsyncWebScraper",
    "APIClient", "AsyncAPIClient"
]
