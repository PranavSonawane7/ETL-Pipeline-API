"""
Data Extractors for ETL Pipeline
=================================
Extract data from various sources: files, APIs, databases, web
"""
import json
import csv
import logging
from abc import ABC, abstractmethod
from typing import Generator, Dict, Any, List, Optional
from pathlib import Path
import httpx
from sqlalchemy import create_engine, text

logger = logging.getLogger(__name__)


class BaseExtractor(ABC):
    """Base class for all data extractors"""
    
    def __init__(self, config: Dict[str, Any]):
        self.config = config
        self.records_extracted = 0
    
    @abstractmethod
    def extract(self) -> Generator[Dict[str, Any], None, None]:
        """Extract data and yield records one by one"""
        pass
    
    @abstractmethod
    def validate_config(self) -> bool:
        """Validate extractor configuration"""
        pass
    
    def get_stats(self) -> Dict[str, Any]:
        return {"records_extracted": self.records_extracted}


class FileExtractor(BaseExtractor):
    """Extract data from files (CSV, JSON, JSONL)"""
    
    SUPPORTED_FORMATS = ["csv", "json", "jsonl"]
    
    def validate_config(self) -> bool:
        required = ["file_path"]
        return all(key in self.config for key in required)
    
    def extract(self) -> Generator[Dict[str, Any], None, None]:
        file_path = Path(self.config["file_path"])
        
        if not file_path.exists():
            raise FileNotFoundError(f"File not found: {file_path}")
        
        file_format = self.config.get("format") or file_path.suffix.lstrip(".")
        
        if file_format == "csv":
            yield from self._extract_csv(file_path)
        elif file_format == "json":
            yield from self._extract_json(file_path)
        elif file_format == "jsonl":
            yield from self._extract_jsonl(file_path)
        else:
            raise ValueError(f"Unsupported file format: {file_format}")
    
    def _extract_csv(self, file_path: Path) -> Generator[Dict[str, Any], None, None]:
        encoding = self.config.get("encoding", "utf-8")
        delimiter = self.config.get("delimiter", ",")
        
        with open(file_path, "r", encoding=encoding) as f:
            reader = csv.DictReader(f, delimiter=delimiter)
            for row in reader:
                self.records_extracted += 1
                yield dict(row)
    
    def _extract_json(self, file_path: Path) -> Generator[Dict[str, Any], None, None]:
        encoding = self.config.get("encoding", "utf-8")
        data_path = self.config.get("data_path")  # JSONPath-like for nested data
        
        with open(file_path, "r", encoding=encoding) as f:
            data = json.load(f)
        
        if data_path:
            for key in data_path.split("."):
                data = data[key]
        
        if isinstance(data, list):
            for record in data:
                self.records_extracted += 1
                yield record
        else:
            self.records_extracted += 1
            yield data
    
    def _extract_jsonl(self, file_path: Path) -> Generator[Dict[str, Any], None, None]:
        encoding = self.config.get("encoding", "utf-8")
        
        with open(file_path, "r", encoding=encoding) as f:
            for line in f:
                if line.strip():
                    self.records_extracted += 1
                    yield json.loads(line)


class APIExtractor(BaseExtractor):
    """Extract data from REST APIs"""
    
    def __init__(self, config: Dict[str, Any]):
        super().__init__(config)
        self.client = httpx.Client(timeout=config.get("timeout", 30))
    
    def validate_config(self) -> bool:
        required = ["url"]
        return all(key in self.config for key in required)
    
    def extract(self) -> Generator[Dict[str, Any], None, None]:
        url = self.config["url"]
        method = self.config.get("method", "GET").upper()
        headers = self.config.get("headers", {})
        params = self.config.get("params", {})
        body = self.config.get("body")
        data_path = self.config.get("data_path")
        pagination = self.config.get("pagination")
        
        page = 1
        has_more = True
        
        while has_more:
            current_params = {**params}
            
            if pagination:
                if pagination.get("type") == "page":
                    current_params[pagination.get("page_param", "page")] = page
                    current_params[pagination.get("size_param", "limit")] = pagination.get("page_size", 100)
            
            response = self.client.request(
                method=method,
                url=url,
                headers=headers,
                params=current_params,
                json=body if method in ["POST", "PUT", "PATCH"] else None
            )
            response.raise_for_status()
            data = response.json()
            
            if data_path:
                for key in data_path.split("."):
                    data = data.get(key, [])
            
            records = data if isinstance(data, list) else [data]
            
            if not records:
                has_more = False
                break
            
            for record in records:
                self.records_extracted += 1
                yield record
            
            if pagination:
                page += 1
                max_pages = pagination.get("max_pages")
                if max_pages and page > max_pages:
                    has_more = False
            else:
                has_more = False
    
    def __del__(self):
        if hasattr(self, 'client'):
            self.client.close()


class DatabaseExtractor(BaseExtractor):
    """Extract data from SQL databases"""
    
    def validate_config(self) -> bool:
        required = ["connection_string", "query"]
        return all(key in self.config for key in required)
    
    def extract(self) -> Generator[Dict[str, Any], None, None]:
        connection_string = self.config["connection_string"]
        query = self.config["query"]
        batch_size = self.config.get("batch_size", 1000)
        
        engine = create_engine(connection_string)
        
        with engine.connect() as conn:
            result = conn.execute(text(query))
            columns = result.keys()
            
            while True:
                rows = result.fetchmany(batch_size)
                if not rows:
                    break
                
                for row in rows:
                    self.records_extracted += 1
                    yield dict(zip(columns, row))


class WebExtractor(BaseExtractor):
    """Extract data from web pages using CSS selectors"""
    
    def validate_config(self) -> bool:
        required = ["url", "selectors"]
        return all(key in self.config for key in required)
    
    def extract(self) -> Generator[Dict[str, Any], None, None]:
        try:
            from bs4 import BeautifulSoup
        except ImportError:
            raise ImportError("BeautifulSoup is required. Install with: pip install beautifulsoup4")
        
        url = self.config["url"]
        selectors = self.config["selectors"]
        headers = self.config.get("headers", {})
        
        with httpx.Client(timeout=30) as client:
            response = client.get(url, headers=headers)
            response.raise_for_status()
        
        soup = BeautifulSoup(response.text, "html.parser")
        
        container_selector = self.config.get("container_selector")
        
        if container_selector:
            containers = soup.select(container_selector)
            for container in containers:
                record = {}
                for field, selector in selectors.items():
                    element = container.select_one(selector)
                    record[field] = element.get_text(strip=True) if element else None
                self.records_extracted += 1
                yield record
        else:
            record = {}
            for field, selector in selectors.items():
                elements = soup.select(selector)
                if len(elements) == 1:
                    record[field] = elements[0].get_text(strip=True)
                else:
                    record[field] = [el.get_text(strip=True) for el in elements]
            self.records_extracted += 1
            yield record


def get_extractor(source_type: str, config: Dict[str, Any]) -> BaseExtractor:
    """Factory function to get the appropriate extractor"""
    extractors = {
        "file": FileExtractor,
        "api": APIExtractor,
        "database": DatabaseExtractor,
        "web": WebExtractor,
    }
    
    if source_type not in extractors:
        raise ValueError(f"Unknown source type: {source_type}. Available: {list(extractors.keys())}")
    
    return extractors[source_type](config)
