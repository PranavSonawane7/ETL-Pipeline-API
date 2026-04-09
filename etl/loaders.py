"""
Data Loaders for ETL Pipeline
==============================
Load data to various destinations: databases, files, APIs
"""
import json
import csv
import logging
from abc import ABC, abstractmethod
from typing import Dict, Any, List, Optional
from pathlib import Path
from datetime import datetime
import httpx
from sqlalchemy import create_engine, text, MetaData, Table, Column, String, JSON, DateTime
from sqlalchemy.orm import sessionmaker

logger = logging.getLogger(__name__)


class BaseLoader(ABC):
    """Base class for all data loaders"""
    
    def __init__(self, config: Dict[str, Any]):
        self.config = config
        self.records_loaded = 0
        self.errors: List[str] = []
    
    @abstractmethod
    def load(self, records: List[Dict[str, Any]]) -> int:
        """Load records to destination. Returns count of loaded records."""
        pass
    
    @abstractmethod
    def validate_config(self) -> bool:
        """Validate loader configuration"""
        pass
    
    def get_stats(self) -> Dict[str, Any]:
        return {
            "records_loaded": self.records_loaded,
            "errors": self.errors
        }


class DatabaseLoader(BaseLoader):
    """Load data to SQL databases"""
    
    def validate_config(self) -> bool:
        required = ["connection_string", "table_name"]
        return all(key in self.config for key in required)
    
    def load(self, records: List[Dict[str, Any]]) -> int:
        if not records:
            return 0
        
        connection_string = self.config["connection_string"]
        table_name = self.config["table_name"]
        mode = self.config.get("mode", "append")  # append, replace, upsert
        batch_size = self.config.get("batch_size", 1000)
        
        engine = create_engine(connection_string)
        Session = sessionmaker(bind=engine)
        
        if mode == "replace":
            with engine.connect() as conn:
                conn.execute(text(f"DELETE FROM {table_name}"))
                conn.commit()
        
        loaded = 0
        for i in range(0, len(records), batch_size):
            batch = records[i:i + batch_size]
            try:
                with engine.connect() as conn:
                    for record in batch:
                        columns = ", ".join(record.keys())
                        placeholders = ", ".join(f":{k}" for k in record.keys())
                        
                        if mode == "upsert":
                            upsert_key = self.config.get("upsert_key", "id")
                            update_cols = ", ".join(f"{k} = :{k}" for k in record.keys() if k != upsert_key)
                            sql = text(f"""
                                INSERT INTO {table_name} ({columns}) VALUES ({placeholders})
                                ON CONFLICT ({upsert_key}) DO UPDATE SET {update_cols}
                            """)
                        else:
                            sql = text(f"INSERT INTO {table_name} ({columns}) VALUES ({placeholders})")
                        
                        conn.execute(sql, record)
                    conn.commit()
                loaded += len(batch)
            except Exception as e:
                error_msg = f"Failed to load batch {i//batch_size + 1}: {e}"
                logger.error(error_msg)
                self.errors.append(error_msg)
        
        self.records_loaded = loaded
        return loaded


class FileLoader(BaseLoader):
    """Load data to files (CSV, JSON, JSONL)"""
    
    SUPPORTED_FORMATS = ["csv", "json", "jsonl"]
    
    def validate_config(self) -> bool:
        required = ["file_path"]
        return all(key in self.config for key in required)
    
    def load(self, records: List[Dict[str, Any]]) -> int:
        if not records:
            return 0
        
        file_path = Path(self.config["file_path"])
        file_format = self.config.get("format") or file_path.suffix.lstrip(".")
        mode = self.config.get("mode", "write")  # write, append
        
        file_path.parent.mkdir(parents=True, exist_ok=True)
        
        if file_format == "csv":
            self._write_csv(records, file_path, mode)
        elif file_format == "json":
            self._write_json(records, file_path, mode)
        elif file_format == "jsonl":
            self._write_jsonl(records, file_path, mode)
        else:
            raise ValueError(f"Unsupported file format: {file_format}")
        
        self.records_loaded = len(records)
        return len(records)
    
    def _write_csv(self, records: List[Dict[str, Any]], file_path: Path, mode: str):
        encoding = self.config.get("encoding", "utf-8")
        file_mode = "a" if mode == "append" else "w"
        
        file_exists = file_path.exists() and mode == "append"
        
        with open(file_path, file_mode, encoding=encoding, newline="") as f:
            if records:
                writer = csv.DictWriter(f, fieldnames=records[0].keys())
                if not file_exists:
                    writer.writeheader()
                writer.writerows(records)
    
    def _write_json(self, records: List[Dict[str, Any]], file_path: Path, mode: str):
        encoding = self.config.get("encoding", "utf-8")
        indent = self.config.get("indent", 2)
        
        if mode == "append" and file_path.exists():
            with open(file_path, "r", encoding=encoding) as f:
                existing = json.load(f)
            if isinstance(existing, list):
                records = existing + records
        
        with open(file_path, "w", encoding=encoding) as f:
            json.dump(records, f, indent=indent, default=str)
    
    def _write_jsonl(self, records: List[Dict[str, Any]], file_path: Path, mode: str):
        encoding = self.config.get("encoding", "utf-8")
        file_mode = "a" if mode == "append" else "w"
        
        with open(file_path, file_mode, encoding=encoding) as f:
            for record in records:
                f.write(json.dumps(record, default=str) + "\n")


class APILoader(BaseLoader):
    """Load data to REST APIs"""
    
    def __init__(self, config: Dict[str, Any]):
        super().__init__(config)
        self.client = httpx.Client(timeout=config.get("timeout", 30))
    
    def validate_config(self) -> bool:
        required = ["url"]
        return all(key in self.config for key in required)
    
    def load(self, records: List[Dict[str, Any]]) -> int:
        url = self.config["url"]
        method = self.config.get("method", "POST").upper()
        headers = self.config.get("headers", {})
        batch_mode = self.config.get("batch_mode", False)
        batch_size = self.config.get("batch_size", 100)
        
        loaded = 0
        
        if batch_mode:
            for i in range(0, len(records), batch_size):
                batch = records[i:i + batch_size]
                try:
                    response = self.client.request(
                        method=method,
                        url=url,
                        headers=headers,
                        json=batch
                    )
                    response.raise_for_status()
                    loaded += len(batch)
                except Exception as e:
                    error_msg = f"Failed to load batch to API: {e}"
                    logger.error(error_msg)
                    self.errors.append(error_msg)
        else:
            for record in records:
                try:
                    response = self.client.request(
                        method=method,
                        url=url,
                        headers=headers,
                        json=record
                    )
                    response.raise_for_status()
                    loaded += 1
                except Exception as e:
                    error_msg = f"Failed to load record to API: {e}"
                    logger.error(error_msg)
                    self.errors.append(error_msg)
        
        self.records_loaded = loaded
        return loaded
    
    def __del__(self):
        if hasattr(self, 'client'):
            self.client.close()


class MemoryLoader(BaseLoader):
    """Load data to memory (for testing/chaining)"""
    
    def __init__(self, config: Dict[str, Any] = None):
        super().__init__(config or {})
        self.data: List[Dict[str, Any]] = []
    
    def validate_config(self) -> bool:
        return True
    
    def load(self, records: List[Dict[str, Any]]) -> int:
        self.data.extend(records)
        self.records_loaded = len(records)
        return len(records)
    
    def get_data(self) -> List[Dict[str, Any]]:
        return self.data
    
    def clear(self):
        self.data = []
        self.records_loaded = 0


def get_loader(destination_type: str, config: Dict[str, Any]) -> BaseLoader:
    """Factory function to get the appropriate loader"""
    loaders = {
        "database": DatabaseLoader,
        "file": FileLoader,
        "api": APILoader,
        "memory": MemoryLoader,
    }
    
    if destination_type not in loaders:
        raise ValueError(f"Unknown destination type: {destination_type}")
    
    return loaders[destination_type](config)
