"""
ETL Pipeline Orchestrator
==========================
Orchestrates the complete ETL workflow
"""
import logging
from typing import Dict, Any, List, Optional, Callable
from datetime import datetime
from concurrent.futures import ThreadPoolExecutor, as_completed

from .extractors import BaseExtractor, get_extractor
from .transformers import BaseTransformer, TransformationPipeline, create_transformer
from .loaders import BaseLoader, get_loader

logger = logging.getLogger(__name__)


class ETLPipeline:
    """
    Complete ETL Pipeline that orchestrates extraction, transformation, and loading
    """
    
    def __init__(
        self,
        name: str,
        extractor: BaseExtractor = None,
        transformers: List[BaseTransformer] = None,
        loader: BaseLoader = None,
        batch_size: int = 1000
    ):
        self.name = name
        self.extractor = extractor
        self.transformation_pipeline = TransformationPipeline(transformers or [])
        self.loader = loader
        self.batch_size = batch_size
        
        self.stats = {
            "status": "pending",
            "started_at": None,
            "completed_at": None,
            "records_extracted": 0,
            "records_transformed": 0,
            "records_loaded": 0,
            "records_filtered": 0,
            "errors": []
        }
        
        self._progress_callback: Optional[Callable[[Dict[str, Any]], None]] = None
    
    @classmethod
    def from_config(cls, config: Dict[str, Any]) -> "ETLPipeline":
        """Create pipeline from configuration dictionary"""
        name = config.get("name", "unnamed_pipeline")
        
        extractor = get_extractor(
            config["source_type"],
            config.get("source_config", {})
        )
        
        transformers = []
        for t_config in config.get("transformations", []):
            transformer = create_transformer(
                t_config["type"],
                t_config.get("config", {})
            )
            transformers.append(transformer)
        
        loader = get_loader(
            config.get("destination_type", "memory"),
            config.get("destination_config", {})
        )
        
        return cls(
            name=name,
            extractor=extractor,
            transformers=transformers,
            loader=loader,
            batch_size=config.get("batch_size", 1000)
        )
    
    def set_progress_callback(self, callback: Callable[[Dict[str, Any]], None]):
        """Set a callback to receive progress updates"""
        self._progress_callback = callback
    
    def _report_progress(self):
        """Report current progress via callback"""
        if self._progress_callback:
            self._progress_callback(self.stats.copy())
    
    def run(self) -> Dict[str, Any]:
        """Execute the complete ETL pipeline"""
        self.stats["status"] = "running"
        self.stats["started_at"] = datetime.utcnow()
        self._report_progress()
        
        try:
            batch = []
            
            for record in self.extractor.extract():
                self.stats["records_extracted"] += 1
                
                transformed = self.transformation_pipeline.transform(record)
                
                if transformed is not None:
                    self.stats["records_transformed"] += 1
                    batch.append(transformed)
                else:
                    self.stats["records_filtered"] += 1
                
                if len(batch) >= self.batch_size:
                    self._load_batch(batch)
                    batch = []
                    self._report_progress()
            
            if batch:
                self._load_batch(batch)
            
            aggregated = self.transformation_pipeline.finalize()
            if aggregated:
                self._load_batch(aggregated)
            
            self.stats["status"] = "completed"
            
        except Exception as e:
            logger.exception(f"Pipeline '{self.name}' failed: {e}")
            self.stats["status"] = "failed"
            self.stats["errors"].append(str(e))
        
        finally:
            self.stats["completed_at"] = datetime.utcnow()
            self._report_progress()
        
        return self.get_stats()
    
    def _load_batch(self, batch: List[Dict[str, Any]]):
        """Load a batch of records"""
        if self.loader and batch:
            try:
                loaded = self.loader.load(batch)
                self.stats["records_loaded"] += loaded
            except Exception as e:
                error_msg = f"Failed to load batch: {e}"
                logger.error(error_msg)
                self.stats["errors"].append(error_msg)
    
    def get_stats(self) -> Dict[str, Any]:
        """Get current pipeline statistics"""
        stats = self.stats.copy()
        
        if self.extractor:
            stats["extractor_stats"] = self.extractor.get_stats()
        if self.loader:
            stats["loader_stats"] = self.loader.get_stats()
        
        return stats


class ParallelETLRunner:
    """Run multiple ETL pipelines in parallel"""
    
    def __init__(self, max_workers: int = 4):
        self.max_workers = max_workers
        self.pipelines: List[ETLPipeline] = []
    
    def add_pipeline(self, pipeline: ETLPipeline):
        self.pipelines.append(pipeline)
    
    def run_all(self) -> List[Dict[str, Any]]:
        """Run all pipelines in parallel"""
        results = []
        
        with ThreadPoolExecutor(max_workers=self.max_workers) as executor:
            futures = {
                executor.submit(pipeline.run): pipeline
                for pipeline in self.pipelines
            }
            
            for future in as_completed(futures):
                pipeline = futures[future]
                try:
                    result = future.result()
                    results.append({
                        "pipeline": pipeline.name,
                        "result": result
                    })
                except Exception as e:
                    logger.exception(f"Pipeline {pipeline.name} failed: {e}")
                    results.append({
                        "pipeline": pipeline.name,
                        "error": str(e)
                    })
        
        return results
