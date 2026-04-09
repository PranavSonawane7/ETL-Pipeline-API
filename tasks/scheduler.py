"""
Task Scheduler
===============
Schedule and manage recurring tasks using APScheduler
"""
import logging
from typing import Callable, Dict, Any, Optional, List
from datetime import datetime
from dataclasses import dataclass, field
from apscheduler.schedulers.background import BackgroundScheduler
from apscheduler.schedulers.asyncio import AsyncIOScheduler
from apscheduler.triggers.cron import CronTrigger
from apscheduler.triggers.interval import IntervalTrigger
from apscheduler.jobstores.memory import MemoryJobStore
from apscheduler.executors.pool import ThreadPoolExecutor, ProcessPoolExecutor

logger = logging.getLogger(__name__)


@dataclass
class ScheduledTask:
    """Represents a scheduled task"""
    id: str
    name: str
    task_type: str  # etl, scraping, custom
    schedule: str  # cron expression or interval
    config: Dict[str, Any] = field(default_factory=dict)
    enabled: bool = True
    last_run: Optional[datetime] = None
    next_run: Optional[datetime] = None
    run_count: int = 0
    error_count: int = 0


class TaskScheduler:
    """
    Task scheduler for managing recurring ETL and scraping jobs
    """
    
    def __init__(
        self,
        max_workers: int = 4,
        use_async: bool = False
    ):
        self.max_workers = max_workers
        self.use_async = use_async
        self.tasks: Dict[str, ScheduledTask] = {}
        
        jobstores = {
            'default': MemoryJobStore()
        }
        
        executors = {
            'default': ThreadPoolExecutor(max_workers),
            'processpool': ProcessPoolExecutor(2)
        }
        
        job_defaults = {
            'coalesce': True,
            'max_instances': 1,
            'misfire_grace_time': 60
        }
        
        if use_async:
            self.scheduler = AsyncIOScheduler(
                jobstores=jobstores,
                executors=executors,
                job_defaults=job_defaults
            )
        else:
            self.scheduler = BackgroundScheduler(
                jobstores=jobstores,
                executors=executors,
                job_defaults=job_defaults
            )
    
    def start(self):
        """Start the scheduler"""
        if not self.scheduler.running:
            self.scheduler.start()
            logger.info("Task scheduler started")
    
    def stop(self, wait: bool = True):
        """Stop the scheduler"""
        if self.scheduler.running:
            self.scheduler.shutdown(wait=wait)
            logger.info("Task scheduler stopped")
    
    def add_task(
        self,
        task_id: str,
        name: str,
        func: Callable,
        schedule: str,
        task_type: str = "custom",
        config: Dict[str, Any] = None,
        **kwargs
    ) -> ScheduledTask:
        """
        Add a new scheduled task
        
        Args:
            task_id: Unique task identifier
            name: Human-readable task name
            func: Function to execute
            schedule: Cron expression (e.g., "0 */6 * * *") or interval (e.g., "interval:hours=1")
            task_type: Type of task (etl, scraping, custom)
            config: Task configuration
        """
        trigger = self._parse_schedule(schedule)
        
        task = ScheduledTask(
            id=task_id,
            name=name,
            task_type=task_type,
            schedule=schedule,
            config=config or {},
            enabled=True
        )
        
        def wrapper():
            try:
                task.last_run = datetime.utcnow()
                task.run_count += 1
                logger.info(f"Running task: {name} ({task_id})")
                func(**task.config)
            except Exception as e:
                task.error_count += 1
                logger.exception(f"Task {name} failed: {e}")
        
        self.scheduler.add_job(
            wrapper,
            trigger=trigger,
            id=task_id,
            name=name,
            replace_existing=True,
            **kwargs
        )
        
        self.tasks[task_id] = task
        
        job = self.scheduler.get_job(task_id)
        if job:
            task.next_run = job.next_run_time
        
        logger.info(f"Added task: {name} ({task_id}) with schedule: {schedule}")
        return task
    
    def remove_task(self, task_id: str) -> bool:
        """Remove a scheduled task"""
        if task_id in self.tasks:
            try:
                self.scheduler.remove_job(task_id)
                del self.tasks[task_id]
                logger.info(f"Removed task: {task_id}")
                return True
            except Exception as e:
                logger.error(f"Failed to remove task {task_id}: {e}")
        return False
    
    def pause_task(self, task_id: str) -> bool:
        """Pause a scheduled task"""
        if task_id in self.tasks:
            try:
                self.scheduler.pause_job(task_id)
                self.tasks[task_id].enabled = False
                logger.info(f"Paused task: {task_id}")
                return True
            except Exception as e:
                logger.error(f"Failed to pause task {task_id}: {e}")
        return False
    
    def resume_task(self, task_id: str) -> bool:
        """Resume a paused task"""
        if task_id in self.tasks:
            try:
                self.scheduler.resume_job(task_id)
                self.tasks[task_id].enabled = True
                logger.info(f"Resumed task: {task_id}")
                return True
            except Exception as e:
                logger.error(f"Failed to resume task {task_id}: {e}")
        return False
    
    def run_now(self, task_id: str) -> bool:
        """Immediately run a scheduled task"""
        if task_id in self.tasks:
            try:
                job = self.scheduler.get_job(task_id)
                if job:
                    job.modify(next_run_time=datetime.utcnow())
                    logger.info(f"Triggered immediate run: {task_id}")
                    return True
            except Exception as e:
                logger.error(f"Failed to run task {task_id}: {e}")
        return False
    
    def get_task(self, task_id: str) -> Optional[ScheduledTask]:
        """Get task details"""
        task = self.tasks.get(task_id)
        if task:
            job = self.scheduler.get_job(task_id)
            if job:
                task.next_run = job.next_run_time
        return task
    
    def list_tasks(self) -> List[ScheduledTask]:
        """List all scheduled tasks"""
        for task_id, task in self.tasks.items():
            job = self.scheduler.get_job(task_id)
            if job:
                task.next_run = job.next_run_time
        return list(self.tasks.values())
    
    def _parse_schedule(self, schedule: str):
        """Parse schedule string into APScheduler trigger"""
        if schedule.startswith("interval:"):
            params = {}
            parts = schedule[9:].split(",")
            for part in parts:
                key, value = part.split("=")
                params[key.strip()] = int(value.strip())
            return IntervalTrigger(**params)
        else:
            return CronTrigger.from_crontab(schedule)


def run_etl_task(job_id: str, config: dict):
    """Run an ETL job from scheduler"""
    from app.etl import ETLPipeline
    from app.core.database import get_db_context
    from app.models.db_models import ETLJob
    
    with get_db_context() as db:
        job = db.query(ETLJob).filter(ETLJob.id == job_id).first()
        if not job:
            logger.error(f"ETL job {job_id} not found")
            return
        
        job.status = "running"
        job.started_at = datetime.utcnow()
        db.commit()
        
        try:
            pipeline = ETLPipeline.from_config(config)
            result = pipeline.run()
            
            job.status = result["status"]
            job.records_processed = result["records_loaded"]
            job.errors = result.get("errors", [])
            
        except Exception as e:
            job.status = "failed"
            job.errors = [str(e)]
        
        job.completed_at = datetime.utcnow()
        job.last_run_at = datetime.utcnow()
        db.commit()


def run_scraping_task(task_id: str, config: dict):
    """Run a scraping task from scheduler"""
    from app.scrapers import WebScraper
    from app.core.database import get_db_context
    from app.models.db_models import ScrapingTask, DataRecord
    import uuid
    
    with get_db_context() as db:
        task = db.query(ScrapingTask).filter(ScrapingTask.id == task_id).first()
        if not task:
            logger.error(f"Scraping task {task_id} not found")
            return
        
        task.status = "running"
        db.commit()
        
        try:
            scraper = WebScraper()
            result = scraper.scrape(
                url=config.get("url", task.url),
                selectors=config.get("selectors", task.selectors),
                container_selector=config.get("container_selector")
            )
            
            if result.success:
                for record_data in result.data:
                    data_record = DataRecord(
                        id=str(uuid.uuid4()),
                        source=f"scraping:{task_id}",
                        source_id=task_id,
                        data=record_data,
                        record_metadata={"url": task.url}
                    )
                    db.add(data_record)
                
                task.status = "completed"
                task.records_scraped += len(result.data)
            else:
                task.status = "failed"
            
            scraper.close()
            
        except Exception as e:
            task.status = "failed"
            logger.exception(f"Scraping task {task_id} failed: {e}")
        
        task.last_run_at = datetime.utcnow()
        db.commit()


_scheduler: Optional[TaskScheduler] = None


def get_scheduler() -> TaskScheduler:
    """Get or create the global scheduler instance"""
    global _scheduler
    if _scheduler is None:
        _scheduler = TaskScheduler()
    return _scheduler


def init_scheduler():
    """Initialize and start the scheduler"""
    scheduler = get_scheduler()
    scheduler.start()
    return scheduler
