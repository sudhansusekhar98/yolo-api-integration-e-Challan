from datetime import datetime
import asyncio
import logging
from typing import Dict, Optional
from pathlib import Path
from config import config
from core.detector import ViolationDetector
from core.processor import ViolationProcessor
from core.database import DatabaseManager

logger = logging.getLogger(__name__)

# Queue configuration
QUEUE_MAX_SIZE = 1000  # Maximum items in internal buffer
WORKER_COUNT = 4       # Number of background workers

def setup_logging(verbose: bool = False):
    """Setup logging configuration."""
    log_level = logging.DEBUG if verbose else logging.INFO
    log_file = Path(config.LOG_DIR) / f"violation_detection_{datetime.now().strftime('%Y%m%d')}.log"
    
    logging.basicConfig(
        level=log_level,
        format='%(asctime)s - %(name)s - %(levelname)s - %(message)s',
        handlers=[
            logging.FileHandler(log_file),
            logging.StreamHandler()
        ]
    )

class ViolationDetectionService:
    def __init__(self):
        self.detector: Optional[ViolationDetector] = None
        self.db_manager: Optional[DatabaseManager] = None
        self.processor: Optional[ViolationProcessor] = None
        self.initialized = False
        # Internal queue for high-throughput processing
        self.queue: Optional[asyncio.Queue] = None
        self.worker_tasks: list = []
        self.stats = {"queued": 0, "processed": 0, "errors": 0}
    
    async def initialize(self):
        """Initialize all components."""
        if self.initialized:
            return
        
        logger.info("Initializing Violation Detection Service...")
        
        # Initialize detector
        self.detector = ViolationDetector(
            model_path=config.MODEL_PATH,
            confidence_threshold=config.CONFIDENCE_THRESHOLD
        )
        await self.detector.initialize()
        
        # Initialize database
        self.db_manager = DatabaseManager()
        await self.db_manager.connect_ssms()
        await self.db_manager.create_mysql_pool()
        
        # Initialize processor
        self.processor = ViolationProcessor(self.detector, self.db_manager)
        
        self.initialized = True
        logger.info("Service initialized successfully")
        
        # Start background workers for queue processing
        await self.start_workers()
    
    async def start_workers(self):
        """Start background workers to process the queue."""
        if self.queue is None:
            self.queue = asyncio.Queue(maxsize=QUEUE_MAX_SIZE)
        
        for i in range(WORKER_COUNT):
            task = asyncio.create_task(self._worker(i))
            self.worker_tasks.append(task)
        
        logger.info(f"Started {WORKER_COUNT} background workers")
    
    async def _worker(self, worker_id: int):
        """Background worker that processes items from the queue."""
        logger.info(f"[Worker-{worker_id}] Started")
        
        while True:
            try:
                xml_content = await self.queue.get()
                
                if xml_content is None:  # Shutdown signal
                    self.queue.task_done()
                    break
                
                try:
                    # Parse and process
                    data = await self.processor.parse_xml_content(xml_content)
                    if data:
                        result = await self.processor.process_single_vehicle(data)
                        if result.get('success'):
                            self.stats["processed"] += 1
                            logger.info(f"[Worker-{worker_id}] Processed: {result.get('plate')}")
                        else:
                            logger.debug(f"[Worker-{worker_id}] No violation: {result.get('message')}")
                    else:
                        self.stats["errors"] += 1
                        logger.warning(f"[Worker-{worker_id}] Failed to parse XML")
                except Exception as e:
                    self.stats["errors"] += 1
                    logger.error(f"[Worker-{worker_id}] Error: {e}")
                finally:
                    self.queue.task_done()
                    
            except asyncio.CancelledError:
                break
            except Exception as e:
                logger.error(f"[Worker-{worker_id}] Unexpected error: {e}")
        
        logger.info(f"[Worker-{worker_id}] Stopped")
    
    async def enqueue_xml_content(self, xml_content: str) -> Dict:
        """
        Add XML content to the processing queue (non-blocking).
        Returns immediately with queue status.
        """
        if not self.initialized:
            await self.initialize()
        
        try:
            # Put with timeout to avoid blocking forever if queue is full
            await asyncio.wait_for(
                self.queue.put(xml_content),
                timeout=5.0
            )
            self.stats["queued"] += 1
            
            return {
                "status": "queued",
                "queue_size": self.queue.qsize(),
                "stats": self.stats.copy(),
                "timestamp": datetime.now().isoformat()
            }
        except asyncio.TimeoutError:
            return {
                "status": "queue_full",
                "message": "Queue is full, try again later",
                "queue_size": self.queue.qsize(),
                "timestamp": datetime.now().isoformat()
            }
    
    def get_queue_stats(self) -> Dict:
        """Get current queue statistics."""
        return {
            "queue_size": self.queue.qsize() if self.queue else 0,
            "stats": self.stats.copy(),
            "workers": len(self.worker_tasks),
            "initialized": self.initialized
        }

    async def process_xml_content(self, xml_content: str) -> Dict:
        """Process XML content directly."""
        if not self.initialized:
            await self.initialize()
        
        start_time = datetime.now()
        logger.info(f"Processing XML content at {start_time}")
        
        # Parse XML content
        data = await self.processor.parse_xml_content(xml_content)
        # print(data)
        if not data:
            return {
                'success': False,
                'message': 'Failed to parse XML content',
                'timestamp': datetime.now().isoformat()
            }
        
        # Process vehicle
        result = await self.processor.process_single_vehicle(data)
        
        end_time = datetime.now()
        duration = (end_time - start_time).total_seconds()
        
        result['start_time'] = start_time.isoformat()
        result['end_time'] = end_time.isoformat()
        result['duration_seconds'] = duration
        
        return result
    
    async def run_detection(self) -> Dict:
        """Run violation detection process on XML folder."""
        if not self.initialized:
            await self.initialize()
        
        start_time = datetime.now()
        logger.info(f"Starting detection run at {start_time}")
        
        stats = await self.processor.process_xml_folder(
            time_window_hours=config.TIME_WINDOW_HOURS
        )
        
        end_time = datetime.now()
        duration = (end_time - start_time).total_seconds()
        
        stats['start_time'] = start_time.isoformat()
        stats['end_time'] = end_time.isoformat()
        stats['duration_seconds'] = duration
        
        logger.info(
            f"Detection complete: {stats['violations']} violations found "
            f"from {stats['processed']} files in {duration:.2f}s"
        )
        
        return stats
    
    async def cleanup(self):
        """Cleanup all resources."""
        logger.info("Starting cleanup...")
        
        # Stop background workers
        if self.queue and self.worker_tasks:
            # Send shutdown signal to all workers
            for _ in self.worker_tasks:
                await self.queue.put(None)
            
            # Wait for all workers to finish
            await asyncio.gather(*self.worker_tasks, return_exceptions=True)
            self.worker_tasks = []
            logger.info("All workers stopped")
        
        if self.detector:
            await self.detector.close()
        if self.db_manager:
            await self.db_manager.close()
        
        self.initialized = False
        logger.info("Service cleanup complete")

