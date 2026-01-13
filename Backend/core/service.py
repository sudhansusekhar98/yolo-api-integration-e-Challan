from datetime import datetime
import logging
from typing import Dict, Optional
from pathlib import Path
from config import config
from core.detector import ViolationDetector
from core.processor import ViolationProcessor
from core.database import DatabaseManager
logger = logging.getLogger(__name__)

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
        if self.detector:
            await self.detector.close()
        if self.db_manager:
            await self.db_manager.close()
        
        self.initialized = False
        logger.info("Service cleanup complete")
