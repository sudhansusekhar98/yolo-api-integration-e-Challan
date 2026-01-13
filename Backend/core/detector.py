import logging
import base64
from io import BytesIO
from PIL import Image
from ultralytics import YOLO
from typing import Optional, List, Dict, Tuple
import asyncio
from concurrent.futures import ThreadPoolExecutor
from config import config


logger = logging.getLogger(__name__)

class ViolationDetector:
    def __init__(self, model_path: str, confidence_threshold: float = 0.75):
        self.model_path = model_path
        self.confidence_threshold = confidence_threshold
        self.model: Optional[YOLO] = None
        self.executor = ThreadPoolExecutor(max_workers=4)
        
    async def initialize(self):
        """Initialize the YOLO model asynchronously."""
        loop = asyncio.get_running_loop()
        self.model = await loop.run_in_executor(
            self.executor, 
            self._load_model
        )
        logger.info(f"YOLO model loaded from {self.model_path}")
    
    def _load_model(self):
        """Load YOLO model in thread pool."""
        return YOLO(self.model_path)
    
    async def str_to_img(self, base64_string: str) -> Image.Image:
        """Convert base64 string to PIL Image."""
        try:
            image_data = base64.b64decode(base64_string)
            image = Image.open(BytesIO(image_data))
            return image
        except Exception as e:
            logger.error(f"Failed to decode image: {e}")
            raise
    
    async def detect(self, image: Image.Image) -> List[Dict]:
        """Run YOLO detection on image."""
        if self.model is None:
            raise RuntimeError("Model not initialized. Call initialize() first.")
        
        loop = asyncio.get_running_loop()
        results = await loop.run_in_executor(
            self.executor,
            lambda: self.model.predict(image, conf=self.confidence_threshold)
        )
        return results
    
    def classify_violation(self, class_ids: List[int]) -> Tuple[Optional[str], Optional[str]]:
        """
        Classify violation type based on detected classes.
        
        Args:
            class_ids: List of detected class IDs
        
        Returns:
            Tuple of (violation_type, entry_status)
        """
        violation_type = None
        entry_status = None
        
        # Check for helmet violations (classes 1 or 2)
        if 1 in class_ids or 2 in class_ids:
            violation_type = config.VIOLATION_WITHOUT_HELMET
            entry_status = "without Helmet"
        # Check for triple riding (class 4)
        elif 4 in class_ids:
            violation_type = config.VIOLATION_TRIPLE_RIDING
            entry_status = "Triple riding"
        
        return violation_type, entry_status
    
    async def close(self):
        """Cleanup resources."""
        self.executor.shutdown(wait=True)
        