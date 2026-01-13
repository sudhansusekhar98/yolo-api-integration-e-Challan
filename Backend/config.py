import os
from pathlib import Path
from typing import Optional
from pydantic import BaseModel
from dotenv import load_dotenv

load_dotenv()

class Config(BaseModel):
    # Paths
    MODEL_PATH: str = os.getenv('MODEL_PATH', r"D:\VA_BQ\Yolo_v8\offence_detection_v2.pt")
    XML_FOLDER: str = os.getenv('XML_FOLDER', r'E:\testing')
    IMAGE_OUTPUT_DIR: str = os.getenv('IMAGE_OUTPUT_DIR', r'E:\yolo_v8_data')
    LOG_DIR: str = os.getenv('LOG_DIR', r'D:\VA_BQ\Yolo_v8\backend\logs')
    
    # SQL Server
    SSMS_SERVER: str = os.getenv('SSMS_SERVER', 'ALPR-SERVER\\SQLEXPRESS')
    SSMS_DATABASE: str = os.getenv('SSMS_DATABASE', 'LPRManager_1')
    
    # MySQL
    MYSQL_HOST: str = os.getenv('MYSQL_HOST', 'localhost')
    MYSQL_PORT: int = int(os.getenv('MYSQL_PORT', '3306'))
    MYSQL_USER: str = os.getenv('MYSQL_USER', 'root')
    MYSQL_PASSWORD: str = os.getenv('MYSQL_PASSWORD', '')
    MYSQL_DATABASE: str = os.getenv('MYSQL_DATABASE', 'echallan_db')
    
    # Detection Settings
    CONFIDENCE_THRESHOLD: float = float(os.getenv('CONFIDENCE_THRESHOLD', '0.75'))
    TIME_WINDOW_HOURS: float = float(os.getenv('TIME_WINDOW_HOURS', '1.0'))
    
    # Violation types
    VIOLATION_WITHOUT_HELMET: str = "6448"
    VIOLATION_TRIPLE_RIDING: str = "6447"
    
    # Scheduler
    SCHEDULE_INTERVAL_MINUTES: int = int(os.getenv('SCHEDULE_INTERVAL_MINUTES', '60'))

    # RabbitMQ
    RMQ_HOST: str = "localhost"
    RMQ_USER: str = "alpruser"
    RMQ_PASSWORD: str = "vlaccess123"
    RMQ_DEFAULT_QUEUE: str = "genetec-alpr-events"

    
    class Config:
        arbitrary_types_allowed = True

    def ensure_directories(self):
        """Create necessary directories if they don't exist."""
        Path(self.IMAGE_OUTPUT_DIR).mkdir(parents=True, exist_ok=True)
        Path(self.LOG_DIR).mkdir(parents=True, exist_ok=True)

config = Config()
config.ensure_directories()