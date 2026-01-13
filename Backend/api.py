from fastapi import FastAPI, BackgroundTasks, HTTPException, UploadFile, File, Form
from fastapi.responses import JSONResponse
from pydantic import BaseModel
from typing import Optional
import logging
from core.service import ViolationDetectionService,setup_logging
from config import config
from datetime import datetime
from fastapi import FastAPI
from core.rmq_consumer import RMQConsumer

app = FastAPI()

rmq = RMQConsumer()


logger = logging.getLogger(__name__)


app = FastAPI(
    title="Traffic Violation Detection API",
    description="API for automated traffic violation detection",
    version="1.0.0"
)

# Global service instance
service = ViolationDetectionService()

class DetectionResponse(BaseModel):
    status: str
    message: str
    data: Optional[dict] = None

@app.on_event("startup")
async def startup_event():
    """Initialize service on startup."""
    setup_logging()
    await service.initialize()
    logger.info("API service started")

@app.on_event("shutdown")
async def shutdown_event():
    """Cleanup on shutdown."""
    await service.cleanup()
    logger.info("API service stopped")

@app.get("/")
async def root():
    return {
        "message": "Traffic Violation Detection API", 
        "version": "1.0.0",
        "endpoints": {
            "health": "GET /health",
            "detect_folder": "POST /detect",
            "detect_xml_file": "POST /detect/xml",
            "detect_xml_content": "POST /detect/xml/content",
            "config": "GET /config"
        }
    }

@app.get("/health")
async def health_check():
    """Health check endpoint."""
    return {
        "status": "healthy" if service.initialized else "initializing",
        "initialized": service.initialized,
        "timestamp": datetime.now().isoformat()
    }

@app.post("/detect/xml", response_model=DetectionResponse)
async def process_xml_file(file: UploadFile = File(...)):
    """
    Process a SINGLE XML FILE upload.
    Accepts: multipart/form-data with XML file
    
    Example using curl:
    curl -X POST http://localhost:8000/detect/xml -F "file=@vehicle.xml"
    
    Example using Python requests:
    files = {'file': open('vehicle.xml', 'rb')}
    response = requests.post('http://localhost:8000/detect/xml', files=files)
    """
    try:
        # Validate file type
        if not file.filename.endswith('.xml'):
            raise HTTPException(status_code=400, detail="File must be an XML file")
        
        # Read file content
        content = await file.read()
        xml_content = content.decode('utf-8')
        
        # Process XML content
        result = await service.process_xml_content(xml_content)
        
        return DetectionResponse(
            status="success" if result['success'] else "no_violation",
            message=result['message'],
            data=result
        )
    except HTTPException:
        raise
    except Exception as e:
        logger.error(f"XML file processing failed: {e}", exc_info=True)
        raise HTTPException(status_code=500, detail=str(e))

@app.post("/detect/xml/content", response_model=DetectionResponse)
async def process_xml_content(xml_content: str = Form(...)):
    """
    Process XML CONTENT directly (as form data or JSON).
    Accepts: Raw XML string
    
    Example using curl:
    curl -X POST http://localhost:8000/detect/xml/content -F "xml_content=<Vehicle>...</Vehicle>"
    
    Example using Python requests:
    data = {'xml_content': '<Vehicle><VehicleID>123</VehicleID>...</Vehicle>'}
    response = requests.post('http://localhost:8000/detect/xml/content', data=data)
    """
    try:
        # Process XML content
        result = await service.process_xml_content(xml_content)
        
        return DetectionResponse(
            status="success" if result['success'] else "no_violation",
            message=result['message'],
            data=result
        )
    except Exception as e:
        logger.error(f"XML content processing failed: {e}", exc_info=True)
        raise HTTPException(status_code=500, detail=str(e))

@app.post("/detect/async", response_model=DetectionResponse)
async def run_detection_async(background_tasks: BackgroundTasks):
    """
    Trigger detection in background (folder scan).
    Returns immediately without waiting for completion.
    """
    background_tasks.add_task(service.run_detection)
    return DetectionResponse(
        status="accepted",
        message="Detection started in background",
        data={"started_at": datetime.now().isoformat()}
    )

@app.post("/rmq/start")
async def start_rmq(queue: str | None = None):
    started = await rmq.start(queue)
    return {
        "started": started,
        "queue": rmq.queue_name,
        "running": rmq.running
    }

@app.post("/rmq/stop")
async def stop_rmq():
    await rmq.stop()
    return {"running": rmq.running}

@app.get("/rmq/status")
async def rmq_status():
    return {
        "running": rmq.running,
        "queue": rmq.queue_name
    }


if __name__ == "__main__":
    import uvicorn
    setup_logging()
    uvicorn.run(app, host="0.0.0.0", port=8000)
