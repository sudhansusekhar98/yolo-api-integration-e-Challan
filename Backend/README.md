# Traffic Violation Detection API

A high-performance API for detecting traffic violations (No Helmet, Triple Riding) using YOLOv8.

## Prerequisites

Before running the API, ensure you have the following installed:

1. **Python 3.10+**
2. **CUDA Toolkit** (optional, for GPU acceleration)
3. **MySQL Server** running with the `echallan_db` database
4. **SQL Server** (for ALPR attribute lookup)

## Installation

```bash
# Navigate to the Backend directory
cd Backend

# Create virtual environment
python -m venv venv

# Activate virtual environment
# Windows:
venv\Scripts\activate
# Linux/Mac:
source venv/bin/activate

# Install dependencies
pip install -r requirments.txt
```

## Configuration

Edit the `.env` file or set environment variables:

```env
# YOLO Model
MODEL_PATH=D:\VA_BQ\Yolo_v8\offence_detection_v2.pt
CONFIDENCE_THRESHOLD=0.75

# MySQL Database
MYSQL_HOST=localhost
MYSQL_PORT=3306
MYSQL_USER=root
MYSQL_PASSWORD=
MYSQL_DATABASE=echallan_db

# SQL Server (for ALPR lookup)
SSMS_SERVER=ALPR-SERVER\\SQLEXPRESS
SSMS_DATABASE=LPRManager_1

# Directories
IMAGE_OUTPUT_DIR=E:\yolo_v8_data
LOG_DIR=D:\VA_BQ\Yolo_v8\backend\logs
```

## Running the API

### Option 1: Using Python directly

```bash
cd Backend
python api.py
```

### Option 2: Using Uvicorn (recommended for production)

```bash
cd Backend
uvicorn api:app --host 0.0.0.0 --port 8000 --workers 1
```

> **Important**: Use `--workers 1` because the YOLO model and internal queue are not multiprocess-safe.

### Verify the API is running

```
http://localhost:8000/
http://localhost:8000/docs   # Interactive API documentation (Swagger UI)
```

---

## API Endpoints

### Health Check

```
GET /health
```

### High-Throughput Streaming (Recommended for ALPR)

```
POST /detect/stream
Content-Type: application/json

{
    "xml_content": "<Vehicle><VehicleID>123</VehicleID><Plate>OD02AB1234</Plate>...</Vehicle>"
}
```

**Response:**

```json
{
  "status": "queued",
  "queue_size": 5,
  "stats": { "queued": 100, "processed": 95, "errors": 0 },
  "timestamp": "2026-01-13T12:00:00"
}
```

### Queue Statistics

```
GET /queue/stats
```

### Synchronous Processing (for testing)

```
POST /detect/xml/content
Content-Type: application/x-www-form-urlencoded

xml_content=<Vehicle>...</Vehicle>
```

---

## Architecture

```
┌─────────────────────┐
│   Vaxtor / ALPR     │
│   (JSON API Client) │
└──────────┬──────────┘
           │ POST /detect/stream
           ▼
┌─────────────────────┐
│    FastAPI Server   │
│  (Receives Request) │
└──────────┬──────────┘
           │ Enqueue (< 10ms)
           ▼
┌─────────────────────┐
│   In-Memory Queue   │
│  (asyncio.Queue)    │
│  Max Size: 1000     │
└──────────┬──────────┘
           │ Workers (4x)
           ▼
┌─────────────────────┐
│  ViolationProcessor │
│   └─ YOLO Detect    │
│   └─ Save to MySQL  │
└─────────────────────┘
```

---

## Testing

### Quick Test with cURL

```bash
# Health check
curl http://localhost:8000/health

# Stream XML (high-throughput)
curl -X POST http://localhost:8000/detect/stream \
     -H "Content-Type: application/json" \
     -d "{\"xml_content\": \"<Vehicle><VehicleID>1</VehicleID><Plate>OD02AB1234</Plate><ContextImage>BASE64_IMAGE</ContextImage></Vehicle>\"}"

# Check queue stats
curl http://localhost:8000/queue/stats
```

### Load Testing (Python)

```python
import requests
import concurrent.futures

url = "http://localhost:8000/detect/stream"
xml = {"xml_content": "<Vehicle><VehicleID>1</VehicleID></Vehicle>"}

def send_request(_):
    return requests.post(url, json=xml).status_code

with concurrent.futures.ThreadPoolExecutor(max_workers=50) as executor:
    results = list(executor.map(send_request, range(100)))
    print(f"Success: {results.count(200)}, Failed: {len(results) - results.count(200)}")
```

---

## Troubleshooting

| Issue                    | Solution                                                      |
| ------------------------ | ------------------------------------------------------------- |
| `Model not found`        | Check `MODEL_PATH` in `.env`                                  |
| `MySQL connection error` | Verify MySQL is running and credentials are correct           |
| `Queue full`             | Increase `QUEUE_MAX_SIZE` in `service.py` or add more workers |
| `CUDA out of memory`     | Reduce batch size or use CPU                                  |

---

## Production Deployment

For production, consider:

1. **Run as a Windows Service** using `NSSM` or similar
2. **Use a reverse proxy** like Nginx for SSL termination
3. **Monitor the queue** via `/queue/stats` to detect backlogs
4. **Set up logging** to a file for debugging
