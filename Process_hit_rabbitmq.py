#!/usr/bin/env python3
"""
Process_hit_rabbitmq.py
Final pipeline (Option A) - Windows-ready.

Configurable:
 - ALLOWED_VEHICLE_TYPES: list
 - EXACT_DETECTIONS_COUNT: int or None (if int, only process frames with detections == that value)
 - WORKER_COUNT
"""

import os
import asyncio
import json
import base64
from datetime import datetime
from concurrent.futures import ThreadPoolExecutor
from io import BytesIO
import xml.etree.ElementTree as ET

import aio_pika
import aiomysql
from PIL import Image
from ultralytics import YOLO
import aiormq

# ---------------------------
# CONFIG - edit as needed
# ---------------------------
RABBIT_HOST = "localhost"
RABBIT_USER = "alpruser"
RABBIT_PASSWORD = "vlaccess123"
RABBIT_QUEUE = "genetec-alpr-events"

MYSQL_HOST = "localhost"
MYSQL_PORT = 3306
MYSQL_USER = "root"
MYSQL_PASS = "root"
MYSQL_DB = "echallan_db"

YOLO_MODEL_PATH = r"D:\VA_BQ\Yolo_v8\offence_detection_v2.pt"
IMAGE_SAVE_DIR = r"E:\yolo_v8_data"

# Vehicle type filter (configurable)
# ALLOWED_VEHICLE_TYPES = ["Motorcycle", "Bike", "-", None]
ALLOWED_VEHICLE_TYPES = ["Motorcycle"]

# Detection-count gating:
# If set to an int (e.g., 1) then only images with exactly that many detections are processed.
# If set to None, no detection-count filter is applied.
EXACT_DETECTIONS_COUNT = 1   # set to None to disable

# Other pipeline config
SAVE_DEBUG = False
DEBUG_DIR = "test"
QUEUE_MAXSIZE = 50

WORKER_COUNT = 4
YOLO_THREADS = 1       # number of threads devoted to YOLO predict (predicts serialized via lock)
IMAGE_THREADS = 20
YOLO_CONF = 0.75

# ---------------------------
# GLOBALS
# ---------------------------
executor = ThreadPoolExecutor(max_workers=YOLO_THREADS + IMAGE_THREADS)
stop_event = asyncio.Event()
predict_lock = asyncio.Lock()   # serialize model.predict() calls (Ultralytics not thread-safe)


# ---------------------------
# Utility functions
# ---------------------------
def extract_attributes(xml_root: ET.Element) -> dict:
    attrs = {}
    for a in xml_root.findall(".//Attribute"):
        name = a.get("name")
        value = a.text
        if name:
            attrs[name] = value
    return attrs


async def preprocess_message(raw_body: str, save_debug: bool = False) -> dict | None:
    """
    Decode JSON/base64 if needed, parse XML, extract fields & attributes.
    Returns cleaned dict or None if invalid.
    """
    try:
        payload = json.loads(raw_body)
    except Exception:
        payload = None

    raw_xml = payload.get("rawXml") if payload else raw_body
    plate_number = payload.get("plateNumber") if payload else None

    if not raw_xml:
        return None

    # Attempt base64 decode of raw_xml
    try:
        decoded = base64.b64decode(raw_xml)
        if b"<" in decoded:
            raw_xml = decoded.decode("utf-8", errors="ignore")
    except Exception:
        pass

    try:
        xml_tree = ET.fromstring(raw_xml)
    except Exception:
        return None

    attributes = extract_attributes(xml_tree)

    cleaned = {
        "VehicleID": xml_tree.findtext("VehicleID") or xml_tree.findtext("vehicleId"),
        "Plate": plate_number or xml_tree.findtext("Plate"),
        "DateLocal": xml_tree.findtext("DateLocal") or xml_tree.findtext("dateTime"),
        "TimeLocal": xml_tree.findtext("TimeLocal") or xml_tree.findtext("timeLocal"),
        "SharpName": xml_tree.findtext("SharpName") or xml_tree.findtext("cameraName"),
        "VehicleType": attributes.get("Vehicle Type"),
        "PlateCorners": attributes.get("Plate Corners in LPR Image"),
        "ContextImage": xml_tree.findtext("ContextImage") or xml_tree.findtext("context_image"),
        "PlateImage": xml_tree.findtext("PlateImage") or xml_tree.findtext("plate_image"),
        "RawXml": raw_xml,
        "Path": "rabbitmq"
    }

    # Basic validation: require either Plate or VehicleID
    if not cleaned["Plate"] and not cleaned["VehicleID"]:
        return None

    if save_debug:
        os.makedirs(DEBUG_DIR, exist_ok=True)
        ts = datetime.utcnow().strftime("%Y%m%dT%H%M%S%f")
        try:
            with open(os.path.join(DEBUG_DIR, f"raw_message_{ts}.json"), "w", encoding="utf-8") as f:
                f.write(raw_body)
            with open(os.path.join(DEBUG_DIR, f"raw_xml_{ts}.xml"), "w", encoding="utf-8") as f:
                f.write(raw_xml)
            with open(os.path.join(DEBUG_DIR, f"parsed_{ts}.json"), "w", encoding="utf-8") as f:
                f.write(json.dumps(cleaned, indent=2))
        except Exception:
            pass

    return cleaned


# ---------------------------
# RabbitMQ consumer (filters before put)
# ---------------------------
async def rabbit_consumer(queue: asyncio.Queue, connection_holder: dict):
    conn = None
    try:
        conn = await aio_pika.connect_robust(host=RABBIT_HOST, login=RABBIT_USER, password=RABBIT_PASSWORD)
        connection_holder["conn"] = conn
        channel = await conn.channel()
        await channel.set_qos(prefetch_count=1)
        connection_holder["channel"] = channel
        rabbit_queue = await channel.declare_queue(RABBIT_QUEUE, durable=True)

        print(f"[*] Listening on RabbitMQ queue: {RABBIT_QUEUE}")

        async with rabbit_queue.iterator() as queue_iter:
            async for message in queue_iter:
                if stop_event.is_set():
                    break

                # ACK FIRST — drop from RabbitMQ immediately
                try:
                    await message.ack()
                except:
                    pass  # even if ack fails, continue

                # Now safe to process
                raw_body = message.body.decode("utf-8", errors="ignore")
                parsed = await preprocess_message(raw_body, save_debug=SAVE_DEBUG)

                if not parsed:
                    continue

                # vehicle-type filtering BEFORE queue.put()
                vtype = parsed.get("VehicleType")
                if vtype not in ALLOWED_VEHICLE_TYPES:
                    print(f"[FILTER] Dropped message - VehicleType={vtype}")
                    continue

                # push to your internal queue
                await queue.put(parsed)


    except asyncio.CancelledError:
        # expected on shutdown
        pass
    except aiormq.exceptions.ChannelInvalidStateError as e:
        print("[rabbit_consumer] ChannelInvalidStateError:", e)
    except Exception as e:
        print("[rabbit_consumer] error:", e)
    finally:
        try:
            if conn:
                await conn.close()
        except Exception:
            pass


# ---------------------------
# image helpers (executor offload)
# ---------------------------
def _pil_from_b64(b64s: str):
    data = base64.b64decode(b64s)
    return Image.open(BytesIO(data)).convert("RGB")


async def pil_from_b64(b64s: str):
    loop = asyncio.get_running_loop()
    return await loop.run_in_executor(executor, _pil_from_b64, b64s)


def _save_image(img: Image.Image, path: str):
    os.makedirs(os.path.dirname(path), exist_ok=True)
    img.save(path)
    return path


async def save_image(img: Image.Image, plate: str, suffix: str):
    filename = f"{plate}_{suffix}.jpg" if suffix else f"{plate}.jpg"
    path = os.path.join(IMAGE_SAVE_DIR, filename)
    loop = asyncio.get_running_loop()
    return await loop.run_in_executor(executor, _save_image, img, path)


# ---------------------------
# MySQL helpers
# ---------------------------
async def get_mysql_pool():
    return await aiomysql.create_pool(host=MYSQL_HOST, port=MYSQL_PORT,
                                     user=MYSQL_USER, password=MYSQL_PASS, db=MYSQL_DB, autocommit=False)


# async def push_to_db(pool, data, context_image_path, plate_image_path, violation_type, entry_status):
#     insert_q = '''
#         INSERT INTO challan_list (
#             vehicle_no, violation_type, date, location,
#             image_capture, vehicle_no_image, challan_verified_status, xml_name
#         ) VALUES (%s,%s,%s,%s,%s,%s,%s,%s)
#     '''
#     update_q = '''
#         UPDATE challan_list
#         SET violation_type=%s, location=%s, image_capture=%s, vehicle_no_image=%s, challan_verified_status=%s, xml_name=%s
#         WHERE vehicle_no=%s AND date=%s
#     '''
#     plate = data.get("Plate")
#     dt_str = f"{data.get('DateLocal') or ''} {data.get('TimeLocal') or ''}".strip()
#     try:
#         date_val = datetime.strptime(dt_str, "%m/%d/%Y %H:%M:%S") if dt_str else None
#     except Exception:
#         date_val = None

#     async with pool.acquire() as conn:
#         async with conn.cursor() as cur:
#             try:
#                 await cur.execute(insert_q, (plate, violation_type, date_val, data.get("SharpName"),
#                                              context_image_path, plate_image_path, entry_status, data.get("Path")))
#                 await conn.commit()
#             except aiomysql.IntegrityError:
#                 try:
#                     await cur.execute(update_q, (violation_type, data.get("SharpName"), context_image_path,
#                                                  plate_image_path, entry_status, data.get("Path"), plate, date_val))
#                     await conn.commit()
#                 except Exception:
#                     await conn.rollback()
#             except Exception:
#                 await conn.rollback()

async def push_to_db(pool, data, context_image_path, plate_image_path, violation_type, entry_status):
    insert_q = '''
        INSERT INTO challan_list (
            vehicle_no, violation_type, date, location,
            image_capture, vehicle_no_image, challan_verified_status, xml_name
        ) VALUES (%s,%s,%s,%s,%s,%s,%s,%s)
    '''

    update_q = '''
        UPDATE challan_list
        SET 
            violation_type=%s, 
            location=%s, 
            image_capture=%s, 
            vehicle_no_image=%s, 
            challan_verified_status=%s, 
            xml_name=%s
        WHERE vehicle_no=%s AND date=%s
    '''

    plate = data.get("Plate")

    dt_str = f"{data.get('DateLocal') or ''} {data.get('TimeLocal') or ''}".strip()
    try:
        date_val = datetime.strptime(dt_str, "%m/%d/%Y %H:%M:%S") if dt_str else None
    except Exception:
        date_val = None

    # ---------------------------
    # FIX: Save ONLY the filename
    # ---------------------------
    image_capture = os.path.basename(context_image_path) if context_image_path else None
    vehicle_no_image = os.path.basename(plate_image_path) if plate_image_path else None

    async with pool.acquire() as conn:
        async with conn.cursor() as cur:
            try:
                await cur.execute(insert_q, (
                    plate, violation_type, date_val, data.get("SharpName"),
                    image_capture, vehicle_no_image, entry_status, data.get("Path")
                ))
                await conn.commit()

            except aiomysql.IntegrityError:
                try:
                    await cur.execute(update_q, (
                        violation_type, data.get("SharpName"), image_capture, vehicle_no_image,
                        entry_status, data.get("Path"), plate, date_val
                    ))
                    await conn.commit()
                except Exception:
                    await conn.rollback()

            except Exception:
                await conn.rollback()

# ---------------------------
# Worker (YOLO + DB)
# ---------------------------
async def worker(worker_id: int, queue: asyncio.Queue, model: YOLO, db_pool):
    print(f"[worker-{worker_id}] started")
    loop = asyncio.get_running_loop()

    while not stop_event.is_set():
        try:
            data = await asyncio.wait_for(queue.get(), timeout=1.0)
        except asyncio.TimeoutError:
            continue

        if data is None:
            queue.task_done()
            break

        try:
            plate = data.get("Plate") or (data.get("VehicleID") or "unknown")
            ctx_b64 = data.get("ContextImage")
            plate_b64 = data.get("PlateImage")

            ctx_img = None
            if ctx_b64:
                try:
                    ctx_img = await pil_from_b64(ctx_b64)
                except Exception:
                    ctx_img = None

            prediction = None
            violation_type = None
            entry_status = None

            if ctx_img:
                # Serialize model.predict calls
                async with predict_lock:
                    def _predict(img):
                        return model.predict(img, conf=YOLO_CONF)
                    prediction = await loop.run_in_executor(executor, _predict, ctx_img)

                # Detection-count gating using ONLY EXACT_DETECTIONS_COUNT
                if EXACT_DETECTIONS_COUNT is not None:
                    try:
                        det_count = len(prediction[0].boxes.cls)
                    except Exception:
                        det_count = 0
                    if det_count != EXACT_DETECTIONS_COUNT:
                        print(f"[worker-{worker_id}] Skipped: detections={det_count} (required={EXACT_DETECTIONS_COUNT})")
                        # queue.task_done()
                        continue

                # Interpret prediction classes
                if prediction:
                    try:
                        res = prediction[0]
                        cls_list = res.boxes.cls.tolist()
                        if 1 in cls_list or 2 in cls_list:
                            violation_type = "6448"
                            entry_status = "without Helmet"
                        elif 4 in cls_list:
                            violation_type = "6447"
                            entry_status = "Tripple riding"
                    except Exception:
                        pass

            # Save annotated image if available
            # context_path = None
            # if prediction:
            #     try:
            #         ann = prediction[0].plot()
            #         img = Image.fromarray(ann)
            #         context_path = await save_image(img, plate, "context")
            #     except Exception:
            #         context_path = None

            # plate_path = None
            # if plate_b64:
            #     try:
            #         plate_img = await pil_from_b64(plate_b64)
            #         plate_path = await save_image(plate_img, plate, "plate")
            #     except Exception:
            #         plate_path = None

            # if violation_type:
            #     await push_to_db(db_pool, data, context_path, plate_path, violation_type, entry_status)
            #     print(f"[worker-{worker_id}] violation={violation_type} plate={plate}")
            context_path = None
            plate_path = None

            # Save images ONLY if offence is detected
            if violation_type:
                if prediction:
                    try:
                        ann = prediction[0].plot()
                        ann_rgb = ann[:, :, ::-1]  # BGR → RGB
                        img = Image.fromarray(ann_rgb)
                        context_path = await save_image(img, plate, "context")
                    except Exception:
                        context_path = None

                # Save plate image
                if plate_b64:
                    try:
                        plate_img = await pil_from_b64(plate_b64)
                        plate_path = await save_image(plate_img, plate, "plate")
                    except Exception:
                        plate_path = None
                await push_to_db(
                    db_pool,
                    data,
                    context_path,
                    plate_path,
                    violation_type,
                    entry_status
                )

                print(f"[worker-{worker_id}] violation={violation_type} plate={plate}")

        except Exception as e:
            print(f"[worker-{worker_id}] ERROR: {e}")

        finally:
            queue.task_done()

    print(f"[worker-{worker_id}] stopped")


# ---------------------------
# Windows-safe shutdown listener
# ---------------------------
async def windows_shutdown_listener():
    try:
        await asyncio.get_running_loop().run_in_executor(None, lambda: input("Press ENTER to stop...\n"))
    except Exception:
        pass
    print("Shutdown requested.")
    stop_event.set()


# ---------------------------
# MAIN
# ---------------------------
async def main():
    print("Program Start:", datetime.now().isoformat())
    os.makedirs(IMAGE_SAVE_DIR, exist_ok=True)
    if SAVE_DEBUG:
        os.makedirs(DEBUG_DIR, exist_ok=True)

    queue = asyncio.Queue(maxsize=QUEUE_MAXSIZE)

    print("Loading YOLO model...")
    model = YOLO(YOLO_MODEL_PATH)
    print("YOLO loaded.")

    db_pool = await get_mysql_pool()

    connection_holder = {}
    consumer_task = asyncio.create_task(rabbit_consumer(queue, connection_holder))
    shutdown_task = asyncio.create_task(windows_shutdown_listener())
    worker_tasks = [asyncio.create_task(worker(i, queue, model, db_pool)) for i in range(WORKER_COUNT)]

    await stop_event.wait()

    print("Shutdown requested, starting graceful shutdown...")

    # 1) Close RabbitMQ connection first (consumer will exit naturally)
    conn = connection_holder.get("conn")
    if conn:
        try:
            await conn.close()
        except Exception as e:
            print("Error closing RabbitMQ connection:", e)

    # small pause so consumer can exit
    await asyncio.sleep(0.3)

    # 2) Notify workers to exit
    for _ in worker_tasks:
        await queue.put(None)

    # 3) Wait for workers to finish
    await asyncio.gather(*worker_tasks, return_exceptions=True)

    # 4) Close DB pool
    try:
        db_pool.close()
        await db_pool.wait_closed()
    except Exception as e:
        print("DB close error:", e)

    # 5) Shutdown executor
    executor.shutdown(wait=True)

    print("Graceful shutdown complete.")


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        print("KeyboardInterrupt received. Exiting.")
