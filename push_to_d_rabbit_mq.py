import os
import re
import ast
import asyncio
import aiofiles
import aioodbc
import xml.etree.ElementTree as ET
import time
import base64
from io import BytesIO
from PIL import Image, ImageDraw
from ultralytics import YOLO
import aiomysql 
from aiomysql import IntegrityError
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime

current_time = datetime.now()

print("Program Start at ",current_time)
executor = ThreadPoolExecutor()
import aio_pika
import xml.etree.ElementTree as ET
import base64
import datetime
import json
import xml.etree.ElementTree as ET

async def consume_rabbitmq(queue):
    connection = await aio_pika.connect_robust(
        host="localhost",
        login="alpruser",
        password="vlaccess123"
    )

    channel = await connection.channel()
    rabbit_queue = await channel.declare_queue("genetec-alpr-events", durable=True)

    print(" [*] Listening on RabbitMQ queue: genetec-alpr-events")

    async with rabbit_queue.iterator() as queue_iter:
        async for message in queue_iter:
            async with message.process():

                try:
                    # Message is JSON
                    body = message.body.decode("utf-8")
                    payload = json.loads(body)

                    raw_xml = payload.get("rawXml")

                    if not raw_xml:
                        print("[WARN] No rawXml field in message")
                        continue

                    # Parse XML
                    xml_tree = ET.fromstring(raw_xml)

                    data = {
                        "VehicleID": xml_tree.findtext("VehicleID"),
                        "Plate": payload.get("plateNumber"),
                        "DateLocal": xml_tree.findtext("DateLocal"),
                        "TimeLocal": xml_tree.findtext("TimeLocal"),
                        "SharpName": xml_tree.findtext("SharpName"),
                        "ContextImage": xml_tree.findtext("ContextImage"),
                        "PlateImage": xml_tree.findtext("PlateImage"),
                        "Path": "rabbitmq"
                    }

                    await queue.put(data)

                except Exception as e:
                    print(f"[RABBITMQ ERROR] Failed to parse message: {e}")

async def consume_rabbitmqs(queue):
    """
    Consumes XML messages from RabbitMQ and pushes parsed data into the queue.
    """

    connection = await aio_pika.connect_robust(
        host="localhost",
        login="alpruser",
        password="vlaccess123"
    )

    channel = await connection.channel()
    rabbit_queue = await channel.declare_queue("genetec-alpr-events", durable=True)

    print(" [*] Listening on RabbitMQ queue: genetec-alpr-events")

    async with rabbit_queue.iterator() as queue_iter:
        async for message in queue_iter:
            async with message.process():
                try:
                    raw_body = message.body.decode("utf-8").strip()

                    # Some systems send Base64 XML → auto-detect
                    if raw_body.startswith("PD") or "</" not in raw_body:
                        try:
                            raw_body = base64.b64decode(raw_body).decode("utf-8")
                        except:
                            pass

                    xml_tree = ET.fromstring(raw_body)

                    data = {
                        'VehicleID': xml_tree.findtext('VehicleID'),
                        'Plate': xml_tree.findtext('Plate'),
                        'DateLocal': xml_tree.findtext('DateLocal'),
                        'TimeLocal': xml_tree.findtext('TimeLocal'),
                        'SharpName': xml_tree.findtext('SharpName'),
                        'ContextImage': xml_tree.findtext('ContextImage'),
                        'PlateImage': xml_tree.findtext('PlateImage'),
                        'Path': "rabbitmq"
                    }

                    await queue.put(data)

                except Exception as e:
                    print(f"[RABBITMQ ERROR] Failed to parse message: {e}")


async def connect_ssms():
    dsn = 'DRIVER={SQL Server};' \
          'SERVER=ALPR-SERVER\\SQLEXPRESS;' \
          'DATABASE=LPRManager_1;' \
          'Trusted_Connection=yes;'
    
    # Establish and return the asynchronous connection
    connection = await aioodbc.connect(dsn=dsn)
    return connection


async def get_cp(ssms_conn, VechileID):
    query = "SELECT Attributes FROM dbo.Reads WHERE ReadId = ?;"  # Parameterized query
    plate_corners_pattern = r'<Attribute name="Plate Corners in LPR Image">(.*?)</Attribute>'  # Regex pattern
    vehicle_type_pattern = r'<Attribute name="Vehicle Type">([^<]+)</Attribute>'  # Regex pattern

    async with ssms_conn.cursor() as cursor:
        await cursor.execute(query, (VechileID,))
        row = await cursor.fetchone()

        if row:
            attr = row[0]

            plate_match = re.search(plate_corners_pattern, attr)
            vehicle_type_match = re.search(vehicle_type_pattern, attr)

            plate_corners = plate_match.group(1) if plate_match else None
            vehicle_type = vehicle_type_match.group(1) if vehicle_type_match else None

            return plate_corners, vehicle_type
        
        return None, None

async def str_to_img(base64_string):
    image_data = base64.b64decode(base64_string)
    image = Image.open(BytesIO(image_data))
    return image

async def save_image(image, plate, suffix=""):
    def save():
        filename = f"{plate}_{suffix}.jpg" if suffix else f"{plate}.jpg"
        image_path = os.path.join(r'E:\yolo_v8_data', filename)  # Modify path as needed
        # image_path = os.path.join(r'C:\xampp\htdocs\Odisha-police-sambalpur\backend\web\offence-images', filename)  # Modify path as needed
        image.save(image_path)
        return filename
    loop = asyncio.get_running_loop()
    return await loop.run_in_executor(executor, save)

async def get_db_connection():
    return await aiomysql.connect(
        host="localhost",
        port=3306,
        user="root",          
        password="",         
        db="echallan_db"  
    )

async def process_data(results_class):
    violation_type = None
    entry_status = None
    
    # Check for specific violation types
    if 1 in results_class or 2 in results_class:
        violation_type = "6448"
        entry_status = "without Helmet"
    elif 4 in results_class:
        violation_type = "6447"
        entry_status = "Tripple riding"
    
    return violation_type, entry_status

async def Mapping_plate(corner_points_str, xyxyn):
    # Convert string of corner points to a list of tuples
    corner_points = ast.literal_eval(corner_points_str)
    corner_box_center = (
        (corner_points[0][0] + corner_points[2][0]) / 2,
        (corner_points[0][1] + corner_points[2][1]) / 2
    )

    nearest_id = None
    min_distance = float('inf')

    # Iterate through each corner point
    
    for idx, box in enumerate(xyxyn):
        box_center = ((box[0] + box[2]) / 2, (0.8 * box[1] - 0.2 * box[3]))  # Adjusting Y coordinate
        distance = ((corner_box_center[0] - box_center[0] )**2 +(corner_box_center[1] - box_center[1] )**2)**0.5
        # distance = calculate_distance(corner_box_center, box_center)

        if distance < min_distance:
            min_distance = distance
            nearest_id = idx  # Store the index of the nearest box

    return nearest_id

async def push_to_db(data, context_image_path, plate_image_path, violation_type, entry_status):
    conn = await get_db_connection()
    try:
        async with conn.cursor() as cursor:
            insert_query = '''
                INSERT INTO challan_list (
                    vehicle_no, violation_type, date, location, 
                    image_capture, vehicle_no_image, challan_verified_status, xml_name	
                ) VALUES (
                    %s, %s, %s, %s,
                    %s, %s, %s, %s
                )
            '''
            update_query = '''
                UPDATE challan_list
                SET 
                    violation_type = %s,
                    location = %s,
                    image_capture = %s,
                    vehicle_no_image = %s,
                    challan_verified_status = %s,
                    xml_name = %s
                WHERE vehicle_no = %s
                AND date = %s
            '''

            vehicle_no = data['Plate']
            date = datetime.strptime(f"{data['DateLocal']} {data['TimeLocal']}", "%m/%d/%Y %H:%M:%S")
            location = data['SharpName']
            image_capture = context_image_path
            vehicle_no_image = plate_image_path
            challan_verified_status = entry_status
            xml_name = data['Path']

            try:
                await cursor.execute(insert_query, 
                    (vehicle_no, violation_type, date, location, 
                     image_capture, vehicle_no_image, challan_verified_status, xml_name)
                )
                await conn.commit()
                print("Data inserted successfully")
            except IntegrityError as e:
                if e.args[0] == 1062:  # Duplicate entry error code
                    await cursor.execute(update_query,
                        (violation_type, location, image_capture, vehicle_no_image, 
                         challan_verified_status, xml_name, vehicle_no, date)
                    )
                    await conn.commit()
                    print("Data updated successfully")
                else:
                    raise e
    except Exception as e:
        print(f"Error saving to database: {e}")
    finally:
        conn.close()

async def read_xml_file(file_path, queue):
    async with aiofiles.open(file_path, 'r', encoding='utf-8') as file:
        content = await file.read()

    with open('filepath.txt', "w") as file:
        file.write(file_path)
    xml_tree = ET.fromstring(content)
    vehicleid= xml_tree.findtext('VehicleID')
    plate = xml_tree.findtext('Plate')
    date_local = xml_tree.findtext('DateLocal')
    time_local = xml_tree.findtext('TimeLocal')
    sharp_name = xml_tree.findtext('SharpName')
    context_image = xml_tree.findtext('ContextImage')
    plate_image = xml_tree.findtext('PlateImage')
    
    data = {
        'VehicleID' :vehicleid,
        'Plate': plate,
        'DateLocal': date_local,
        'TimeLocal': time_local,
        'SharpName': sharp_name,
        'ContextImage': context_image,
        'PlateImage': plate_image,
        'Path' : file_path
    }

    # Put the data in the queue
    await queue.put(data)

# Read all XML files modified within the last hour asynchronously
async def read_all_xml_files(folder_path, queue):
    one_hour_ago = time.time() - 3700

    tasks = []
    for filename in os.listdir(folder_path):
        if filename.endswith('.xml'):
            file_path = os.path.join(folder_path, filename)
            file_creation_time = os.path.getmtime(file_path)  # Get file's last modification time

            if file_creation_time >= one_hour_ago:  # Check if the file was modified within the last hour
                tasks.append(read_xml_file(file_path, queue))
    await asyncio.gather(*tasks)
    await queue.put(None)

async def main():
    model = YOLO(r"D:\VA_BQ\Yolo_v8\offence_detection_v2.pt")
    # folder_path = r'D:\ALPR XML' 
    folder_path = r'E:\XML Export1'
    ssms_conn = await connect_ssms() 
    
    queue = asyncio.Queue()
    # reader_task = asyncio.create_task(read_all_xml_files(folder_path, queue))
    consumer_task = asyncio.create_task(consume_rabbitmq(queue))


    print("Starting processing...")
    while True:
        print("in loop")
        data = await queue.get()
        print('after data')
        if data is None:  # No more data to process
            print("no data")
            break

        
        VechileID = data['VehicleID']
        corner_point, v_type = await get_cp(ssms_conn, VechileID)

        print(corner_point)
        # if corner_point != None:
        if corner_point is not None and v_type in ["Motorcycle", "-"]:

            plate = data['Plate']
            print(f"Processing plate: {plate}")
            context_image = data['ContextImage']
            plate_image = data['PlateImage']
            if context_image:
                context_img = await str_to_img(context_image)
                result = model.predict(context_img,conf = 0.75)

                if len(result[0].boxes.cls) == 1:
                    results_class = result[0].boxes.cls[0]
                    violation_type, entry_status = await process_data(results_class)
                    pred_img = result[0]
                

                    if violation_type:
                        context_image_path = await save_image(pred_img, plate, "context")
                        plate_image_path = None
                        
                        if plate_image:
                            plate_img = await str_to_img(plate_image)
                            plate_image_path = await save_image(plate_img, plate, "plate")
                        
                        # Push the data to the database
                        await push_to_db(data, context_image_path, plate_image_path, violation_type, entry_status)
                        print(f"Violation detected for {plate}. Details pushed to the database.")   

                '''if len(result[0].boxes.cls) > 1:
                    # corner_point = ast.literal_eval(f"[{corner_point}]") 
                    xyxyn = result[0].boxes.xyxyn
                    id = await Mapping_plate(corner_point ,xyxyn )
                    results_class = result[0].boxes.cls[id]
                    violation_type, entry_status = await process_data(results_class)
                    bounding_box = result[0].boxes.xyxy[1].tolist()
                    image = Image.fromarray(result[0].orig_img)
                    draw = ImageDraw.Draw(image)
                    draw.rectangle(bounding_box, outline = 'red', width = 3)


                    pred_img = image

                    if violation_type:
                        context_image_path = await save_image(pred_img, plate, "context")
                        plate_image_path = None
                        
                        if plate_image:
                            plate_img = await str_to_img(plate_image)
                            plate_image_path = await save_image(plate_img, plate, "plate")
                        
                        # Push the data to the database
                        await push_to_db(data, context_image_path, plate_image_path, violation_type, entry_status)
                        print(f"Violation detected for {plate}. Details pushed to the database.")  '''                           
        else :
            print("********")
            print(corner_point, )
            print(v_type)    
    await reader_task
    await ssms_conn.close()
asyncio.run(main())