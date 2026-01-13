import pandas as pd 
# import mysqlpip
import mysql.connector
        
import os
import xml.etree.ElementTree as ET
import base64
from PIL import Image
from io import BytesIO

connection = mysql.connector.connect(
            host="localhost",
            port=3306,
            user="root",
            password="" ,
            db="echallan-system")
sql_query = "SELECT reason, Xml_name FROM challan_list WHERE reason IS NOT NULL AND Xml_name IS NOT NULL AND date >= CURDATE() - INTERVAL 1 DAY AND violation_type = 6447 LIMIT 300;"
df = pd.read_sql(sql_query,connection)


file_names = []
for file_path in df['Xml_name']:
    file_name = os.path.basename(file_path)
    # print(file_name)
    file_names.append(file_name)
    

base_directory = r"F:\XML_BackUp"
# print(file_names)
for file in file_names:
    try:
        print(file)
        print("***************")
        new_directory = os.path.join(base_directory, file)
        # print(new_directory)
        tree = ET.parse(new_directory)
        context_img = tree.findtext('ContextImage')
        
        plate_no = tree.findtext('Plate')                                                                                                                                                                   
        # context_img
        print(plate_no)
        image_data = base64.b64decode(context_img)
        image = Image.open(BytesIO(image_data))
        image_path = f"D:\\new_img\\{plate_no}.png"
        image.save(image_path)
    except:
        pass
        