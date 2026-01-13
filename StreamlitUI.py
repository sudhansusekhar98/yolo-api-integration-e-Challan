import streamlit as st
import mysql.connector
import pandas as pd
import shutil
import os

st.set_page_config(page_title="challan lists", page_icon=r"E:\Yolo_v8\Odisha_Police_Logo.ico")

# Display the logo at the top of the app


st.image(r"E:\Yolo_v8\Odisha_Police_Logo.png", width=100)

# Main content of the app
st.title("Offence Check Verification")
# Database connection function
def connect_to_db():
    conn =  mysql.connector.connect(
        host="localhost",
        port=3306,
        user="root",          
        password="",         
        db="echallan-system" 
    )
    return conn

# Fetch image path for a specific row
def fetch_image_path(row_index):
    conn = connect_to_db()
    query = f"SELECT image_capture FROM challan_list_yolov8_dummy WHERE slno = {row_index}"
    image_path = pd.read_sql(query, conn).iloc[0, 0]
    conn.close()
    return image_path
def delete_row(row_index):
    conn = connect_to_db()
    query = f"DELETE FROM challan_list_yolov8_dummy WHERE slno = {row_index}"
    cur = conn.cursor()
    cur.execute(query)
    conn.commit()
    cur.close()
    conn.close()
def handle_wrong_button(row_index):
    # Copy the image to the wrong_predict directory
    image_path = row['image_capture']
    copy_image_to_wrong_predict(image_path)

    # Delete the row from the original table
    delete_row(row_index)

def copy_image_to_wrong_predict(image_path):
    wrong_predict_dir = r"F:\YOLO_v8_offence_image\Wrong_predict"  # Set the destination directory
    if not os.path.exists(wrong_predict_dir):
        os.makedirs(wrong_predict_dir)  # Create the directory if it doesn't exist
    
    # Extract the image filename
    image_filename = os.path.basename(image_path)
    
    # Set the destination path
    destination_path = os.path.join(wrong_predict_dir, image_filename)
    
    # Copy the image to the destination
    shutil.copy(image_path, destination_path)


def fetch_plate_path(row_index):
    conn = connect_to_db()
    query = f"SELECT vehicle_no_image FROM challan_list_yolov8_dummy WHERE slno = {row_index}"
    image_path = pd.read_sql(query, conn).iloc[0, 0]
    conn.close()
    return image_path

# Connect to the PostgreSQL database
conn = connect_to_db()

# Execute the query and load the data into a DataFrame
query = "SELECT slno, vehicle_no, violation_type, date,time, location FROM challan_list_yolov8_dummy"
df = pd.read_sql(query, conn)

# Close the connection
conn.close()

# Initialize session state to track the current rows
if 'row_start' not in st.session_state:
    st.session_state.row_start = 0
    st.session_state.row_end = 10
    st.session_state.page_size = 10

# Pagination Controls

# Slice the DataFrame based on current rows
df_page = df.iloc[st.session_state.row_start:st.session_state.row_end]

# Display the DataFrame in a table format with buttons
# st.write("### Violations Table")

# Add column headers
col1, col2, col3, col4, col10, col5, col6, col7, col8, col9 = st.columns([1, 2, 2,2, 2, 2, 2, 2, 3, 3])
with col1:
    st.write("**Sl. No**")
with col2:
    st.write("**Vehicle No**")
with col3:
    st.write("**Violation Type**")
with col4:
    st.write("**Date**")
with col10:
    st.write("**Time**")
with col5:
    st.write("**Location**")
with col6:
    st.write("**Image**")
with col7:
    st.write("**Plate Image**")
with col8:
    st.write("**Right**")
with col9:
    st.write("**Wrong**") 

# Add rows to the table
for i, row in df_page.iterrows():
    col1, col2, col3, col4,col10, col5, col6, col7, col8, col9 = st.columns([1, 2, 2,2 , 2, 2, 2, 2, 3, 3])
    with col1:
        st.write(row['slno'])
    with col2:
        st.write(row['vehicle_no'])
    with col3:
        st.write(row['violation_type'])
    with col4:
        st.write(row['date'])
    with col10:
        print(type(row['time']))
        st.write(row['time'])
    with col5:
        st.write(row['location'])
    with col6:
        image_path = fetch_image_path(row['slno'])
        st.image(image_path)
    with col7:
        plate_image_path = fetch_plate_path(row['slno'])
        st.image(plate_image_path)

    with col8:
        if st.button("right", key=f"right_{row['slno']}"):
            delete_row(row['slno'])
            st.experimental_rerun()  # Reload the app to reflect the deletion
    with col9:
        if st.button("wrong", key=f"wrong_{row['slno']}"):
            image_path = fetch_image_path(row['slno'])
            copy_image_to_wrong_predict(image_path)
            delete_row(row['slno'])
            # handle_wrong_button(row['slno'])
            st.experimental_rerun()  # Reload the app to reflect the deletion

# Add pagination controls
col1, col2 = st.columns([1, 1])
with col1:
    if st.button("Load previous rows") and st.session_state.row_start > 0:
        st.session_state.row_start = max(st.session_state.row_start - st.session_state.page_size, 0)
        st.session_state.row_end = st.session_state.row_start + st.session_state.page_size

with col2:
    if st.button("Load more rows") and st.session_state.row_end < len(df):
        st.session_state.row_start += st.session_state.page_size
        st.session_state.row_end += st.session_state.page_size
