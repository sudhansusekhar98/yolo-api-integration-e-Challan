import asyncio
import aiomysql

async def check_db_and_table():
    try:
        # Connect to the MySQL database
        conn = await aiomysql.connect(
            host="localhost",
            port=3306,
            user="root",         # Update if you have a different username
            password="",         # Update with your password if needed
            db="echallan-system"         # Replace with your database name
        )
        
        async with conn.cursor() as cursor:
            # Check if the table exists
            table_name = 'challan_list_yolov8_dummy'  # Replace with your table name
            await cursor.execute(f"SHOW TABLES LIKE '{table_name}'")
            result = await cursor.fetchone()

            if result:
                print(f"Table '{table_name}' exists.")
            else:
                print(f"Table '{table_name}' does not exist.")
                
    except Exception as e:
        print(f"An error occurred: {e}")
    
    finally:
        if 'conn' in locals():
            conn.close()

# Run the check function
asyncio.run(check_db_and_table())
